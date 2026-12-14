//! Recover a private PQ wallet against the query server's production HTTP router.
use pir_query_server::transparent::history::service::{router, ServiceState};
use secrecy::SecretVec;
use std::{
    path::Path,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
};
use transparent_shared::history::shardset::{ShardSet, DEFAULT_RETAIN_REVISIONS};
use zakura_pir_client::transparent::{
    engine::http::{HttpFilterSource, HttpOptions, HttpShardTransport},
    engine_store::SqliteStore,
    sync_pq_transparent_account_private,
    testing::service::{publish_for_network, synthetic, ShardSpec, SEAL},
    PqPirRecoveryLimits, PqPirSource, PqPirSyncOutcome,
};
use zakura_pir_protocol::transparent::{
    events::{ReceiveEvent, SpendEvent, TransparentEvent, Txid},
    filter::{LookupKey, PQ_LOOKUP_KEY_FORMAT_V0},
};
use zakura_pq_keys::{PqKeyIndex, PqKeyPolicy, PqSigner as _, SeedPqSigner};
use zcash_client_backend::{
    data_api::{
        chain::ChainState,
        testing::TestRng,
        transparent_ledger::{TransparentLedgerMode::PrivateRequired, TransparentLedgerWrite as _},
        wallet::ConfirmationsPolicy,
        AccountBirthday, WalletWrite as _,
    },
    pq_transparent::PqTransparentReceiver,
};
use zcash_client_sqlite::{util::testing::FixedClock, wallet::init::WalletMigrator, WalletDb};
use zcash_primitives::block::BlockHash;
use zcash_protocol::{
    consensus::{BlockHeight, NetworkUpgrade, Parameters as _},
    local_consensus::LocalNetwork,
};

const NU8_HEIGHT: u32 = 100;
const INITIAL_TIP: u64 = 130;
fn regtest_nu8() -> LocalNetwork {
    LocalNetwork {
        overwinter: Some(1.into()),
        sapling: Some(1.into()),
        blossom: Some(1.into()),
        heartwood: Some(1.into()),
        canopy: Some(1.into()),
        nu5: Some(1.into()),
        nu6: Some(1.into()),
        nu6_1: Some(1.into()),
        nu6_2: Some(1.into()),
        nu6_3: Some(1.into()),
        nu7: Some(1.into()),
        nu8: Some(NU8_HEIGHT.into()),
    }
}

fn seed_scanned_blocks(
    db_path: &Path,
    db: &mut WalletDb<rusqlite::Connection, LocalNetwork, FixedClock, TestRng>,
    from: u64,
    through: u64,
) {
    db.update_chain_tip(BlockHeight::from_u32(through as u32))
        .unwrap();
    let conn = rusqlite::Connection::open(db_path).unwrap();
    for h in from..=through {
        let hash = synthetic(h);
        conn.execute(
            "INSERT OR REPLACE INTO blocks (height, hash, time, sapling_tree) VALUES (?1, ?2, ?3, X'')",
            rusqlite::params![h as u32, hash.internal_bytes().as_slice(), 1_700_000_000u32 + h as u32],
        )
        .unwrap();
    }
}

#[test]
fn private_recovery_preserves_pq_spends_and_coinbase_maturity_over_http() {
    let network = regtest_nu8();
    assert_eq!(
        network.activation_height(NetworkUpgrade::Nu8),
        Some(NU8_HEIGHT.into())
    );
    let file = tempfile::NamedTempFile::new().unwrap();
    let mut db = WalletDb::for_path(
        file.path(),
        network,
        FixedClock::new(std::time::SystemTime::UNIX_EPOCH),
        TestRng::seed_from_u64(0),
    )
    .unwrap()
    .with_transparent_ledger_mode(PrivateRequired);
    WalletMigrator::new().init_or_migrate(&mut db).unwrap();
    db.apply_transparent_policy(PrivateRequired).unwrap();

    let seed = SecretVec::new(vec![0x5a; 32]);
    let birthday = AccountBirthday::from_parts(
        ChainState::empty(
            BlockHeight::from_u32(NU8_HEIGHT - 1),
            BlockHash(*synthetic(u64::from(NU8_HEIGHT - 1)).internal_bytes()),
        ),
        None,
    );
    let (account, _) = db
        .create_account("PQ PIR Private", &seed, &birthday, None)
        .unwrap();
    seed_scanned_blocks(file.path(), &mut db, u64::from(NU8_HEIGHT - 1), INITIAL_TIP);

    let mut signer = SeedPqSigner::new(&seed, &network, BlockHeight::from_u32(NU8_HEIGHT)).unwrap();

    let records = signer
        .keygen_public(
            zip32::AccountId::ZERO,
            PqKeyPolicy::first_slice(),
            PqKeyIndex::ZERO..PqKeyIndex::new(1).unwrap(),
        )
        .unwrap();
    let receiver = PqTransparentReceiver::from_provisioned_key(
        &network,
        &records[0],
        BlockHeight::from_u32(NU8_HEIGHT),
    )
    .unwrap();
    let key = LookupKey::pq(PQ_LOOKUP_KEY_FORMAT_V0, 1, *receiver.commitment());
    let receive = |tag: u8, value, coinbase, pq| {
        TransparentEvent::Receive(ReceiveEvent {
            metadata: None,
            height: NU8_HEIGHT + u32::from(tag),
            txid: Txid([tag; 32]),
            transaction_index: if coinbase { 0 } else { 1 },
            output_index: 0,
            value,
            coinbase,
            pq,
        })
    };
    let block_events = vec![
        (key.clone(), receive(1, 50_000, false, true)),
        (key.clone(), receive(2, 10_000, false, true)),
        (key.clone(), receive(3, 20_000, true, true)),
        (
            LookupKey::legacy(key.raw_bytes()),
            receive(4, 90_000, false, false),
        ),
        (
            LookupKey::legacy(key.to_table_key().unwrap().into_owned()),
            receive(5, 80_000, false, false),
        ),
        (
            LookupKey::legacy(vec![0x51; 41]),
            receive(6, 70_000, false, false),
        ),
        (
            key,
            TransparentEvent::Spend(SpendEvent {
                metadata: None,
                height: 120,
                spending_txid: Txid([20; 32]),
                transaction_index: 1,
                input_index: 0,
                spent_txid: Txid([1; 32]),
                spent_output_index: 0,
                pq: true,
            }),
        ),
    ];
    let publication = tempfile::tempdir().unwrap();
    publish_for_network(
        publication.path(),
        &[ShardSpec::first(
            u64::from(NU8_HEIGHT),
            INITIAL_TIP,
            true,
            block_events,
        )],
        SEAL,
        synthetic,
        vec![],
        "regtest",
        synthetic(0),
    );
    let set = ShardSet::open(publication.path(), DEFAULT_RETAIN_REVISIONS).unwrap();
    let state = ServiceState::build(set, Default::default()).unwrap();
    let posts = Arc::new(AtomicUsize::new(0));
    let requests = posts.clone();
    let app = router(state).layer(axum::middleware::from_fn(
        move |req: axum::extract::Request, next: axum::middleware::Next| {
            let requests = requests.clone();
            async move {
                if req.method() == axum::http::Method::POST {
                    assert!(req.uri().path().starts_with("/transparent/v1/shards/"));
                    requests.fetch_add(1, Ordering::Relaxed);
                }
                next.run(req).await
            }
        },
    ));
    let rt = tokio::runtime::Runtime::new().unwrap();
    let listener = rt
        .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
        .unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let server = rt.spawn(async move { axum::serve(listener, app).await.unwrap() });
    let source = PqPirSource {
        origin: &origin,
        genesis: synthetic(0),
    };
    let store_file = tempfile::NamedTempFile::new().unwrap();
    let limits = PqPirRecoveryLimits {
        shards: 4,
        queries: 32,
        private_bytes: 64 << 20,
    };
    let confirmations = ConfirmationsPolicy::new_symmetrical_unchecked(1, false);
    let sync = |db: &mut WalletDb<rusqlite::Connection, LocalNetwork, FixedClock, TestRng>| {
        let mut filters = HttpFilterSource::new(&origin, &HttpOptions::default()).unwrap();
        let mut transport = HttpShardTransport::new(&origin, &HttpOptions::default()).unwrap();
        let mut store = SqliteStore::open(store_file.path()).unwrap();
        sync_pq_transparent_account_private(
            db,
            account,
            confirmations,
            &limits,
            &source,
            &mut store,
            &mut filters,
            &mut transport,
        )
        .unwrap()
    };
    let PqPirSyncOutcome::Provision(range) = sync(&mut db) else {
        panic!("expected key provisioning")
    };
    assert_eq!(posts.load(Ordering::Relaxed), 0);
    db.provision_pq_transparent_keys(account, &mut signer, range)
        .unwrap();
    let mut first_queries = None;
    for _ in 0..2 {
        let outcome = sync(&mut db);
        let PqPirSyncOutcome::Complete(balance) = outcome else {
            panic!("unexpected recovery outcome {outcome:?}")
        };
        assert_eq!(balance.tip.height, INITIAL_TIP);
        assert_eq!(u64::from(balance.total()), 30_000);
        assert_eq!(u64::from(balance.spendable_value), 10_000);
        assert_eq!(u64::from(balance.value_pending_spendability), 20_000);
        let queries = posts.load(Ordering::Relaxed);
        assert!(queries > 0);
        assert_eq!(
            *first_queries.get_or_insert(queries),
            queries,
            "the reopened store reused its coverage"
        );
    }
    server.abort();
}
