//! Exercise the v4 journal with the wallet library's compiled event codec.
use transparent_shared::journal::events::{EventStore, STORE_VERSION};
use zakura_pir_protocol::transparent::{
    events::{
        FeeState, ReceiveEvent, TransactionMetadata, TransparentEvent, Txid, EVENT_BYTES,
        MAX_EVENT_BYTES,
    },
    filter::{BlockHash, LookupKey},
};

#[test]
fn journal_round_trips_typed_keys_and_variable_length_events() {
    assert_eq!(STORE_VERSION, 4);
    let dir = tempfile::tempdir().unwrap();
    let pq = LookupKey::pq(0, 1, [7; 32]);
    let keys = [
        LookupKey::legacy(vec![0x51; 2_000_000]),
        LookupKey::legacy(pq.raw_bytes().to_vec()),
        pq,
    ];
    let mut events = Vec::new();
    let mut expected_len = 0u64;
    for (i, key) in keys.into_iter().enumerate() {
        let event = TransparentEvent::Receive(ReceiveEvent {
            metadata: (i != 0).then_some(TransactionMetadata {
                fee: FeeState::Exact(2_100_000_000_000_000),
                transparent_input_count: u32::MAX,
                has_shielded_components: true,
            }),
            height: 0,
            txid: Txid([i as u8 + 1; 32]),
            transaction_index: i as u16,
            output_index: 0,
            value: 1,
            coinbase: false,
            pq: key.is_pq(),
        });
        let length = event.to_bytes().unwrap().len();
        assert!((EVENT_BYTES..=MAX_EVENT_BYTES).contains(&length));
        assert_eq!(length == EVENT_BYTES, i == 0);
        // One kind byte, a four-byte key length and a two-byte event length.
        expected_len += (7 + key.raw_bytes().len() + length) as u64;
        events.push((key, event));
    }
    let mut journal = EventStore::open(dir.path(), "test", 0).unwrap();
    journal
        .append_block(0, BlockHash::from_internal_bytes([5; 32]), &events)
        .unwrap();
    journal.commit().unwrap();
    drop(journal);
    let journal = EventStore::open(dir.path(), "test", 0).unwrap();
    assert_eq!(journal.events_at(0).unwrap().unwrap(), events);
    assert_eq!(
        std::fs::metadata(dir.path().join("events.bin"))
            .unwrap()
            .len(),
        expected_len
    );
}
