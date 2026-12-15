//! Fixtures shared by the wallet integration suites: a synthetic chain, a
//! publisher for it, a filter source read off the published files, an
//! independent traversal, and an exact comparison.
#![allow(dead_code)]

use zakura_pir_protocol::transparent::events as transparent_events;
use zakura_pir_protocol::transparent::filter as transparent_filter;
use zakura_pir_publisher::transparent as transparent_shard;

use std::collections::BTreeMap;
use std::path::Path;
use transparent_events::{ReceiveEvent, SpendEvent, TransparentEvent, Txid};
use transparent_filter::{
    filter_hash, BlockHash, Recut, ScriptBytes, SealParameters, ShardMap, ShardMapEntry,
};
mod prepared;
mod runtime;

use pir_query_server::transparent::history::service::router;
use prepared::prepared_shard;
use transparent_shard::layout::{Geometry, DECOUPLED_2K_8K};
use transparent_shard::manifest::{
    ManifestLayout, ManifestOccupancy, ManifestSeal, ShardManifest, TableGeometry, SCHEMA,
};
use transparent_shared::history::shardset::{ShardSet, DEFAULT_RETAIN_REVISIONS};
use zakura_pir_client::transparent::engine::ledger::Ledger;
use zakura_pir_client::transparent::engine::transport::{BoxError, FilterSource};

pub const GENESIS: &str = transparent_filter::MAINNET_GENESIS_DISPLAY;
pub const FIRST: u64 = 3_428_143;
pub const SPAN: u64 = 200;
pub const SHARDS: u64 = 4;
/// Page shards each directory shard of the harness holds unless a layout
/// says otherwise: two, so every walk crosses a page-shard boundary.
pub const CHILDREN: u32 = 2;

pub fn genesis() -> BlockHash {
    BlockHash::from_display_hex(GENESIS).unwrap()
}

pub fn hash_at(height: u64) -> BlockHash {
    let mut bytes = [0u8; 32];
    bytes[..8].copy_from_slice(&height.to_le_bytes());
    BlockHash::from_internal_bytes(bytes)
}

/// A different chain from `fork_height` on: every block at or past it has
/// another hash, as a reorg leaves it.
pub fn hash_forked(fork_height: u64) -> impl Fn(u64) -> BlockHash {
    move |height| {
        let mut bytes = [0u8; 32];
        bytes[..8].copy_from_slice(&height.to_le_bytes());
        if height >= fork_height {
            bytes[31] = 0xff;
        }
        BlockHash::from_internal_bytes(bytes)
    }
}

pub fn script(tag: u32) -> ScriptBytes {
    let mut bytes = vec![0x76, 0xa9, 0x14];
    bytes.extend_from_slice(&tag.to_le_bytes());
    bytes.extend_from_slice(&[0u8; 16]);
    bytes.extend_from_slice(&[0x88, 0xac]);
    ScriptBytes::new(bytes)
}

pub fn txid(tag: u64) -> Txid {
    let mut bytes = [0u8; 32];
    bytes[..8].copy_from_slice(&tag.to_le_bytes());
    Txid(bytes)
}

/// The shard a height falls in.
pub fn shard_of(height: u64) -> usize {
    ((height - FIRST) / SPAN) as usize
}

/// A synthetic chain covering the cases that matter: a fully spent script, an
/// unspent one active in two shards, a history long enough to need pages, and
/// unrelated activity so the wallet's scripts are not alone in the filters.
///
/// Script 1 is received in shard 0 and spent in shard 2; script 2 is received
/// in shards 1 and 3; script 3 has a paged history in shard 1.
pub fn chain() -> Vec<Vec<(ScriptBytes, TransparentEvent)>> {
    let mut per_shard: Vec<Vec<(ScriptBytes, TransparentEvent)>> =
        (0..SHARDS).map(|_| Vec::new()).collect();
    let mut push = |height: u64, s: ScriptBytes, event: TransparentEvent| {
        per_shard[shard_of(height)].push((s, event));
    };

    push(
        FIRST + 5,
        script(1),
        TransparentEvent::Receive(ReceiveEvent {
            metadata: None,
            height: (FIRST + 5) as u32,
            txid: txid(100),
            transaction_index: 0,
            output_index: 0,
            value: 50_000,
            coinbase: false,
            pq: false,
        }),
    );
    push(
        FIRST + 2 * SPAN + 10,
        script(1),
        TransparentEvent::Spend(SpendEvent {
            metadata: None,
            height: (FIRST + 2 * SPAN + 10) as u32,
            spending_txid: txid(200),
            transaction_index: 0,
            input_index: 0,
            spent_txid: txid(100),
            spent_output_index: 0,
            pq: false,
        }),
    );

    for (n, height) in [FIRST + SPAN + 3, FIRST + 3 * SPAN + 7].iter().enumerate() {
        push(
            *height,
            script(2),
            TransparentEvent::Receive(ReceiveEvent {
                metadata: None,
                height: *height as u32,
                txid: txid(300 + n as u64),
                transaction_index: 1,
                output_index: 0,
                value: 7_000 + n as u64,
                coinbase: false,
                pq: false,
            }),
        );
    }

    let long = transparent_shard::EVENTS_PER_PAGE + transparent_shard::INLINE_EVENTS + 5;
    for i in 0..long {
        let height = FIRST + SPAN + 20 + u64::from(i) % 100;
        push(
            height,
            script(3),
            TransparentEvent::Receive(ReceiveEvent {
                metadata: None,
                height: height as u32,
                txid: txid(1_000 + u64::from(i)),
                transaction_index: 2,
                output_index: 0,
                value: 11,
                coinbase: false,
                pq: false,
            }),
        );
    }

    for shard in 0..SHARDS {
        for tag in 100..400u32 {
            let height = FIRST + shard * SPAN + u64::from(tag % 50);
            push(
                height,
                script(tag),
                TransparentEvent::Receive(ReceiveEvent {
                    metadata: None,
                    height: height as u32,
                    txid: txid(u64::from(tag) * 1_000 + shard),
                    transaction_index: 3,
                    output_index: 0,
                    value: 1,
                    coinbase: false,
                    pq: false,
                }),
            );
        }
    }
    per_shard
}

/// Writes a publishable shard set to `dir`, as the publisher would.
pub fn publish(dir: &Path, per_shard: &[Vec<(ScriptBytes, TransparentEvent)>]) -> ShardMap {
    publish_with(dir, per_shard, |_| &DECOUPLED_2K_8K, 0, "", hash_at)
}

/// Writes a publishable shard set whose shards may name different geometries
/// and whose chain hashes come from `hash`.
///
/// `tail_revision` and `tail_supersedes` apply to the unsealed last shard
/// alone, because it is the only one that can be republished. The last shard
/// is unsealed only when the set holds `SHARDS` shards; a shorter prefix is
/// published entirely sealed, as a set that has since grown looks in
/// hindsight.
pub fn publish_with(
    dir: &Path,
    per_shard: &[Vec<(ScriptBytes, TransparentEvent)>],
    geometry_for: impl Fn(u64) -> &'static Geometry,
    tail_revision: u32,
    tail_supersedes: &str,
    hash: impl Fn(u64) -> BlockHash,
) -> ShardMap {
    let mut entries = Vec::new();
    let mut parent_digest = String::new();
    let count = per_shard.len() as u64;
    for (shard_id, events) in per_shard.iter().enumerate() {
        let shard_id = shard_id as u64;
        let start = FIRST + shard_id * SPAN;
        let is_tail = shard_id + 1 == count && count == SHARDS;
        let entry = write_shard(
            dir,
            Laid {
                start,
                end: start + SPAN - 1,
                geometry: geometry_for(shard_id),
                sealed: !is_tail,
                revision: if is_tail { tail_revision } else { 0 },
                children: CHILDREN,
                child_span: 0,
            },
            shard_id,
            if is_tail { tail_supersedes } else { "" },
            &parent_digest,
            events,
            &hash,
        );
        parent_digest = entry.manifest_digest.clone();
        entries.push(entry);
    }
    write_map(dir, entries, Vec::new())
}

/// One shard of a publication laid out by hand.
#[derive(Clone, Copy, Debug)]
pub struct Laid {
    pub start: u64,
    pub end: u64,
    pub geometry: &'static Geometry,
    pub sealed: bool,
    pub revision: u32,
    /// Page shards of equal span inside the directory shard.
    pub children: u32,
    /// When nonzero, page shards of this many blocks from `start` instead,
    /// so a growing tail keeps its earlier page-shard boundaries.
    pub child_span: u64,
}

/// Writes a publication whose shards are laid out by hand, carrying the
/// re-cut declarations given, as a re-cutting publisher would.
///
/// Shard ids follow the order of `shards`, and each shard holds the events
/// of `events` inside its range. Every geometry the shards or the
/// declarations name gets the harness's seal parameters.
pub fn publish_laid(
    dir: &Path,
    events: &[(ScriptBytes, TransparentEvent)],
    shards: &[Laid],
    recuts: Vec<Recut>,
    hash: impl Fn(u64) -> BlockHash,
) -> ShardMap {
    publish_laid_superseding(dir, events, shards, recuts, hash, "")
}

/// [`publish_laid`], with the last shard naming `tail_supersedes` as the
/// revision it supersedes.
pub fn publish_laid_superseding<
    K: Clone + Into<transparent_filter::LookupKey> + std::fmt::Debug,
>(
    dir: &Path,
    events: &[(K, TransparentEvent)],
    shards: &[Laid],
    recuts: Vec<Recut>,
    hash: impl Fn(u64) -> BlockHash,
    tail_supersedes: &str,
) -> ShardMap {
    let mut entries: Vec<ShardMapEntry> = Vec::new();
    let mut parent_digest = String::new();
    for (shard_id, laid) in shards.iter().enumerate() {
        let inside: Vec<_> = events
            .iter()
            .filter(|(_, event)| (laid.start..=laid.end).contains(&event_height(event)))
            .cloned()
            .collect();
        let entry = write_shard(
            dir,
            *laid,
            shard_id as u64,
            if shard_id + 1 == shards.len() {
                tail_supersedes
            } else {
                ""
            },
            &parent_digest,
            &inside,
            &hash,
        );
        parent_digest = entry.manifest_digest.clone();
        entries.push(entry);
    }
    write_map(dir, entries, recuts)
}

pub fn event_height(event: &TransparentEvent) -> u64 {
    match event {
        TransparentEvent::Receive(receive) => u64::from(receive.height),
        TransparentEvent::Spend(spend) => u64::from(spend.height),
    }
}

/// Builds one shard and writes its revision directory, returning its entry.
fn write_shard<K: Clone + Into<transparent_filter::LookupKey> + std::fmt::Debug>(
    dir: &Path,
    laid: Laid,
    shard_id: u64,
    supersedes: &str,
    parent_digest: &str,
    events: &[(K, TransparentEvent)],
    hash: &dyn Fn(u64) -> BlockHash,
) -> ShardMapEntry {
    let Laid {
        start,
        end,
        geometry,
        sealed,
        revision,
        children,
        child_span,
    } = laid;
    let prepared = prepared_shard(
        shard_id,
        start,
        end,
        genesis(),
        hash,
        transparent_filter::RANGE_PROFILE,
        geometry,
        children,
        child_span,
        sealed,
        events,
    );
    let (built, children) = (&prepared.0, &prepared.1);
    let page_children: Vec<_> = children
        .iter()
        .map(|child| child.describe(geometry))
        .collect();
    let manifest = ShardManifest {
        schema: SCHEMA.to_string(),
        profile: transparent_filter::RANGE_PROFILE.to_string(),
        geometry: geometry.name.to_string(),
        network: transparent_filter::NETWORK.to_string(),
        genesis_hash: GENESIS.to_string(),
        shard_id,
        start_height: start,
        end_height: end,
        parent_block_hash: hash(start - 1).to_display_hex(),
        terminal_block_hash: hash(end).to_display_hex(),
        tag_salt_counter: built.tag_salt_counter,
        parent_manifest_digest: parent_digest.to_string(),
        sealed,
        revision,
        supersedes: supersedes.to_string(),
        seal: ManifestSeal {
            scripts_target: 8_192,
            scripts_capacity: 16_384,
            directory_bytes_target: 7_000_000,
            directory_bytes_capacity: 8_380_416,
            page_rows_target: 2_048,
            page_rows_capacity: 4_096,
            max_page_children: transparent_shard::MAX_PAGE_CHILDREN,
        },
        layout: ManifestLayout::current(),
        filter_hash: filter_hash(built.filter.as_slice()).to_display_hex(),
        directory_segments: built
            .directory
            .iter()
            .map(|segment| TableGeometry {
                rows: geometry.directory_rows,
                row_bytes: geometry.directory_row_bytes as u32,
                sha256: hex::encode(<sha2::Sha256 as sha2::Digest>::digest(segment)),
            })
            .collect(),
        occupancy: ManifestOccupancy {
            scripts: built.scripts,
            page_rows: page_children.iter().map(|c| c.occupancy.page_rows).sum(),
            fragments: page_children.iter().map(|c| c.occupancy.fragments).sum(),
            events: built.events,
            blocks: end - start + 1,
            txids: 0,
            excluded_scripts: built.excluded_scripts,
        },
        page_children,
        directory_choice: None,
    };
    manifest
        .check_children(geometry.page_rows, geometry.page_row_bytes as u32)
        .expect("the harness lays out well-formed page shards");

    let digest = manifest.digest();
    let shard_dir = dir.join(&digest);
    std::fs::create_dir_all(&shard_dir).unwrap();
    std::fs::write(shard_dir.join("manifest.json"), manifest.canonical_bytes()).unwrap();
    std::fs::write(shard_dir.join("filter.bin"), built.filter.as_slice()).unwrap();
    for (index, segment) in built.directory.iter().enumerate() {
        std::fs::write(shard_dir.join(format!("directory.{index}.bin")), segment).unwrap();
    }
    for child in children.iter() {
        for segment in 0..child.segments {
            std::fs::write(
                shard_dir.join(format!(
                    "{}.{segment}.bin",
                    transparent_shard::manifest::pages_table(child.index)
                )),
                child.segment(geometry, segment),
            )
            .unwrap();
        }
    }

    ShardMapEntry {
        shard_id,
        geometry: geometry.name.to_string(),
        start_height: start,
        end_height: end,
        parent_block_hash: manifest.parent_block_hash.clone(),
        terminal_block_hash: manifest.terminal_block_hash.clone(),
        filter_hash: manifest.filter_hash.clone(),
        scripts: built.scripts,
        page_rows: manifest.occupancy.page_rows,
        txids: 0,
        directory_segments: built.directory_segments(),
        page_segments: manifest.page_children.len() as u32,
        manifest_digest: digest,
        revision: manifest.revision,
        sealed: manifest.sealed,
    }
}

/// Writes and returns the map over `entries`, with seal parameters for every
/// geometry they or the declarations name.
fn write_map(dir: &Path, entries: Vec<ShardMapEntry>, recuts: Vec<Recut>) -> ShardMap {
    let seal = SealParameters {
        max_scripts: 8_192,
        max_page_rows: 2_048,
        max_txids: 0,
    };
    let map = ShardMap {
        genesis_hash: GENESIS.to_string(),
        network: transparent_filter::NETWORK.to_string(),
        profile: transparent_filter::RANGE_PROFILE.to_string(),
        range_envelope_version: transparent_filter::RANGE_ENVELOPE_VERSION,
        start_height: FIRST,
        seal: entries
            .iter()
            .map(|entry| entry.geometry.clone())
            .chain(
                recuts
                    .iter()
                    .flat_map(|recut| &recut.superseded)
                    .map(|shard| shard.geometry.clone()),
            )
            .map(|geometry| (geometry, seal))
            .collect(),
        shards: entries,
        recuts,
    };
    map.check_shape().expect("a well-formed map");
    std::fs::write(
        dir.join("shards.json"),
        serde_json::to_vec_pretty(&map).unwrap(),
    )
    .unwrap();
    map
}

/// Filters read from the published files, charged at their real size.
pub struct PublishedFilters {
    filters: BTreeMap<u64, Vec<u8>>,
    map: Vec<u8>,
}

impl PublishedFilters {
    pub fn load(dir: &Path, map: &ShardMap) -> Self {
        let mut filters = BTreeMap::new();
        for entry in &map.shards {
            filters.insert(
                entry.shard_id,
                std::fs::read(dir.join(&entry.manifest_digest).join("filter.bin")).unwrap(),
            );
        }
        Self {
            filters,
            map: serde_json::to_vec(map).unwrap(),
        }
    }
}

impl FilterSource for PublishedFilters {
    fn shard_map(&mut self) -> Result<(Vec<u8>, u64), BoxError> {
        Ok((self.map.clone(), self.map.len() as u64))
    }

    fn filter(&mut self, shard_id: u64) -> Result<(Vec<u8>, u64), BoxError> {
        let bytes = self.filters.get(&shard_id).ok_or("no such shard")?.clone();
        let len = bytes.len() as u64;
        Ok((bytes, len))
    }
}

/// The independent result: the same events replayed with no retrieval at all.
pub fn traverse(
    per_shard: &[Vec<(ScriptBytes, TransparentEvent)>],
    wallet: &[ScriptBytes],
    from_shard: usize,
) -> Ledger {
    let mut events: Vec<(Vec<u8>, TransparentEvent)> = Vec::new();
    for shard in per_shard.iter().skip(from_shard) {
        for (s, event) in shard {
            if wallet.iter().any(|w| w.as_slice() == s.as_slice()) {
                events.push((s.as_slice().to_vec(), *event));
            }
        }
    }
    let mut ledger = Ledger::new();
    ledger.replay(&mut events).expect("traversal");
    ledger
}

pub fn compare(recovered: &Ledger, expected: &Ledger) {
    let mut mine: Vec<_> = recovered.utxos().cloned().collect();
    let mut theirs: Vec<_> = expected.utxos().cloned().collect();
    mine.sort_by_key(|u| (u.txid, u.output_index));
    theirs.sort_by_key(|u| (u.txid, u.output_index));
    assert_eq!(mine, theirs, "UTXO sets differ");

    let mut my_spends = recovered.spends().to_vec();
    let mut their_spends = expected.spends().to_vec();
    my_spends.sort_by_key(|s| (s.spent_txid, s.spent_output_index));
    their_spends.sort_by_key(|s| (s.spent_txid, s.spent_output_index));
    assert_eq!(my_spends, their_spends, "spend sets differ");

    assert_eq!(recovered.confirmed_balance(), expected.confirmed_balance());
    assert_eq!(recovered.history(), expected.history(), "histories differ");
    assert_eq!(
        recovered.unresolved().len(),
        expected.unresolved().len(),
        "unresolved spends differ"
    );
}

/// Starts the service on an ephemeral port and returns its base URL.
pub async fn serve(dir: &Path) -> String {
    let set = ShardSet::open(dir, DEFAULT_RETAIN_REVISIONS).expect("load");
    let state = runtime::state(set);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, router(state)).await.unwrap();
    });
    format!("http://{addr}")
}
