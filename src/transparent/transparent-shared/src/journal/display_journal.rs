//! Immutable block-hash-addressed display sidecars. The event checkpoint is
//! the authority: sidecars are durable before its block entry can be appended.
//! Uncommitted/reorged sidecars remain unreachable, never coverage evidence.
//!
//! A sidecar holds each transaction's v2x source record: whole-transaction
//! metadata, every output, and every input with the output it spends.
//! Published v2 entries are derived from it when read, so changing what an
//! entry holds is a republish rather than a new ingest.
use zakura_pir_protocol::transparent::events as transparent_events;
use zakura_pir_protocol::transparent::filter as transparent_filter;
use zakura_pir_protocol::transparent::shard as transparent_shard;

use super::events::EventStoreError;
use sha2::{Digest, Sha256};
use std::{
    io::{Read, Write},
    path::Path,
};
use transparent_events::{TransparentEvent, Txid};
use transparent_filter::{BlockHash, LookupKey};
use transparent_shard::txid::DisplayRecord;
use transparent_shard::txid_v2x::TransparentDisplayRecordV2x;
type IndexedEvents = Vec<(LookupKey, TransparentEvent)>;

/// The bytes that `DisplayInput.script` stores for `key`: legacy keys carry
/// their raw locking script; PQ keys carry the 35-byte `OP_RETURN`-prefixed
/// canonical table key (`0x6a || format || scheme || commitment`), which cannot
/// alias any spendable legacy script.
fn display_input_script_matches(key: &LookupKey, script: &[u8]) -> bool {
    match key {
        LookupKey::Legacy(legacy) => script == legacy.as_slice(),
        LookupKey::Pq(pq) => {
            script.len() == 35 && script[0] == 0x6a && &script[1..] == pq.as_bytes()
        }
    }
}

/// The source sidecars `event-ingest --txid-display` writes. Prevout scripts
/// are not bounded by the block size, so neither is this envelope; the bound
/// stops the ingest loudly instead of truncating.
pub const V2X_DIR: &str = "display-v2x";
const MAGIC: &[u8; 8] = b"TPIRTX2X";
const MAX_BYTES: usize = 256 << 20;

pub fn write(
    dir: &Path,
    hash: BlockHash,
    records: &[TransparentDisplayRecordV2x],
) -> Result<(), EventStoreError> {
    let payloads = records.iter().map(|r| (r.record.txid, r.encode()));
    let bound = || EventStoreError::Invariant("display block size bound".into());
    let mut bytes = MAGIC.to_vec();
    bytes.extend(hash.internal_bytes());
    bytes.extend((payloads.len() as u32).to_le_bytes());
    let mut ids = std::collections::BTreeSet::new();
    for (txid, payload) in payloads {
        if !ids.insert(txid.0) {
            return Err(EventStoreError::Invariant("duplicate display txid".into()));
        }
        let payload = payload.map_err(|e| EventStoreError::Invariant(e.to_string()))?;
        bytes.extend(txid.0);
        bytes.extend((payload.len() as u32).to_le_bytes());
        bytes.extend(payload);
        if bytes.len() > MAX_BYTES {
            return Err(bound());
        }
    }
    bytes.extend(Sha256::digest(&bytes));
    if bytes.len() > MAX_BYTES {
        return Err(bound());
    }
    let sidecars = dir.join(V2X_DIR);
    if !sidecars.try_exists()? {
        std::fs::create_dir_all(&sidecars)?;
        // Persist the directory entry once, before the first sidecar.
        std::fs::File::open(dir)?.sync_all()?;
    }
    let dir = sidecars;
    let path = dir.join(format!("{}.bin", hash.to_display_hex()));
    if path.exists() {
        if bounded_read(&path, MAX_BYTES)? != bytes {
            return Err(EventStoreError::Invariant(
                "display sidecar contradiction".into(),
            ));
        }
        return Ok(());
    }
    let tmp = path.with_extension("tmp");
    let mut file = std::fs::File::create(&tmp)?;
    file.write_all(&bytes)?;
    file.sync_all()?;
    std::fs::rename(tmp, path)?;
    std::fs::File::open(&dir)?.sync_all()?;
    Ok(())
}
/// The block's published entries, derived from its source records.
pub fn read(dir: &Path, hash: BlockHash) -> Result<Vec<DisplayRecord>, EventStoreError> {
    read_sources(dir, hash)?
        .iter()
        .map(|source| {
            source
                .display_record()
                .map_err(|e| EventStoreError::Invariant(e.to_string()))
        })
        .collect()
}
/// The block's source records.
pub fn read_sources(
    dir: &Path,
    hash: BlockHash,
) -> Result<Vec<TransparentDisplayRecordV2x>, EventStoreError> {
    let bytes = bounded_read(
        &dir.join(V2X_DIR)
            .join(format!("{}.bin", hash.to_display_hex())),
        MAX_BYTES,
    )?;
    let fail = || EventStoreError::Invariant("invalid display sidecar".into());
    if bytes.len() < 76 {
        return Err(fail());
    }
    let (bytes, digest) = bytes.split_at(bytes.len() - 32);
    if Sha256::digest(bytes).as_slice() != digest {
        return Err(fail());
    }
    if bytes.len() < 44 || bytes[..8] != MAGIC[..] || bytes[8..40] != hash.internal_bytes()[..] {
        return Err(fail());
    }
    let count = u32::from_le_bytes(bytes[40..44].try_into().unwrap()) as usize;
    if count > bytes.len() / 39 {
        return Err(fail());
    }
    let mut at = 44;
    let mut records = Vec::new();
    let mut ids = std::collections::BTreeSet::new();
    for _ in 0..count {
        let header = bytes.get(at..at + 36).ok_or_else(fail)?;
        let txid = Txid(header[..32].try_into().unwrap());
        let n = u32::from_le_bytes(header[32..].try_into().unwrap()) as usize;
        at += 36;
        let end = at.checked_add(n).ok_or_else(fail)?;
        let payload = bytes.get(at..end).ok_or_else(fail)?;
        if !ids.insert(txid.0) {
            return Err(fail());
        }
        records.push(
            TransparentDisplayRecordV2x::decode(txid, payload)
                .map_err(|e| EventStoreError::Invariant(e.to_string()))?,
        );
        at = end;
    }
    if at != bytes.len() {
        return Err(fail());
    }
    Ok(records)
}

/// Require exactly one event for each indexable output and input.
pub fn validate_events(
    records: &[TransparentDisplayRecordV2x],
    events: &[(LookupKey, TransparentEvent)],
) -> Result<(), EventStoreError> {
    let contradiction = || EventStoreError::Invariant("display/event contradiction".into());
    let by_id: std::collections::BTreeMap<_, _> =
        records.iter().map(|r| (r.record.txid.0, r)).collect();
    if by_id.len() != records.len() {
        return Err(contradiction());
    }
    let mut spent = std::collections::BTreeSet::new();
    let mut received = std::collections::BTreeSet::new();
    for (key, event) in events {
        let record = by_id.get(&event.txid().0).ok_or_else(contradiction)?;
        if key.is_pq() != event.is_pq() || event.metadata() != Some(record.record.metadata) {
            return Err(contradiction());
        }
        let spend = match event {
            TransparentEvent::Receive(receive) => {
                let index = receive.output_index as usize;
                let output = record.record.outputs.get(index).ok_or_else(contradiction)?;
                if output.value != receive.value
                    || receive.coinbase != record.record.coinbase
                    || !key.is_filter_element()
                    || *key != record.output_key(index).map_err(|_| contradiction())?
                    || !received.insert((receive.txid.0, index))
                {
                    return Err(contradiction());
                }
                continue;
            }
            TransparentEvent::Spend(spend) => spend,
        };
        let input = record
            .inputs
            .get(spend.input_index as usize)
            .ok_or_else(contradiction)?;
        if !key.is_filter_element()
            || input.prevout_txid != spend.spent_txid
            || input.prevout_index != spend.spent_output_index
            || !display_input_script_matches(key, &input.script)
            || !spent.insert((spend.spending_txid.0, spend.input_index))
        {
            return Err(contradiction());
        }
    }
    for record in records {
        let id = record.record.txid.0;
        for index in 0..record.record.outputs.len() {
            if !received.contains(&(id, index))
                && record
                    .output_key(index)
                    .map_err(|_| contradiction())?
                    .is_filter_element()
            {
                return Err(contradiction());
            }
        }
        for (index, input) in record.inputs.iter().enumerate() {
            if !spent.contains(&(id, index as u32))
                && LookupKey::from_table_key(&input.script).is_some()
            {
                return Err(contradiction());
            }
        }
    }
    Ok(())
}
/// The history events a block's source records imply: a receive for every
/// output and a spend for every input whose script the filter indexes, in
/// transaction order, as extraction writes them. Synthetic and scripted
/// journals derive their events from their sources with this.
pub fn implied_events(
    height: u64,
    sources: &[TransparentDisplayRecordV2x],
) -> Result<IndexedEvents, EventStoreError> {
    use transparent_events::{ReceiveEvent, SpendEvent};
    let bound =
        |what: &str| EventStoreError::Invariant(format!("{what} exceeds the event encoding"));
    let height = u32::try_from(height).map_err(|_| bound("height"))?;
    let mut events = Vec::new();
    for (index, source) in sources.iter().enumerate() {
        let transaction_index = u16::try_from(index).map_err(|_| bound("transaction index"))?;
        let record = &source.record;
        let metadata = Some(record.metadata);
        for (output_index, output) in record.outputs.iter().enumerate() {
            let key = source
                .output_key(output_index)
                .map_err(|e| EventStoreError::Invariant(e.to_string()))?;
            if key.is_filter_element() {
                let pq = key.is_pq();
                events.push((
                    key,
                    TransparentEvent::Receive(ReceiveEvent {
                        metadata,
                        height,
                        txid: record.txid,
                        transaction_index,
                        output_index: output_index as u32,
                        value: output.value,
                        coinbase: record.coinbase,
                        pq,
                    }),
                ));
            }
        }
        for (input_index, input) in source.inputs.iter().enumerate() {
            if let Some(key) = LookupKey::from_table_key(&input.script) {
                let pq = key.is_pq();
                events.push((
                    key,
                    TransparentEvent::Spend(SpendEvent {
                        metadata,
                        height,
                        spending_txid: record.txid,
                        transaction_index,
                        input_index: input_index as u32,
                        spent_txid: input.prevout_txid,
                        spent_output_index: input.prevout_index,
                        pq,
                    }),
                ));
            }
        }
    }
    Ok(events)
}
fn bounded_read(path: &Path, max_bytes: usize) -> Result<Vec<u8>, EventStoreError> {
    let mut bytes = Vec::new();
    std::fs::File::open(path)?
        .take(max_bytes as u64 + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() > max_bytes {
        return Err(EventStoreError::Invariant(
            "display block size bound".into(),
        ));
    }
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::super::events::EventStore;
    use super::*;
    use transparent_events::{
        FeeState, ReceiveEvent, SpendEvent, TransactionMetadata, TransparentEvent,
    };
    use transparent_filter::ScriptBytes;
    use transparent_shard::txid::DisplayOutput;
    use transparent_shard::txid_v1::TransparentDisplayRecord;
    use transparent_shard::txid_v2x::DisplayInput;
    fn source(output_script: Vec<u8>) -> TransparentDisplayRecordV2x {
        TransparentDisplayRecordV2x {
            nsm_burn: 0,
            pq_output_formats: vec![],
            record: TransparentDisplayRecord {
                txid: Txid([1; 32]),
                coinbase: false,
                metadata: TransactionMetadata {
                    fee: FeeState::Exact(3),
                    transparent_input_count: 1,
                    has_shielded_components: false,
                },
                outputs: vec![DisplayOutput {
                    value: 7,
                    script: output_script,
                }],
            },
            inputs: vec![DisplayInput {
                prevout_txid: Txid([8; 32]),
                prevout_index: 4,
                value: 10,
                script: vec![0x53],
            }],
        }
    }
    fn events(r: &TransparentDisplayRecordV2x) -> IndexedEvents {
        let metadata = Some(r.record.metadata);
        vec![
            (
                LookupKey::Legacy(ScriptBytes::new(r.record.outputs[0].script.clone())),
                TransparentEvent::Receive(ReceiveEvent {
                    height: 1,
                    txid: r.record.txid,
                    transaction_index: 0,
                    output_index: 0,
                    value: 7,
                    coinbase: false,
                    metadata,
                    pq: false,
                }),
            ),
            (
                LookupKey::Legacy(ScriptBytes::new(vec![0x53])),
                TransparentEvent::Spend(SpendEvent {
                    height: 1,
                    spending_txid: r.record.txid,
                    transaction_index: 0,
                    input_index: 0,
                    spent_txid: Txid([8; 32]),
                    spent_output_index: 4,
                    metadata,
                    pq: false,
                }),
            ),
        ]
    }
    #[test]
    fn contradictory_transactions_leave_no_sidecar_or_journal_changes() {
        let temp = tempfile::tempdir().unwrap();
        let mut store = super::super::events::EventStore::open(
            temp.path(),
            transparent_filter::MAINNET_GENESIS_DISPLAY,
            1,
        )
        .unwrap();
        store.commit().unwrap();
        let record = source(vec![0x51]);
        let mut block = events(&record);
        if let TransparentEvent::Spend(spend) = &mut block[1].1 {
            spend.transaction_index = 1;
        }
        // Record matching alone permits these events; they contradict each other.
        validate_events(std::slice::from_ref(&record), &block).unwrap();
        let names = ["events.bin", "blocks.bin", "checkpoint.bin"];
        let before: Vec<_> = names
            .iter()
            .map(|name| std::fs::read(temp.path().join(name)).unwrap())
            .collect();
        assert!(store
            .append_block_with_display(
                1,
                BlockHash::from_internal_bytes([2; 32]),
                &block,
                std::slice::from_ref(&record)
            )
            .is_err());
        assert!(!temp.path().join(V2X_DIR).exists());
        assert_eq!(store.covered_through(), None);
        assert_eq!(store.events_stored(), 0);
        for (name, bytes) in names.iter().zip(before) {
            assert_eq!(std::fs::read(temp.path().join(name)).unwrap(), bytes);
        }
        let valid = events(&record);
        store
            .append_block_with_display(
                1,
                BlockHash::from_internal_bytes([2; 32]),
                &valid,
                std::slice::from_ref(&record),
            )
            .unwrap();
        store.commit().unwrap();
        assert_eq!(store.events_at(1).unwrap(), Some(valid));
    }

    #[test]
    fn pq_events_validate_against_display_payloads() {
        let mut out_payload = vec![0x01];
        out_payload.extend_from_slice(&[0xaa; 32]);
        let mut in_payload = vec![0x6a, 0x00, 0x01];
        in_payload.extend_from_slice(&[0xbb; 32]);
        let mut r = source(out_payload);
        r.inputs[0].script = in_payload;
        r.pq_output_formats = vec![0];
        let metadata = Some(r.record.metadata);
        let pq_events = vec![
            (
                LookupKey::pq(0x00, 0x01, [0xaa; 32]),
                TransparentEvent::Receive(ReceiveEvent {
                    height: 1,
                    txid: r.record.txid,
                    transaction_index: 0,
                    output_index: 0,
                    value: 7,
                    coinbase: false,
                    metadata,
                    pq: true,
                }),
            ),
            (
                LookupKey::pq(0x00, 0x01, [0xbb; 32]),
                TransparentEvent::Spend(SpendEvent {
                    height: 1,
                    spending_txid: r.record.txid,
                    transaction_index: 0,
                    input_index: 0,
                    spent_txid: Txid([8; 32]),
                    spent_output_index: 4,
                    metadata,
                    pq: true,
                }),
            ),
        ];
        validate_events(std::slice::from_ref(&r), &pq_events).unwrap();
        assert_eq!(
            implied_events(1, std::slice::from_ref(&r)).unwrap(),
            pq_events
        );
        let mut changed = r.clone();
        changed.pq_output_formats[0] = 7;
        assert!(validate_events(std::slice::from_ref(&changed), &pq_events).is_err());
        assert_eq!(
            implied_events(1, &[changed]).unwrap()[0].0,
            LookupKey::pq(7, 1, [0xaa; 32])
        );
        // Dropping the PQ spend event must be rejected.
        assert!(validate_events(std::slice::from_ref(&r), &pq_events[..1]).is_err());
        let temp = tempfile::tempdir().unwrap();
        let hash = BlockHash::from_internal_bytes([9; 32]);
        let mut store = EventStore::open(temp.path(), "aa", 1).unwrap();
        store
            .append_block_with_display(1, hash, &pq_events, &[r])
            .unwrap();
        store.commit().unwrap();
        drop(store);
        let store = EventStore::open_existing(temp.path()).unwrap();
        assert_eq!(store.events_at(1).unwrap(), Some(pq_events));
        assert_eq!(store.display_at(1).unwrap().len(), 1);
    }

    #[test]
    fn immutable_identity_reload_and_malformed() {
        let temp = tempfile::tempdir().unwrap();
        let hash = BlockHash::from_internal_bytes([2; 32]);
        let r = source(vec![0x51]);
        write(temp.path(), hash, std::slice::from_ref(&r)).unwrap();
        assert_eq!(read_sources(temp.path(), hash).unwrap(), vec![r.clone()]);
        assert_eq!(
            read(temp.path(), hash).unwrap(),
            vec![r.display_record().unwrap()]
        );
        let mut altered = r.clone();
        altered.record.outputs[0].value -= 1;
        altered.record.metadata.fee = FeeState::Exact(4);
        assert!(write(temp.path(), hash, &[altered]).is_err());
        assert!(write(
            temp.path(),
            BlockHash::from_internal_bytes([3; 32]),
            &[r.clone(), r]
        )
        .is_err());
        let path = temp
            .path()
            .join(V2X_DIR)
            .join(format!("{}.bin", hash.to_display_hex()));
        let mut b = std::fs::read(&path).unwrap();
        b.push(0);
        std::fs::write(&path, b).unwrap();
        assert!(read(temp.path(), hash).is_err());
    }
    #[test]
    fn implied_events_are_the_extracted_events() {
        let r = source(vec![0x51]);
        assert_eq!(
            implied_events(1, std::slice::from_ref(&r)).unwrap(),
            events(&r)
        );
    }
    #[test]
    fn spends_must_match_the_listed_inputs() {
        let r = source(vec![0x51]);
        let all = events(&r);
        validate_events(std::slice::from_ref(&r), &all).unwrap();
        // A missing, duplicated or moved spend contradicts the input list.
        let missing = vec![all[0].clone()];
        let duplicated = vec![all[0].clone(), all[1].clone(), all[1].clone()];
        let mut moved = all.clone();
        if let TransparentEvent::Spend(s) = &mut moved[1].1 {
            s.spent_output_index = 5;
        }
        for bad in [missing, duplicated, moved] {
            assert!(validate_events(std::slice::from_ref(&r), &bad).is_err());
        }
    }
    #[test]
    fn checkpoint_interruption_contradiction_and_reorg() {
        let temp = tempfile::tempdir().unwrap();
        let r = source(vec![0x51]);
        let hash = BlockHash::from_internal_bytes([2; 32]);
        let mut store =
            EventStore::open(temp.path(), transparent_filter::MAINNET_GENESIS_DISPLAY, 1).unwrap();
        let events = events(&r);
        let mut altered = r.clone();
        altered.record.outputs[0].value -= 1;
        altered.record.metadata.fee = FeeState::Exact(4);
        assert!(store
            .append_block_with_display(1, hash, &events, &[altered])
            .is_err());
        store
            .append_block_with_display(1, hash, &events, std::slice::from_ref(&r))
            .unwrap();
        drop(store); // Durable sidecar alone never advances committed coverage.
        let mut store =
            EventStore::open(temp.path(), transparent_filter::MAINNET_GENESIS_DISPLAY, 1).unwrap();
        assert!(store.display_at(1).is_err());
        store
            .append_block_with_display(1, hash, &events, std::slice::from_ref(&r))
            .unwrap();
        store.commit().unwrap();
        drop(store);
        let mut store =
            EventStore::open(temp.path(), transparent_filter::MAINNET_GENESIS_DISPLAY, 1).unwrap();
        assert_eq!(
            store.display_at(1).unwrap(),
            vec![r.display_record().unwrap()]
        );
        store.rollback_to(None).unwrap();
        assert!(store.display_at(1).is_err());
        let replacement = BlockHash::from_internal_bytes([4; 32]);
        store
            .append_block_with_display(1, replacement, &events, std::slice::from_ref(&r))
            .unwrap();
        store.commit().unwrap();
        assert!(store.display_at(1).is_ok());
        std::fs::remove_file(
            temp.path()
                .join(V2X_DIR)
                .join(format!("{}.bin", replacement.to_display_hex())),
        )
        .unwrap();
        assert!(store.display_at(1).is_err()); // Missing sidecars cannot manufacture coverage.
    }
    #[test]
    fn receives_require_one_event_per_indexable_output() {
        let record = source(vec![0x51]);
        let all = events(&record);
        let records = std::slice::from_ref(&record);
        assert!(validate_events(records, &all[1..]).is_err());
        let mut duplicate = all.clone();
        duplicate.push(all[0].clone());
        assert!(validate_events(records, &duplicate).is_err());
        for script in [vec![], vec![0x6a; 35]] {
            let unindexed = source(script);
            validate_events(std::slice::from_ref(&unindexed), &all[1..]).unwrap();
            assert!(
                validate_events(std::slice::from_ref(&unindexed), &events(&unindexed)).is_err()
            );
        }
    }

    #[test]
    fn large_raw_script_remains_in_display_and_filter_projection() {
        let temp = tempfile::tempdir().unwrap();
        let r = source(vec![0x51; 65_536]);
        let events = events(&r);
        let mut store =
            EventStore::open(temp.path(), transparent_filter::MAINNET_GENESIS_DISPLAY, 1).unwrap();
        let hash = BlockHash::from_internal_bytes([2; 32]);
        store.append_block(1, hash, &events).unwrap();
        store.rollback_to(None).unwrap();
        assert!(!temp.path().join(V2X_DIR).exists());
        store
            .append_block_with_display(1, hash, &events, std::slice::from_ref(&r))
            .unwrap();
        store.commit().unwrap();
        drop(store);
        let store = EventStore::open_existing(temp.path()).unwrap();
        assert_eq!(
            store.display_at(1).unwrap(),
            vec![r.display_record().unwrap()]
        );
        assert_eq!(store.events_at(1).unwrap().unwrap(), events);
    }
}
