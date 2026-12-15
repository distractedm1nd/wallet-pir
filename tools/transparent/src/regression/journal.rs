//! Use the publisher's read-only v4 journal view. The regression reducer
//! computes expected wallet state independently of the wallet client.
pub use transparent_shared::journal::events::EventStore;

#[cfg(test)]
mod tests {
    use super::*;
    use transparent_events::TransparentEvent;
    use zakura_pir_protocol::transparent::{
        events as transparent_events,
        filter::{LookupKey, ScriptBytes, PQ_LOOKUP_KEY_BYTES},
    };
    const KEY_KIND_LEGACY: u8 = 0;
    const KEY_KIND_PQ: u8 = 1;
    #[test]
    fn reads_journal_v4_legacy_and_pq_records_and_rejects_kind_mismatch() {
        let dir = tempfile::tempdir().unwrap();
        let legacy_event = TransparentEvent::Receive(transparent_events::ReceiveEvent {
            metadata: None,
            height: 0,
            txid: transparent_events::Txid([1; 32]),
            transaction_index: 0,
            output_index: 0,
            value: 10,
            coinbase: true,
            pq: false,
        });
        let pq_event = TransparentEvent::Receive(transparent_events::ReceiveEvent {
            metadata: None,
            height: 0,
            txid: transparent_events::Txid([1; 32]),
            transaction_index: 0,
            output_index: 1,
            value: 20,
            coinbase: true,
            pq: true,
        });
        let pq_key = LookupKey::pq(0, 1, [0x42; 32]);
        // Use a 34-byte legacy script so flipping the kind byte to KEY_KIND_PQ
        // exercises the kind/flag invariant rather than failing the length check first.
        let legacy_key = LookupKey::Legacy(ScriptBytes::new(vec![0x51; PQ_LOOKUP_KEY_BYTES]));

        let mut records = Vec::new();
        for (kind, key_bytes, event) in [
            (KEY_KIND_LEGACY, legacy_key.raw_bytes(), &legacy_event),
            (KEY_KIND_PQ, pq_key.raw_bytes(), &pq_event),
        ] {
            records.push(kind);
            records.extend_from_slice(&(key_bytes.len() as u32).to_le_bytes());
            records.extend_from_slice(key_bytes);
            let encoded = event.to_bytes().unwrap();
            records.extend_from_slice(&(encoded.len() as u16).to_le_bytes());
            records.extend_from_slice(&encoded);
        }
        std::fs::write(dir.path().join("events.bin"), &records).unwrap();
        let mut block = vec![0; 32];
        block.extend_from_slice(&0u64.to_le_bytes());
        block.extend_from_slice(&2u64.to_le_bytes());
        std::fs::write(dir.path().join("blocks.bin"), &block).unwrap();
        std::fs::write(
            dir.path().join("meta.json"),
            r#"{"version":4,"genesis_hash":"test","start_height":0}"#,
        )
        .unwrap();
        let mut cp = (records.len() as u64).to_le_bytes().to_vec();
        cp.extend_from_slice(&48u64.to_le_bytes());
        cp.extend_from_slice(&1u64.to_le_bytes());
        std::fs::write(dir.path().join("checkpoint.bin"), cp).unwrap();

        let store = EventStore::open_existing(dir.path()).unwrap();
        let read = store.events_at(0).unwrap().unwrap();
        assert_eq!(read, vec![(legacy_key, legacy_event), (pq_key, pq_event)]);

        // Flipping the 34-byte legacy key kind byte to PQ must fail the kind/flag check.
        let mut corrupted = records;
        corrupted[0] = KEY_KIND_PQ;
        std::fs::write(dir.path().join("events.bin"), &corrupted).unwrap();
        let err = EventStore::open_existing(dir.path())
            .unwrap()
            .events_at(0)
            .unwrap_err();
        assert!(
            err.to_string().contains("disagrees with event PQ flag"),
            "unexpected error: {err:#}"
        );
    }
}
