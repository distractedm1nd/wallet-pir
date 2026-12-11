//! Read-only journal reader for fixture export. Pins committed lengths once.
//! Kept independent of the ingest service and its RocksDB/node dependencies.
use zakura_pir_client::transparent::filter as transparent_filter;
use zakura_pir_protocol::transparent::events as transparent_events;

use anyhow::{bail, Context, Result};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::{
    cell::RefCell,
    collections::BTreeSet,
    fs::File,
    io::{Read, Seek, SeekFrom},
    path::{Path, PathBuf},
};
use transparent_events::{decode_varint, TransparentEvent, EVENT_BYTES, MAX_EVENT_BYTES};
use transparent_filter::{BlockHash, LookupKey, PqLookupKey, ScriptBytes, PQ_LOOKUP_KEY_BYTES};

const KEY_KIND_LEGACY: u8 = 0;
const KEY_KIND_PQ: u8 = 1;
const JOURNAL_SCRIPT_LIMIT: usize = 10_000;
const OVERSIZED_SCRIPT_MAX: u64 = 2_000_000;
const SIDECAR_V2X_DIR: &str = "display-v2x";
const SIDECAR_V2X_MAGIC: &[u8; 8] = b"TPIRTX2X";
const SIDECAR_V2X_MAX_BYTES: usize = 256 * 1024 * 1024;
const SIDECAR_V1_DIR: &str = "display-v1";
const SIDECAR_V1_MAGIC: &[u8; 8] = b"TPIRTX01";
const SIDECAR_V1_MAX_BYTES: usize = 8_000_076;
#[derive(Deserialize)]
struct Meta {
    version: u16,
    genesis_hash: String,
    start_height: u64,
}
#[derive(Clone, Copy)]
pub struct BlockEntry {
    pub block_hash: BlockHash,
    offset: u64,
    count: u64,
}
pub struct EventStore {
    dir: PathBuf,
    meta: Meta,
    blocks: Vec<BlockEntry>,
    events: RefCell<File>,
    events_len: u64,
}
fn number(raw: &[u8]) -> u64 {
    u64::from_le_bytes(raw.try_into().expect("checked fixed-size record"))
}
impl EventStore {
    pub fn open_existing(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        let meta: Meta = serde_json::from_slice(&std::fs::read(path.join("meta.json"))?)?;
        if !matches!(meta.version, 2 | 3 | 4) {
            bail!("unsupported journal version");
        }
        let checkpoint = std::fs::read(path.join("checkpoint.bin"))?;
        if checkpoint.len() != 16 {
            bail!("invalid committed-length checkpoint");
        }
        let events_len = number(&checkpoint[..8]);
        let blocks_len = number(&checkpoint[8..]);
        if !blocks_len.is_multiple_of(48) {
            bail!("partial committed block record");
        }
        let events = File::open(path.join("events.bin"))?;
        let mut blocks_file = File::open(path.join("blocks.bin"))?;
        if events.metadata()?.len() < events_len || blocks_file.metadata()?.len() < blocks_len {
            bail!("journal files shorter than commit");
        }
        let mut raw = vec![0; usize::try_from(blocks_len)?];
        blocks_file.read_exact(&mut raw)?;
        let mut blocks = Vec::new();
        let mut previous = 0;
        for row in raw.chunks_exact(48) {
            let offset = number(&row[32..40]);
            let count = number(&row[40..48]);
            let min_record_bytes = if meta.version >= 4 {
                (EVENT_BYTES + 5) as u64
            } else {
                (EVENT_BYTES + 2) as u64
            };
            if offset < previous || offset > events_len || count > events_len / min_record_bytes {
                bail!("invalid committed block extent");
            }
            blocks.push(BlockEntry {
                block_hash: BlockHash::from_internal_bytes(row[..32].try_into().unwrap()),
                offset,
                count,
            });
            previous = offset;
        }
        Ok(Self {
            dir: path.to_path_buf(),
            meta,
            blocks,
            events: RefCell::new(events),
            events_len,
        })
    }
    pub fn genesis_hash(&self) -> &str {
        &self.meta.genesis_hash
    }
    pub fn start_height(&self) -> u64 {
        self.meta.start_height
    }
    pub fn covered_through(&self) -> Option<u64> {
        self.blocks
            .len()
            .checked_sub(1)
            .map(|n| self.meta.start_height + n as u64)
    }
    pub fn block_at(&self, h: u64) -> Option<BlockEntry> {
        self.blocks
            .get(usize::try_from(h.checked_sub(self.meta.start_height)?).ok()?)
            .copied()
    }
    pub fn events_at(&self, h: u64) -> Result<Option<Vec<(LookupKey, TransparentEvent)>>> {
        let Some(block) = self.block_at(h) else {
            return Ok(None);
        };
        let end = self.block_at(h + 1).map_or(self.events_len, |b| b.offset);
        let mut file = self.events.borrow_mut();
        file.seek(SeekFrom::Start(block.offset))?;
        let size = usize::try_from(
            end.checked_sub(block.offset)
                .context("backwards block offset")?,
        )?;
        let mut block_bytes = vec![0; size];
        file.read_exact(&mut block_bytes)?;
        let mut reader = block_bytes.as_slice();
        let mut events = Vec::new();
        for _ in 0..block.count {
            let key = if self.meta.version == 4 {
                let mut kind = [0u8; 1];
                reader.read_exact(&mut kind)?;
                let mut length = [0u8; 2];
                reader.read_exact(&mut length)?;
                let length = u16::from_le_bytes(length) as usize;
                if length > 10_000 {
                    bail!("invalid journal lookup key length");
                }
                let mut raw_key = vec![0; length];
                reader.read_exact(&mut raw_key)?;
                match kind[0] {
                    KEY_KIND_LEGACY => LookupKey::Legacy(ScriptBytes::new(raw_key)),
                    KEY_KIND_PQ => {
                        let bytes: [u8; PQ_LOOKUP_KEY_BYTES] = raw_key
                            .try_into()
                            .map_err(|_| anyhow::anyhow!("stored PQ lookup key is not 34 bytes"))?;
                        LookupKey::Pq(PqLookupKey::from_bytes(bytes))
                    }
                    other => bail!("unknown stored lookup key kind {other}"),
                }
            } else {
                let mut length = [0; 2];
                reader.read_exact(&mut length)?;
                let length = u16::from_le_bytes(length) as usize;
                if length > 10_000 {
                    bail!("invalid journal script length");
                }
                let mut script = vec![0; length];
                reader.read_exact(&mut script)?;
                LookupKey::Legacy(ScriptBytes::new(script))
            };
            let event_len = if self.meta.version >= 3 {
                let mut length = [0; 2];
                reader.read_exact(&mut length)?;
                usize::from(u16::from_le_bytes(length))
            } else {
                EVENT_BYTES
            };
            if !(EVENT_BYTES..=MAX_EVENT_BYTES).contains(&event_len) {
                bail!("invalid journal event length");
            }
            let mut raw = vec![0; event_len];
            reader.read_exact(&mut raw)?;
            let event = TransparentEvent::from_bytes(&raw)?;
            if key.is_pq() != event.is_pq() {
                bail!("journal lookup key kind disagrees with event PQ flag");
            }
            if super::height(&event) != h {
                bail!("journal event stored under wrong block");
            }
            events.push((key, event));
        }
        if !reader.is_empty() {
            bail!("journal block count disagrees with its extent");
        }
        events.extend(self.oversized_events_at(block.block_hash, h)?);
        Ok(Some(events))
    }

    fn oversized_events_at(
        &self,
        hash: BlockHash,
        h: u64,
    ) -> Result<Vec<(LookupKey, TransparentEvent)>> {
        let name = format!("{}.bin", hash.to_display_hex());
        let v2x_path = self.dir.join(SIDECAR_V2X_DIR).join(&name);
        if v2x_path.exists() {
            return read_oversized_sidecar(
                &v2x_path,
                SIDECAR_V2X_MAGIC,
                SIDECAR_V2X_MAX_BYTES,
                hash,
                h,
            );
        }
        let v1_path = self.dir.join(SIDECAR_V1_DIR).join(&name);
        if v1_path.exists() {
            return read_oversized_sidecar(
                &v1_path,
                SIDECAR_V1_MAGIC,
                SIDECAR_V1_MAX_BYTES,
                hash,
                h,
            );
        }
        Ok(Vec::new())
    }
}

fn read_oversized_sidecar(
    path: &Path,
    magic: &[u8; 8],
    max_bytes: usize,
    hash: BlockHash,
    h: u64,
) -> Result<Vec<(LookupKey, TransparentEvent)>> {
    let file = File::open(path)?;
    let mut bytes = Vec::new();
    file.take(max_bytes as u64 + 1).read_to_end(&mut bytes)?;
    if bytes.len() > max_bytes || bytes.len() < 76 {
        bail!("invalid display sidecar");
    }
    let (body, digest) = bytes.split_at(bytes.len() - 32);
    if Sha256::digest(body).as_slice() != digest {
        bail!("invalid display sidecar digest");
    }
    if body.len() < 44 || &body[..8] != magic || &body[8..40] != hash.internal_bytes() {
        bail!("invalid display sidecar header");
    }
    let count = u32::from_le_bytes(body[40..44].try_into().unwrap()) as usize;
    if count > body.len() / 39 {
        bail!("invalid display sidecar record count");
    }
    let mut at = 44usize;
    let mut ids = BTreeSet::new();
    for _ in 0..count {
        let header = body
            .get(at..at + 36)
            .context("truncated display sidecar record header")?;
        let txid: [u8; 32] = header[..32].try_into().unwrap();
        let n = u32::from_le_bytes(header[32..].try_into().unwrap()) as usize;
        at += 36;
        let end = at
            .checked_add(n)
            .filter(|&end| end <= body.len())
            .context("truncated display sidecar record payload")?;
        if !ids.insert(txid) {
            bail!("duplicate txid in display sidecar");
        }
        at = end;
    }
    let (oversized_count, consumed) = decode_varint(
        body.get(at..).context("truncated oversized event count")?,
        max_bytes as u64 / JOURNAL_SCRIPT_LIMIT as u64,
    )
    .map_err(|e| anyhow::anyhow!("invalid oversized event count: {e}"))?;
    at += consumed;
    let mut oversized = Vec::with_capacity(oversized_count as usize);
    for _ in 0..oversized_count {
        let (script_len, consumed) = decode_varint(
            body.get(at..)
                .context("truncated oversized script length")?,
            OVERSIZED_SCRIPT_MAX,
        )
        .map_err(|e| anyhow::anyhow!("invalid oversized script length: {e}"))?;
        at += consumed;
        if script_len as usize <= JOURNAL_SCRIPT_LIMIT {
            bail!("sidecar oversized script is below journal limit");
        }
        let script = body
            .get(at..at + script_len as usize)
            .context("truncated oversized script bytes")?
            .to_vec();
        at += script_len as usize;
        let (event_len, consumed) = decode_varint(
            body.get(at..).context("truncated oversized event length")?,
            MAX_EVENT_BYTES as u64,
        )
        .map_err(|e| anyhow::anyhow!("invalid oversized event length: {e}"))?;
        at += consumed;
        let raw_event = body
            .get(at..at + event_len as usize)
            .context("truncated oversized event bytes")?;
        at += event_len as usize;
        let event = TransparentEvent::from_bytes(raw_event)?;
        if event.is_pq() {
            bail!("sidecar oversized event cannot carry PQ flag");
        }
        if super::height(&event) != h {
            bail!("sidecar oversized event stored under wrong block");
        }
        oversized.push((LookupKey::Legacy(ScriptBytes::new(script)), event));
    }
    if at != body.len() {
        bail!("trailing bytes in display sidecar");
    }
    Ok(oversized)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    #[test]
    fn respects_committed_lengths_without_truncating_the_journal() {
        let dir = tempfile::tempdir().unwrap();
        let event = TransparentEvent::Receive(transparent_events::ReceiveEvent {
            metadata: None,
            height: 0,
            txid: transparent_events::Txid([7; 32]),
            transaction_index: 0,
            output_index: 0,
            value: 5,
            coinbase: true,
            pq: false,
        });
        let mut record = vec![1, 0, 0x51];
        record.extend_from_slice(&event.to_bytes().unwrap());
        let committed = record.len() as u64;
        record.extend_from_slice(b"uncommitted event suffix");
        std::fs::write(dir.path().join("events.bin"), &record).unwrap();
        let mut block = vec![0; 32];
        block.extend_from_slice(&0u64.to_le_bytes());
        block.extend_from_slice(&1u64.to_le_bytes());
        block.extend_from_slice(b"uncommitted block suffix");
        std::fs::write(dir.path().join("blocks.bin"), &block).unwrap();
        std::fs::write(
            dir.path().join("meta.json"),
            r#"{"version":2,"genesis_hash":"test","start_height":0}"#,
        )
        .unwrap();
        let mut cp = committed.to_le_bytes().to_vec();
        cp.extend_from_slice(&48u64.to_le_bytes());
        std::fs::write(dir.path().join("checkpoint.bin"), cp).unwrap();
        let store = EventStore::open_existing(dir.path()).unwrap();
        assert_eq!(store.covered_through(), Some(0));
        assert_eq!(store.events_at(0).unwrap().unwrap()[0].1, event);
        assert!(store.events_at(1).unwrap().is_none());
        drop(store);
        assert_eq!(
            std::fs::read(dir.path().join("events.bin")).unwrap(),
            record
        );
        assert_eq!(std::fs::read(dir.path().join("blocks.bin")).unwrap(), block);
        // A count claiming absence while the extent contains an event is corruption.
        let mut b = std::fs::OpenOptions::new()
            .write(true)
            .open(dir.path().join("blocks.bin"))
            .unwrap();
        b.seek(SeekFrom::Start(40)).unwrap();
        b.write_all(&0u64.to_le_bytes()).unwrap();
        drop(b);
        assert!(EventStore::open_existing(dir.path())
            .unwrap()
            .events_at(0)
            .is_err());
    }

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
            records.extend_from_slice(&(key_bytes.len() as u16).to_le_bytes());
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

    #[test]
    fn reads_oversized_legacy_events_from_display_sidecar() {
        let dir = tempfile::tempdir().unwrap();
        let hash = BlockHash::from_internal_bytes([0xaa; 32]);
        let oversized_script = vec![0x51; JOURNAL_SCRIPT_LIMIT + 1];
        let oversized_event = TransparentEvent::Receive(transparent_events::ReceiveEvent {
            metadata: None,
            height: 0,
            txid: transparent_events::Txid([9; 32]),
            transaction_index: 0,
            output_index: 0,
            value: 42,
            coinbase: true,
            pq: false,
        });

        // Empty inline events.bin; oversized event lives in display-v2x/<hash>.bin.
        std::fs::write(dir.path().join("events.bin"), []).unwrap();
        let mut block = hash.internal_bytes().to_vec();
        block.extend_from_slice(&0u64.to_le_bytes());
        block.extend_from_slice(&0u64.to_le_bytes());
        std::fs::write(dir.path().join("blocks.bin"), &block).unwrap();
        std::fs::write(
            dir.path().join("meta.json"),
            r#"{"version":4,"genesis_hash":"test","start_height":0}"#,
        )
        .unwrap();
        let mut cp = 0u64.to_le_bytes().to_vec();
        cp.extend_from_slice(&48u64.to_le_bytes());
        std::fs::write(dir.path().join("checkpoint.bin"), cp).unwrap();

        let sidecar_dir = dir.path().join(SIDECAR_V2X_DIR);
        std::fs::create_dir_all(&sidecar_dir).unwrap();
        let sidecar_path = sidecar_dir.join(format!("{}.bin", hash.to_display_hex()));
        let build_sidecar = |ev: &TransparentEvent| {
            let mut body = Vec::new();
            body.extend_from_slice(SIDECAR_V2X_MAGIC);
            body.extend_from_slice(hash.internal_bytes());
            body.extend_from_slice(&0u32.to_le_bytes()); // 0 display records
            transparent_events::encode_varint(1, &mut body);
            transparent_events::encode_varint(oversized_script.len() as u64, &mut body);
            body.extend_from_slice(&oversized_script);
            let encoded = ev.to_bytes().unwrap();
            transparent_events::encode_varint(encoded.len() as u64, &mut body);
            body.extend_from_slice(&encoded);
            let digest = Sha256::digest(&body);
            body.extend_from_slice(&digest);
            body
        };
        std::fs::write(&sidecar_path, build_sidecar(&oversized_event)).unwrap();

        let store = EventStore::open_existing(dir.path()).unwrap();
        let read = store.events_at(0).unwrap().unwrap();
        assert_eq!(
            read,
            vec![(
                LookupKey::Legacy(ScriptBytes::new(oversized_script.clone())),
                oversized_event
            )]
        );

        // An oversized sidecar event claiming pq: true must be rejected.
        let bad_pq_event = TransparentEvent::Receive(transparent_events::ReceiveEvent {
            metadata: None,
            height: 0,
            txid: transparent_events::Txid([9; 32]),
            transaction_index: 0,
            output_index: 0,
            value: 42,
            coinbase: true,
            pq: true,
        });
        std::fs::write(&sidecar_path, build_sidecar(&bad_pq_event)).unwrap();
        let err = store.events_at(0).unwrap_err();
        assert!(
            err.to_string().contains("cannot carry PQ flag"),
            "unexpected error: {err:#}"
        );
    }
}
