//! Append-only storage for the transparent event journal.
//!
//! The filter store answers "what does block *H* commit to"; this answers "what
//! happened, in order, under which script". A shard builder streams this file
//! start to finish, so the layout is optimized for sequential reading and for
//! appending a block atomically — not for random access, which nothing needs.
//!
//! On disk:
//!
//! - `meta.json`: chain identity, start height, format version.
//! - `events.bin`: append-only. Each v4 entry is
//!   `key_kind u8 | key_len u32 | key_bytes | event_len u16 | event_bytes`.
//!   `key_kind == 0` stores a raw legacy locking script (`!event.is_pq()`);
//!   `key_kind == 1` stores a 34-byte PQ lookup key (`event.is_pq()`).
//! - `blocks.bin`: one fixed 48-byte record per covered height, ascending from
//!   `start_height`: `block_hash[32] | offset u64 | event_count u64`.
//! - `checkpoint.bin`: three little-endian u64 values for the committed event
//!   and block file lengths and the commit generation.
//!
//! The same reasoning as the filter store: a JSON manifest per block would be
//! rewritten tens of thousands of times during a backfill from activation.
//!
//! # Why coverage is per block and not per event
//!
//! A block's events are appended together and only then does the checkpoint
//! move. A crash mid-block leaves bytes past the checkpoint, which are ignored
//! and overwritten on the next append. Half a block's events must never become
//! visible: a shard sealed over a partial block would be missing spends whose
//! receives it contains, and it would be sealed immutably that way.

use zakura_pir_protocol::transparent::events as transparent_events;
use zakura_pir_protocol::transparent::filter as transparent_filter;
use zakura_pir_protocol::transparent::shard as transparent_shard;

use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use transparent_events::{EventError, TransparentEvent, EVENT_BYTES, MAX_EVENT_BYTES};
use transparent_filter::{BlockHash, LookupKey, PqLookupKey, ScriptBytes, PQ_LOOKUP_KEY_BYTES};

/// Bump when the on-disk layout changes.
///
/// Version 4 stores typed lookup keys (`key_kind u8 | key_len u32 | key_bytes`)
/// alongside length-prefixed events carrying `FLAG_PQ`. Unsupported versions
/// and identity mismatches are refused without relocation.
pub const STORE_VERSION: u16 = 4;

const KEY_KIND_LEGACY: u8 = 0;
const KEY_KIND_PQ: u8 = 1;

const BLOCK_RECORD_BYTES: usize = 32 + 8 + 8;

/// A legacy script cannot exceed the 2 MB block size limit.
const MAX_SCRIPT_BYTES: usize = 2_000_000;

#[derive(Debug, thiserror::Error)]
pub enum EventStoreError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("metadata error: {0}")]
    Metadata(#[from] serde_json::Error),
    #[error("event decode error: {0}")]
    Event(#[from] EventError),
    #[error("event store invariant violated: {0}")]
    Invariant(String),
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
struct Meta {
    version: u16,
    /// Chain identity, display hex, as a person would read it.
    genesis_hash: String,
    start_height: u64,
}

/// What [`EventStore::refresh`] found.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refreshed {
    Unchanged,
    /// Blocks were committed past what was held.
    Extended,
    /// Blocks from `from` up were replaced or dropped.
    RolledBack {
        from: u64,
    },
}

/// Where one covered block's events live.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BlockEntry {
    pub block_hash: BlockHash,
    /// Byte offset of this block's first event entry in `events.bin`.
    pub offset: u64,
    pub event_count: u64,
}

pub struct EventStore {
    dir: PathBuf,
    meta: Meta,
    /// Covered blocks, ascending from `meta.start_height`.
    blocks: Vec<BlockEntry>,
    events_len: u64,
    events: File,
    index: File,
    event_count: u64,
    generation: u64,
    // Held for the lifetime of a writable journal, including backfills.
    _writer_lock: Option<File>,
}

fn read_u64(bytes: &[u8]) -> u64 {
    u64::from_le_bytes(bytes.try_into().expect("8 bytes"))
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Checkpoint {
    events_len: u64,
    blocks_len: u64,
    generation: u64,
}

fn replace_file(dir: &Path, name: &str, bytes: &[u8]) -> std::io::Result<()> {
    let mut temp = tempfile::NamedTempFile::new_in(dir)?;
    temp.write_all(bytes)?;
    temp.as_file().sync_all()?;
    temp.persist(dir.join(name))?;
    File::open(dir)?.sync_all()
}

fn check_extent(entry: BlockEntry, end: u64) -> Result<u64, EventStoreError> {
    let available = end
        .checked_sub(entry.offset)
        .ok_or_else(|| EventStoreError::Invariant("invalid committed block extent".into()))?;
    if entry.event_count > available / (EVENT_BYTES as u64 + 7)
        || available
            > entry
                .event_count
                .saturating_mul((MAX_SCRIPT_BYTES + MAX_EVENT_BYTES + 7) as u64)
    {
        return Err(EventStoreError::Invariant(
            "event count disagrees with journal extent".into(),
        ));
    }
    Ok(available)
}

impl EventStore {
    pub fn directory(&self) -> &Path {
        &self.dir
    }
    pub fn version(&self) -> u16 {
        self.meta.version
    }
    /// Opens or creates the store, discarding anything past the checkpoint.
    ///
    /// An incompatible identity or unsupported version is refused untouched:
    /// restarting a publisher must never implicitly reset indexed history.
    pub fn open(
        dir: impl AsRef<Path>,
        genesis_hash: &str,
        start_height: u64,
    ) -> Result<Self, EventStoreError> {
        let dir = dir.as_ref().to_path_buf();
        std::fs::create_dir_all(&dir)?;
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(dir.join("writer.lock"))?;
        lock.try_lock().map_err(|error| {
            EventStoreError::Invariant(format!("journal already has a writer: {error}"))
        })?;
        let mut wanted = Meta {
            version: STORE_VERSION,
            genesis_hash: genesis_hash.to_string(),
            start_height,
        };
        let meta_path = dir.join("meta.json");
        if meta_path.exists() {
            let found: Meta = serde_json::from_slice(&std::fs::read(&meta_path)?)?;
            if found.version != STORE_VERSION {
                return Err(EventStoreError::Invariant(format!("journal is version {}, this build reads version {STORE_VERSION} and will not move it aside", found.version)));
            }
            if found.genesis_hash != wanted.genesis_hash
                || found.start_height != wanted.start_height
            {
                return Err(EventStoreError::Invariant(
                    "existing journal chain identity or start height differs; journal retained"
                        .into(),
                ));
            }
            wanted = found;
        } else if ["events.bin", "blocks.bin", "checkpoint.bin"]
            .iter()
            .any(|name| std::fs::metadata(dir.join(name)).is_ok_and(|m| m.len() != 0))
        {
            return Err(EventStoreError::Invariant(
                "existing journal data has no metadata; journal retained".into(),
            ));
        }
        if !meta_path.exists() {
            replace_file(&dir, "meta.json", &serde_json::to_vec_pretty(&wanted)?)?;
        }
        Self::load(dir, wanted, Some(lock))
    }

    /// Opens a read-only view of the committed prefix while ingest can continue.
    pub fn open_existing(dir: impl AsRef<Path>) -> Result<Self, EventStoreError> {
        let dir = dir.as_ref().to_path_buf();
        let meta_path = dir.join("meta.json");
        if !meta_path.exists() {
            return Err(EventStoreError::Invariant(format!(
                "{} holds no event journal",
                dir.display()
            )));
        }
        let meta: Meta = serde_json::from_slice(&std::fs::read(&meta_path)?)?;
        if meta.version != STORE_VERSION {
            return Err(EventStoreError::Invariant(format!(
                "journal is version {}, this build reads {STORE_VERSION}",
                meta.version
            )));
        }

        Self::load(dir, meta, None)
    }

    fn load(dir: PathBuf, meta: Meta, lock: Option<File>) -> Result<Self, EventStoreError> {
        let writable = lock.is_some();
        let open = |name| {
            OpenOptions::new()
                .read(true)
                .write(writable)
                .create(writable)
                .truncate(false)
                .open(dir.join(name))
        };
        let mut store = Self {
            events: open("events.bin")?,
            index: open("blocks.bin")?,
            dir,
            meta,
            blocks: Vec::new(),
            events_len: 0,
            event_count: 0,
            generation: 0,
            _writer_lock: lock,
        };
        store.load_tail()?;
        if writable {
            store.truncate_tail()?;
        }
        Ok(store)
    }

    fn require_writer(&self) -> Result<(), EventStoreError> {
        if self._writer_lock.is_none() {
            return Err(EventStoreError::Invariant("read-only journal".into()));
        }
        Ok(())
    }

    fn truncate_tail(&self) -> Result<(), EventStoreError> {
        for (file, len) in [
            (&self.events, self.events_len),
            (
                &self.index,
                self.blocks_covered() * BLOCK_RECORD_BYTES as u64,
            ),
        ] {
            match file.metadata()?.len().cmp(&len) {
                std::cmp::Ordering::Less => {
                    return Err(EventStoreError::Invariant(
                        "journal shorter than committed prefix".into(),
                    ))
                }
                std::cmp::Ordering::Greater => file.set_len(len)?,
                std::cmp::Ordering::Equal => {}
            }
        }
        Ok(())
    }

    pub fn genesis_hash(&self) -> &str {
        &self.meta.genesis_hash
    }

    pub fn start_height(&self) -> u64 {
        self.meta.start_height
    }

    /// Highest height with durable coverage, if any.
    pub fn covered_through(&self) -> Option<u64> {
        (!self.blocks.is_empty()).then(|| self.meta.start_height + self.blocks.len() as u64 - 1)
    }

    /// The next height this store will accept.
    pub fn next_height(&self) -> u64 {
        self.covered_through()
            .map_or(self.meta.start_height, |height| height + 1)
    }

    pub fn blocks_covered(&self) -> u64 {
        self.blocks.len() as u64
    }

    pub fn events_stored(&self) -> u64 {
        self.event_count
    }

    pub fn block_at(&self, height: u64) -> Option<BlockEntry> {
        let index = height.checked_sub(self.meta.start_height)?;
        self.blocks.get(usize::try_from(index).ok()?).copied()
    }

    /// Appends one block's events at the next height, extending coverage.
    ///
    /// The whole block is written and made durable before the checkpoint moves,
    /// so a crash loses the block rather than recording coverage for events
    /// that are not fully there. Committing is the caller's decision, so a
    /// backfill can amortize the checkpoint over many blocks; nothing appended
    /// since the last commit is visible after a restart.
    ///
    /// An empty block is still an append. Zero events at a height is a fact
    /// about the chain, and skipping it would leave a hole that later reads
    /// could not distinguish from missing coverage.
    pub fn append_block(
        &mut self,
        height: u64,
        block_hash: BlockHash,
        events: &[(LookupKey, TransparentEvent)],
    ) -> Result<(), EventStoreError> {
        self.append(height, block_hash, events, None)
    }

    pub fn append_block_with_display(
        &mut self,
        height: u64,
        block_hash: BlockHash,
        events: &[(LookupKey, TransparentEvent)],
        records: &[transparent_shard::txid_v2x::TransparentDisplayRecordV2x],
    ) -> Result<(), EventStoreError> {
        self.append(height, block_hash, events, Some(records))
    }

    fn append(
        &mut self,
        height: u64,
        block_hash: BlockHash,
        events: &[(LookupKey, TransparentEvent)],
        records: Option<&[transparent_shard::txid_v2x::TransparentDisplayRecordV2x]>,
    ) -> Result<(), EventStoreError> {
        self.require_writer()?;
        if height != self.next_height() || height == u64::MAX {
            return Err(EventStoreError::Invariant(format!(
                "block at height {height} does not follow coverage through {:?}",
                self.covered_through()
            )));
        }
        transparent_events::check_transaction_consistency(events.iter().map(|(_, event)| event))?;
        let offset = self.events_len;
        let mut buffer = Vec::new();
        for (key, event) in events {
            if u64::from(event.height()) != height {
                return Err(EventStoreError::Invariant(
                    "event height differs from block extent".into(),
                ));
            }
            if key.is_pq() != event.is_pq() {
                return Err(EventStoreError::Invariant(
                    "lookup key kind disagrees with event PQ flag".into(),
                ));
            }
            let (kind, raw_key) = match key {
                LookupKey::Legacy(script) => (KEY_KIND_LEGACY, script.as_slice()),
                LookupKey::Pq(pq) => (KEY_KIND_PQ, pq.as_bytes().as_slice()),
            };
            if raw_key.len() > MAX_SCRIPT_BYTES {
                return Err(EventStoreError::Invariant(format!(
                    "lookup key of {} bytes exceeds inline journal limit {}",
                    raw_key.len(),
                    MAX_SCRIPT_BYTES
                )));
            }
            let length = raw_key.len() as u32;
            buffer.push(kind);
            buffer.extend_from_slice(&length.to_le_bytes());
            buffer.extend_from_slice(raw_key);
            event.validate_metadata()?;
            let raw = event.to_bytes()?;
            buffer.extend_from_slice(&(raw.len() as u16).to_le_bytes());
            buffer.extend_from_slice(&raw);
        }

        let end = offset
            .checked_add(buffer.len() as u64)
            .ok_or_else(|| EventStoreError::Invariant("journal length overflow".into()))?;
        if let Some(records) = records {
            super::display_journal::validate_events(records, events)?;
            super::display_journal::write(&self.dir, block_hash, records)?;
        }

        let event_count = events.len() as u64;
        let mut record = [0u8; BLOCK_RECORD_BYTES];
        record[..32].copy_from_slice(block_hash.internal_bytes());
        record[32..40].copy_from_slice(&offset.to_le_bytes());
        record[40..].copy_from_slice(&event_count.to_le_bytes());
        let index_offset = self.blocks_covered() * BLOCK_RECORD_BYTES as u64;
        // Always retry at the logical end, even if an earlier cleanup failed.
        let written = (|| -> std::io::Result<()> {
            self.events.seek(SeekFrom::Start(offset))?;
            self.events.write_all(&buffer)?;
            self.index.seek(SeekFrom::Start(index_offset))?;
            self.index.write_all(&record)
        })();
        if let Err(error) = written {
            self.truncate_tail()?;
            return Err(error.into());
        }

        self.events_len = end;
        self.event_count += event_count;
        self.blocks.push(BlockEntry {
            block_hash,
            offset,
            event_count,
        });
        Ok(())
    }

    /// The block's published entries, derived from its source records after
    /// those are checked against the block's events.
    pub fn display_at(
        &self,
        height: u64,
    ) -> Result<Vec<transparent_shard::txid::DisplayRecord>, EventStoreError> {
        let block = self.block_at(height).ok_or_else(|| {
            EventStoreError::Invariant("display height outside checkpoint".into())
        })?;
        let sources = super::display_journal::read_sources(&self.dir, block.block_hash)?;
        super::display_journal::validate_events(
            &sources,
            &self
                .events_at(height)?
                .ok_or_else(|| EventStoreError::Invariant("missing display event block".into()))?,
        )?;
        sources
            .iter()
            .map(|source| {
                source
                    .display_record()
                    .map_err(|e| EventStoreError::Invariant(e.to_string()))
            })
            .collect()
    }

    /// Reads back one covered block's events, in the order they were appended.
    pub fn events_at(
        &self,
        height: u64,
    ) -> Result<Option<Vec<(LookupKey, TransparentEvent)>>, EventStoreError> {
        let Some(entry) = self.block_at(height) else {
            return Ok(None);
        };
        let end = self
            .block_at(height + 1)
            .map_or(self.events_len, |next| next.offset);
        read_event_record_version(&self.events, entry, end, self.meta.version, height)
    }

    /// Copies a committed suffix while the caller holds the journal lock.
    /// An anonymous file bounds RAM even when a deep fork replaces archive
    /// history; dropping the builder releases its temporary disk automatically.
    ///
    /// `temp_dir` holds the anonymous file: the journal's own directory for
    /// its writer, a state directory for a reader following a journal another
    /// process writes, which must never write beside it. A reader checks
    /// [`Self::still_committed`] afterwards, because the writer may have
    /// rewritten the suffix while it was copied.
    pub fn snapshot_suffix(
        &self,
        first: u64,
        temp_dir: &Path,
    ) -> Result<(File, u64), EventStoreError> {
        let offset = self.block_at(first).map_or(self.events_len, |b| b.offset);
        let mut source = File::open(self.dir.join("events.bin"))?;
        source.seek(SeekFrom::Start(offset))?;
        let mut snapshot = tempfile::tempfile_in(temp_dir)?;
        let length = self.events_len - offset;
        let copied = std::io::copy(&mut source.take(length), &mut snapshot)?;
        if copied != length {
            return Err(EventStoreError::Invariant(
                "journal shortened while taking snapshot".into(),
            ));
        }
        Ok((snapshot, offset))
    }

    fn read_checkpoint(&self) -> Result<Checkpoint, EventStoreError> {
        let bytes = match std::fs::read(self.dir.join("checkpoint.bin")) {
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                return Ok(Checkpoint::default())
            }
            other => other?,
        };
        if bytes.len() != 24 {
            return Err(EventStoreError::Invariant(
                "checkpoint is not 24 bytes".into(),
            ));
        }
        Ok(Checkpoint {
            events_len: read_u64(&bytes[..8]),
            blocks_len: read_u64(&bytes[8..16]),
            generation: read_u64(&bytes[16..]),
        })
    }

    // A rollback can truncate either file during the read. Only report an error
    // if the same checkpoint still names the extent we tried to read.
    fn stable_read<T>(
        &self,
        mut read: impl FnMut(Checkpoint, usize) -> Result<T, EventStoreError>,
    ) -> Result<(Checkpoint, T), EventStoreError> {
        loop {
            let checkpoint = self.read_checkpoint()?;
            let result = self
                .check_files(checkpoint)
                .and_then(|count| read(checkpoint, count));
            if self.read_checkpoint()? == checkpoint {
                return Ok((checkpoint, result?));
            }
        }
    }

    fn check_files(&self, checkpoint: Checkpoint) -> Result<usize, EventStoreError> {
        if !checkpoint
            .blocks_len
            .is_multiple_of(BLOCK_RECORD_BYTES as u64)
            || checkpoint.blocks_len > self.index.metadata()?.len()
            || checkpoint.events_len > self.events.metadata()?.len()
            || (checkpoint.blocks_len == 0 && checkpoint.events_len != 0)
        {
            return Err(EventStoreError::Invariant(
                "invalid committed journal lengths".into(),
            ));
        }
        let count = checkpoint.blocks_len / BLOCK_RECORD_BYTES as u64;
        if self.start_height().checked_add(count).is_none()
            || checkpoint.blocks_len > isize::MAX as u64
        {
            return Err(EventStoreError::Invariant(
                "journal coverage overflow".into(),
            ));
        }
        Ok(count as usize)
    }

    /// The `blocks.bin` records at indices `range`.
    fn read_records(
        file: &File,
        range: std::ops::Range<usize>,
    ) -> Result<Vec<BlockEntry>, EventStoreError> {
        use std::os::unix::fs::FileExt;
        let mut raw = vec![0u8; range.len() * BLOCK_RECORD_BYTES];
        file.read_exact_at(&mut raw, (range.start * BLOCK_RECORD_BYTES) as u64)?;
        Ok(raw
            .chunks_exact(BLOCK_RECORD_BYTES)
            .map(|record| BlockEntry {
                block_hash: BlockHash::from_internal_bytes(
                    record[..32].try_into().expect("32 bytes"),
                ),
                offset: read_u64(&record[32..40]),
                event_count: read_u64(&record[40..48]),
            })
            .collect())
    }

    /// Re-reads the committed extent of a journal another process writes.
    ///
    /// For a store opened with [`Self::open_existing`]: a reader follows the
    /// writer's checkpoints without taking its lock or writing anything. Only
    /// records whose block changed are re-read: the last held record still
    /// on disk means every one below it is unchanged too, because each block
    /// hash commits to its parent. A checkpoint that moves while the records
    /// are read is read again.
    pub fn refresh(&mut self) -> Result<Refreshed, EventStoreError> {
        if self._writer_lock.is_some() {
            return Err(EventStoreError::Invariant(
                "the journal's writer does not refresh from disk".into(),
            ));
        }
        self.load_tail()
    }

    fn load_tail(&mut self) -> Result<Refreshed, EventStoreError> {
        let held = self.blocks.len();
        let (checkpoint, (common, tail)) = self.stable_read(|checkpoint, count| {
            let mut common = held.min(count);
            while common > 0
                && Self::read_records(&self.index, common - 1..common)?[0]
                    != self.blocks[common - 1]
            {
                common -= 1;
            }
            let tail = Self::read_records(&self.index, common..count)?;
            let mut end = checkpoint.events_len;
            for &entry in tail.iter().rev().chain(self.blocks[..common].last()) {
                check_extent(entry, end)?;
                end = entry.offset;
            }
            if common == 0 && end != 0 {
                return Err(EventStoreError::Invariant(
                    "first block offset must be zero".into(),
                ));
            }
            Ok((common, tail))
        })?;
        self.event_count -= self.blocks[common..]
            .iter()
            .map(|b| b.event_count)
            .sum::<u64>();
        self.event_count += tail.iter().map(|b| b.event_count).sum::<u64>();
        self.blocks.truncate(common);
        self.blocks.extend(tail);
        self.events_len = checkpoint.events_len;
        self.generation = checkpoint.generation;
        Ok(if common < held {
            Refreshed::RolledBack {
                from: self.meta.start_height + common as u64,
            }
        } else if self.blocks.len() > held {
            Refreshed::Extended
        } else {
            Refreshed::Unchanged
        })
    }

    /// Whether the journal on disk still commits `entry` at `height`, which a
    /// reader checks after copying a suffix up to `height`: an unchanged
    /// endpoint means every block below it is unchanged.
    pub fn still_committed(&self, height: u64, entry: BlockEntry) -> Result<bool, EventStoreError> {
        let Some(index) = height.checked_sub(self.meta.start_height) else {
            return Ok(false);
        };
        let (_, same) = self.stable_read(|_, count| {
            if index >= count as u64 {
                return Ok(false);
            }
            let i = index as usize;
            Ok(Self::read_records(&self.index, i..i + 1)?[0] == entry)
        })?;
        Ok(same)
    }

    /// Drops coverage above `height`, or all coverage when `None`.
    ///
    /// Unlike filter bytes, events are not content addressed, so the tail of
    /// `events.bin` is genuinely discarded. That is correct: an event carries a
    /// height, and a block that leaves the best chain takes its events with it.
    pub fn rollback_to(&mut self, height: Option<u64>) -> Result<(), EventStoreError> {
        let keep = height
            .and_then(|h| h.checked_sub(self.start_height()))
            .map_or(0, |i| {
                i.saturating_add(1).min(self.blocks_covered()) as usize
            });
        self.commit_prefix(keep)?;
        self.truncate_tail()
    }

    /// Makes everything written so far durable.
    pub fn commit(&mut self) -> Result<(), EventStoreError> {
        self.commit_prefix(self.blocks.len())
    }

    fn commit_prefix(&mut self, keep: usize) -> Result<(), EventStoreError> {
        self.require_writer()?;
        let events_len = self
            .blocks
            .get(keep)
            .map_or(self.events_len, |entry| entry.offset);
        let generation = self
            .generation
            .checked_add(1)
            .ok_or_else(|| EventStoreError::Invariant("checkpoint generation exhausted".into()))?;
        let blocks_len = keep as u64 * BLOCK_RECORD_BYTES as u64;
        self.events.sync_all()?;
        self.index.sync_all()?;
        let mut checkpoint = [0; 24];
        checkpoint[..8].copy_from_slice(&events_len.to_le_bytes());
        checkpoint[8..16].copy_from_slice(&blocks_len.to_le_bytes());
        checkpoint[16..].copy_from_slice(&generation.to_le_bytes());
        // Reserve the generation even if directory sync fails after rename.
        self.generation = generation;
        replace_file(&self.dir, "checkpoint.bin", &checkpoint)?;
        self.event_count -= self.blocks[keep..]
            .iter()
            .map(|b| b.event_count)
            .sum::<u64>();
        self.events_len = events_len;
        self.blocks.truncate(keep);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use transparent_events::{ReceiveEvent, SpendEvent, Txid};

    const GENESIS: &str = transparent_filter::MAINNET_GENESIS_DISPLAY;
    const START: u64 = 100;

    fn hash(height: u64) -> BlockHash {
        let mut bytes = [0u8; 32];
        bytes[..8].copy_from_slice(&height.to_le_bytes());
        BlockHash::from_internal_bytes(bytes)
    }

    fn script(tag: u8) -> LookupKey {
        LookupKey::Legacy(ScriptBytes::new(vec![0x76, 0xa9, 0x14, tag]))
    }

    fn receive(height: u32, tag: u8) -> (LookupKey, TransparentEvent) {
        (
            script(tag),
            TransparentEvent::Receive(ReceiveEvent {
                metadata: None,
                height,
                txid: Txid([tag; 32]),
                transaction_index: 0,
                output_index: 0,
                value: 1_000,
                coinbase: false,
                pq: false,
            }),
        )
    }

    fn spend(height: u32, tag: u8) -> (LookupKey, TransparentEvent) {
        (
            script(tag),
            TransparentEvent::Spend(SpendEvent {
                metadata: None,
                height,
                spending_txid: Txid([tag + 1; 32]),
                transaction_index: 1,
                input_index: 0,
                spent_txid: Txid([tag; 32]),
                spent_output_index: 0,
                pq: false,
            }),
        )
    }

    fn store(dir: &Path) -> EventStore {
        EventStore::open(dir, GENESIS, START).expect("open")
    }

    #[test]
    fn events_round_trip_through_a_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let block = vec![receive(100, 1), spend(100, 2)];
        {
            let mut store = store(dir.path());
            store.append_block(START, hash(START), &block).unwrap();
            store.commit().unwrap();
        }
        let store = store(dir.path());
        assert_eq!(store.covered_through(), Some(START));
        assert_eq!(store.events_stored(), 2);
        assert_eq!(store.events_at(START).unwrap(), Some(block));
    }

    #[test]
    fn invalid_event_metadata_leaves_journal_bytes_and_coverage_unchanged() {
        let dir = tempfile::tempdir().unwrap();
        let mut journal = store(dir.path());
        let valid = receive(START as u32, 1);
        journal
            .append_block(START, hash(START), std::slice::from_ref(&valid))
            .unwrap();
        journal.commit().unwrap();
        let names = ["events.bin", "blocks.bin", "checkpoint.bin"];
        let before: Vec<_> = names
            .iter()
            .map(|name| std::fs::read(dir.path().join(name)).unwrap())
            .collect();
        let invalid = receive(START as u32 + 1, 2);
        let invalid = (
            invalid.0,
            invalid
                .1
                .with_metadata(Some(transparent_events::TransactionMetadata {
                    fee: transparent_events::FeeState::NotApplicable,
                    transparent_input_count: 1,
                    has_shielded_components: false,
                })),
        );
        assert!(invalid.1.to_bytes().is_err());
        assert!(journal
            .append_block(
                START + 1,
                hash(START + 1),
                &[receive(START as u32 + 1, 3), invalid.clone()]
            )
            .is_err());
        assert!(journal
            .append_block_with_display(START + 1, hash(START + 1), &[invalid], &[])
            .is_err());
        assert_eq!(journal.covered_through(), Some(START));
        assert_eq!(journal.events_at(START).unwrap(), Some(vec![valid]));
        assert_eq!(journal.events_stored(), 1);
        assert!(!dir
            .path()
            .join(super::super::display_journal::V2X_DIR)
            .exists());
        for (name, bytes) in names.iter().zip(before) {
            assert_eq!(std::fs::read(dir.path().join(name)).unwrap(), bytes);
        }
        journal
            .append_block(START + 1, hash(START + 1), &[receive(START as u32 + 1, 4)])
            .unwrap();
        journal.commit().unwrap();
        assert_eq!(journal.covered_through(), Some(START + 1));
    }

    /// A height with no supported activity is a fact, not an absence of
    /// coverage. Skipping it would leave a hole a shard builder could not tell
    /// from missing data.
    #[test]
    fn an_empty_block_still_advances_coverage() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = store(dir.path());
        store.append_block(START, hash(START), &[]).unwrap();
        store.commit().unwrap();
        assert_eq!(store.covered_through(), Some(START));
        assert_eq!(store.events_at(START).unwrap(), Some(vec![]));
    }

    #[test]
    fn appending_out_of_order_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = store(dir.path());
        assert!(store.append_block(START + 1, hash(START + 1), &[]).is_err());
        store.append_block(START, hash(START), &[]).unwrap();
        assert!(store.append_block(START, hash(START), &[]).is_err());
    }

    /// The crash case the checkpoint exists for: bytes were appended and made
    /// durable, but the commit never happened. Reopening must discard them
    /// rather than expose a block whose coverage was never recorded.
    #[test]
    fn an_uncommitted_append_is_discarded_on_reopen() {
        let dir = tempfile::tempdir().unwrap();
        {
            let mut store = store(dir.path());
            store
                .append_block(START, hash(START), &[receive(100, 1)])
                .unwrap();
            store.commit().unwrap();
            // Appended and fsynced, but never committed.
            store
                .append_block(START + 1, hash(START + 1), &[receive(101, 2)])
                .unwrap();
        }
        let store = store(dir.path());
        assert_eq!(store.covered_through(), Some(START));
        assert_eq!(store.events_stored(), 1);
        assert_eq!(store.events_at(START + 1).unwrap(), None);
    }

    #[test]
    fn rollback_drops_events_above_the_kept_height_and_allows_reappending() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = store(dir.path());
        for offset in 0..4u64 {
            let height = START + offset;
            store
                .append_block(
                    height,
                    hash(height),
                    &[receive(height as u32, offset as u8)],
                )
                .unwrap();
        }
        store.commit().unwrap();
        assert_eq!(store.events_stored(), 4);

        store.rollback_to(Some(START + 1)).unwrap();
        assert_eq!(store.covered_through(), Some(START + 1));
        assert_eq!(store.events_stored(), 2);
        assert_eq!(store.next_height(), START + 2);

        // A replacement branch writes different events at the same heights.
        store
            .append_block(START + 2, hash(9_999), &[spend(102, 9)])
            .unwrap();
        store.commit().unwrap();
        assert_eq!(
            store.events_at(START + 2).unwrap(),
            Some(vec![spend(102, 9)])
        );

        drop(store);
        let reopened = EventStore::open(dir.path(), GENESIS, START).unwrap();
        assert_eq!(reopened.covered_through(), Some(START + 2));
        assert_eq!(reopened.events_stored(), 3);
    }

    /// A reader following another process's writer sees exactly what the
    /// writer committed: appends as an extension, a rollback and a different
    /// branch as a rollback from the fork, and nothing uncommitted. The
    /// endpoint check tells a reader that copied a suffix whether it moved.
    #[test]
    fn a_reader_follows_a_live_writer_through_appends_and_rollbacks() {
        let dir = tempfile::tempdir().unwrap();
        let mut writer = store(dir.path());
        for height in START..START + 3 {
            writer
                .append_block(height, hash(height), &[receive(height as u32, 1)])
                .unwrap();
        }
        writer.commit().unwrap();
        let mut reader = EventStore::open_existing(dir.path()).unwrap();
        assert_eq!(reader.covered_through(), Some(START + 2));
        assert_eq!(reader.refresh().unwrap(), Refreshed::Unchanged);
        let endpoint = reader.block_at(START + 2).unwrap();
        assert!(reader.still_committed(START + 2, endpoint).unwrap());

        // An append the writer has not committed is invisible.
        writer
            .append_block(START + 3, hash(START + 3), &[receive(103, 2)])
            .unwrap();
        assert_eq!(reader.refresh().unwrap(), Refreshed::Unchanged);
        writer.commit().unwrap();
        assert_eq!(reader.refresh().unwrap(), Refreshed::Extended);
        assert_eq!(reader.covered_through(), Some(START + 3));
        assert_eq!(
            reader.events_at(START + 3).unwrap(),
            Some(vec![receive(103, 2)])
        );

        // The writer rolls back two blocks and commits a longer branch.
        writer.rollback_to(Some(START + 1)).unwrap();
        for height in START + 2..START + 5 {
            writer
                .append_block(height, hash(height + 1_000), &[spend(height as u32, 7)])
                .unwrap();
        }
        writer.commit().unwrap();
        assert!(!reader.still_committed(START + 2, endpoint).unwrap());
        assert_eq!(
            reader.refresh().unwrap(),
            Refreshed::RolledBack { from: START + 2 }
        );
        assert_eq!(reader.covered_through(), Some(START + 4));
        assert_eq!(
            reader.block_at(START + 2).unwrap().block_hash,
            hash(START + 1_002)
        );
        assert_eq!(
            reader.events_at(START + 4).unwrap(),
            Some(vec![spend(104, 7)])
        );
        assert_eq!(reader.refresh().unwrap(), Refreshed::Unchanged);

        // A writer's own store never refreshes from disk.
        assert!(writer.refresh().is_err());
    }

    #[test]
    fn rolling_back_everything_empties_the_store() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = store(dir.path());
        store
            .append_block(START, hash(START), &[receive(100, 1)])
            .unwrap();
        store.commit().unwrap();
        store.rollback_to(None).unwrap();
        assert_eq!(store.covered_through(), None);
        assert_eq!(store.next_height(), START);
        assert_eq!(store.events_stored(), 0);
    }

    /// A bad configuration must not reset a production journal.
    #[test]
    fn an_incompatible_store_is_refused_and_left_in_place() {
        let dir = tempfile::tempdir().unwrap();
        {
            let mut store = store(dir.path());
            store
                .append_block(START, hash(START), &[receive(100, 1)])
                .unwrap();
            store.commit().unwrap();
        }
        let before = std::fs::read(dir.path().join("events.bin")).unwrap();
        assert!(EventStore::open(dir.path(), GENESIS, START + 5).is_err());
        assert_eq!(
            std::fs::read(dir.path().join("events.bin")).unwrap(),
            before
        );
        assert_eq!(
            EventStore::open_existing(dir.path())
                .unwrap()
                .covered_through(),
            Some(START)
        );
        assert!(!dir
            .path()
            .join(format!("superseded-v{STORE_VERSION}"))
            .exists());
    }

    /// Mixed legacy and PQ events round-trip through v4 journals, while
    /// mismatched key kinds and event PQ flags are rejected cleanly.
    #[test]
    fn pq_and_legacy_events_round_trip_and_reject_mismatched_pq_flag() {
        let dir = tempfile::tempdir().unwrap();
        let pq_key = LookupKey::pq(0x00, 0x01, [0x42; 32]);
        let pq_receive = (
            pq_key.clone(),
            TransparentEvent::Receive(ReceiveEvent {
                metadata: None,
                height: START as u32,
                txid: Txid([0xaa; 32]),
                transaction_index: 0,
                output_index: 0,
                value: 2_000,
                coinbase: false,
                pq: true,
            }),
        );
        let pq_spend = (
            pq_key.clone(),
            TransparentEvent::Spend(SpendEvent {
                metadata: None,
                height: START as u32,
                spending_txid: Txid([0xbb; 32]),
                transaction_index: 1,
                input_index: 0,
                spent_txid: Txid([0xaa; 32]),
                spent_output_index: 0,
                pq: true,
            }),
        );
        let block = vec![
            (
                LookupKey::legacy(pq_key.raw_bytes()),
                receive(START as u32, 1).1,
            ),
            pq_receive,
            pq_spend,
        ];
        {
            let mut store = store(dir.path());
            assert_eq!(store.version(), STORE_VERSION);
            // Mismatched PQ flag against lookup key is refused.
            let bad = (pq_key, receive(START as u32, 9).1);
            assert!(store.append_block(START, hash(START), &[bad]).is_err());
            store.append_block(START, hash(START), &block).unwrap();
            store.commit().unwrap();
        }
        let reader = EventStore::open_existing(dir.path()).unwrap();
        assert_eq!(reader.version(), STORE_VERSION);
        assert_eq!(reader.events_at(START).unwrap(), Some(block));
    }

    #[test]
    fn inline_scripts_preserve_order_and_counts_at_the_block_limit() {
        let dir = tempfile::tempdir().unwrap();
        let mut writer = store(dir.path());
        let legacy = |len, tag| {
            (
                LookupKey::Legacy(ScriptBytes::new(vec![0x51; len])),
                receive(100, tag).1,
            )
        };
        let events = vec![
            legacy(MAX_SCRIPT_BYTES, 1),
            receive(100, 2),
            legacy(65_536, 3),
            legacy(10_000, 4),
            legacy(10_001, 5),
        ];
        assert!(writer
            .append_block(START, hash(1), &[legacy(MAX_SCRIPT_BYTES + 1, 6)])
            .is_err());
        assert!(writer
            .append_block(START, hash(1), &[receive(101, 1)])
            .is_err());
        writer.append_block(START, hash(1), &events).unwrap();
        writer.commit().unwrap();
        assert!(!dir.path().join("display-v2x").exists());
        assert_eq!(writer.events_stored(), 5);
        let mut reader = EventStore::open_existing(dir.path()).unwrap();
        assert_eq!(reader.events_stored(), 5);
        assert_eq!(reader.events_at(START).unwrap().unwrap(), events);
        assert!(reader.rollback_to(None).is_err());
        writer.rollback_to(Some(u64::MAX)).unwrap();
        assert_eq!(writer.events_stored(), 5);
        writer.rollback_to(None).unwrap();
        reader.refresh().unwrap();
        assert_eq!(reader.events_stored(), 0);
    }

    #[test]
    fn changed_generation_retries_short_reads_even_if_lengths_match() {
        let dir = tempfile::tempdir().unwrap();
        let mut writer = store(dir.path());
        writer.append_block(START, hash(1), &[]).unwrap();
        writer.commit().unwrap();
        let reader = EventStore::open_existing(dir.path()).unwrap();
        let (checkpoint, ()) = reader
            .stable_read(|cp, _| {
                if cp.generation == reader.generation {
                    writer.rollback_to(None)?;
                    writer.append_block(START, hash(2), &[])?;
                    writer.commit()?;
                    return Err(std::io::Error::from(std::io::ErrorKind::UnexpectedEof).into());
                }
                Ok(())
            })
            .unwrap();
        assert_eq!(checkpoint.generation, 3);
        assert!(!reader
            .still_committed(START, reader.block_at(START).unwrap())
            .unwrap());
    }

    #[test]
    fn invalid_kind_and_mismatched_snapshot_height_are_rejected() {
        use std::os::unix::fs::FileExt;
        let dir = tempfile::tempdir().unwrap();
        let mut writer = store(dir.path());
        writer
            .append_block(START, hash(1), &[receive(100, 1)])
            .unwrap();
        let entry = writer.block_at(START).unwrap();
        assert!(read_event_record_version(
            &writer.events,
            entry,
            writer.events_len,
            STORE_VERSION,
            START + 1
        )
        .is_err());
        writer.events.write_all_at(&[2], 0).unwrap();
        assert!(writer.events_at(START).is_err());
    }

    #[test]
    fn index_write_failure_restores_both_files_before_retry() {
        let dir = tempfile::tempdir().unwrap();
        let mut writer = store(dir.path());
        writer
            .append_block(START, hash(1), &[receive(100, 1)])
            .unwrap();
        writer.commit().unwrap();
        let read_only = File::open(dir.path().join("blocks.bin")).unwrap();
        let index = std::mem::replace(&mut writer.index, read_only);
        assert!(writer
            .append_block(START + 1, hash(2), &[receive(101, 2)])
            .is_err());
        assert_eq!(writer.events.metadata().unwrap().len(), writer.events_len);
        assert_eq!(index.metadata().unwrap().len(), BLOCK_RECORD_BYTES as u64);
        assert_eq!(writer.events_stored(), 1);
        writer.index = index;
        let retry = vec![spend(101, 1)];
        writer.append_block(START + 1, hash(3), &retry).unwrap();
        writer.commit().unwrap();
        let reader = EventStore::open_existing(dir.path()).unwrap();
        assert_eq!(reader.events_stored(), 2);
        assert_eq!(reader.events_at(START + 1).unwrap(), Some(retry));
    }

    #[test]
    fn stale_partial_writes_do_not_shift_subsequent_records() {
        let dir = tempfile::tempdir().unwrap();
        let mut writer = store(dir.path());
        let block = vec![receive(100, 1)];
        writer.events.write_all(&[7; 32]).unwrap();
        writer.index.write_all(&[8; 12]).unwrap();
        writer.append_block(START, hash(1), &block).unwrap();
        writer.commit().unwrap();
        let reader = EventStore::open_existing(dir.path()).unwrap();
        assert_eq!(reader.events_at(START).unwrap(), Some(block));
    }

    #[test]
    fn invalid_extents_fail_before_truncation() {
        for corrupt_offset in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let mut writer = store(dir.path());
            writer
                .append_block(START, hash(1), &[receive(100, 1)])
                .unwrap();
            writer.commit().unwrap();
            writer.index.write_all(&[9; 5]).unwrap();
            if corrupt_offset {
                writer.index.seek(SeekFrom::Start(32)).unwrap();
                writer.index.write_all(&u64::MAX.to_le_bytes()).unwrap();
            } else {
                writer.events.set_len(0).unwrap();
            }
            drop(writer);
            assert!(EventStore::open_existing(dir.path()).is_err());
            assert!(EventStore::open(dir.path(), GENESIS, START).is_err());
            assert_eq!(
                std::fs::metadata(dir.path().join("blocks.bin"))
                    .unwrap()
                    .len(),
                53
            );
        }
    }

    #[test]
    fn versions_2_and_3_journals_are_refused_and_left_untouched() {
        for old_version in [2u16, 3u16] {
            let dir = tempfile::tempdir().unwrap();
            let meta = Meta {
                version: old_version,
                genesis_hash: GENESIS.to_string(),
                start_height: START,
            };
            let meta_bytes = serde_json::to_vec(&meta).unwrap();
            std::fs::write(dir.path().join("meta.json"), &meta_bytes).unwrap();
            std::fs::write(dir.path().join("events.bin"), b"keep-events").unwrap();
            std::fs::write(dir.path().join("blocks.bin"), b"keep-blocks").unwrap();
            assert!(EventStore::open(dir.path(), GENESIS, START).is_err());
            assert!(EventStore::open_existing(dir.path()).is_err());
            assert_eq!(
                std::fs::read(dir.path().join("meta.json")).unwrap(),
                meta_bytes
            );
            assert_eq!(
                std::fs::read(dir.path().join("events.bin")).unwrap(),
                b"keep-events"
            );
            assert_eq!(
                std::fs::read(dir.path().join("blocks.bin")).unwrap(),
                b"keep-blocks"
            );
        }
    }

    /// A version-1 production journal must survive a restart of this binary.
    /// Setting it aside would stop continuous publication until a full re-ingest.
    #[test]
    fn a_version_1_journal_is_refused_and_left_in_place() {
        let dir = tempfile::tempdir().unwrap();
        let meta = Meta {
            version: 1,
            genesis_hash: GENESIS.to_string(),
            start_height: START,
        };
        std::fs::write(
            dir.path().join("meta.json"),
            serde_json::to_vec(&meta).unwrap(),
        )
        .unwrap();
        std::fs::write(dir.path().join("events.bin"), b"keep").unwrap();
        std::fs::write(dir.path().join("blocks.bin"), b"keep").unwrap();
        std::fs::write(dir.path().join("checkpoint.bin"), [0u8; 16]).unwrap();
        let error = match EventStore::open(dir.path(), GENESIS, START) {
            Err(error) => error,
            Ok(_) => panic!("a version-1 journal was opened"),
        };
        assert!(
            error.to_string().contains("will not move it aside"),
            "{error}"
        );
        assert_eq!(
            std::fs::read(dir.path().join("events.bin")).unwrap(),
            b"keep"
        );
        assert_eq!(
            std::fs::read(dir.path().join("blocks.bin")).unwrap(),
            b"keep"
        );
        assert!(!dir.path().join("superseded-v1").exists());
        let still: Meta =
            serde_json::from_slice(&std::fs::read(dir.path().join("meta.json")).unwrap()).unwrap();
        assert_eq!(still.version, 1);
    }

    /// Readers leave the journal in place.
    #[test]
    fn opening_existing_never_moves_anything_aside() {
        let dir = tempfile::tempdir().unwrap();
        {
            let mut store = store(dir.path());
            store
                .append_block(START, hash(START), &[receive(100, 1)])
                .unwrap();
            store.commit().unwrap();
        }
        let reader = EventStore::open_existing(dir.path()).unwrap();
        assert_eq!(reader.start_height(), START);
        assert_eq!(reader.covered_through(), Some(START));
        assert_eq!(reader.events_stored(), 1);
        assert!(!dir.path().join("superseded-v1").exists());
    }

    #[test]
    fn opening_a_directory_with_no_journal_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        assert!(EventStore::open_existing(dir.path()).is_err());
    }

    /// A reader sees the committed prefix only, exactly as a restart would.
    #[test]
    fn opening_existing_ignores_an_uncommitted_tail() {
        let dir = tempfile::tempdir().unwrap();
        {
            let mut store = store(dir.path());
            store
                .append_block(START, hash(START), &[receive(100, 1)])
                .unwrap();
            store.commit().unwrap();
            store
                .append_block(START + 1, hash(START + 1), &[receive(101, 2)])
                .unwrap();
        }
        let reader = EventStore::open_existing(dir.path()).unwrap();
        assert_eq!(reader.covered_through(), Some(START));
        assert_eq!(reader.events_at(START + 1).unwrap(), None);
    }
}

#[cfg(test)]
mod durability_tests {
    use super::*;
    #[test]
    fn a_second_writer_is_refused_without_touching_the_journal() {
        let dir = tempfile::tempdir().unwrap();
        let hash = "00".repeat(32);
        let mut first = EventStore::open(dir.path(), &hash, 0).unwrap();
        first
            .append_block(0, BlockHash::from_internal_bytes([1; 32]), &[])
            .unwrap();
        first.commit().unwrap();
        assert!(EventStore::open(dir.path(), &hash, 0).is_err());
        assert_eq!(
            EventStore::open_existing(dir.path())
                .unwrap()
                .covered_through(),
            Some(0)
        );
        drop(first);
        assert!(EventStore::open(dir.path(), &hash, 0).is_ok());
    }
    #[test]
    fn crash_after_shorter_checkpoint_before_truncation_recovers() {
        let dir = tempfile::tempdir().unwrap();
        let hash = "00".repeat(32);
        let mut store = EventStore::open(dir.path(), &hash, 0).unwrap();
        for h in 0..3 {
            store
                .append_block(h, BlockHash::from_internal_bytes([h as u8; 32]), &[])
                .unwrap();
        }
        store.commit().unwrap();
        // The first durable step of rollback has completed, but neither file
        // has been truncated when the process disappears.
        store.blocks.truncate(1);
        store.commit().unwrap();
        drop(store);
        let mut reopened = EventStore::open(dir.path(), &hash, 0).unwrap();
        assert_eq!(reopened.covered_through(), Some(0));
        assert_eq!(
            std::fs::metadata(dir.path().join("blocks.bin"))
                .unwrap()
                .len(),
            BLOCK_RECORD_BYTES as u64
        );
        reopened
            .append_block(1, BlockHash::from_internal_bytes([9; 32]), &[])
            .unwrap();
        reopened.commit().unwrap();
        assert_eq!(
            reopened.block_at(1).unwrap().block_hash,
            BlockHash::from_internal_bytes([9; 32])
        );
    }
    #[test]
    fn a_checkpoint_past_the_file_is_refused_not_zero_extended() {
        let dir = tempfile::tempdir().unwrap();
        let hash = "00".repeat(32);
        let mut store = EventStore::open(dir.path(), &hash, 0).unwrap();
        store
            .append_block(0, BlockHash::from_internal_bytes([1; 32]), &[])
            .unwrap();
        store.commit().unwrap();
        drop(store);
        File::create(dir.path().join("blocks.bin")).unwrap();
        assert!(EventStore::open(dir.path(), &hash, 0).is_err());
        assert_eq!(
            std::fs::metadata(dir.path().join("blocks.bin"))
                .unwrap()
                .len(),
            0
        );
    }
}

/// Each decoder owns its position, so concurrent reads can share a descriptor.
/// Large prevout scripts go directly into their destination buffers.
struct BlockReader<'a> {
    file: &'a File,
    offset: u64,
    end: u64,
}

impl Read for BlockReader<'_> {
    fn read(&mut self, bytes: &mut [u8]) -> std::io::Result<usize> {
        use std::os::unix::fs::FileExt;
        let count = (self.end - self.offset).min(bytes.len() as u64) as usize;
        self.file.read_exact_at(&mut bytes[..count], self.offset)?;
        self.offset += count as u64;
        Ok(count)
    }
}

/// Decode one indexed record from a locked journal or immutable suffix snapshot.
pub fn read_event_record_version(
    file: &File,
    entry: BlockEntry,
    end: u64,
    version: u16,
    height: u64,
) -> Result<Option<Vec<(LookupKey, TransparentEvent)>>, EventStoreError> {
    if version != STORE_VERSION {
        return Err(EventStoreError::Invariant(
            "unsupported journal snapshot version".into(),
        ));
    }
    let available = check_extent(entry, end)?;
    if available == 0 {
        return Ok(Some(Vec::new()));
    }
    let mut reader = std::io::BufReader::new(BlockReader {
        file,
        offset: entry.offset,
        end,
    })
    .take(available);
    let mut events = Vec::new();
    for _ in 0..entry.event_count {
        let mut kind = [0u8; 1];
        reader.read_exact(&mut kind)?;
        let mut length = [0u8; 4];
        reader.read_exact(&mut length)?;
        let length = u32::from_le_bytes(length) as usize;
        if length > MAX_SCRIPT_BYTES {
            return Err(EventStoreError::Invariant(format!(
                "stored lookup key claims {length} bytes"
            )));
        }
        let key = match kind[0] {
            KEY_KIND_LEGACY => {
                let mut raw_key = vec![0u8; length];
                reader.read_exact(&mut raw_key)?;
                LookupKey::Legacy(ScriptBytes::new(raw_key))
            }
            KEY_KIND_PQ => {
                if length != PQ_LOOKUP_KEY_BYTES {
                    return Err(EventStoreError::Invariant(
                        "stored PQ lookup key is not 34 bytes".into(),
                    ));
                }
                let mut bytes = [0; PQ_LOOKUP_KEY_BYTES];
                reader.read_exact(&mut bytes)?;
                LookupKey::Pq(PqLookupKey::from_bytes(bytes))
            }
            other => {
                return Err(EventStoreError::Invariant(format!(
                    "unknown stored lookup key kind {other}"
                )));
            }
        };
        let mut event_len_bytes = [0u8; 2];
        reader.read_exact(&mut event_len_bytes)?;
        let event_length = usize::from(u16::from_le_bytes(event_len_bytes));
        if !(EVENT_BYTES..=MAX_EVENT_BYTES).contains(&event_length) {
            return Err(EventStoreError::Invariant("invalid event length".into()));
        }
        let mut event_bytes = [0u8; MAX_EVENT_BYTES];
        reader.read_exact(&mut event_bytes[..event_length])?;
        let event = TransparentEvent::from_bytes(&event_bytes[..event_length])?;
        if key.is_pq() != event.is_pq() {
            return Err(EventStoreError::Invariant(
                "stored lookup key kind disagrees with event PQ flag".into(),
            ));
        }
        if u64::from(event.height()) != height {
            return Err(EventStoreError::Invariant(
                "event height differs from block extent".into(),
            ));
        }
        events.push((key, event));
    }
    if reader.limit() != 0 {
        return Err(EventStoreError::Invariant(
            "block count differs from its extent".into(),
        ));
    }
    Ok(Some(events))
}
