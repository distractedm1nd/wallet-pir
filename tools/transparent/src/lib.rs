//! Transparent PIR measurement, regression and benchmark tools.
//!
//! [`assignment`] plans a fleet's shard assignment, lists each worker's files
//! and renders the edge router. [`regression`] holds the independent wallet-state oracle and its frozen
//! fixture schema. With `benchmarks`, [`compact_blocks`] provides the pinned
//! compact-block baseline used by load generation and the block server.
//! Production packages never depend on this package.

pub mod assignment;
#[cfg(feature = "benchmarks")]
pub mod compact_blocks;
pub mod regression;

use zakura_pir_client::transparent::{engine::store::TableKey, filter::LookupKey};

/// Sample and fixture files store canonical table keys as hex, including the PQ prefix.
pub fn sample_key(hex_key: &str) -> anyhow::Result<LookupKey> {
    let raw = hex::decode(hex_key)?;
    LookupKey::from_table_key(&raw).ok_or_else(|| anyhow::anyhow!("invalid transparent table key"))
}

pub fn wallet_key(hex_key: &str) -> anyhow::Result<TableKey> {
    TableKey::try_from(sample_key(hex_key)?).map_err(anyhow::Error::msg)
}
