//! Re-derives sampled blocks' events from the node's verbose RPC and compares
//! them with the journal.
//!
//! Independence is the point. The ingester parses raw blocks with the chain
//! crate's deserializer and resolves previous outputs from the node's RocksDB;
//! this tool reads the node's *verbose JSON* — `getblock` for the transaction
//! list, `getrawtransaction … 1` for outputs, inputs and coinbase status — and
//! applies the indexing rule again from its description: every nonempty output
//! script that does not begin with `OP_RETURN` is a receive; every non-coinbase
//! input is a spend indexed under the script of the output it consumes, subject
//! to the same rule. No extraction code is shared with the ingester.
//!
//! A block is compared as a multiset of events, each with its script and every
//! field the journal stores, so a wrong value, a swapped index or a missing
//! spend all surface as differences rather than as an equal count.
//!
//! Sampling picks the journal's densest blocks (consolidation blocks, where
//! events are dominated by inputs), a seeded random selection and the last
//! blocks, so the early chain, the recent chain and spend-heavy blocks are all
//! represented. Explicit heights can be added.

use zakura_pir_protocol::transparent::events as transparent_events;
use zakura_pir_publisher::transparent::filter as transparent_filter;

use clap::Parser;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::PathBuf;
use transparent_events::TransparentEvent;
use transparent_publisher::ingest::zakura::NodeClient;
use transparent_shared::journal::events::EventStore;

type BoxError = Box<dyn std::error::Error + Send + Sync>;

#[derive(Parser)]
#[command(
    name = "event-spotcheck",
    about = "Compare sampled journal blocks against an independent RPC extraction"
)]
struct Cli {
    #[arg(long, default_value = "./transparent-event-data")]
    data_dir: PathBuf,
    #[arg(long, default_value = "http://127.0.0.1:8232")]
    zakura_rpc_url: String,
    #[arg(long)]
    zakura_cookie: PathBuf,
    /// Explicit heights, comma separated.
    #[arg(long, value_delimiter = ',')]
    heights: Vec<u64>,
    /// The journal's densest blocks by event count.
    #[arg(long, default_value_t = 3)]
    top: usize,
    /// Seeded random heights across the journal.
    #[arg(long, default_value_t = 5)]
    random: usize,
    #[arg(long, default_value_t = 1)]
    seed: u64,
    /// The journal's last blocks.
    #[arg(long, default_value_t = 3)]
    last: usize,
    /// Only blocks at or below this height are sampled (the anchor).
    #[arg(long)]
    through: Option<u64>,
    /// Verbose transactions fetched per RPC batch.
    ///
    /// The ingester's own batch size against this node. Larger batches have
    /// been refused as a whole.
    #[arg(long, default_value_t = transparent_publisher::ingest::prevout::PREVOUT_BATCH)]
    batch: usize,
    #[arg(long)]
    out: Option<PathBuf>,
    #[arg(long)]
    source_sha: Option<String>,
}

/// One event as the journal stores it, in a form that sorts and compares.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, serde::Serialize)]
struct Line {
    metadata: Option<(String, u32, bool)>,
    key_kind: &'static str,
    script: String,
    kind: &'static str,
    pq: bool,
    height: u32,
    transaction_index: u16,
    txid: String,
    index: u32,
    value: u64,
    coinbase: bool,
    spent_txid: String,
    spent_index: u32,
}

fn journal_line(key: &transparent_filter::LookupKey, event: &TransparentEvent) -> Line {
    let key_kind = if key.is_pq() { "pq" } else { "legacy" };
    match event {
        TransparentEvent::Receive(receive) => Line {
            metadata: metadata_line(event),
            key_kind,
            script: hex::encode(key.raw_bytes()),
            kind: "receive",
            pq: receive.pq,
            height: receive.height,
            transaction_index: receive.transaction_index,
            txid: receive.txid.to_display_hex(),
            index: receive.output_index,
            value: receive.value,
            coinbase: receive.coinbase,
            spent_txid: String::new(),
            spent_index: 0,
        },
        TransparentEvent::Spend(spend) => Line {
            metadata: metadata_line(event),
            key_kind,
            script: hex::encode(key.raw_bytes()),
            kind: "spend",
            pq: spend.pq,
            height: spend.height,
            transaction_index: spend.transaction_index,
            txid: spend.spending_txid.to_display_hex(),
            index: spend.input_index,
            value: 0,
            coinbase: false,
            spent_txid: spend.spent_txid.to_display_hex(),
            spent_index: spend.spent_output_index,
        },
    }
}

fn metadata_line(event: &TransparentEvent) -> Option<(String, u32, bool)> {
    event.metadata().map(|m| {
        (
            match m.fee {
                transparent_events::FeeState::Exact(fee) => {
                    format!("exact:{fee}")
                }
                transparent_events::FeeState::Unknown => "unknown".into(),
                transparent_events::FeeState::NotApplicable => "not-applicable".into(),
            },
            m.transparent_input_count,
            m.has_shielded_components,
        )
    })
}

/// Decimal fallback uses exact textual arithmetic, never floating-point rounding.
fn decimal_zatoshis(value: &serde_json::Value) -> Result<i128, BoxError> {
    let text = value
        .as_str()
        .map(str::to_string)
        .unwrap_or_else(|| value.to_string());
    let negative = text.starts_with('-');
    let unsigned = text.strip_prefix('-').unwrap_or(&text);
    let (whole, fraction) = unsigned.split_once('.').unwrap_or((unsigned, ""));
    if fraction.len() > 8
        || !whole.bytes().all(|b| b.is_ascii_digit())
        || !fraction.bytes().all(|b| b.is_ascii_digit())
    {
        return Err("noncanonical decimal amount".into());
    }
    let whole = whole.parse::<i128>()?;
    let fraction = format!("{fraction:0<8}").parse::<i128>()?;
    let amount = whole
        .checked_mul(100_000_000)
        .and_then(|n| n.checked_add(fraction))
        .ok_or("amount overflow")?;
    Ok(if negative { -amount } else { amount })
}

fn signed_amount(
    object: &serde_json::Value,
    integer: &str,
    decimal: &str,
) -> Result<i128, BoxError> {
    if let Some(value) = object.get(integer) {
        return value
            .as_i64()
            .map(i128::from)
            .ok_or_else(|| "invalid integer monetary amount".into());
    }
    decimal_zatoshis(object.get(decimal).ok_or("missing monetary amount")?)
}

/// The indexing rule, restated: nonempty and not `OP_RETURN` (0x6a) first.
fn indexable(script: &[u8]) -> bool {
    !script.is_empty() && script[0] != 0x6a
}

/// A verbose transaction's parts this check needs.
struct VerboseTx {
    shielded_balance: i128,
    has_shielded_components: bool,
    /// Explicit fee from ZIP 248 `valuePoolDeltas` (bundle type 5, variant 0) for non-coinbase v7 txs.
    v7_fee: Option<u64>,
    txid: String,
    coinbase: bool,
    inputs: Vec<(String, u32)>,
    outputs: Vec<(Vec<u8>, u64)>,
    pq_inputs: Vec<(String, u32)>,
    /// `(outpoint_index, raw_pq_key_34_bytes, value)`
    pq_outputs: Vec<(u32, [u8; 34], u64)>,
}

fn parse_verbose(value: &serde_json::Value) -> Result<VerboseTx, BoxError> {
    let txid = value
        .get("txid")
        .and_then(serde_json::Value::as_str)
        .ok_or("verbose transaction without txid")?
        .to_string();
    let vin = value
        .get("vin")
        .and_then(serde_json::Value::as_array)
        .ok_or_else(|| format!("{txid}: no vin array"))?;
    let coinbase = vin.iter().any(|input| input.get("coinbase").is_some())
        || value
            .get("coinbase")
            .is_some_and(|c| c.is_object() || c.as_bool() == Some(true));
    let mut inputs = Vec::new();
    if !coinbase {
        for input in vin {
            let previous = input
                .get("txid")
                .and_then(serde_json::Value::as_str)
                .ok_or_else(|| format!("{txid}: input without txid"))?;
            let index = input
                .get("vout")
                .and_then(serde_json::Value::as_u64)
                .ok_or_else(|| format!("{txid}: input without vout"))?;
            inputs.push((previous.to_string(), u32::try_from(index)?));
        }
    }
    let vout = value
        .get("vout")
        .and_then(serde_json::Value::as_array)
        .ok_or_else(|| format!("{txid}: no vout array"))?;
    let mut outputs = Vec::new();
    for (position, output) in vout.iter().enumerate() {
        let n = output
            .get("n")
            .and_then(serde_json::Value::as_u64)
            .ok_or_else(|| format!("{txid}: output without n"))?;
        if n != position as u64 {
            return Err(format!("{txid}: output {position} reports n={n}").into());
        }
        let script_hex = output
            .pointer("/scriptPubKey/hex")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| format!("{txid}: output {n} without scriptPubKey.hex"))?;
        let value = match output.get("valueZat").or_else(|| output.get("valueSat")) {
            Some(zat) => zat
                .as_u64()
                .ok_or_else(|| format!("{txid}: output {n} has a non-integer valueZat"))?,
            None => u64::try_from(decimal_zatoshis(
                output.get("value").ok_or("output without value")?,
            )?)?,
        };
        outputs.push((hex::decode(script_hex)?, value));
    }
    let mut pq_inputs = Vec::new();
    if !coinbase {
        if let Some(pqvin_val) = value.get("pqvin").filter(|v| !v.is_null()) {
            let pqvin = pqvin_val
                .as_array()
                .ok_or_else(|| format!("{txid}: pqvin must be an array"))?;
            for input in pqvin {
                let previous = input
                    .get("txid")
                    .and_then(serde_json::Value::as_str)
                    .ok_or_else(|| format!("{txid}: pqvin without txid"))?;
                let index = input
                    .get("vout")
                    .and_then(serde_json::Value::as_u64)
                    .ok_or_else(|| format!("{txid}: pqvin without vout"))?;
                pq_inputs.push((previous.to_string(), u32::try_from(index)?));
            }
        }
    }
    let mut pq_outputs = Vec::new();
    if let Some(pqvout_val) = value.get("pqvout").filter(|v| !v.is_null()) {
        let pqvout = pqvout_val
            .as_array()
            .ok_or_else(|| format!("{txid}: pqvout must be an array"))?;
        for (position, output) in pqvout.iter().enumerate() {
            let expected_n = (outputs.len() + position) as u64;
            let n = output
                .get("n")
                .and_then(serde_json::Value::as_u64)
                .ok_or_else(|| format!("{txid}: pqvout without n"))?;
            if n != expected_n {
                return Err(format!(
                    "{txid}: pqvout {position} reports n={n}, expected {expected_n}"
                )
                .into());
            }
            let format = u8::try_from(
                output
                    .get("format")
                    .and_then(serde_json::Value::as_u64)
                    .ok_or_else(|| format!("{txid}: pqvout {n} without format"))?,
            )?;
            let scheme = u8::try_from(
                output
                    .get("scheme")
                    .and_then(serde_json::Value::as_u64)
                    .ok_or_else(|| format!("{txid}: pqvout {n} without scheme"))?,
            )?;
            let commitment_hex = output
                .get("commitment")
                .and_then(serde_json::Value::as_str)
                .ok_or_else(|| format!("{txid}: pqvout {n} without commitment"))?;
            let commitment: [u8; 32] = hex::decode(commitment_hex)?
                .try_into()
                .map_err(|_| format!("{txid}: pqvout {n} commitment is not 32 bytes"))?;
            let mut key = [0u8; 34];
            key[0] = format;
            key[1] = scheme;
            key[2..].copy_from_slice(&commitment);
            let value = match output.get("valueZat").or_else(|| output.get("valueSat")) {
                Some(zat) => zat
                    .as_u64()
                    .ok_or_else(|| format!("{txid}: pqvout {n} has a non-integer valueZat"))?,
                None => u64::try_from(decimal_zatoshis(
                    output.get("value").ok_or("pqvout without value")?,
                )?)?,
            };
            pq_outputs.push((u32::try_from(n)?, key, value));
        }
    }
    let v7_fee = if let Some(deltas_val) = value.get("valuePoolDeltas").filter(|v| !v.is_null()) {
        let deltas = deltas_val
            .as_array()
            .ok_or_else(|| format!("{txid}: valuePoolDeltas must be an array"))?;
        if coinbase {
            None
        } else {
            let mut fee: Option<u64> = None;
            for delta in deltas {
                let bundle_type = delta
                    .get("bundleType")
                    .and_then(serde_json::Value::as_u64)
                    .ok_or_else(|| format!("{txid}: valuePoolDelta without bundleType"))?;
                let bundle_variant = delta
                    .get("bundleVariant")
                    .and_then(serde_json::Value::as_u64)
                    .ok_or_else(|| format!("{txid}: valuePoolDelta without bundleVariant"))?;
                if bundle_type == 5 && bundle_variant == 0 {
                    if fee.is_some() {
                        return Err(format!("{txid}: duplicate v7 fee delta entry").into());
                    }
                    let signed = signed_amount(delta, "valueZat", "value")?;
                    fee =
                        Some(u64::try_from(-signed).map_err(|_| {
                            format!("{txid}: non-coinbase v7 fee delta is positive")
                        })?);
                }
            }
            Some(fee.unwrap_or(0))
        }
    } else if value.get("version").and_then(serde_json::Value::as_u64) == Some(7) && !coinbase {
        return Err(format!("{txid}: non-coinbase v7 transaction missing valuePoolDeltas").into());
    } else {
        None
    };
    let nonempty = |key: &str| {
        value
            .get(key)
            .and_then(serde_json::Value::as_array)
            .is_some_and(|items| !items.is_empty())
    };
    let mut shielded_balance = 0i128;
    let mut has_shielded_components =
        nonempty("vShieldedSpend") || nonempty("vShieldedOutput") || nonempty("vjoinsplit");
    if let Some(joinsplits) = value
        .get("vjoinsplit")
        .and_then(serde_json::Value::as_array)
    {
        for joinsplit in joinsplits {
            shielded_balance += signed_amount(joinsplit, "vpub_newZat", "vpub_new")?
                - signed_amount(joinsplit, "vpub_oldZat", "vpub_old")?;
        }
    }
    if value.get("valueBalanceZat").is_some() || value.get("valueBalance").is_some() {
        shielded_balance += signed_amount(value, "valueBalanceZat", "valueBalance")?;
    } else if nonempty("vShieldedSpend") || nonempty("vShieldedOutput") {
        return Err("Sapling bundle without balance".into());
    }
    for pool in ["orchard", "ironwood"] {
        if let Some(bundle) = value.get(pool).filter(|b| !b.is_null()) {
            let actions = bundle
                .get("actions")
                .and_then(serde_json::Value::as_array)
                .ok_or("bundle without actions")?;
            has_shielded_components |= !actions.is_empty();
            shielded_balance += signed_amount(bundle, "valueBalanceZat", "valueBalance")?;
        }
    }
    Ok(VerboseTx {
        shielded_balance,
        has_shielded_components,
        v7_fee,
        txid,
        coinbase,
        inputs,
        outputs,
        pq_inputs,
        pq_outputs,
    })
}

/// The node's code for a batch whose answer would exceed its response limit.
const BATCH_RESPONSE_TOO_LARGE: i64 = -32011;

async fn verbose_transactions(
    client: &NodeClient,
    txids: &[String],
    batch: usize,
) -> Result<Vec<VerboseTx>, BoxError> {
    let mut all = Vec::with_capacity(txids.len());
    // Verbose transactions vary from a few hundred bytes to hundreds of
    // kilobytes, so a fixed batch size is either slow or refused. Start at
    // the configured size and halve on the node's too-large refusal; the
    // answers are the same however they are batched.
    let mut size = batch.max(1);
    let mut start = 0;
    while start < txids.len() {
        let end = (start + size).min(txids.len());
        let calls: Vec<(&str, serde_json::Value)> = txids[start..end]
            .iter()
            .map(|txid| ("getrawtransaction", serde_json::json!([txid, 1])))
            .collect();
        match client.call_batch_values(&calls).await {
            Ok(values) => {
                for (value, expected) in values.into_iter().zip(&txids[start..end]) {
                    let tx = parse_verbose(&value)?;
                    if tx.txid != *expected {
                        return Err("verbose transaction identity differs".into());
                    }
                    all.push(tx);
                }
                start = end;
            }
            Err(transparent_publisher::ingest::zakura::NodeError::Rpc(
                BATCH_RESPONSE_TOO_LARGE,
                _,
            )) if size > 1 => {
                size /= 2;
            }
            Err(error) => return Err(error.into()),
        }
    }
    Ok(all)
}

enum PrevOut {
    Legacy(Vec<u8>, u64),
    Pq([u8; 34]),
}

fn record_outputs(prevouts: &mut HashMap<(String, u32), PrevOut>, tx: &VerboseTx) {
    for (index, (script, value)) in tx.outputs.iter().enumerate() {
        prevouts.insert(
            (tx.txid.clone(), index as u32),
            PrevOut::Legacy(script.clone(), *value),
        );
    }
    for (n, key, _) in &tx.pq_outputs {
        prevouts.insert((tx.txid.clone(), *n), PrevOut::Pq(*key));
    }
}

fn build_block_lines(
    height: u64,
    transactions: &[VerboseTx],
    mut prevouts: HashMap<(String, u32), PrevOut>,
    include_metadata: bool,
) -> Result<Vec<Line>, BoxError> {
    let height32 = u32::try_from(height)?;
    let mut lines = Vec::new();
    for (transaction_index, tx) in transactions.iter().enumerate() {
        let transaction_index = u16::try_from(transaction_index)?;
        let fee = if tx.coinbase {
            "not-applicable".to_string()
        } else if let Some(explicit_fee) = tx.v7_fee {
            if explicit_fee > transparent_events::MAX_MONEY {
                return Err("oracle fee exceeds monetary bound".into());
            }
            format!("exact:{explicit_fee}")
        } else {
            let input_value = tx.inputs.iter().try_fold(0i128, |sum, outpoint| {
                let PrevOut::Legacy(_, value) =
                    prevouts.get(outpoint).ok_or("unresolved oracle prevout")?
                else {
                    return Err("legacy input references PQ output".into());
                };
                Ok::<_, BoxError>(sum + i128::from(*value))
            })?;
            let output_value: i128 = tx.outputs.iter().map(|(_, value)| i128::from(*value)).sum();
            let fee = u64::try_from(input_value - output_value + tx.shielded_balance)?;
            if fee > transparent_events::MAX_MONEY {
                return Err("oracle fee exceeds monetary bound".into());
            }
            format!("exact:{fee}")
        };
        let metadata = include_metadata.then_some((
            fee,
            u32::try_from(tx.inputs.len() + tx.pq_inputs.len())?,
            tx.has_shielded_components,
        ));
        for (output_index, (script, value)) in tx.outputs.iter().enumerate() {
            if !indexable(script) {
                continue;
            }
            lines.push(Line {
                metadata: metadata.clone(),
                key_kind: "legacy",
                script: hex::encode(script),
                kind: "receive",
                pq: false,
                height: height32,
                transaction_index,
                txid: tx.txid.clone(),
                index: output_index as u32,
                value: *value,
                coinbase: tx.coinbase,
                spent_txid: String::new(),
                spent_index: 0,
            });
        }
        for (output_index, pq_key, value) in &tx.pq_outputs {
            lines.push(Line {
                metadata: metadata.clone(),
                key_kind: "pq",
                script: hex::encode(pq_key),
                kind: "receive",
                pq: true,
                height: height32,
                transaction_index,
                txid: tx.txid.clone(),
                index: *output_index,
                value: *value,
                coinbase: tx.coinbase,
                spent_txid: String::new(),
                spent_index: 0,
            });
        }
        for (input_index, (spent_txid, spent_index)) in tx.inputs.iter().enumerate() {
            let PrevOut::Legacy(script, _) = prevouts
                .get(&(spent_txid.clone(), *spent_index))
                .ok_or_else(|| {
                    format!(
                        "{}: previous output {spent_txid}:{spent_index} not found",
                        tx.txid
                    )
                })?
            else {
                return Err(format!(
                    "{}: legacy input {input_index} references PQ output {spent_txid}:{spent_index}",
                    tx.txid
                )
                .into());
            };
            if !indexable(script) {
                continue;
            }
            lines.push(Line {
                metadata: metadata.clone(),
                key_kind: "legacy",
                script: hex::encode(script),
                kind: "spend",
                pq: false,
                height: height32,
                transaction_index,
                txid: tx.txid.clone(),
                index: input_index as u32,
                value: 0,
                coinbase: false,
                spent_txid: spent_txid.clone(),
                spent_index: *spent_index,
            });
        }
        // PQ spends are indexed right after all legacy inputs (including any
        // non-indexable legacy inputs) to match `extract.rs` and `DisplayRecord.inputs`.
        let legacy_input_count = u32::try_from(tx.inputs.len())?;
        for (input_index, (spent_txid, spent_index)) in tx.pq_inputs.iter().enumerate() {
            let PrevOut::Pq(pq_key) = prevouts
                .get(&(spent_txid.clone(), *spent_index))
                .ok_or_else(|| {
                    format!(
                        "{}: previous PQ output {spent_txid}:{spent_index} not found",
                        tx.txid
                    )
                })?
            else {
                return Err(format!(
                    "{}: PQ input {input_index} references legacy output {spent_txid}:{spent_index}",
                    tx.txid
                )
                .into());
            };
            let combined_index = legacy_input_count
                .checked_add(u32::try_from(input_index)?)
                .ok_or("input index overflow")?;
            lines.push(Line {
                metadata: metadata.clone(),
                key_kind: "pq",
                script: hex::encode(pq_key),
                kind: "spend",
                pq: true,
                height: height32,
                transaction_index,
                txid: tx.txid.clone(),
                index: combined_index,
                value: 0,
                coinbase: false,
                spent_txid: spent_txid.clone(),
                spent_index: *spent_index,
            });
        }
        record_outputs(&mut prevouts, tx);
    }
    Ok(lines)
}

/// Events at `height` as the node's verbose interface describes them.
async fn node_lines(
    client: &NodeClient,
    height: u64,
    batch: usize,
    include_metadata: bool,
) -> Result<(String, Vec<Line>, u64), BoxError> {
    let block = client
        .call_value("getblock", serde_json::json!([height.to_string(), 1]))
        .await?;
    let hash = block
        .get("hash")
        .and_then(serde_json::Value::as_str)
        .ok_or("getblock without hash")?
        .to_string();
    let txids: Vec<String> = block
        .get("tx")
        .and_then(serde_json::Value::as_array)
        .ok_or("getblock without tx")?
        .iter()
        .map(|value| {
            value
                .as_str()
                .map(str::to_string)
                .ok_or_else(|| "getblock tx entry is not a txid".into())
        })
        .collect::<Result<_, BoxError>>()?;
    let transactions = verbose_transactions(client, &txids, batch).await?;

    // Resolve earlier blocks first. Same-block outputs become visible in transaction order.
    let local: BTreeSet<_> = txids.iter().collect();
    let mut prevouts = HashMap::new();
    let wanted: BTreeSet<String> = transactions
        .iter()
        .flat_map(|tx| tx.inputs.iter().chain(tx.pq_inputs.iter()))
        .filter(|(txid, _)| !local.contains(txid))
        .map(|(txid, _)| txid.clone())
        .collect();
    let wanted: Vec<String> = wanted.into_iter().collect();
    let lookups = wanted.len() as u64;
    for tx in verbose_transactions(client, &wanted, batch).await? {
        record_outputs(&mut prevouts, &tx);
    }

    let lines = build_block_lines(height, &transactions, prevouts, include_metadata)?;
    Ok((hash, lines, lookups))
}

/// Multiset difference: what is in `a` but not `b`, honouring repetition.
fn only_in(a: &[Line], b: &[Line]) -> Vec<Line> {
    let mut counts: BTreeMap<&Line, i64> = BTreeMap::new();
    for line in a {
        *counts.entry(line).or_default() += 1;
    }
    for line in b {
        *counts.entry(line).or_default() -= 1;
    }
    counts
        .into_iter()
        .filter(|(_, count)| *count > 0)
        .flat_map(|(line, count)| std::iter::repeat_n(line.clone(), count as usize))
        .collect()
}

/// A small deterministic generator, so a sample is reproducible from its seed
/// without adding a dependency for it.
struct Lcg(u64);

impl Lcg {
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        self.0 >> 11
    }
}

fn sample_heights(store: &EventStore, cli: &Cli) -> Result<Vec<u64>, BoxError> {
    let start = store.start_height();
    let covered = store.covered_through().ok_or("the journal is empty")?;
    let through = cli.through.unwrap_or(covered).min(covered);
    let mut chosen: BTreeSet<u64> = cli.heights.iter().copied().collect();
    for height in &chosen {
        if *height < start || *height > through {
            return Err(format!("height {height} is outside {start}-{through}").into());
        }
    }
    // Densest blocks: one pass over the block table, keeping the top few.
    let mut densest: Vec<(u64, u64)> = Vec::new();
    for height in start..=through {
        let count = store
            .block_at(height)
            .map(|entry| entry.event_count)
            .unwrap_or(0);
        if densest.len() < cli.top {
            densest.push((count, height));
            densest.sort_unstable_by(|a, b| b.cmp(a));
        } else if let Some(last) = densest.last() {
            if count > last.0 {
                densest.pop();
                densest.push((count, height));
                densest.sort_unstable_by(|a, b| b.cmp(a));
            }
        }
    }
    chosen.extend(densest.iter().map(|(_, height)| *height));
    let mut lcg = Lcg(cli.seed ^ 0x9E37_79B9_7F4A_7C15);
    let span = through - start + 1;
    for _ in 0..cli.random {
        chosen.insert(start + lcg.next() % span);
    }
    for height in (start..=through).rev().take(cli.last) {
        chosen.insert(height);
    }
    Ok(chosen.into_iter().collect())
}

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    let cli = Cli::parse();
    let store = EventStore::open_existing(&cli.data_dir)?;
    let client =
        transparent_publisher::ingest::zakura::connect(&cli.zakura_rpc_url, &cli.zakura_cookie)?;
    let genesis = client.block_hash_display(0).await?;
    if genesis != store.genesis_hash() {
        return Err(format!(
            "the node is on genesis {genesis}, the journal on {}",
            store.genesis_hash()
        )
        .into());
    }
    let heights = sample_heights(&store, &cli)?;

    let mut blocks = Vec::new();
    let mut failures = 0usize;
    for height in &heights {
        let entry = store
            .block_at(*height)
            .ok_or_else(|| format!("height {height} is missing from the journal"))?;
        let journal: Vec<Line> = store
            .events_at(*height)?
            .unwrap_or_default()
            .iter()
            .map(|(script, event)| journal_line(script, event))
            .collect();
        let started = std::time::Instant::now();
        let (node_hash, node, lookups) =
            node_lines(&client, *height, cli.batch, store.version() >= 3).await?;
        let journal_hash = entry.block_hash.to_display_hex();
        let missing = only_in(&node, &journal);
        let extra = only_in(&journal, &node);
        let receives = node.iter().filter(|line| line.kind == "receive").count();
        let agrees = node_hash == journal_hash && journal == node;
        if !agrees {
            failures += 1;
        }
        eprintln!(
            "height {height}: journal {} events, node {} ({} receives, {} spends), \
             {} missing, {} extra, hash {} in {:.1}s",
            journal.len(),
            node.len(),
            receives,
            node.len() - receives,
            missing.len(),
            extra.len(),
            if node_hash == journal_hash {
                "agrees"
            } else {
                "DIFFERS"
            },
            started.elapsed().as_secs_f64()
        );
        blocks.push(serde_json::json!({
            "height": height,
            "journal_hash": journal_hash,
            "node_hash": node_hash,
            "journal_events": journal.len(),
            "node_events": node.len(),
            "node_receives": receives,
            "node_spends": node.len() - receives,
            "previous_transactions_fetched": lookups,
            "ordered_match": journal == node,
            "missing_from_journal": missing.iter().take(20).collect::<Vec<_>>(),
            "missing_count": missing.len(),
            "extra_in_journal": extra.iter().take(20).collect::<Vec<_>>(),
            "extra_count": extra.len(),
            "agrees": agrees,
            "seconds": started.elapsed().as_secs_f64(),
        }));
    }

    let record = serde_json::json!({
        "schema": "transparent-event-spotcheck-v2",
        "generated_at": chrono::Utc::now().to_rfc3339(),
        "tool_sha": cli.source_sha,
        "method": "node verbose getblock/getrawtransaction JSON, indexing rule reapplied; \
                   shares no extraction code with the ingester",
        "data_dir": cli.data_dir,
        "genesis_hash": genesis,
        "journal": {
            "start_height": store.start_height(),
            "covered_through": store.covered_through(),
        },
        "sample": {
            "explicit": cli.heights,
            "top": cli.top,
            "random": cli.random,
            "seed": cli.seed,
            "last": cli.last,
            "through": cli.through,
            "heights": heights,
        },
        "blocks": blocks,
        "blocks_compared": heights.len(),
        "blocks_disagreeing": failures,
    });
    let bytes = serde_json::to_vec_pretty(&record)?;
    match &cli.out {
        Some(path) => std::fs::write(path, &bytes)?,
        None => println!("{}", String::from_utf8(bytes)?),
    }
    if failures > 0 {
        return Err(format!(
            "{failures} of {} sampled blocks disagree with the independent extraction",
            heights.len()
        )
        .into());
    }
    eprintln!("{} blocks agree exactly", heights.len());
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_rule_indexes_every_nonempty_script_except_op_return() {
        assert!(!indexable(&[]));
        assert!(!indexable(&[0x6a]));
        assert!(!indexable(&[0x6a, 0x04, 1, 2, 3, 4]));
        assert!(indexable(&[0x76, 0xa9]));
        assert!(indexable(&[0x00]));
    }

    #[test]
    fn multiset_difference_keeps_repetition() {
        let a = Line {
            metadata: None,
            key_kind: "legacy",
            script: "aa".into(),
            kind: "receive",
            pq: false,
            height: 1,
            transaction_index: 0,
            txid: "t".into(),
            index: 0,
            value: 5,
            coinbase: false,
            spent_txid: String::new(),
            spent_index: 0,
        };
        let twice = vec![a.clone(), a.clone()];
        let once = vec![a.clone()];
        assert_eq!(only_in(&twice, &once), vec![a.clone()]);
        assert!(only_in(&once, &twice).is_empty());
    }

    #[test]
    fn verbose_values_prefer_the_integer_field() {
        let value: serde_json::Value = serde_json::from_str(
            r#"{"txid":"ab","vin":[{"coinbase":"00"}],
                "vout":[{"n":0,"value":0.1,"valueZat":10000000,"scriptPubKey":{"hex":"76a9"}},
                        {"n":1,"value":0.3,"scriptPubKey":{"hex":"6a"}}]}"#,
        )
        .unwrap();
        let tx = parse_verbose(&value).unwrap();
        assert!(tx.coinbase);
        assert!(tx.inputs.is_empty());
        assert_eq!(tx.outputs[0], (vec![0x76, 0xa9], 10_000_000));
        assert_eq!(tx.outputs[1], (vec![0x6a], 30_000_000));
    }

    #[test]
    fn verbose_v7_coinbase_pq_and_explicit_fee_parse() {
        let comm = "11".repeat(32);
        let cb: serde_json::Value = serde_json::from_str(&format!(
            r#"{{"txid":"cb","version":7,"vin":[],"vout":[{{"n":0,"valueZat":100,"scriptPubKey":{{"hex":"51"}}}}],
                "pqvout":[{{"n":1,"valueZat":200,"format":0,"scheme":1,"commitment":"{comm}"}}],
                "coinbase":{{"blockHeight":10}}}}"#
        ))
        .unwrap();
        let cb_tx = parse_verbose(&cb).unwrap();
        assert!(cb_tx.coinbase);
        assert_eq!(cb_tx.v7_fee, None);
        assert_eq!(cb_tx.pq_outputs.len(), 1);
        assert_eq!(cb_tx.pq_outputs[0].0, 1);
        assert_eq!(cb_tx.pq_outputs[0].2, 200);

        let spend: serde_json::Value = serde_json::from_str(&format!(
            r#"{{"txid":"sp","version":7,"vin":[],"vout":[],
                "pqvin":[{{"txid":"cb","vout":1,"scriptSig":{{"hex":""}},"sequence":0}}],
                "pqvout":[{{"n":0,"valueZat":150,"format":0,"scheme":1,"commitment":"{comm}"}}],
                "valuePoolDeltas":[{{"bundleType":0,"bundleVariant":0,"valueZat":50}},
                                   {{"bundleType":5,"bundleVariant":0,"valueZat":-10}},
                                   {{"bundleType":6,"bundleVariant":0,"valueZat":-40}}]}}"#
        ))
        .unwrap();
        let spend_tx = parse_verbose(&spend).unwrap();
        assert!(!spend_tx.coinbase);
        assert_eq!(spend_tx.v7_fee, Some(10));
        assert_eq!(spend_tx.pq_inputs, vec![("cb".to_string(), 1)]);
        assert_eq!(spend_tx.pq_outputs.len(), 1);

        // LookupKey discriminator distinguishes legacy and PQ lines with identical raw bytes.
        let pq_key = transparent_filter::LookupKey::pq(0, 1, [0x11; 32]);
        let legacy_key = transparent_filter::LookupKey::Legacy(
            transparent_filter::ScriptBytes::new(pq_key.raw_bytes().to_vec()),
        );
        let ev_legacy = TransparentEvent::Receive(transparent_events::ReceiveEvent {
            metadata: None,
            height: 10,
            txid: transparent_events::Txid([1; 32]),
            transaction_index: 0,
            output_index: 0,
            value: 1,
            coinbase: false,
            pq: false,
        });
        let ev_pq = TransparentEvent::Receive(transparent_events::ReceiveEvent {
            metadata: None,
            height: 10,
            txid: transparent_events::Txid([1; 32]),
            transaction_index: 0,
            output_index: 0,
            value: 1,
            coinbase: false,
            pq: true,
        });
        assert_ne!(
            journal_line(&legacy_key, &ev_legacy),
            journal_line(&pq_key, &ev_pq)
        );
    }

    #[test]
    fn mixed_legacy_and_pq_spend_indices_match_extractor() {
        let comm_a = "0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f20";
        let comm_b = "201f1e1d1c1b1a191817161514131211100f0e0d0c0b0a090807060504030201";
        let funding: serde_json::Value = serde_json::from_str(&format!(
            r#"{{"txid":"fund","version":7,"vin":[],"vout":[
                    {{"n":0,"valueZat":10,"scriptPubKey":{{"hex":"6a"}}}},
                    {{"n":1,"valueZat":90,"scriptPubKey":{{"hex":"51"}}}}
                ],
                "pqvout":[
                    {{"n":2,"valueZat":200,"format":0,"scheme":1,"commitment":"{comm_a}"}},
                    {{"n":3,"valueZat":300,"format":0,"scheme":1,"commitment":"{comm_b}"}}
                ],
                "coinbase":{{"blockHeight":10}}}}"#
        ))
        .unwrap();
        let mixed: serde_json::Value = serde_json::from_str(&format!(
            r#"{{"txid":"mix","version":7,
                "vin":[
                    {{"txid":"fund","vout":0}},
                    {{"txid":"fund","vout":1}}
                ],
                "vout":[{{"n":0,"valueZat":50,"scriptPubKey":{{"hex":"52"}}}}],
                "pqvin":[
                    {{"txid":"fund","vout":2,"scriptSig":{{"hex":""}},"sequence":0}},
                    {{"txid":"fund","vout":3,"scriptSig":{{"hex":""}},"sequence":0}}
                ],
                "pqvout":[{{"n":1,"valueZat":500,"format":0,"scheme":1,"commitment":"{comm_a}"}}],
                "valuePoolDeltas":[
                    {{"bundleType":0,"bundleVariant":0,"valueZat":50}},
                    {{"bundleType":5,"bundleVariant":0,"valueZat":-50}}
                ]}}"#
        ))
        .unwrap();
        let fund_tx = parse_verbose(&funding).unwrap();
        let mix_tx = parse_verbose(&mixed).unwrap();
        let mut prevouts = HashMap::new();
        record_outputs(&mut prevouts, &fund_tx);
        assert!(build_block_lines(
            11,
            &[
                parse_verbose(&mixed).unwrap(),
                parse_verbose(&funding).unwrap()
            ],
            HashMap::new(),
            true
        )
        .is_err());
        assert!(build_block_lines(
            11,
            &[fund_tx, parse_verbose(&mixed).unwrap()],
            HashMap::new(),
            true
        )
        .is_ok());

        let lines = build_block_lines(11, &[mix_tx], prevouts, true).unwrap();
        let spends: Vec<_> = lines.iter().filter(|l| l.kind == "spend").collect();
        // Legacy input 0 is non-indexable (OP_RETURN), so only legacy input 1 is
        // emitted, and PQ inputs 0 and 1 must take indices 2 and 3 (after all
        // legacy inputs, including the skipped one).
        assert_eq!(spends.len(), 3);
        assert_eq!(spends[0].key_kind, "legacy");
        assert_eq!(spends[0].index, 1);
        assert_eq!(spends[0].spent_index, 1);
        assert_eq!(spends[0].metadata, Some(("exact:50".to_string(), 4, false)));
        assert_eq!(spends[1].key_kind, "pq");
        assert_eq!(spends[1].script, format!("0001{comm_a}"));
        assert_eq!(spends[1].index, 2);
        assert_eq!(spends[1].spent_index, 2);
        assert_eq!(spends[2].key_kind, "pq");
        assert_eq!(spends[2].script, format!("0001{comm_b}"));
        assert_eq!(spends[2].index, 3);
        assert_eq!(spends[2].spent_index, 3);
    }
}
