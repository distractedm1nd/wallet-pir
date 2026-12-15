//! Standalone v13 wallet process for the local HTTP campaign.
use std::{cell::Cell, io::Read, process::ExitCode, time::Duration};
use zakura_pir_client::transparent::{engine as transparent_wallet, filter as transparent_filter};
use zakura_pir_client::transparent::{
    FilterSource, HttpExchange, HttpFailure, HttpReply, HttpRequest, ShardTransport,
    TransparentPirHttp,
};
struct Exchange<'a> {
    invalidated: &'a Cell<bool>,
    origin: String,
    client: reqwest::blocking::Client,
}
impl HttpExchange for Exchange<'_> {
    fn send(&self, request: &HttpRequest) -> Result<HttpReply, HttpFailure> {
        let method = reqwest::Method::from_bytes(request.method.as_str().as_bytes()).unwrap();
        let mut response = self
            .client
            .request(method, format!("{}{}", self.origin, request.path))
            .header("content-type", "application/octet-stream")
            .body(request.body.clone())
            .send()
            .map_err(|_| HttpFailure::Unreachable)?;
        let status = response.status().as_u16();
        let retry_after = response
            .headers()
            .get("retry-after")
            .and_then(|s| s.to_str().ok())
            .map(str::to_owned);
        let map_sha256 = response
            .headers()
            .get("x-txid-map-sha256")
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
        let success = (200..300).contains(&status);
        let limit = if success {
            request.limit
        } else {
            request.error_limit
        };
        let mut body = Vec::new();
        response
            .by_ref()
            .take(limit as u64 + u64::from(success))
            .read_to_end(&mut body)
            .map_err(|_| HttpFailure::Unreachable)?;
        if success && body.len() > limit {
            return Err(HttpFailure::TooLarge);
        }
        if matches!(status, 409 | 503)
            && serde_json::from_slice::<serde_json::Value>(&body)
                .is_ok_and(|json| json["error"] == "publication invalidated by reorg")
        {
            self.invalidated.set(true);
        }
        Ok(HttpReply {
            status,
            retry_after,
            map_sha256,
            body,
        })
    }
}
fn main() -> ExitCode {
    let invalidated = Cell::new(false);
    match run(&invalidated) {
        Ok(()) => ExitCode::SUCCESS,
        Err(_) if invalidated.get() => {
            eprintln!("publication invalidated by reorg");
            ExitCode::from(75)
        }
        Err(err) => {
            eprintln!("{err}");
            ExitCode::FAILURE
        }
    }
}

fn run(invalidated: &Cell<bool>) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let args: Vec<_> = std::env::args().collect();
    if args.len() == 5 && args[2] == "--display" {
        return lookup(&args[1], &args[3], &args[4], invalidated);
    }
    if args.len() != 4 {
        return Err("usage: campaign-client ORIGIN TABLE_KEYS_HEX BIRTHDAY".into());
    }
    let mut http = TransparentPirHttp::new(
        Exchange {
            invalidated,
            origin: args[1].clone(),
            client: reqwest::blocking::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .retry(reqwest::retry::never())
                .timeout(Duration::from_secs(15))
                .build()?,
        },
        16 << 20,
    );
    let (mut filters, mut shards) = http.split();
    let (map, map_bytes) = filters.shard_map()?;
    let map: transparent_filter::ShardMap = serde_json::from_slice(&map)?;
    map.check_shape()?;
    let (init, _) = shards.init()?;
    let geometry = transparent_wallet::parse_init(&init)?;
    let birthday = args[3].parse()?;
    let keys = args[2]
        .split(',')
        .map(|s| {
            transparent_filter::LookupKey::from_table_key(&hex::decode(s)?)
                .ok_or_else(|| "invalid campaign table key".into())
        })
        .collect::<Result<Vec<_>, Box<dyn std::error::Error + Send + Sync>>>()?;
    let last = map.shards.last().ok_or("empty map")?;
    let outcome = transparent_wallet::sync_keys(
        &map,
        map_bytes,
        &geometry,
        &mut filters,
        &mut shards,
        &keys,
        birthday,
        &transparent_wallet::StaticChain::from_map(&map),
        &transparent_wallet::Anchor {
            height: last.end_height,
            hash: last.terminal_block_hash.clone(),
        },
    )?;
    let utxos: Vec<_> = outcome.ledger.utxos().map(|u| serde_json::json!({"txid":u.txid.to_display_hex(), "index":u.output_index,
        "value":u.value, "script":hex::encode(&u.script), "height":u.creation_height, "coinbase":u.coinbase})).collect();
    let spends: Vec<_> = outcome.ledger.spends().iter().map(|s| serde_json::json!({"spent_txid":s.spent_txid.to_display_hex(),
        "spent_index":s.spent_output_index, "spending_txid":s.spending_txid.to_display_hex(), "input_index":s.input_index,
        "height":s.height,"value":s.value,"script":hex::encode(&s.script)})).collect();
    let history: Vec<_> = outcome
        .ledger
        .history()
        .iter()
        .map(|h| {
            serde_json::json!({"txid":h.txid.to_display_hex(),"height":h.height,
        "received":h.received,"spent":h.spent})
        })
        .collect();
    println!(
        "{}",
        serde_json::json!({"covered_through":outcome.covered_through,"matched_shards":outcome.matched_shards,
        "utxos":utxos,"spends":spends,"history":history,"unresolved":outcome.ledger.unresolved().len()})
    );
    Ok(())
}

use zakura_pir_client::transparent::{TxidDisplayClient, TxidHttp, TxidLookup};

pub fn lookup(
    origin: &str,
    txid: &str,
    height: &str,
    invalidated: &Cell<bool>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let txid: [u8; 32] = hex::decode(txid)?
        .try_into()
        .map_err(|_| "txid must be 32 bytes")?;
    let mut transport = TxidHttp::new(Exchange {
        invalidated,
        origin: origin.into(),
        client: reqwest::blocking::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .timeout(std::time::Duration::from_secs(15))
            .build()?,
    });
    let result = TxidDisplayClient::new().with_min_recent_floor(1).lookup(
        &mut transport,
        txid,
        height.parse()?,
        &|| false,
    )?;
    match result {
        TxidLookup::Found { entry, .. } => {
            println!(
                "{}",
                serde_json::json!({"entry_hex": hex::encode(entry.encode()?)})
            );
            Ok(())
        }
        other => Err(format!("campaign display client did not find entry: {other:?}").into()),
    }
}
