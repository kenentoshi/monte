//! The Kraken recorder's config: the pairs to record, the book depth to
//! subscribe to, and where to connect and write.

use super::book::Precision;
use crate::recorded_instruments::load_recorded;
use crate::recorder_common::{
    AvroCodecChoice, env_var_any, market_data_root_env, parse_segment_duration_env, rest_client,
    run_seconds_env,
};
use anyhow::{Context, Result, anyhow, bail, ensure};
use monte_venues::kraken::{self, MarketDefinition};
use serde::Deserialize;
use std::{env, path::PathBuf};
use tokio::time::Duration;

const KRAKEN_DATA_DIR_NAME: &str = "kraken";
const DEFAULT_WS_URL: &str = "wss://ws.kraken.com/v2";
/// Default book depth for Kraken's v2 `book` channel.
///
/// Benchmarked live (2026-12-13): `10`/`25`/`100` only reach ~1–18 bps on
/// BTC/USD and ~2–39 bps on ETH/USD (well short of the Engine's 200 bps
/// `max_book_depth_bps` default), whereas `500` reaches ~450–500 bps on
/// BTC/USD, ~950–1,200 bps on ETH/USD, and 100% of USDC/USD (~125 levels/side)
/// while halving subscribe snapshot, 1-minute image, and local BTreeMap size
/// relative to `1000`.
const DEFAULT_BOOK_DEPTH: usize = 500;
const BOOK_DEPTHS: &[usize] = &[10, 25, 100, 500, 1000];

#[derive(Clone)]
pub(super) struct Config {
    pub(super) futures: bool,
    pub(super) ws_url: String,
    pub(super) data_dir: PathBuf,
    pub(super) run_seconds: Option<Duration>,
    pub(super) segment_duration: Option<Duration>,
    pub(super) avro_codec: AvroCodecChoice,
    pub(super) book_depth: usize,
    pub(super) markets: Vec<MarketConfig>,
}

impl Config {
    /// The recorder's settings, with the definition of every pair its
    /// recorded instruments file lists, looked up on `AssetPairs`. The config
    /// watcher re-runs this whenever that file changes.
    #[cfg(test)]
    pub(super) async fn from_env() -> Result<Self> {
        Self::load(false).await
    }
    pub(super) async fn load(futures: bool) -> Result<Self> {
        crate::avro_files::require_segment_spool()?;
        let pairs = recorded_pairs()?;
        let ws_url = if futures {
            env_var_any(&["KRAKEN_FUTURES_WS_URL"])
                .unwrap_or_else(|| "wss://uws.kraken.com/v2/public".into())
        } else {
            env_var_any(&["KRAKEN_WS_URL", "WS_URL"]).unwrap_or_else(|| DEFAULT_WS_URL.to_string())
        };
        let rest_url = env_var_any(&["KRAKEN_REST_URL"])
            .unwrap_or_else(|| kraken::DEFAULT_REST_URL.to_string());
        let market_data_root = market_data_root_env();
        let run_seconds = run_seconds_env()?;
        let book_depth = env::var(if futures {
            "KRAKEN_FUTURES_BOOK_DEPTH"
        } else {
            "KRAKEN_BOOK_DEPTH"
        })
        .ok()
        .map(|value| value.parse::<usize>().context("invalid KRAKEN_BOOK_DEPTH"))
        .transpose()?
        .unwrap_or(if futures { 1000 } else { DEFAULT_BOOK_DEPTH });
        if !BOOK_DEPTHS.contains(&book_depth) {
            bail!("Kraken book depth {book_depth} is not one of {BOOK_DEPTHS:?}");
        }
        let http = rest_client("the Kraken REST client")?;
        let definitions = if futures {
            use monte_venues::kraken_futures::{Instruments, REST};
            let url = env_var_any(&["KRAKEN_FUTURES_REST_URL"]).unwrap_or_else(|| REST.into());
            let products: Instruments = http
                .get(format!("{url}/instruments"))
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;
            pairs
                .iter()
                .map(|id| products.resolve(id).map_err(anyhow::Error::msg))
                .collect::<Result<Vec<_>>>()?
        } else {
            kraken::fetch_definitions(&http, &rest_url, &pairs)
                .await
                .map_err(|error| anyhow!(error))
                .context("failed to resolve the recorded Kraken pairs")?
        };
        let markets = definitions
            .into_iter()
            .map(MarketConfig::new)
            .collect::<Result<Vec<_>>>()?;
        Ok(Self {
            ws_url,
            futures,
            data_dir: market_data_root.join(KRAKEN_DATA_DIR_NAME),
            run_seconds,
            segment_duration: parse_segment_duration_env()?,
            avro_codec: AvroCodecChoice::from_env()?,
            book_depth,
            markets,
        })
    }
}

/// One entry of the recorded instruments file: a Kraken websocket v2 pair,
/// `BTC/USD`. The instrument ID and the precisions come from the venue and
/// the naming rule in `monte_venues::kraken`, never from the host.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RecordedPair {
    pair: String,
}

fn recorded_pairs() -> Result<Vec<String>> {
    let mut pairs = Vec::new();
    for RecordedPair { pair } in load_recorded::<RecordedPair>()? {
        ensure!(
            !pair.is_empty() && pair.trim() == pair,
            "invalid Kraken pair {pair:?}"
        );
        ensure!(!pairs.contains(&pair), "Kraken pair {pair} is listed twice");
        pairs.push(pair);
    }
    Ok(pairs)
}

#[derive(Clone, Debug, PartialEq)]
pub(super) struct MarketConfig {
    pub(super) futures: bool,
    /// Kraken's websocket v2 symbol, `USDC/USD`.
    pub(super) pair: String,
    /// The symbol in the instrument id, `USDCUSD`.
    pub(super) symbol: String,
    /// The decimals Kraken quotes price and quantity to, which its book
    /// checksum is computed at: the instrument channel's `price_precision`
    /// and `qty_precision`, which `AssetPairs` gives as `pair_decimals` and
    /// `lot_decimals`.
    pub(super) precision: Precision,
    /// The market's definition, as each segment's `market_definition` header
    /// holds it.
    pub(super) definition_json: String,
}

impl MarketConfig {
    pub(super) fn new(definition: MarketDefinition) -> Result<Self> {
        Ok(Self {
            futures: definition.kind == "perp",
            pair: definition.pair.clone(),
            symbol: definition.symbol().to_owned(),
            precision: Precision::new(definition.price_precision, definition.qty_precision)?,
            definition_json: serde_json::to_string(&definition)
                .context("failed to encode a Kraken market definition")?,
        })
    }

    pub(super) fn instrument(&self) -> String {
        format!("{}.{}", kraken::VENUE, self.symbol)
    }

    /// The archive directory for the pair: its symbol with `-` for `/`,
    /// `USDC-USD`.
    pub(super) fn market_dir(&self) -> String {
        market_dir(&self.pair)
    }
}

fn market_dir(pair: &str) -> String {
    pair.trim().to_ascii_uppercase().replace('/', "-")
}

#[cfg(test)]
mod tests {
    use super::*;
    use monte_venues::kraken::AssetPair;
    use std::collections::BTreeMap;

    /// Each pair recorded before definitions, resolved as `AssetPairs` lists it,
    /// keeps its instrument ID and archive directory. Kraken's websocket v2
    /// spells Bitcoin `BTC`, which both follow; its REST `AssetPairs` still
    /// says `XBT` in `wsname`, which neither reads.
    #[test]
    fn the_recorded_pairs_keep_their_names_and_directories() {
        let listed: BTreeMap<String, AssetPair> = serde_json::from_value(serde_json::json!({
            "USDC/USD": {"pair_decimals": 4, "lot_decimals": 8, "lot": "unit", "lot_multiplier": 1},
            "BTC/USD": {"pair_decimals": 1, "lot_decimals": 8, "lot": "unit", "lot_multiplier": 1},
            "ETH/USD": {"pair_decimals": 2, "lot_decimals": 8, "lot": "unit", "lot_multiplier": 1}
        }))
        .unwrap();
        let pairs = ["USDC/USD", "BTC/USD", "ETH/USD"].map(str::to_owned);
        let described = kraken::resolve(&pairs, &listed)
            .unwrap()
            .into_iter()
            .map(|definition| {
                let market = MarketConfig::new(definition).unwrap();
                (market.instrument(), market.market_dir(), market.precision)
            })
            .collect::<Vec<_>>();
        assert_eq!(
            described,
            vec![
                (
                    "KRAKEN.USDCUSD".to_string(),
                    "USDC-USD".to_string(),
                    Precision::new(4, 8).unwrap()
                ),
                (
                    "KRAKEN.BTCUSD".to_string(),
                    "BTC-USD".to_string(),
                    Precision::new(1, 8).unwrap()
                ),
                (
                    "KRAKEN.ETHUSD".to_string(),
                    "ETH-USD".to_string(),
                    Precision::new(2, 8).unwrap()
                ),
            ]
        );
    }
}
