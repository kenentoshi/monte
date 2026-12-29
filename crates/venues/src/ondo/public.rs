//! Ondo Perps market definitions and public market-data wire format.
//!
//! Ondo Perps (`api.ondoperps.xyz`) lists USD-margined perpetuals on crypto,
//! US stocks, ETFs, commodities, indices and FX. Its public REST and
//! WebSocket APIs need no key. This module is the one place that knows:
//!
//! - which markets exist and how each is named: `GET /v1/markets`
//!   (`result.perps.tradingPairs[]`);
//! - each market's live statistics: `GET /v1/perps/contracts` (`result[]`);
//! - the public WebSocket frames: `wss://api.ondoperps.xyz/ws`.
//!
//! The naming rule keeps only ASCII letters and digits of the native market,
//! uppercased, and every Ondo perpetual's market ends in `.P`, so its symbol
//! ends in `P` and reads as a perp (`monte_core::is_perp_symbol`):
//! `AAPL-USD.P` is `ONDO.AAPLUSDP`, `US100-USD.P` is `ONDO.US100USDP`,
//! `XAU-USD.P` is `ONDO.XAUUSDP`.
//!
//! Measured on the live WebSocket (2026-12-15, `depthBooksPerps` with
//! `limit: 20` and no `depthLevels`): each market's book arrives as a whole
//! 20-level image about every 250 ms, every price on the market's
//! `quoteIncrement` grid (the venue does not aggregate without
//! `depthLevels`), and each `(channel, market)` stream carries its own
//! `sequence` that steps by one. Trades carry an `id`, an `aggressor_side`
//! (`buy` / `sell`), and an RFC 3339 nanosecond `time`.

use crate::market_rest::{
    DistinctNames, get_json, instrument_symbol, parse_positive_decimal, symbol_part,
};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};

/// The instrument ID prefix.
pub const VENUE: &str = "ONDO";
/// The production REST API origin.
pub const DEFAULT_REST_URL: &str = "https://api.ondoperps.xyz";
/// The production public WebSocket URL.
pub const DEFAULT_WS_URL: &str = "wss://api.ondoperps.xyz/ws";
/// Bumped when [`MarketDefinition`] changes shape.
pub const DEFINITION_SCHEMA_VERSION: u32 = 1;
/// How every Ondo perpetual's native market ends.
pub const PERP_MARKET_SUFFIX: &str = ".P";
/// `tradingState` of a market that trades.
pub const TRADING_STATE: &str = "TRADING";
/// The book depth a recorder asks `depthBooksPerps` for.
pub const DEFAULT_DEPTH_LIMIT: u32 = 20;
/// Ondo closes a connection that has sent nothing for 180 s; an application
/// `{"op":"ping"}` every 20 s keeps it open.
pub const PING_INTERVAL_SECS: u64 = 20;
/// Markets named in one subscribe message: Ondo caps a message at 32 KB, and
/// a market name is ~12 bytes, so this stays far below it.
pub const MARKETS_PER_SUBSCRIBE: usize = 50;

/// Everything needed to read one Ondo market's recording, as `GET
/// /v1/markets` described it when resolved. Recorders write it into each
/// segment's header.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketDefinition {
    pub schema_version: u32,
    /// `ONDO.<symbol>`, e.g. `ONDO.AAPLUSDP`.
    pub instrument: String,
    /// The market as Ondo spells it: `AAPL-USD.P`.
    pub market: String,
    pub base: String,
    pub quote: String,
    /// Size step in base units, as decimal text (`"0.01"`).
    pub base_increment: String,
    /// Price step in quote, as decimal text (`"0.01"`).
    pub quote_increment: String,
    /// Maker fee rate as a fraction (`"0.0002"` is 2 bps), when listed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub maker_fee: Option<String>,
    /// Taker fee rate as a fraction, when listed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub taker_fee: Option<String>,
}

impl MarketDefinition {
    /// The part of the instrument ID after the first dot: `AAPLUSDP`.
    pub fn symbol(&self) -> &str {
        instrument_symbol(&self.instrument)
    }

    /// The market's directory under `ondo/events/`: the canonical symbol.
    pub fn market_dir(&self) -> String {
        self.symbol().to_owned()
    }
}

/// The `GET /v1/markets` envelope, as far as perpetuals go.
#[derive(Clone, Debug, Deserialize)]
pub struct MarketsResponse {
    pub result: MarketsResult,
}

#[derive(Clone, Debug, Deserialize)]
pub struct MarketsResult {
    pub perps: PerpsMarkets,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PerpsMarkets {
    #[serde(default)]
    pub trading_pairs: Vec<TradingPair>,
}

/// One perpetual from `GET /v1/markets`.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TradingPair {
    pub market: String,
    pub pair: Pair,
    pub base_increment: String,
    pub quote_increment: String,
    #[serde(default)]
    pub maker_fee: Option<String>,
    #[serde(default)]
    pub taker_fee: Option<String>,
    #[serde(default)]
    pub trading_state: Option<String>,
    /// Present (and `true`) only on a delisted or halted market.
    #[serde(default)]
    pub disabled: Option<bool>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Pair {
    pub base: String,
    pub quote: String,
}

/// Why a listed market can or cannot be recorded.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Eligibility {
    Recordable,
    Disabled,
    /// `tradingState` other than `TRADING` (or absent).
    NotTrading(Option<String>),
    /// A market name that is not ASCII or does not end in `.P`.
    NotAsciiPerp,
}

impl TradingPair {
    pub fn eligibility(&self) -> Eligibility {
        let market = self.market.trim();
        if !market.is_ascii() || !market.ends_with(PERP_MARKET_SUFFIX) {
            return Eligibility::NotAsciiPerp;
        }
        if self.disabled == Some(true) {
            return Eligibility::Disabled;
        }
        match self.trading_state.as_deref().map(str::trim) {
            Some(TRADING_STATE) => Eligibility::Recordable,
            other => Eligibility::NotTrading(other.map(str::to_owned)),
        }
    }
}

/// Which markets a recorder takes from `GET /v1/markets`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MarketSelection {
    /// Every recordable perpetual.
    All,
    /// Exactly these native markets (`AAPL-USD.P`), each of which must be
    /// recordable.
    Listed(Vec<String>),
}

/// Canonical instrument ID for an Ondo perpetual: `ONDO.<ASCII alnum of
/// market>`, e.g. `AAPL-USD.P` is `ONDO.AAPLUSDP`. Refuses a market that is
/// not an ASCII perpetual name.
pub fn instrument_id_for(market: &str) -> Result<String, String> {
    let market = market.trim();
    if !market.is_ascii() || !market.ends_with(PERP_MARKET_SUFFIX) {
        return Err(format!(
            "{VENUE} market {market:?} is not an ASCII perpetual (must end in {PERP_MARKET_SUFFIX})"
        ));
    }
    let symbol = symbol_part(VENUE, market)?;
    Ok(format!("{VENUE}.{symbol}"))
}

/// Build a [`MarketDefinition`] from one `/v1/markets` perpetual.
pub fn definition_from_pair(pair: &TradingPair) -> Result<MarketDefinition, String> {
    let market = pair.market.trim();
    let instrument = instrument_id_for(market)?;
    for (field, value) in [
        ("baseIncrement", &pair.base_increment),
        ("quoteIncrement", &pair.quote_increment),
    ] {
        if parse_positive_decimal(value.trim()).is_none() {
            return Err(format!(
                "{VENUE} market {market} has non-positive {field} {value:?}"
            ));
        }
    }
    let fee = |raw: &Option<String>| {
        raw.as_deref()
            .map(str::trim)
            .filter(|text| text.parse::<f64>().is_ok_and(f64::is_finite))
            .map(str::to_owned)
    };
    Ok(MarketDefinition {
        schema_version: DEFINITION_SCHEMA_VERSION,
        instrument,
        market: market.to_owned(),
        base: pair.pair.base.trim().to_owned(),
        quote: pair.pair.quote.trim().to_owned(),
        base_increment: pair.base_increment.trim().to_owned(),
        quote_increment: pair.quote_increment.trim().to_owned(),
        maker_fee: fee(&pair.maker_fee),
        taker_fee: fee(&pair.taker_fee),
    })
}

/// Resolve `selection` against `pairs` from `/v1/markets`, sorted by market.
/// Two markets that would share an instrument ID are refused.
pub fn resolve_markets_from_pairs(
    selection: &MarketSelection,
    pairs: &[TradingPair],
) -> Result<Vec<MarketDefinition>, String> {
    let mut distinct = DistinctNames::new(format!("{VENUE} markets"));
    let mut out = Vec::new();
    match selection {
        MarketSelection::All => {
            let mut recordable: Vec<&TradingPair> = pairs
                .iter()
                .filter(|pair| pair.eligibility() == Eligibility::Recordable)
                .collect();
            recordable.sort_by(|a, b| a.market.trim().cmp(b.market.trim()));
            for pair in recordable {
                let def = definition_from_pair(pair)?;
                distinct.insert(&def.instrument, &def.market)?;
                out.push(def);
            }
            if out.is_empty() {
                return Err(format!("{VENUE} /v1/markets lists no recordable perpetual"));
            }
        }
        MarketSelection::Listed(requested) => {
            if requested.is_empty() {
                return Err(format!("no {VENUE} markets configured"));
            }
            let by_market: HashMap<&str, &TradingPair> = pairs
                .iter()
                .map(|pair| (pair.market.trim(), pair))
                .collect();
            let mut seen = HashSet::new();
            for raw in requested {
                let market = raw.trim();
                if market.is_empty() {
                    return Err(format!("{VENUE} recorded instruments name an empty market"));
                }
                if !seen.insert(market) {
                    return Err(format!("duplicate {VENUE} market {market}"));
                }
                let pair = by_market
                    .get(market)
                    .copied()
                    .ok_or_else(|| format!("{VENUE} market {market} not found in /v1/markets"))?;
                match pair.eligibility() {
                    Eligibility::Recordable => {}
                    other => {
                        return Err(format!(
                            "{VENUE} market {market} cannot be recorded: {other:?}"
                        ));
                    }
                }
                let def = definition_from_pair(pair)?;
                distinct.insert(&def.instrument, &def.market)?;
                out.push(def);
            }
        }
    }
    Ok(out)
}

/// Every perpetual `GET {rest_url}/v1/markets` lists.
pub async fn fetch_trading_pairs(
    http: &reqwest::Client,
    rest_url: &str,
) -> Result<Vec<TradingPair>, String> {
    let url = format!("{}/v1/markets", rest_url.trim_end_matches('/'));
    let response: MarketsResponse = get_json(http, VENUE, &url).await?;
    Ok(response.result.perps.trading_pairs)
}

/// Fetch `/v1/markets` and resolve `selection`.
pub async fn resolve_markets(
    http: &reqwest::Client,
    rest_url: &str,
    selection: &MarketSelection,
) -> Result<Vec<MarketDefinition>, String> {
    let pairs = fetch_trading_pairs(http, rest_url).await?;
    resolve_markets_from_pairs(selection, &pairs)
}

/// The `GET /v1/perps/contracts` envelope.
#[derive(Clone, Debug, Deserialize)]
pub struct ContractsResponse {
    #[serde(default)]
    pub result: Vec<PerpContract>,
}

/// One perpetual's live statistics from `GET /v1/perps/contracts`. Prices and
/// rates are decimal text; Ondo sends them all, but a market just listed may
/// lack some, so each is optional.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PerpContract {
    pub market: String,
    #[serde(default)]
    pub base_currency: Option<String>,
    #[serde(default)]
    pub bid: Option<String>,
    #[serde(default)]
    pub ask: Option<String>,
    #[serde(default)]
    pub last_price: Option<String>,
    /// The oracle (index) price.
    #[serde(default)]
    pub index_price: Option<String>,
    /// The current funding interval's rate, as a fraction.
    #[serde(default)]
    pub funding_rate: Option<String>,
    #[serde(default)]
    pub next_funding_rate: Option<String>,
    /// RFC 3339 time the current funding interval ends.
    #[serde(default)]
    pub next_funding_rate_timestamp: Option<String>,
    #[serde(default)]
    pub open_interest_usd: Option<String>,
    #[serde(default)]
    pub disabled: Option<bool>,
}

/// Every perpetual `GET {rest_url}/v1/perps/contracts` lists.
pub async fn fetch_contracts(
    http: &reqwest::Client,
    rest_url: &str,
) -> Result<Vec<PerpContract>, String> {
    let url = format!("{}/v1/perps/contracts", rest_url.trim_end_matches('/'));
    let response: ContractsResponse = get_json(http, VENUE, &url).await?;
    Ok(response.result)
}

/// A finite decimal from Ondo's decimal text.
pub fn parse_decimal(raw: &str, what: &str) -> Result<f64, String> {
    raw.trim()
        .parse::<f64>()
        .ok()
        .filter(|value| value.is_finite())
        .ok_or_else(|| format!("{VENUE} {what} {raw:?} is not a finite decimal"))
}

/// Unix nanoseconds of an RFC 3339 time (`2026-12-15T10:40:32.828585877Z`).
pub fn parse_time_ns(raw: &str, what: &str) -> Result<i64, String> {
    chrono::DateTime::parse_from_rfc3339(raw.trim())
        .map_err(|error| format!("{VENUE} {what} {raw:?} is not RFC 3339: {error}"))?
        .timestamp_nanos_opt()
        .ok_or_else(|| format!("{VENUE} {what} {raw:?} is out of the nanosecond range"))
}

/// The public WebSocket's frames.
pub mod wire {
    use serde::Deserialize;
    use std::borrow::Cow;

    /// The application ping Ondo answers with `{"type":"pong"}`.
    pub const PING: &str = r#"{"op":"ping"}"#;

    /// A public channel.
    #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
    pub enum Channel {
        DepthBooks,
        TopOfBooks,
        Trades,
        MarkPrices,
        FundingRates,
    }

    impl Channel {
        pub const fn name(self) -> &'static str {
            match self {
                Self::DepthBooks => "depthBooksPerps",
                Self::TopOfBooks => "topOfBooksPerps",
                Self::Trades => "tradesPerps",
                Self::MarkPrices => "markPricesPerps",
                Self::FundingRates => "fundingRatesPerps",
            }
        }

        pub fn parse(name: &str) -> Option<Self> {
            [
                Self::DepthBooks,
                Self::TopOfBooks,
                Self::Trades,
                Self::MarkPrices,
                Self::FundingRates,
            ]
            .into_iter()
            .find(|channel| channel.name() == name)
        }
    }

    /// What a frame is, from its `type` and `channel`.
    #[derive(Clone, Debug, PartialEq, Eq)]
    pub enum FrameKind {
        Update(Channel),
        /// An update on a channel this build does not read.
        UnknownUpdate(String),
        Subscribed,
        Unsubscribed,
        Pong,
        Error,
        Other(String),
    }

    /// The fields every frame is routed by.
    #[derive(Deserialize)]
    pub struct Header<'a> {
        #[serde(default, borrow, rename = "type")]
        pub kind: Option<Cow<'a, str>>,
        #[serde(default, borrow)]
        pub channel: Option<Cow<'a, str>>,
        /// Per `(channel, market)` sequence: each update frame names one
        /// market, and its stream steps by one.
        #[serde(default)]
        pub sequence: Option<u64>,
    }

    impl Header<'_> {
        pub fn frame_kind(&self) -> FrameKind {
            match self.kind.as_deref() {
                Some("update") => {
                    let channel = self.channel.as_deref().unwrap_or_default();
                    match Channel::parse(channel) {
                        Some(channel) => FrameKind::Update(channel),
                        None => FrameKind::UnknownUpdate(channel.to_owned()),
                    }
                }
                Some("subscribed") => FrameKind::Subscribed,
                Some("unsubscribed") => FrameKind::Unsubscribed,
                Some("pong") => FrameKind::Pong,
                Some("error") => FrameKind::Error,
                other => FrameKind::Other(other.unwrap_or_default().to_owned()),
            }
        }
    }

    /// A `[price, size]` level, as decimal text.
    pub type RawLevel<'a> = (Cow<'a, str>, Cow<'a, str>);

    /// `depthBooksPerps` and `topOfBooksPerps`: a whole image of the top of
    /// each side, best first.
    #[derive(Deserialize)]
    pub struct BookFrame<'a> {
        #[serde(borrow)]
        pub data: Vec<BookEntry<'a>>,
    }

    #[derive(Deserialize)]
    pub struct BookEntry<'a> {
        #[serde(borrow)]
        pub market: Cow<'a, str>,
        #[serde(default, borrow)]
        pub time: Option<Cow<'a, str>>,
        #[serde(default, borrow)]
        pub bids: Vec<RawLevel<'a>>,
        #[serde(default, borrow)]
        pub asks: Vec<RawLevel<'a>>,
    }

    /// `tradesPerps`.
    #[derive(Deserialize)]
    pub struct TradeFrame<'a> {
        #[serde(borrow)]
        pub data: Vec<TradeEntry<'a>>,
    }

    #[derive(Deserialize)]
    pub struct TradeEntry<'a> {
        #[serde(borrow)]
        pub market: Cow<'a, str>,
        #[serde(borrow)]
        pub price: Cow<'a, str>,
        #[serde(borrow)]
        pub size: Cow<'a, str>,
        /// `buy` or `sell`.
        #[serde(borrow)]
        pub aggressor_side: Cow<'a, str>,
        #[serde(default, borrow)]
        pub time: Option<Cow<'a, str>>,
        #[serde(borrow)]
        pub id: Cow<'a, str>,
    }

    /// `markPricesPerps`.
    #[derive(Deserialize)]
    pub struct MarkPriceFrame<'a> {
        #[serde(borrow)]
        pub data: Vec<MarkPriceEntry<'a>>,
    }

    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    pub struct MarkPriceEntry<'a> {
        #[serde(borrow)]
        pub market: Cow<'a, str>,
        #[serde(default, borrow)]
        pub mark_price: Option<Cow<'a, str>>,
        #[serde(default, borrow)]
        pub oracle_price: Option<Cow<'a, str>>,
        #[serde(default, borrow)]
        pub last_updated_time: Option<Cow<'a, str>>,
    }

    /// `fundingRatesPerps`; its `premiums` history is not read.
    #[derive(Deserialize)]
    pub struct FundingRateFrame<'a> {
        #[serde(borrow)]
        pub data: Vec<FundingRateEntry<'a>>,
    }

    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    pub struct FundingRateEntry<'a> {
        #[serde(borrow)]
        pub market: Cow<'a, str>,
        #[serde(default, borrow)]
        pub rate: Option<Cow<'a, str>>,
        /// RFC 3339 time the current funding interval ends.
        #[serde(default, borrow)]
        pub interval_ends: Option<Cow<'a, str>>,
    }

    /// Subscribe messages for `channel` over `markets`, at most
    /// [`super::MARKETS_PER_SUBSCRIBE`] markets each. `limit` is sent only
    /// for `depthBooksPerps`; `depthLevels` is never sent, so prices keep
    /// the venue's own tick.
    pub fn subscribe_messages(channel: Channel, markets: &[String], limit: u32) -> Vec<String> {
        markets
            .chunks(super::MARKETS_PER_SUBSCRIBE)
            .map(|chunk| {
                let mut message = serde_json::json!({
                    "op": "subscribe",
                    "channel": channel.name(),
                    "markets": chunk,
                });
                if channel == Channel::DepthBooks {
                    message["limit"] = serde_json::json!(limit);
                }
                message.to_string()
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::wire::{BookFrame, Channel, FrameKind, Header, TradeFrame, subscribe_messages};
    use super::*;

    fn pair(market: &str, base: &str, state: Option<&str>, disabled: Option<bool>) -> TradingPair {
        TradingPair {
            market: market.to_owned(),
            pair: Pair {
                base: base.to_owned(),
                quote: "USD".to_owned(),
            },
            base_increment: "0.01".to_owned(),
            quote_increment: "0.01".to_owned(),
            maker_fee: Some("0.0002".to_owned()),
            taker_fee: Some("0.0005".to_owned()),
            trading_state: state.map(str::to_owned),
            disabled,
        }
    }

    #[test]
    fn pins_canonical_names() {
        for (market, expected) in [
            ("AAPL-USD.P", "ONDO.AAPLUSDP"),
            ("XAU-USD.P", "ONDO.XAUUSDP"),
            ("US100-USD.P", "ONDO.US100USDP"),
            ("SOXL-USD.P", "ONDO.SOXLUSDP"),
            ("ANT-USD.P", "ONDO.ANTUSDP"),
            ("EURUSD-USD.P", "ONDO.EURUSDUSDP"),
        ] {
            let instrument = instrument_id_for(market).unwrap();
            assert_eq!(instrument, expected);
            assert!(monte_core::is_perp_symbol(instrument_symbol(&instrument)));
        }
        for market in ["AAPL-USD", "ÄPPLE-USD.P", ""] {
            assert!(instrument_id_for(market).is_err(), "{market:?}");
        }
    }

    #[test]
    fn resolves_all_recordable_markets_sorted() {
        let pairs = vec![
            pair("XAU-USD.P", "XAU", Some("TRADING"), None),
            pair("AAPL-USD.P", "AAPL", Some("TRADING"), None),
            pair("OLD-USD.P", "OLD", Some("TRADING"), Some(true)),
            pair("HALT-USD.P", "HALT", Some("HALTED"), None),
            pair("SPOT-USD", "SPOT", Some("TRADING"), None),
        ];
        let defs = resolve_markets_from_pairs(&MarketSelection::All, &pairs).unwrap();
        let instruments: Vec<&str> = defs.iter().map(|d| d.instrument.as_str()).collect();
        assert_eq!(instruments, ["ONDO.AAPLUSDP", "ONDO.XAUUSDP"]);
        assert_eq!(defs[0].market_dir(), "AAPLUSDP");
        assert_eq!(defs[0].maker_fee.as_deref(), Some("0.0002"));
    }

    #[test]
    fn refuses_names_that_collide() {
        let pairs = vec![
            pair("AB-C.P", "AB", Some("TRADING"), None),
            pair("A-BC.P", "A", Some("TRADING"), None),
        ];
        let error = resolve_markets_from_pairs(&MarketSelection::All, &pairs).unwrap_err();
        assert!(error.contains("would both be ONDO.ABCP"), "{error}");
        let listed = MarketSelection::Listed(vec!["AB-C.P".into(), "A-BC.P".into()]);
        assert!(resolve_markets_from_pairs(&listed, &pairs).is_err());
    }

    #[test]
    fn listed_markets_must_exist_once_and_be_recordable() {
        let pairs = vec![
            pair("AAPL-USD.P", "AAPL", Some("TRADING"), None),
            pair("OLD-USD.P", "OLD", Some("TRADING"), Some(true)),
        ];
        let listed = |names: &[&str]| {
            MarketSelection::Listed(names.iter().map(|name| (*name).to_owned()).collect())
        };
        let defs = resolve_markets_from_pairs(&listed(&["AAPL-USD.P"]), &pairs).unwrap();
        assert_eq!(defs[0].instrument, "ONDO.AAPLUSDP");
        for bad in [
            listed(&["NOPE-USD.P"]),
            listed(&["AAPL-USD.P", "AAPL-USD.P"]),
            listed(&["OLD-USD.P"]),
            listed(&[]),
        ] {
            assert!(resolve_markets_from_pairs(&bad, &pairs).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn refuses_non_positive_increments() {
        let mut bad = pair("AAPL-USD.P", "AAPL", Some("TRADING"), None);
        bad.base_increment = "0".to_owned();
        assert!(definition_from_pair(&bad).is_err());
    }

    /// Frames as the live WebSocket sent them (2026-12-15).
    #[test]
    fn parses_live_frames() {
        let depth = r#"{"type":"update","channel":"depthBooksPerps","sequence":1176374,"timestamp":"2026-12-15T10:40:32.915738693Z","data":[{"market":"SOXL-USD.P","time":"2026-12-15T10:40:32.828585877Z","asks":[["31.15","18.2"],["31.16","695.19"]],"bids":[["31.13","64.53"]],"limit":20}]}"#;
        let header: Header<'_> = serde_json::from_str(depth).unwrap();
        assert_eq!(header.frame_kind(), FrameKind::Update(Channel::DepthBooks));
        assert_eq!(header.sequence, Some(1_176_374));
        let frame: BookFrame<'_> = serde_json::from_str(depth).unwrap();
        assert_eq!(frame.data[0].market, "SOXL-USD.P");
        assert_eq!(frame.data[0].asks.len(), 2);
        assert_eq!(
            parse_time_ns(frame.data[0].time.as_deref().unwrap(), "time").unwrap(),
            1_797_331_232_828_585_877
        );

        let trade = r#"{"type":"update","channel":"tradesPerps","sequence":88569,"timestamp":"2026-12-15T10:40:35.940600357Z","data":[{"market":"XAU-USD.P","price":"3701.11","size":"1.621","cost":"5999.49931","aggressor_side":"buy","time":"2026-12-15T10:40:35.920600265Z","id":"2b2bffb891c81fe2e9584da98f2859cd"}]}"#;
        let frame: TradeFrame<'_> = serde_json::from_str(trade).unwrap();
        assert_eq!(frame.data[0].aggressor_side, "buy");
        assert_eq!(frame.data[0].id, "2b2bffb891c81fe2e9584da98f2859cd");

        for (raw, kind) in [
            (r#"{"type":"pong","timestamp":"x"}"#, FrameKind::Pong),
            (
                r#"{"type":"subscribed","channel":"tradesPerps"}"#,
                FrameKind::Subscribed,
            ),
            (
                r#"{"type":"update","channel":"kLinePerps","data":[]}"#,
                FrameKind::UnknownUpdate("kLinePerps".into()),
            ),
        ] {
            let header: Header<'_> = serde_json::from_str(raw).unwrap();
            assert_eq!(header.frame_kind(), kind);
        }
    }

    #[test]
    fn subscribe_messages_chunk_and_never_aggregate() {
        let markets: Vec<String> = (0..120).map(|i| format!("M{i}-USD.P")).collect();
        let messages = subscribe_messages(Channel::DepthBooks, &markets, 20);
        assert_eq!(messages.len(), 3);
        let first: serde_json::Value = serde_json::from_str(&messages[0]).unwrap();
        assert_eq!(first["limit"], 20);
        assert_eq!(
            first["markets"].as_array().unwrap().len(),
            MARKETS_PER_SUBSCRIBE
        );
        assert!(first.get("depthLevels").is_none());
        let trades: serde_json::Value =
            serde_json::from_str(&subscribe_messages(Channel::Trades, &markets[..1], 20)[0])
                .unwrap();
        assert!(trades.get("limit").is_none());
    }
}
