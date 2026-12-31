//! Binance equity market definitions: what a US stock or ETF that Binance
//! lists is, from its `exchangeInfo`, and the instrument ID every
//! installation gives it.
//!
//! Binance publishes the best bid and ask of US equities, with sizes in
//! shares, next to its crypto venues. A host names the equities it wants by
//! `symbol`, exactly as Binance spells it (`AAPL`, `BRK.B`), and the
//! instrument ID is `BINANCE_EQUITY.` followed by that symbol. Nothing is
//! dropped or respelled, so the symbol is also the market's directory name in
//! the archive.
//!
//! The venue is its own prefix rather than a `BINANCE.` instrument because a
//! ticker can look like something else there: `APP`, `MP`, and `SHOP` end in
//! `P`, which on Binance marks a perpetual.
//!
//! `exchangeInfo` needs an API key. Fetching it is the recorder's
//! (`monte_market_data::binance_equity`); this module only reads it.
//!
//! Prices are US dollars per share and sizes are shares, so the venue is a
//! base-unit venue that needs no instrument metadata entry.

use serde::{Deserialize, Serialize};

/// The instrument ID prefix.
pub const VENUE: &str = "BINANCE_EQUITY";
/// The venue's top-level archive directory under `MARKET_DATA_ROOT`.
pub const ARCHIVE_DIR: &str = "binance_equity";
/// The one stream the recorder writes.
pub const EVENTS_STREAM: &str = "events";
/// Bumped when [`MarketDefinition`] changes shape.
pub const DEFINITION_SCHEMA_VERSION: u32 = 1;
/// `tradability` of an equity that takes both buys and sells.
pub const FULLY_TRADABLE: &str = "BUY_SELL";

const LONGEST_SYMBOL: usize = 32;

/// `GET /sapi/v1/equity/market/exchangeInfo`, as far as the recorder reads
/// it.
#[derive(Clone, Debug, Deserialize)]
pub struct ExchangeInfo {
    pub symbols: Vec<ListedEquity>,
}

/// One equity as Binance lists it. Only `symbol` is required: a field Binance
/// drops or renames must not keep the recorder from starting.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ListedEquity {
    pub symbol: String,
    #[serde(default)]
    pub tradability: Option<String>,
    #[serde(default)]
    pub listing_time: Option<i64>,
    #[serde(default)]
    pub step_size: Option<String>,
    #[serde(default)]
    pub overnight_supported: Option<bool>,
    #[serde(default)]
    pub extended_session: Option<bool>,
    #[serde(default)]
    pub max_notional: Option<String>,
}

/// What a recorded equity was when its recorder started, as each segment's
/// `market_definition` header holds it. Fields Binance may leave out are
/// optional, and a reader ignores fields a later version adds.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct MarketDefinition {
    pub schema_version: u32,
    /// When Binance served the `exchangeInfo` this came from, RFC 3339. Earlier
    /// than the recording when the recorder started from its cache.
    pub fetched_at_utc: String,
    /// `BINANCE_EQUITY.<symbol>`.
    pub instrument: String,
    /// Binance's symbol, `BRK.B`, which is also the archive directory.
    pub symbol: String,
    /// The currency prices are quoted in: always `USD`.
    pub quote_currency: String,
    #[serde(default)]
    pub listing_time_ms: Option<i64>,
    /// The smallest share increment, as Binance spells it.
    #[serde(default)]
    pub step_size: Option<String>,
    /// Whether Binance quotes it between the US evening and morning sessions.
    #[serde(default)]
    pub overnight_supported: Option<bool>,
    /// Whether Binance quotes it before and after regular US hours.
    #[serde(default)]
    pub extended_session: Option<bool>,
    /// `BUY_SELL`, `OFFMARKET`, ... when `exchangeInfo` was served; later
    /// changes arrive on the `@tradability` stream.
    #[serde(default)]
    pub tradability_at_start: Option<String>,
    /// The largest order value Binance took then, in US dollars.
    #[serde(default)]
    pub max_notional_at_start: Option<String>,
}

/// The instrument ID of `symbol`.
pub fn instrument_id(symbol: &str) -> String {
    format!("{VENUE}.{symbol}")
}

/// The symbol, and archive directory, of an instrument ID of this venue.
pub fn symbol_of(instrument: &str) -> Option<&str> {
    let symbol = instrument.strip_prefix(VENUE)?.strip_prefix('.')?;
    check_symbol(symbol).is_ok().then_some(symbol)
}

/// Whether `symbol` is spelled as Binance spells one, which also makes it safe
/// as a directory name.
pub fn check_symbol(symbol: &str) -> Result<(), String> {
    let mut chars = symbol.chars();
    let starts_well = chars
        .next()
        .is_some_and(|first| first.is_ascii_uppercase() || first.is_ascii_digit());
    let rest_is_plain =
        chars.all(|ch| ch.is_ascii_uppercase() || ch.is_ascii_digit() || matches!(ch, '.' | '-'));
    if starts_well && rest_is_plain && symbol.len() <= LONGEST_SYMBOL {
        return Ok(());
    }
    Err(format!(
        "{symbol:?} is not a Binance equity symbol: expected upper-case letters, digits, \
         '.', and '-', such as AAPL or BRK.B"
    ))
}

/// The definition of each of `symbols`, in order. An equity that is listed but
/// not fully tradable is still defined, because its quotes can still be
/// recorded; one Binance does not list is an error, because subscribing it
/// would record nothing without saying so.
pub fn resolve(
    symbols: &[String],
    listed: &ExchangeInfo,
    fetched_at_utc: &str,
) -> Result<Vec<MarketDefinition>, String> {
    let by_symbol: std::collections::HashMap<&str, &ListedEquity> = listed
        .symbols
        .iter()
        .map(|equity| (equity.symbol.as_str(), equity))
        .collect();
    symbols
        .iter()
        .map(|symbol| {
            check_symbol(symbol)?;
            let equity = by_symbol
                .get(symbol.as_str())
                .ok_or_else(|| format!("Binance lists no equity {symbol:?}"))?;
            Ok(MarketDefinition {
                schema_version: DEFINITION_SCHEMA_VERSION,
                fetched_at_utc: fetched_at_utc.to_owned(),
                instrument: instrument_id(symbol),
                symbol: symbol.clone(),
                quote_currency: "USD".to_owned(),
                listing_time_ms: equity.listing_time,
                step_size: equity.step_size.clone(),
                overnight_supported: equity.overnight_supported,
                extended_session: equity.extended_session,
                tradability_at_start: equity.tradability.clone(),
                max_notional_at_start: equity.max_notional.clone(),
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn listed() -> ExchangeInfo {
        serde_json::from_str(
            r#"{"timezone":"UTC","symbols":[
                {"symbol":"AAPL","tradability":"BUY_SELL","overnightSupported":true,
                 "extendedSession":true,"stepSize":"0.000000001",
                 "maxNotional":"1000000.00000000","listingTime":1778233200000,"newField":[1]},
                {"symbol":"BRK.B"},
                {"symbol":"037ESC019","tradability":"OFFMARKET"}]}"#,
        )
        .unwrap()
    }

    fn resolve_one(symbol: &str) -> Result<MarketDefinition, String> {
        resolve(&[symbol.to_owned()], &listed(), "2026-12-31T00:00:00Z")
            .map(|mut all| all.remove(0))
    }

    #[test]
    fn a_definition_keeps_what_binance_listed() {
        let apple = resolve_one("AAPL").unwrap();
        assert_eq!(apple.instrument, "BINANCE_EQUITY.AAPL");
        assert_eq!(apple.quote_currency, "USD");
        assert_eq!(apple.step_size.as_deref(), Some("0.000000001"));
        assert_eq!(apple.listing_time_ms, Some(1778233200000));
        assert_eq!(apple.tradability_at_start.as_deref(), Some(FULLY_TRADABLE));
        let round_trip: MarketDefinition =
            serde_json::from_str(&serde_json::to_string(&apple).unwrap()).unwrap();
        assert_eq!(round_trip, apple);
    }

    #[test]
    fn an_equity_with_fields_missing_or_not_tradable_is_still_defined() {
        let berkshire = resolve_one("BRK.B").unwrap();
        assert_eq!(berkshire.instrument, "BINANCE_EQUITY.BRK.B");
        assert_eq!(berkshire.listing_time_ms, None);
        let escrow = resolve_one("037ESC019").unwrap();
        assert_eq!(escrow.tradability_at_start.as_deref(), Some("OFFMARKET"));
    }

    #[test]
    fn a_header_from_another_version_still_reads() {
        let old: MarketDefinition = serde_json::from_str(
            r#"{"schema_version":1,"fetched_at_utc":"2026-12-31T00:00:00Z",
                "instrument":"BINANCE_EQUITY.AAPL","symbol":"AAPL","quote_currency":"USD",
                "added_later":1}"#,
        )
        .unwrap();
        assert_eq!(old.step_size, None);
    }

    #[test]
    fn an_unlisted_or_misspelled_symbol_is_refused() {
        assert!(resolve_one("MSFT").unwrap_err().contains("lists no equity"));
        for bad in [
            "",
            "aapl",
            "../X",
            ".A",
            "A/B",
            "A B",
            "A_B",
            &"A".repeat(33),
        ] {
            assert!(check_symbol(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn a_symbol_with_a_dot_survives_the_instrument_id() {
        assert_eq!(symbol_of("BINANCE_EQUITY.BRK.B"), Some("BRK.B"));
        assert_eq!(symbol_of("BINANCE.AAPL"), None);
        assert_eq!(symbol_of("BINANCE_EQUITY."), None);
        assert_eq!(symbol_of("BINANCE_EQUITY.../X"), None);
    }
}
