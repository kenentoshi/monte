//! The Binance equity recorder's settings: the equities the recorded
//! instruments file lists, their definitions from Binance's `exchangeInfo` or
//! the copy kept of it, the endpoints, and the key.

use super::health::write_atomically;
use crate::live_publish::subject_token;
use crate::recorded_instruments::load_recorded;
use crate::recorder_common::{
    AvroCodecChoice, env_var_any, market_data_root_env, parse_env, parse_segment_duration_env,
    run_seconds_env,
};
use anyhow::{Context, Result, anyhow, bail, ensure};
use chrono::{DateTime, SecondsFormat, Utc};
use monte_venues::binance_equity::{self as definitions, ExchangeInfo, MarketDefinition};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use std::{
    collections::HashMap,
    path::{Path, PathBuf},
};
use tokio::time::Duration;

const DEFAULT_REST_URL: &str = "https://api.binance.com";
const DEFAULT_WS_URL: &str = "wss://nbstream.binance.com/equity/stream";
const EXCHANGE_INFO_PATH: &str = "/sapi/v1/equity/market/exchangeInfo";
/// First set wins. Any Binance key can read market data.
const API_KEY_ENVS: &[&str] = &[
    "BINANCE_EQUITY_API_KEY",
    "BINANCE_SBE_API_KEY",
    "BINANCE_API_KEY",
];
const API_KEY_HEADER: &str = "X-MBX-APIKEY";
/// How old a kept `exchangeInfo` may be and still start the recorder.
const CACHE_TTL_HOURS: i64 = 24;
const DEFAULT_MAX_CARRY: Duration = Duration::from_secs(900);
/// Binance ends every connection after 24 hours.
const DEFAULT_ROTATE_AFTER: Duration = Duration::from_secs(23 * 3_600);

/// A Binance API key. Never printed: its `Debug` is redacted, and it only
/// leaves the process as a request header.
#[derive(Clone)]
pub(super) struct ApiKey(String);

impl std::fmt::Debug for ApiKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ApiKey(<redacted>)")
    }
}

impl ApiKey {
    pub(super) fn from_env() -> Option<Self> {
        API_KEY_ENVS
            .iter()
            .filter_map(|name| std::env::var(name).ok())
            .map(|key| key.trim().to_owned())
            .find(|key| !key.is_empty())
            .map(Self)
    }
}

#[derive(Clone, Debug)]
pub(super) struct Config {
    /// The venue's archive tree, `{MARKET_DATA_ROOT}/binance_equity`.
    pub(super) data_dir: PathBuf,
    pub(super) ws_url: String,
    /// How long after its last quote a book may still be repeated in minute
    /// images.
    pub(super) max_carry_ns: i64,
    /// How long a connection is used before a new one takes over.
    pub(super) rotate_after: Duration,
    pub(super) health_file: Option<PathBuf>,
    pub(super) run_seconds: Option<Duration>,
    pub(super) segment_duration: Option<Duration>,
    pub(super) avro_codec: AvroCodecChoice,
    pub(super) markets: Vec<MarketDefinition>,
}

impl Config {
    pub(super) async fn from_env() -> Result<Self> {
        crate::avro_files::require_segment_spool()?;
        let symbols = recorded_symbols()?;
        let (listed, fetched_at_utc) = exchange_info().await?;
        let markets = definitions::resolve(&symbols, &listed, &fetched_at_utc)
            .map_err(|error| anyhow!(error))
            .context("failed to resolve the recorded Binance equities")?;
        for market in &markets {
            if market.tradability_at_start.as_deref() != Some(definitions::FULLY_TRADABLE) {
                eprintln!(
                    "Binance equity: {} is listed as {}; recording it anyway",
                    market.symbol,
                    market.tradability_at_start.as_deref().unwrap_or("unknown")
                );
            }
        }
        let seconds =
            |name| Ok::<_, anyhow::Error>(parse_env::<u64>(name)?.map(Duration::from_secs));
        let max_carry = seconds("BINANCE_EQUITY_MAX_CARRY_SECS")?.unwrap_or(DEFAULT_MAX_CARRY);
        let rotate_after = match seconds("BINANCE_EQUITY_ROTATE_SECS")? {
            Some(after) => after,
            None => parse_env::<u64>("BINANCE_EQUITY_ROTATE_HOURS")?
                .map_or(DEFAULT_ROTATE_AFTER, |hours| {
                    Duration::from_secs(hours.saturating_mul(3_600))
                }),
        };
        ensure!(
            !max_carry.is_zero(),
            "BINANCE_EQUITY_MAX_CARRY_SECS must be positive"
        );
        ensure!(
            !rotate_after.is_zero(),
            "BINANCE_EQUITY_ROTATE_HOURS and BINANCE_EQUITY_ROTATE_SECS must be positive"
        );
        Ok(Self {
            data_dir: market_data_root_env().join(definitions::ARCHIVE_DIR),
            ws_url: env_var_any(&["BINANCE_EQUITY_WS_URL"])
                .unwrap_or_else(|| DEFAULT_WS_URL.to_owned()),
            max_carry_ns: i64::try_from(max_carry.as_nanos())
                .context("BINANCE_EQUITY_MAX_CARRY_SECS is too large")?,
            rotate_after,
            health_file: env_var_any(&["RECORDER_HEALTH_FILE"]).map(PathBuf::from),
            run_seconds: run_seconds_env()?,
            segment_duration: parse_segment_duration_env()?,
            avro_codec: AvroCodecChoice::from_env()?,
            markets,
        })
    }
}

/// One entry of the recorded instruments file: Binance's symbol, `BRK.B`.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RecordedEquity {
    symbol: String,
}

fn recorded_symbols() -> Result<Vec<String>> {
    let symbols: Vec<String> = load_recorded::<RecordedEquity>()?
        .into_iter()
        .map(|entry| entry.symbol)
        .collect();
    check_symbols(&symbols)?;
    Ok(symbols)
}

/// Refuse a symbol that is not one, and two that would publish on one NATS
/// subject: a subject spells `BRK.B` and `BRK-B` the same way, so a consumer
/// would read both as one book.
pub(super) fn check_symbols(symbols: &[String]) -> Result<()> {
    ensure!(!symbols.is_empty(), "no Binance equities are listed");
    let mut subjects: HashMap<String, &String> = HashMap::new();
    for symbol in symbols {
        definitions::check_symbol(symbol).map_err(|error| anyhow!(error))?;
        if let Some(other) = subjects.insert(subject_token(symbol), symbol) {
            ensure!(other != symbol, "Binance equity {symbol} is listed twice");
            bail!("Binance equities {other} and {symbol} would share one live subject");
        }
    }
    Ok(())
}

/// The last `exchangeInfo` Binance served, kept so that a restart does not
/// depend on the REST API, which a shared IP address can be banned from.
#[derive(Deserialize, Serialize)]
struct Cached<Body> {
    fetched_at_utc: String,
    exchange_info: Body,
}

/// Binance's `exchangeInfo` and when it was served: a fresh one, or the kept
/// one if that fails and it is recent enough.
async fn exchange_info() -> Result<(ExchangeInfo, String)> {
    let cache = env_var_any(&["BINANCE_EQUITY_DEF_CACHE"]).map(PathBuf::from);
    let rest_url =
        env_var_any(&["BINANCE_EQUITY_REST_URL"]).unwrap_or_else(|| DEFAULT_REST_URL.to_owned());
    let refused = match fetch(rest_url.trim_end_matches('/'), ApiKey::from_env()).await {
        Ok((listed, body)) => {
            let fetched_at_utc = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
            if let Some(path) = &cache
                && let Err(error) = keep(path, &fetched_at_utc, &body)
            {
                eprintln!("Binance equity: exchangeInfo not kept: {error:#}");
            }
            return Ok((listed, fetched_at_utc));
        }
        Err(error) => error,
    };
    let Some(path) = &cache else {
        return Err(refused.context("and BINANCE_EQUITY_DEF_CACHE names no kept exchangeInfo"));
    };
    match read_kept(path, Utc::now()) {
        Ok(kept) => {
            eprintln!(
                "Binance equity: {refused:#}; starting from the exchangeInfo of {}",
                kept.1
            );
            Ok(kept)
        }
        Err(unusable) => Err(refused.context(format!("and {unusable:#}"))),
    }
}

async fn fetch(rest_url: &str, key: Option<ApiKey>) -> Result<(ExchangeInfo, String)> {
    let key = key.ok_or_else(|| {
        anyhow!(
            "Binance equity exchangeInfo needs one of {}",
            API_KEY_ENVS.join(", ")
        )
    })?;
    let mut header = reqwest::header::HeaderValue::from_str(&key.0)
        .map_err(|_| anyhow!("the Binance API key is not a valid header"))?;
    header.set_sensitive(true);
    let url = format!("{rest_url}{EXCHANGE_INFO_PATH}");
    check_key_may_go_to(&url)?;
    let failed = || format!("Binance equity exchangeInfo request {url} failed");
    let response = key_client()?
        .get(&url)
        .header(reqwest::header::USER_AGENT, "monte-market-data")
        .header(API_KEY_HEADER, header)
        .send()
        .await
        .with_context(failed)?;
    let status = response.status();
    let body = response.text().await;
    if !status.is_success() {
        // The status comes first and whatever became of the body: a supervisor
        // reads this line for a rate limit.
        let limit = body.map(|body| limit_in(&body)).unwrap_or_default();
        bail!("{}: HTTP status {status}{limit}", failed());
    }
    let body = body.with_context(|| format!("{}: HTTP status {status}", failed()))?;
    // Not serde's message, which quotes the body, nor its position, whose
    // digits a supervisor could take for a status.
    let listed = serde_json::from_str(&body).map_err(|error| {
        let kind = error.classify();
        anyhow!("bad Binance equity exchangeInfo from {url}: {kind:?} error")
    })?;
    Ok((listed, body))
}

/// The client that sends the API key. It follows no redirect: only the
/// standard credential headers are dropped on the way to another host, and
/// Binance's is not one.
fn key_client() -> Result<reqwest::Client> {
    reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .context("failed to build the Binance equity REST client")
}

/// Refuse to send the key unencrypted, except to this machine, where tests
/// serve `exchangeInfo`.
pub(super) fn check_key_may_go_to(url: &str) -> Result<()> {
    let parsed = reqwest::Url::parse(url).context("BINANCE_EQUITY_REST_URL is not a URL")?;
    let local = matches!(parsed.host_str(), Some("localhost" | "127.0.0.1" | "[::1]"));
    ensure!(
        parsed.scheme() == "https" || (local && parsed.scheme() == "http"),
        "BINANCE_EQUITY_REST_URL must be https, because the API key is sent to it"
    );
    Ok(())
}

/// What a refusal says of a rate limit: Binance's error code, and when a ban
/// ends. The rest of the body is not repeated, because nothing promises that it
/// leaves out what the request held.
fn limit_in(body: &str) -> String {
    #[derive(Deserialize)]
    struct Refusal {
        code: i32,
    }
    const BANNED_UNTIL: &str = "banned until ";
    let mut said = String::new();
    if let Ok(Refusal { code }) = serde_json::from_str(body) {
        said.push_str(&format!(", code {code}"));
    }
    if let Some((_, rest)) = body.split_once(BANNED_UNTIL) {
        let until: String = rest.chars().take_while(char::is_ascii_digit).collect();
        // Unix milliseconds.
        if (1..=13).contains(&until.len()) {
            said.push_str(&format!(", {BANNED_UNTIL}{until}"));
        }
    }
    said
}

fn keep(path: &Path, fetched_at_utc: &str, body: &str) -> Result<()> {
    let kept = Cached {
        fetched_at_utc: fetched_at_utc.to_owned(),
        exchange_info: serde_json::from_str::<&RawValue>(body)?,
    };
    write_atomically(path, &serde_json::to_vec(&kept)?)
}

pub(super) fn read_kept(path: &Path, now: DateTime<Utc>) -> Result<(ExchangeInfo, String)> {
    let unusable = || format!("the kept exchangeInfo {} is unusable", path.display());
    let raw = std::fs::read(path).with_context(unusable)?;
    let kept: Cached<ExchangeInfo> = serde_json::from_slice(&raw).with_context(unusable)?;
    let fetched_at = DateTime::parse_from_rfc3339(&kept.fetched_at_utc).with_context(unusable)?;
    let age = now.signed_duration_since(fetched_at);
    ensure!(
        age >= chrono::Duration::zero() && age <= chrono::Duration::hours(CACHE_TTL_HOURS),
        "{}: it is from {}, not the last {CACHE_TTL_HOURS} hours",
        unusable(),
        kept.fetched_at_utc
    );
    Ok((kept.exchange_info, kept.fetched_at_utc))
}
