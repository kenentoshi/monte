//! Replay of Binance equity recordings: each archived event through the
//! normalizer the recorder publishes with, on the recorder's receive time.

mod direct;

use super::collect_packets;
use super::continuation::ReplayContinuation;
use super::segments::Segments;
use crate::avro_files::{discover_avro_files, ensure_partition_covers_end};
use crate::binance_equity::{ArchivedEvent, BinanceEquityNormalizer, EventKind};
use anyhow::{Context, Result, ensure};
use monte_core::{InstrumentId, Timestamp};
use monte_engine::MarketDataPacket;
use monte_venues::binance_equity as definitions;
use std::path::{Path, PathBuf};

#[cfg(feature = "profiling")]
use super::{HistoricalReplayProfile, record_replay_avro_read, replay_profile_start};

#[cfg(test)]
pub(crate) use direct::check_rows;

/// How far before the start the row that decides the book is looked for. The
/// recorder repeats a book every minute, so the row is a minute away at most;
/// this also reaches a quote that is not repeated, for as long as the recorder
/// by default lets one stand.
const SEED_LOOKBACK_NS: i64 = 16 * 60 * 1_000_000_000;

pub(crate) struct BinanceEquityHistoricalSource;

impl BinanceEquityHistoricalSource {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn load_packets(
        &self,
        market_data_root: &Path,
        instrument: &InstrumentId,
        start_ns: Timestamp,
        end_ns: Timestamp,
        require_end_coverage: bool,
        continuation: Option<&mut ReplayContinuation>,
        #[cfg(feature = "profiling")] mut profile: Option<&mut HistoricalReplayProfile>,
    ) -> Result<Vec<MarketDataPacket>> {
        let market_dir = market_dir_for_instrument(market_data_root, instrument)?;
        let start_ns = i64::try_from(start_ns).context("start_ts exceeds i64")?;
        let end_ns = i64::try_from(end_ns).context("end_ts exceeds i64")?;
        #[cfg(feature = "profiling")]
        let avro_start = replay_profile_start(profile.as_deref());
        let continuing = continuation.as_ref().is_some_and(|state| state.initialized);
        let mut transient_book = BinanceEquityNormalizer::default();
        let mut transient_segments = Segments::transient();
        let (normalizer, segments) = match continuation {
            Some(state) => state.book_and_segments::<BinanceEquityNormalizer>(),
            None => (&mut transient_book, &mut transient_segments),
        };
        let seed = match continuing {
            true => None,
            false => book_before(&market_dir, segments, start_ns)?,
        };
        let paths = discover_avro_files(&market_dir, start_ns, end_ns)?;
        if require_end_coverage {
            ensure_partition_covers_end(&market_dir, &paths, end_ns, instrument.as_str())?;
        }
        segments.retain(&paths);
        let mut events: Vec<ArchivedEvent> = seed.into_iter().collect();
        for path in &paths {
            let rows = segments.rows_with(path, direct::compile, direct::decode)?;
            events.extend(
                rows.iter()
                    .filter(|row| (start_ns..end_ns).contains(&row.received_timestamp_ns)),
            );
        }
        events.sort_by_key(|event| (event.received_timestamp_ns, event.sequence_number));
        #[cfg(feature = "profiling")]
        record_replay_avro_read(profile.as_deref_mut(), avro_start, events.len());

        collect_packets(
            events,
            |event| event.received_timestamp_ns,
            end_ns,
            |event| Ok(normalizer.apply(&event, instrument)),
            #[cfg(feature = "profiling")]
            profile.as_deref_mut(),
        )
    }
}

/// The quote or minute image that is the book at `start_ns`: the newest row
/// before it that says what the book is, within [`SEED_LOOKBACK_NS`]. None if
/// that row says there is no book, because an older quote is then gone.
fn book_before(
    market_dir: &Path,
    segments: &mut Segments,
    start_ns: i64,
) -> Result<Option<ArchivedEvent>> {
    let earliest_ns = start_ns.saturating_sub(SEED_LOOKBACK_NS);
    for path in discover_avro_files(market_dir, earliest_ns, start_ns)?
        .iter()
        .rev()
    {
        let newest = segments
            .rows_with(path, direct::compile, direct::decode)?
            .iter()
            .filter(|row| (earliest_ns..start_ns).contains(&row.received_timestamp_ns))
            .filter(|row| decides_book(row))
            .max_by_key(|row| (row.received_timestamp_ns, row.sequence_number));
        if let Some(newest) = newest {
            return Ok(newest.quote().is_some().then_some(*newest));
        }
    }
    Ok(None)
}

/// Whether `row` says what the book is, or that there is none.
fn decides_book(row: &ArchivedEvent) -> bool {
    match row.event_type {
        EventKind::Quote | EventKind::ConnectionLost | EventKind::CarryExpired => true,
        EventKind::Price | EventKind::TradingStatus | EventKind::Tradability => false,
    }
}

/// The market directory `instrument` is recorded in: its symbol, under
/// `{root}/binance_equity/events/`.
fn market_dir_for_instrument(root: &Path, instrument: &InstrumentId) -> Result<PathBuf> {
    let symbol = definitions::symbol_of(instrument.as_str())
        .with_context(|| format!("{instrument} is not a Binance equity instrument"))?;
    let events = root
        .join(definitions::ARCHIVE_DIR)
        .join(definitions::EVENTS_STREAM);
    let market_dir = events.join(symbol);
    ensure!(
        market_dir.is_dir(),
        "no Binance equity market recorded under {} for instrument {instrument}",
        events.display()
    );
    Ok(market_dir)
}
