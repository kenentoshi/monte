//! Replay of Binance equity recordings: each archived event through the
//! normalizer the recorder publishes with, on the recorder's receive time.

mod direct;

use super::collect_packets;
use super::continuation::ReplayContinuation;
use super::segments::Segments;
use crate::avro_files::{discover_avro_files, ensure_partition_covers_end};
use crate::binance_equity::{ArchivedEvent, BinanceEquityNormalizer};
use anyhow::{Context, Result, ensure};
use monte_core::{InstrumentId, Timestamp};
use monte_engine::MarketDataPacket;
use monte_venues::binance_equity as definitions;
use std::path::{Path, PathBuf};

#[cfg(feature = "profiling")]
use super::{HistoricalReplayProfile, record_replay_avro_read, replay_profile_start};

#[cfg(test)]
pub(crate) use direct::check_rows;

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
        mut continuation: Option<&mut ReplayContinuation>,
        #[cfg(feature = "profiling")] mut profile: Option<&mut HistoricalReplayProfile>,
    ) -> Result<Vec<MarketDataPacket>> {
        let market_dir = market_dir_for_instrument(market_data_root, instrument)?;
        let start_ns = i64::try_from(start_ns).context("start_ts exceeds i64")?;
        let end_ns = i64::try_from(end_ns).context("end_ts exceeds i64")?;
        #[cfg(feature = "profiling")]
        let avro_start = replay_profile_start(profile.as_deref());
        let mut transient = Segments::transient();
        let segments = match continuation.as_deref_mut() {
            Some(state) => state.segments(),
            None => &mut transient,
        };
        let paths = discover_avro_files(&market_dir, start_ns, end_ns)?;
        if require_end_coverage {
            ensure_partition_covers_end(&market_dir, &paths, end_ns, instrument.as_str())?;
        }
        segments.retain(&paths);
        let mut events: Vec<ArchivedEvent> = Vec::new();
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

        let mut local = BinanceEquityNormalizer::default();
        let normalizer = match continuation {
            Some(state) => state.book::<BinanceEquityNormalizer>(),
            None => &mut local,
        };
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
