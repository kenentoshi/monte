//! What the trade backfill keeps on disk, under a category's directory:
//!
//! - `trade_watermarks.json`: where each market's recorded trades end;
//! - `trade_gaps/<UTC date>.jsonl`: every gap, a line each time it changes, of
//!   which the last one counts;
//! - `trade_backfill/<symbol>/YYYY/MM/DD/<start>_<stop>.avro`: the trades
//!   fetched, a dataset of its own. Nothing here writes under `events`, which
//!   holds only what was received live.

use super::trade_gap::{Restart, TradeGap, Watermark};
use super::trade_history::{HistoryTrade, trade_number};
use crate::avro_files::{
    AVRO_BLOCK_SIZE, DAY_NS, discover_avro_files, discover_avro_files_at_or_before,
    parse_avro_file_name,
};
use crate::recorder_common::side_avro_enum;
use crate::rotating_writer::market_window_dir;
use anyhow::{Context, Result};
use apache_avro::{Codec, Reader, Schema, Writer, types::Value};
use chrono::{TimeZone, Utc};
use monte_venues::bitget::Category;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::LazyLock;

/// The `source` of every trade fetched, and of its file.
pub(super) const SOURCE: &str = "rest_backfill";

static SCHEMA: LazyLock<Schema> = LazyLock::new(|| {
    Schema::parse_str(include_str!("../../schemas/bitget_trade_backfill.avsc"))
        .expect("the Bitget trade backfill schema parses")
});

/// Where each market's recorded trades end, by venue symbol. Keeps those of
/// markets no longer recorded.
pub(super) type Watermarks = BTreeMap<String, Watermark>;

/// A line of `trade_gaps`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(super) struct GapRecord {
    pub(super) gap_id: String,
    pub(super) category: Category,
    /// Native Bitget symbol, e.g. `BTCUSDT`.
    pub(super) venue_symbol: String,
    /// Full instrument ID, e.g. `BITGET.BTCUSDTP`.
    pub(super) instrument: String,
    /// The channel that missed something: `publicTrade`.
    pub(super) channel: String,
    #[serde(flatten)]
    pub(super) gap: TradeGap,
    pub(super) updated_at_ns: i64,
    /// How many of the trades missed are in `trade_backfill`.
    pub(super) backfilled: u64,
    /// Whether that is all of them: the history was read without a break from
    /// one recorded trade to the other.
    pub(super) closed: bool,
    /// Why the last attempt to close it failed.
    pub(super) error: Option<String>,
}

/// The files of one category.
#[derive(Clone, Debug)]
pub(super) struct BackfillFiles {
    dir: PathBuf,
}

impl BackfillFiles {
    pub(super) fn new(data_dir: &Path, category: Category) -> Self {
        Self {
            dir: data_dir.join(category.as_str()),
        }
    }

    fn watermarks_path(&self) -> PathBuf {
        self.dir.join("trade_watermarks.json")
    }

    /// The watermarks the last run left; none if there was none.
    pub(super) fn watermarks(&self) -> Result<Watermarks> {
        let path = self.watermarks_path();
        match fs::read(&path) {
            Ok(body) => serde_json::from_slice(&body)
                .with_context(|| format!("failed to parse {}", path.display())),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Watermarks::new()),
            Err(error) => Err(error).with_context(|| format!("failed to read {}", path.display())),
        }
    }

    /// Set watermarks that cannot be read aside, for someone to look at.
    pub(super) fn set_watermarks_aside(&self, now_ns: i64) -> Result<PathBuf> {
        let path = self.watermarks_path();
        let aside = path.with_extension(format!("json.unreadable-{now_ns}"));
        fs::rename(&path, &aside)
            .with_context(|| format!("failed to rename {}", path.display()))?;
        Ok(aside)
    }

    pub(super) fn save_watermarks(&self, watermarks: &Watermarks) -> Result<()> {
        let body = serde_json::to_vec_pretty(watermarks).context("failed to encode watermarks")?;
        write_whole(&self.watermarks_path(), |file| {
            file.write_all(&body).map_err(Into::into)
        })
    }

    /// Add `record` to today's gaps, and wait until it is on disk.
    pub(super) fn append_gap(&self, record: &GapRecord) -> Result<()> {
        let dir = self.dir.join("trade_gaps");
        let date = Utc.timestamp_nanos(record.updated_at_ns).format("%Y-%m-%d");
        let path = dir.join(format!("{date}.jsonl"));
        let mut line = serde_json::to_vec(record).context("failed to encode a trade gap")?;
        line.push(b'\n');
        let mut append = || -> Result<()> {
            fs::create_dir_all(&dir)?;
            let new = !path.exists();
            let mut file = OpenOptions::new()
                .create(true)
                .read(true)
                .append(true)
                .open(&path)?;
            // A line a crash cut short must not take this one with it.
            if file.seek(SeekFrom::End(0))? > 0 {
                file.seek(SeekFrom::End(-1))?;
                let mut last = [0];
                file.read_exact(&mut last)?;
                if last != *b"\n" {
                    line.insert(0, b'\n');
                }
            }
            file.write_all(&line)?;
            file.sync_all()?;
            if new {
                File::open(&dir)?.sync_all()?;
            }
            Ok(())
        };
        append().with_context(|| format!("failed to record a trade gap in {}", path.display()))
    }

    /// The gaps still open whose trades the venue may still have: those
    /// recorded since `since_ns`, oldest first.
    pub(super) fn open_gaps(&self, since_ns: i64) -> Result<Vec<GapRecord>> {
        let dir = self.dir.join("trade_gaps");
        let since = Utc.timestamp_nanos(since_ns).format("%Y-%m-%d").to_string();
        let entries = match fs::read_dir(&dir) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(error) => {
                return Err(error).with_context(|| format!("failed to read {}", dir.display()));
            }
        };
        let mut paths = Vec::new();
        for entry in entries {
            let path = entry
                .with_context(|| format!("failed to read an entry of {}", dir.display()))?
                .path();
            let dated = path.file_stem().and_then(|stem| stem.to_str());
            if path.extension().is_some_and(|ext| ext == "jsonl")
                && dated.is_some_and(|date| date >= since.as_str())
            {
                paths.push(path);
            }
        }
        paths.sort();
        let mut latest: BTreeMap<String, GapRecord> = BTreeMap::new();
        for path in paths {
            let file =
                File::open(&path).with_context(|| format!("failed to open {}", path.display()))?;
            for line in BufReader::new(file).split(b'\n') {
                let line = line.with_context(|| format!("failed to read {}", path.display()))?;
                if line.is_empty() {
                    continue;
                }
                match serde_json::from_slice::<GapRecord>(&line) {
                    Ok(record) => {
                        latest.insert(record.gap_id.clone(), record);
                    }
                    Err(error) => eprintln!(
                        "Bitget: skipped a line of {} that is no trade gap: {error}",
                        path.display()
                    ),
                }
            }
        }
        let mut open: Vec<_> = latest.into_values().filter(|gap| !gap.closed).collect();
        open.sort_by_key(|record| record.gap.first_trade_ns);
        Ok(open)
    }

    fn backfill_dir(&self) -> PathBuf {
        self.dir.join("trade_backfill")
    }

    /// Write `trades`, oldest first, as one file, less those an earlier file
    /// already has: two gaps can share trades if a crash lost the rows between
    /// them. The file is complete once it has its name.
    pub(super) fn write_trades(
        &self,
        record: &GapRecord,
        mut trades: Vec<HistoryTrade>,
        codec: Codec,
        now_ns: i64,
    ) -> Result<()> {
        let (Some(first), Some(last)) = (trades.first(), trades.last()) else {
            return Ok(());
        };
        let held = self.held_ranges(
            &record.venue_symbol,
            first.timestamp_ns,
            last.timestamp_ns.saturating_add(1),
        )?;
        trades.retain(|trade| !held.iter().any(|range| range.contains(&trade.number)));
        let (Some(first), Some(last)) = (trades.first(), trades.last()) else {
            return Ok(());
        };
        let start_ns = first.timestamp_ns;
        let dir = market_window_dir(&self.backfill_dir(), &record.venue_symbol, start_ns);
        // The trades of one millisecond can be in more than one file.
        let mut stop_ns = last.timestamp_ns.saturating_add(1);
        while dir.join(format!("{start_ns}_{stop_ns}.avro")).exists() {
            stop_ns += 1;
        }
        let symbol = record
            .instrument
            .split_once('.')
            .map_or(record.instrument.as_str(), |(_, symbol)| symbol);
        let metadata: [(&str, &str); 12] = [
            ("dataset_kind", "trade_backfill"),
            ("source", SOURCE),
            ("backfilled_at_ns", &now_ns.to_string()),
            ("gap_id", &record.gap_id),
            ("exchange", "bitget"),
            ("category", record.category.as_str()),
            ("venue_symbol", &record.venue_symbol),
            ("symbol", symbol),
            ("instrument", &record.instrument),
            (FIRST_TRADE_KEY, &first.trade_id),
            (LAST_TRADE_KEY, &last.trade_id),
            ("schema_version", "v1"),
        ];
        write_whole(&dir.join(format!("{start_ns}_{stop_ns}.avro")), |file| {
            let mut writer = Writer::builder()
                .schema(&SCHEMA)
                .writer(file)
                .codec(codec)
                .block_size(AVRO_BLOCK_SIZE)
                .marker(rand::random())
                .build();
            for (key, value) in metadata {
                writer.add_user_metadata(key.to_owned(), value)?;
            }
            for trade in &trades {
                writer.append(Value::Record(vec![
                    ("source".to_owned(), Value::String(SOURCE.to_owned())),
                    ("backfilledAtNs".to_owned(), Value::Long(now_ns)),
                    ("timestampNs".to_owned(), Value::Long(trade.timestamp_ns)),
                    (
                        "category".to_owned(),
                        Value::String(record.category.as_str().to_owned()),
                    ),
                    (
                        "venueSymbol".to_owned(),
                        Value::String(record.venue_symbol.clone()),
                    ),
                    ("symbol".to_owned(), Value::String(symbol.to_owned())),
                    ("side".to_owned(), side_avro_enum(trade.side)),
                    ("price".to_owned(), Value::Double(trade.price)),
                    ("size".to_owned(), Value::Double(trade.size)),
                    ("tradeId".to_owned(), Value::String(trade.trade_id.clone())),
                ]))?;
            }
            writer.flush()?;
            Ok(())
        })
    }

    /// The runs of trades, by number, that files from `start_ns` to `end_ns`
    /// hold. A file holds every trade the market had in its run, or an
    /// earlier file does.
    fn held_ranges(
        &self,
        venue_symbol: &str,
        start_ns: i64,
        end_ns: i64,
    ) -> Result<Vec<std::ops::RangeInclusive<u64>>> {
        let dir = self.backfill_dir().join(venue_symbol);
        // A file is under the day it starts, and a gap can be longer than one.
        let mut paths = discover_avro_files_at_or_before(&dir, end_ns)?;
        paths.retain(|path| {
            parse_avro_file_name(path)
                .and_then(|window| window.stop_ns)
                .is_some_and(|stop_ns| stop_ns >= start_ns)
        });
        let mut ranges = Vec::with_capacity(paths.len());
        for path in paths {
            let range = || -> Result<_> {
                let reader = Reader::new(BufReader::new(File::open(&path)?))?;
                let number = |key: &str| -> Result<u64> {
                    let id = reader.user_metadata().get(key).context("no trade range")?;
                    trade_number(std::str::from_utf8(id)?)
                };
                Ok(number(FIRST_TRADE_KEY)?..=number(LAST_TRADE_KEY)?)
            };
            ranges.push(range().with_context(|| format!("failed to read {}", path.display()))?);
        }
        Ok(ranges)
    }

    /// Settle where the trades of the run before `gap` end: with the last one
    /// in the segments it left, which it may have died before writing, or
    /// written after its last watermark.
    pub(super) fn settle_restart(&self, venue_symbol: &str, gap: &mut TradeGap) -> Result<()> {
        let Some(restart) = gap.restart.clone() else {
            return Ok(());
        };
        let archived = self.last_archived_trade(venue_symbol, &restart)?;
        let marked = gap.last_trade_id.as_deref().map(trade_number).transpose()?;
        match archived {
            // Segments can be uploaded and deleted, but not lose a trade
            // that a clean stop had written.
            Some((number, ..)) if restart.clean && marked.is_some_and(|marked| marked > number) => {
            }
            Some((_, trade_id, timestamp_ns)) => {
                gap.last_trade_id = Some(trade_id);
                gap.since_ns = timestamp_ns;
            }
            None if restart.clean => {}
            None => {
                gap.last_trade_id = None;
                gap.since_ns = restart.segment_start_ns;
            }
        }
        gap.restart = None;
        Ok(())
    }

    /// The last trade in the segments of the runs before this one: its
    /// number, ID and exchange time. Looks no further back than a day before
    /// the segment that held the last trade recorded.
    fn last_archived_trade(
        &self,
        venue_symbol: &str,
        restart: &Restart,
    ) -> Result<Option<(u64, String, i64)>> {
        let dir = self.dir.join("events").join(venue_symbol);
        let start_ns = restart.segment_start_ns.saturating_sub(DAY_NS);
        let mut paths = discover_avro_files(&dir, start_ns, restart.run_start_ns)?;
        paths.retain(|path| {
            parse_avro_file_name(path).is_some_and(|window| window.start_ns < restart.run_start_ns)
        });
        for path in paths.iter().rev() {
            let mut last = None;
            let file =
                File::open(path).with_context(|| format!("failed to open {}", path.display()))?;
            let Ok(rows) = Reader::new(BufReader::new(file)) else {
                eprintln!("Bitget: {} is no readable segment", path.display());
                continue;
            };
            // What cannot be read is lost as much as what was never written.
            for row in rows.map_while(std::result::Result::ok) {
                last = archived_trade(&row).or(last);
            }
            if let Some((trade_id, timestamp_ns)) = last {
                return Ok(Some((trade_number(&trade_id)?, trade_id, timestamp_ns)));
            }
        }
        Ok(None)
    }
}

/// The trade a row of the recorded events holds, if it is one.
fn archived_trade(row: &Value) -> Option<(String, i64)> {
    let field = |value: &Value, name: &str| match value {
        Value::Record(fields) => fields
            .iter()
            .find(|(key, _)| key == name)
            .map(|(_, value)| value.clone()),
        _ => None,
    };
    let Value::Record(fields) = row else {
        return None;
    };
    let (_, payload) = fields.iter().find(|(key, _)| key == "payload")?;
    let Value::Union(_, payload) = payload else {
        return None;
    };
    let Value::String(trade_id) = field(payload, "tradeId")? else {
        return None;
    };
    match field(row, "timestampNs")? {
        Value::Long(timestamp_ns) => Some((trade_id, timestamp_ns)),
        _ => None,
    }
}

/// The header keys of the oldest and the newest trade in a file.
const FIRST_TRADE_KEY: &str = "first_trade_id";
const LAST_TRADE_KEY: &str = "last_trade_id";

/// Write a file that is there whole or not at all: to a name nothing reads,
/// synced, then renamed.
fn write_whole(path: &Path, write: impl FnOnce(&mut BufWriter<File>) -> Result<()>) -> Result<()> {
    let written = || -> Result<()> {
        let dir = path.parent().context("no parent directory")?;
        let name = path.file_name().context("no file name")?;
        fs::create_dir_all(dir)?;
        let temporary = dir.join(format!(".{}.tmp", name.to_string_lossy()));
        let mut file = BufWriter::new(File::create(&temporary)?);
        write(&mut file)?;
        file.flush()?;
        file.get_ref().sync_all()?;
        drop(file);
        fs::rename(&temporary, path)?;
        File::open(dir)?.sync_all()?;
        Ok(())
    };
    written().with_context(|| format!("failed to write {}", path.display()))
}
