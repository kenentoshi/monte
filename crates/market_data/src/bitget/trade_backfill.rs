//! Fetches the trades a lost connection or a restart cost, from Bitget's REST
//! history, into a dataset of their own (see [`super::trade_backfill_files`]).
//!
//! All of it happens on one thread of its own, which the recorder only sends
//! to: no answer the venue owes, and no disk, holds up reading the websocket,
//! archiving or publishing. That thread asks for one page of trades at a time,
//! whatever the number of gaps, and gives each gap in turn one page.
//!
//! A gap is recorded as open before the watermark moves past it, and as closed
//! only once the history was read without a break from the first trade after
//! it to the last one before. Whatever fails leaves it open, to be tried again
//! later, also by the next run.

use super::trade_backfill_files::{BackfillFiles, GapRecord, Watermarks};
use super::trade_gap::{TradeGap, Watermark};
use super::trade_history::{
    HISTORY_NS, HistoryTrade, MAX_RANGE_NS, PageRequest, TradeHistory, trade_number,
};
use crate::recorder_common::now_timestamp_ns;
use anyhow::{Context, Result, bail};
use apache_avro::Codec;
use monte_venues::bitget::Category;
use serde_json::json;
use std::collections::{BTreeMap, VecDeque};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio::time::{Duration, Instant};

/// How far beyond the two recorded trades around a gap the history is read.
const RANGE_MARGIN_NS: i64 = 5 * 1_000_000_000;
/// How much two ranges read one after the other overlap, as Bitget may cut a
/// bound to the second.
const RANGE_OVERLAP_NS: i64 = 10 * 1_000_000_000;
/// How long after the first trade its gap is filled: once the margin after it
/// is in the history.
const SETTLE: Duration = Duration::from_secs(if cfg!(test) { 0 } else { 7 });
/// The wait before a gap that failed is tried again, doubling up to
/// [`MAX_RETRY_DELAY`].
const RETRY_DELAY: Duration = Duration::from_millis(if cfg!(test) { 50 } else { 5_000 });
const MAX_RETRY_DELAY: Duration = Duration::from_secs(3_600);
/// Trades to a file, so that a long gap does not have to fit in memory.
const TRADES_PER_FILE: usize = if cfg!(test) { 4 } else { 50_000 };

pub(super) struct BackfillSettings {
    pub(super) data_dir: PathBuf,
    pub(super) rest_url: String,
    pub(super) codec: Codec,
    /// Whether to fetch anything, or only keep watermarks and record gaps.
    pub(super) enabled: bool,
}

/// One category's side of the backfill thread. The last one dropped waits for
/// the thread to write out what it was sent; it leaves gaps not filled by then
/// to the next run.
pub(super) struct TradeBackfill {
    category: Category,
    /// What the last run left, for each market until it is recorded.
    found: Watermarks,
    worker: Arc<Worker>,
}

struct Worker {
    sender: Option<UnboundedSender<Command>>,
    thread: Option<thread::JoinHandle<()>>,
    /// Whether it was reported that the thread is gone.
    lost: AtomicBool,
}

enum Command {
    Save(Category, Vec<(String, Watermark)>),
    Gap(GapRecord),
}

impl TradeBackfill {
    /// Start the thread `categories` share.
    pub(super) fn start(
        settings: BackfillSettings,
        categories: &[Category],
    ) -> Result<BTreeMap<Category, Self>> {
        let mut kept = BTreeMap::new();
        for &category in categories {
            let files = BackfillFiles::new(&settings.data_dir, category);
            let watermarks = match files.watermarks() {
                Ok(watermarks) => watermarks,
                Err(error) => {
                    let aside = files.set_watermarks_aside(now_timestamp_ns()?)?;
                    eprintln!(
                        "Bitget {}: cannot tell what trades were missed since the last run: \
                         {error:#}; kept as {}",
                        category.as_str(),
                        aside.display()
                    );
                    Watermarks::new()
                }
            };
            kept.insert(category, Kept { files, watermarks });
        }
        let found: Vec<_> = kept
            .iter()
            .map(|(&category, kept)| (category, kept.watermarks.clone()))
            .collect();
        let (sender, commands) = unbounded_channel();
        let runtime = crate::feed_thread::runtime(false)
            .context("failed to build the Bitget trade backfill runtime")?;
        let history = TradeHistory::new(settings.rest_url)?;
        let (codec, enabled) = (settings.codec, settings.enabled);
        let thread = thread::Builder::new()
            .name("bitget-backfill".to_owned())
            .spawn(move || {
                crate::feed_thread::leave_feed_cpu();
                crate::thread_priority::lower_current_thread_priority("Bitget trade backfill");
                runtime.block_on(work(commands, kept, history, codec, enabled));
                // Not to wait for a file still being read or written: one is
                // there whole or not at all.
                runtime.shutdown_background();
            })
            .context("failed to spawn the Bitget trade backfill thread")?;
        let worker = Arc::new(Worker {
            sender: Some(sender),
            thread: Some(thread),
            lost: AtomicBool::new(false),
        });
        let handle = |(category, found)| {
            let worker = worker.clone();
            let handle = Self {
                category,
                found,
                worker,
            };
            (category, handle)
        };
        Ok(found.into_iter().map(handle).collect())
    }

    /// Where an earlier run's trades of a market end, the first time asked.
    pub(super) fn take_watermark(&mut self, venue_symbol: &str) -> Option<Watermark> {
        self.found.remove(venue_symbol)
    }

    /// Keep these markets' watermarks for the next run.
    pub(super) fn save(&self, watermarks: Vec<(String, Watermark)>) {
        if !watermarks.is_empty() {
            self.worker.send(Command::Save(self.category, watermarks));
        }
    }

    /// Record a market's gap, and fill it.
    pub(super) fn fill(&self, venue_symbol: &str, instrument: &str, gap: TradeGap) {
        self.worker.send(Command::Gap(GapRecord {
            gap_id: format!(
                "{}-{venue_symbol}-{}",
                self.category.as_str(),
                gap.first_trade_id
            ),
            category: self.category,
            venue_symbol: venue_symbol.to_owned(),
            instrument: instrument.to_owned(),
            channel: "publicTrade".to_owned(),
            updated_at_ns: gap.first_trade_ns,
            gap,
            backfilled: 0,
            closed: false,
            error: None,
        }));
    }
}

impl Worker {
    /// Never waits. Recording goes on without a backfill thread.
    fn send(&self, command: Command) {
        let sent = self
            .sender
            .as_ref()
            .is_some_and(|sender| sender.send(command).is_ok());
        if !sent && !self.lost.swap(true, Ordering::Relaxed) {
            eprintln!("Bitget: the trade backfill thread is gone; trade gaps are no longer kept");
        }
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        self.sender = None;
        if let Some(thread) = self.thread.take() {
            if thread.join().is_err() {
                eprintln!("Bitget: the trade backfill thread panicked");
            }
        }
    }
}

/// One category's files, and the watermarks in them.
struct Kept {
    files: BackfillFiles,
    watermarks: Watermarks,
}

async fn work(
    commands: UnboundedReceiver<Command>,
    kept: BTreeMap<Category, Kept>,
    history: TradeHistory,
    codec: Codec,
    enabled: bool,
) {
    let mut keeper = Keeper {
        kept,
        unrecorded: Vec::new(),
        failing: false,
        queue: None,
    };
    if !enabled {
        return keeper.run(commands).await;
    }
    let (queue, jobs) = unbounded_channel();
    keeper.queue = Some(queue);
    let files = keeper.kept.iter();
    let mut filler = Filler {
        history,
        files: files
            .map(|(&category, kept)| (category, kept.files.clone()))
            .collect(),
        codec,
        jobs: VecDeque::new(),
    };
    filler.requeue();
    tokio::select! {
        biased;
        () = keeper.run(commands) => {}
        () = filler.run(jobs) => {}
    }
}

/// Writes what the recorder sends, in the order it was sent.
struct Keeper {
    kept: BTreeMap<Category, Kept>,
    /// Gaps not on disk yet, because writing them failed.
    unrecorded: Vec<GapRecord>,
    /// Whether the last write failed, which is reported once.
    failing: bool,
    /// Where recorded gaps go to be filled, if they are to be.
    queue: Option<UnboundedSender<GapRecord>>,
}

impl Keeper {
    /// Until the recorder is done, and all it sent is written.
    async fn run(mut self, mut commands: UnboundedReceiver<Command>) {
        while let Some(command) = commands.recv().await {
            let written = self.take(command);
            if let Err(error) = &written
                && !self.failing
            {
                eprintln!("Bitget: cannot keep trade gaps and watermarks: {error:#}");
            }
            self.failing = written.is_err();
        }
    }

    fn take(&mut self, command: Command) -> Result<()> {
        match command {
            Command::Gap(mut gap) => {
                if self.queue.is_none() {
                    gap.error = Some("trade backfill is off".to_owned());
                }
                report(&gap);
                self.unrecorded.push(gap);
                self.record_gaps()
            }
            Command::Save(category, moved) => {
                if let Some(kept) = self.kept.get_mut(&category) {
                    kept.watermarks.extend(moved);
                }
                // The old watermark is all that tells of a gap not recorded.
                self.record_gaps()?;
                match self.kept.get(&category) {
                    Some(kept) => kept.files.save_watermarks(&kept.watermarks),
                    None => Ok(()),
                }
            }
        }
    }

    fn record_gaps(&mut self) -> Result<()> {
        while let Some(gap) = self.unrecorded.first_mut() {
            if let Some(kept) = self.kept.get(&gap.category) {
                gap.updated_at_ns = now_timestamp_ns()?;
                kept.files.append_gap(gap)?;
            }
            let gap = self.unrecorded.remove(0);
            if let Some(queue) = &self.queue {
                let _ = queue.send(gap);
            }
        }
        Ok(())
    }
}

/// Fills the gaps recorded, a page of trades at a time.
struct Filler {
    history: TradeHistory,
    files: BTreeMap<Category, BackfillFiles>,
    codec: Codec,
    /// Whose turn is next first.
    jobs: VecDeque<Job>,
}

/// A gap to fill.
struct Job {
    record: GapRecord,
    walk: Option<Walk>,
    ready: Instant,
    /// Requests that failed since one did not.
    failures: u32,
    /// Walks that reached their end without closing the gap.
    walks: u32,
}

impl Job {
    fn new(record: GapRecord, ready: Instant) -> Self {
        Self {
            record,
            walk: None,
            ready,
            failures: 0,
            walks: 0,
        }
    }
}

/// How a job stands after its turn.
#[derive(Debug)]
enum Turn {
    /// There is more to read.
    Unfinished,
    Closed,
    /// Not closed, for this reason; `again` if it may be later.
    Open {
        reason: &'static str,
        again: bool,
    },
}

impl Filler {
    /// Queue the gaps earlier runs left open.
    fn requeue(&mut self) {
        for (category, files) in &self.files {
            let since_ns = now_timestamp_ns().unwrap_or_default() - HISTORY_NS;
            match files.open_gaps(since_ns) {
                Ok(gaps) => self.jobs.extend(
                    gaps.into_iter()
                        .filter(|record| record.gap.first_trade_ns > since_ns)
                        .map(|record| Job::new(record, Instant::now() + SETTLE)),
                ),
                Err(error) => eprintln!(
                    "Bitget {}: cannot tell what trade gaps are open: {error:#}",
                    category.as_str()
                ),
            }
        }
    }

    /// Fill gaps until dropped.
    async fn run(mut self, mut queue: UnboundedReceiver<GapRecord>) {
        loop {
            while let Ok(record) = queue.try_recv() {
                self.jobs
                    .push_back(Job::new(record, Instant::now() + SETTLE));
            }
            let now = Instant::now();
            let ready = self.jobs.iter().position(|job| job.ready <= now);
            if let Some(mut job) = ready.and_then(|index| self.jobs.remove(index)) {
                let turn = self.turn(&mut job).await;
                if self.note(&mut job, turn) {
                    self.jobs.push_back(job);
                }
                continue;
            }
            let next = self.jobs.iter().map(|job| job.ready).min();
            let wait = async {
                match next {
                    Some(ready) => tokio::time::sleep_until(ready).await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                queued = queue.recv() => match queued {
                    Some(record) => self.jobs.push_back(Job::new(record, Instant::now() + SETTLE)),
                    None => return,
                },
                () = wait => {}
            }
        }
    }

    /// Read one page of a gap's trades, and write them once there are enough.
    async fn turn(&mut self, job: &mut Job) -> Result<Turn> {
        let files = self
            .files
            .get(&job.record.category)
            .context("no files for the gap's category")?
            .clone();
        if job.record.gap.restart.is_some() {
            let (archive, mut record) = (files.clone(), job.record.clone());
            let settle = move || {
                archive.settle_restart(&record.venue_symbol, &mut record.gap)?;
                Ok(record)
            };
            job.record = in_background(settle).await?;
            keep(&files, &mut job.record);
        }
        let walk = match &mut job.walk {
            Some(walk) => walk,
            none => none.insert(Walk::new(&job.record.gap)?),
        };
        if walk.end.is_none() {
            match walk.range(now_timestamp_ns()?) {
                Some(range) => {
                    let request = PageRequest {
                        category: job.record.category,
                        symbol: &job.record.venue_symbol,
                        start_ns: range.start_ns,
                        end_ns: walk.end_ns,
                        before: walk.before,
                    };
                    let page = self.history.page(&request).await?;
                    walk.take(page, &range)?;
                }
                None => walk.end = Some(End::Expired),
            }
            job.failures = 0;
        }
        if walk.batch.len() >= TRADES_PER_FILE || (walk.end.is_some() && !walk.batch.is_empty()) {
            let trades: Vec<_> = walk.batch.iter().rev().cloned().collect();
            let (record, codec) = (job.record.clone(), self.codec);
            let write = move || files.write_trades(&record, trades, codec, now_timestamp_ns()?);
            in_background(write).await?;
            walk.written += walk.batch.len() as u64;
            walk.batch.clear();
            let backfilled = &mut job.record.backfilled;
            *backfilled = walk.written.max(*backfilled);
        }
        Ok(walk.outcome())
    }

    /// Record how a job's turn went. True if it has another.
    fn note(&self, job: &mut Job, turn: Result<Turn>) -> bool {
        let (error, again) = match turn {
            Ok(Turn::Unfinished) => return true,
            Ok(Turn::Closed) => (None, false),
            Ok(Turn::Open { reason, again }) => {
                job.walk = None;
                job.walks += 1;
                (Some(reason.to_owned()), again)
            }
            Err(error) => {
                job.failures += 1;
                (Some(format!("{error:#}")), true)
            }
        };
        job.ready = Instant::now() + retry_delay(job.failures + job.walks);
        let closed = error.is_none();
        // The same failure again is no news.
        if closed || job.record.error != error {
            job.record.closed = closed;
            job.record.error = error;
            if let Some(files) = self.files.get(&job.record.category) {
                keep(files, &mut job.record);
            }
            report(&job.record);
        }
        again
    }
}

/// Add how a gap now stands to its record. Lost, the gap is only filled again
/// by the next run, which finds what is there already.
fn keep(files: &BackfillFiles, record: &mut GapRecord) {
    let appended = now_timestamp_ns().and_then(|now_ns| {
        record.updated_at_ns = now_ns;
        files.append_gap(record)
    });
    if let Err(error) = appended {
        eprintln!("Bitget: {error:#}");
    }
}

/// Print a gap for whoever reads the log, or a program that does.
fn report(record: &GapRecord) {
    eprintln!("{}", json!({"event": "bitget_trade_gap", "record": record}));
}

/// Do something slow on another thread, so that the watermarks and gaps sent
/// meanwhile are still written.
async fn in_background<T: Send + 'static>(
    work: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    tokio::task::spawn_blocking(work)
        .await
        .context("the trade backfill failed")?
}

fn retry_delay(failures: u32) -> Duration {
    let doublings = failures.saturating_sub(1).min(16);
    (RETRY_DELAY * (1 << doublings)).min(MAX_RETRY_DELAY)
}

/// A gap's trades read from the history, newest first, from the first trade
/// recorded after it back to the last one before.
#[derive(Debug)]
struct Walk {
    /// The last trade's number, if there was one.
    last: Option<u64>,
    since_ns: i64,
    first: u64,
    /// The end of the range being read.
    end_ns: i64,
    /// The oldest trade read.
    before: Option<u64>,
    saw_first: bool,
    /// Trades in the gap, newest first, not written yet.
    batch: Vec<HistoryTrade>,
    written: u64,
    /// `None` while there is more to read.
    end: Option<End>,
}

/// Where a walk ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum End {
    /// At the last trade recorded, or when recording began.
    Reached,
    /// Past it, or at the start of the range, without seeing it.
    Missed,
    /// Where Bitget's history begins.
    Expired,
}

/// What one request covers.
struct Range {
    start_ns: i64,
    /// Whether nothing older is needed.
    whole: bool,
    /// Whether something older is, but Bitget no longer has it.
    expired: bool,
}

impl Walk {
    fn new(gap: &TradeGap) -> Result<Self> {
        let last = gap.last_trade_id.as_deref().map(trade_number);
        let (last, first) = (last.transpose()?, trade_number(&gap.first_trade_id)?);
        // Sent some it already had, the recorder missed nothing.
        let overlap = last.is_some_and(|last| last >= first);
        Ok(Self {
            last,
            since_ns: gap.since_ns,
            first,
            end_ns: gap.first_trade_ns.saturating_add(RANGE_MARGIN_NS),
            before: None,
            saw_first: overlap,
            batch: Vec::new(),
            written: 0,
            end: overlap.then_some(End::Reached),
        })
    }

    /// What to ask for next. `None` once Bitget no longer has any of it.
    fn range(&self, now_ns: i64) -> Option<Range> {
        let wanted_ns = self.since_ns.saturating_sub(RANGE_MARGIN_NS);
        let oldest_ns = wanted_ns.max(now_ns.saturating_sub(HISTORY_NS));
        let start_ns = oldest_ns.max(self.end_ns.saturating_sub(MAX_RANGE_NS));
        (start_ns < self.end_ns).then_some(Range {
            start_ns,
            whole: start_ns == wanted_ns,
            expired: start_ns == oldest_ns && oldest_ns > wanted_ns,
        })
    }

    /// Take in the page `range` gave.
    fn take(&mut self, page: Vec<HistoryTrade>, range: &Range) -> Result<()> {
        if page.is_empty() {
            if range.expired {
                self.end = Some(End::Expired);
            } else if range.whole {
                // Without a last trade there is none to see.
                self.end = Some(match self.last {
                    Some(_) => End::Missed,
                    None => End::Reached,
                });
            } else {
                self.end_ns = range.start_ns.saturating_add(RANGE_OVERLAP_NS);
            }
            return Ok(());
        }
        let mut before = self.before;
        for trade in &page {
            if before.is_some_and(|before| trade.number >= before) {
                bail!(
                    "Bitget's trade history is out of order at {}",
                    trade.trade_id
                );
            }
            before = Some(trade.number);
        }
        self.before = before;
        for trade in page {
            let reached = match self.last {
                Some(last) if trade.number < last => Some(End::Missed),
                Some(last) if trade.number == last => Some(End::Reached),
                None if trade.timestamp_ns < self.since_ns => Some(End::Reached),
                _ => None,
            };
            if reached.is_some() {
                self.end = reached;
                break;
            }
            if trade.number < self.first {
                self.batch.push(trade);
            } else if trade.number == self.first {
                self.saw_first = true;
            }
        }
        Ok(())
    }

    fn outcome(&self) -> Turn {
        let open = |reason, again| Turn::Open { reason, again };
        match self.end {
            None => Turn::Unfinished,
            Some(End::Expired) => {
                open("Bitget's trade history no longer goes back that far", false)
            }
            Some(_) if !self.saw_first => {
                open("the first trade after the gap is not in the history", true)
            }
            Some(End::Missed) => open("the last trade before the gap is not in the history", true),
            Some(End::Reached) => Turn::Closed,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::avro_files::DAY_NS;

    const MS: i64 = 1_000_000;

    fn walk(last: Option<&str>, since_ns: i64, first_ns: i64) -> Walk {
        Walk::new(&TradeGap {
            lost_at_ns: 0,
            restored_at_ns: 0,
            reason: "reset".to_owned(),
            last_trade_id: last.map(str::to_owned),
            since_ns,
            first_trade_id: "100".to_owned(),
            first_trade_ns: first_ns,
            restart: None,
        })
        .unwrap()
    }

    /// Trades of these numbers, one a millisecond.
    fn page(numbers: impl IntoIterator<Item = u64>) -> Vec<HistoryTrade> {
        let trade = |number: u64| HistoryTrade {
            number,
            trade_id: number.to_string(),
            timestamp_ns: number as i64 * MS,
            side: monte_core::Side::Buy,
            price: 1.0,
            size: 1.0,
        };
        numbers.into_iter().map(trade).collect()
    }

    /// Take in pages until the walk ends: whether it closed the gap, and the
    /// trades it found.
    fn read(mut walk: Walk, pages: Vec<Vec<HistoryTrade>>) -> (String, Vec<u64>) {
        for page in pages {
            let range = walk.range(walk.end_ns).unwrap();
            walk.take(page, &range).unwrap();
        }
        let numbers = walk.batch.iter().map(|trade| trade.number).collect();
        (format!("{:?}", walk.outcome()), numbers)
    }

    /// Only seeing both trades around the gap closes it.
    #[test]
    fn a_gap_is_closed_by_the_trades_around_it() {
        let gap = |last| walk(last, 90 * MS, 100 * MS);
        let missing = |outcome: &str, what: &str| {
            assert!(outcome.contains(what), "{outcome}");
            assert!(outcome.contains("again: true"), "{outcome}");
        };
        let (outcome, found) = read(
            gap(Some("90")),
            vec![page((96..=103).rev()), page((85..=95).rev())],
        );
        assert_eq!(outcome, "Closed");
        assert_eq!(found, (91..=99).rev().collect::<Vec<_>>());

        let (outcome, found) = read(gap(Some("90")), vec![page([101, 100, 95, 89])]);
        missing(&outcome, "the last trade");
        assert_eq!(found, [95], "what there is, is kept");
        let (outcome, _) = read(gap(Some("90")), vec![page([101, 100, 95]), Vec::new()]);
        missing(&outcome, "the last trade");
        let (outcome, _) = read(gap(Some("90")), vec![page([99, 90])]);
        missing(&outcome, "the first trade");
        let (outcome, _) = read(gap(None), vec![Vec::new()]);
        missing(&outcome, "the first trade");
        let (outcome, _) = read(gap(Some("90")), vec![page([100, 95])]);
        assert_eq!(outcome, "Unfinished");

        // Without a trade before it, all since recording began are missing.
        let (outcome, found) = read(gap(None), vec![page([100, 91, 90, 89])]);
        assert_eq!((outcome.as_str(), found), ("Closed", vec![91, 90]));
        let (outcome, _) = read(gap(None), vec![page([100, 91]), Vec::new()]);
        assert_eq!(outcome, "Closed");

        // The venue sent trades again that were recorded already.
        let (outcome, found) = read(gap(Some("100")), Vec::new());
        assert_eq!((outcome.as_str(), found), ("Closed", Vec::new()));
    }

    #[test]
    fn a_history_out_of_order_is_an_error() {
        for pages in [vec![page([99, 99])], vec![page([99, 95]), page([95, 94])]] {
            let mut walk = walk(Some("90"), 90 * MS, 100 * MS);
            let range = walk.range(walk.end_ns).unwrap();
            let read = pages
                .into_iter()
                .try_for_each(|page| walk.take(page, &range));
            assert!(read.is_err());
        }
    }

    /// A long gap is read a range at a time, each overlapping the one before.
    /// What Bitget no longer has leaves it open for good.
    #[test]
    fn a_long_gap_is_read_in_ranges() {
        let first_ns = 200 * DAY_NS;
        let mut long = walk(Some("90"), first_ns - 14 * DAY_NS, first_ns);
        long.take(page([100]), &long.range(first_ns).unwrap())
            .unwrap();
        let mut ranges = Vec::new();
        while long.end.is_none() {
            let range = long.range(first_ns).unwrap();
            assert!(long.end_ns - range.start_ns <= MAX_RANGE_NS);
            ranges.push((range.start_ns, long.end_ns));
            long.take(Vec::new(), &range).unwrap();
        }
        assert_eq!(ranges.len(), 3);
        assert_eq!(ranges[0].1, first_ns + RANGE_MARGIN_NS);
        for pair in ranges.windows(2) {
            assert_eq!(pair[1].1, pair[0].0 + RANGE_OVERLAP_NS);
        }
        assert_eq!(ranges[2].0, first_ns - 14 * DAY_NS - RANGE_MARGIN_NS);
        assert_eq!(long.end, Some(End::Missed));

        let mut old = walk(Some("90"), first_ns - 5 * DAY_NS, first_ns);
        let now_ns = first_ns + HISTORY_NS - DAY_NS;
        let range = old.range(now_ns).unwrap();
        assert_eq!(range.start_ns, first_ns - DAY_NS);
        old.take(page([100, 95]), &range).unwrap();
        old.take(Vec::new(), &range).unwrap();
        assert!(matches!(old.outcome(), Turn::Open { again: false, .. }));
        assert!(old.range(now_ns + 2 * DAY_NS).is_none());
    }

    #[test]
    fn retries_wait_longer_each_time() {
        let delays = [1, 2, 3, 100].map(retry_delay);
        let doubled = [1, 2, 4].map(|times| RETRY_DELAY * times);
        assert_eq!(delays[..3], doubled);
        assert_eq!(delays[3], (RETRY_DELAY * (1 << 16)).min(MAX_RETRY_DELAY));
    }
}
