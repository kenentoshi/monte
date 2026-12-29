//! The recorder's USD-M `@depth@0ms` lane end to end, short of the socket:
//! frames go through `CategoryApp::handle_text`, archive rows through replay,
//! and every book a consumer holds, live and in replay, is checked against
//! the venue's book as of the update id it claims.

use super::super::depth_snapshot::{self, DepthSnapshot, SnapshotFetcher};
use super::super::MarketRuntime;
use super::*;
use crate::background_avro_writer::{BackgroundAvroWriter, BackgroundAvroWriterBackend};
use crate::live_publish::{BestEffortNatsPublisher, LiveBatcher, LiveEnvelopeHeader};
use crate::local_book::LocalBook;
use crate::replay::binance_book::BinanceBookState;
use apache_avro::{Codec, Schema, types::Value};
use monte_engine::{LevelUpdate, MarketDataUpdatePayload, SnapshotUpdate};
use serde_json::json;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc::unbounded_channel;

const SYMBOL: &str = "BTCUSDT";
const MS: i64 = 1_000_000;
const SECOND: i64 = 1_000 * MS;

type Image = (Vec<Level>, Vec<Level>);
type Rows = Arc<Mutex<Vec<Value>>>;

/// A writer backend that keeps the rows it is given.
struct Keep(Rows);

impl BackgroundAvroWriterBackend for Keep {
    fn append(&mut self, _timestamp_ns: i64, value: Value) -> Result<()> {
        self.0.lock().unwrap().push(value);
        Ok(())
    }

    fn close(&mut self) -> Result<()> {
        Ok(())
    }

    fn close_expired(&mut self, _now_ns: i64) -> Result<()> {
        Ok(())
    }
}

fn schema() -> &'static Schema {
    Box::leak(Box::new(
        Schema::parse_str(include_str!("../../schemas/binance_market_event.avsc")).unwrap(),
    ))
}

/// A USD-M BTCUSDT recorder in `diff` mode with `@depth@0ms`, keeping its
/// archive rows in memory and taking its REST snapshots from the test.
struct Recorder {
    app: CategoryApp,
    rows: Rows,
    /// Wall-clock time after the snapshot is accepted: frames are received
    /// at this plus their arrival time.
    base_ns: i64,
    /// The consumer book after each receive time, as live envelopes leave it.
    live: BTreeMap<i64, Image>,
}

impl Recorder {
    fn new() -> Self {
        let rows = Rows::default();
        let publisher = BestEffortNatsPublisher::disabled();
        let market = MarketRuntime {
            live: LiveBatcher::new(
                publisher.clone(),
                LiveEnvelopeHeader::for_market(
                    monte_venues::binance::VENUE,
                    "BTCUSDTP",
                    Some("usdm"),
                    "test",
                ),
            ),
            book_state: BinanceBookState::default(),
            snapshot_limit: 1_000,
            writer: BackgroundAvroWriter::spawn("test writer", "test-writer", Keep(rows.clone()))
                .unwrap(),
        };
        let mut diff_book = DiffBook::for_stream(BookStream::Diff, BinanceCategory::Usdm).unwrap();
        // Snapshots come from `Recorder::snapshot`, never REST.
        assert!(diff_book.request.start());
        let (snapshot_sender, _) = unbounded_channel();
        let app = CategoryApp {
            category: BinanceCategory::Usdm,
            ws_url: String::new(),
            base_ws_url: String::new(),
            run_seconds: None,
            schema: schema(),
            book_stream: BookStream::Diff,
            depth_levels: 20,
            depth_interval: "100ms".to_string(),
            book_ticker: false,
            usdm_fast_depth: true,
            spot_sbe: false,
            sbe_api_key: None,
            markets: HashMap::from([(SYMBOL.to_string(), market)]),
            diff_books: HashMap::from([(SYMBOL.to_string(), diff_book)]),
            fetcher: SnapshotFetcher::new(
                depth_snapshot::http_client().unwrap(),
                String::new(),
                VENUE,
                true,
                1_000,
                snapshot_sender,
            ),
            snapshot_results: None,
            min_event_timestamp_ns: 0,
            subscription_request_id: 0,
            publisher,
            publisher_session_id: "test".to_string(),
            reported_unknown_fields: HashSet::new(),
            book_ticker_frames: 0,
            fast_depth_frames: 0,
        };
        Self {
            app,
            rows,
            base_ns: now_timestamp_ns().unwrap() + 10 * SECOND,
            live: BTreeMap::new(),
        }
    }

    fn diff_book(&self) -> &DiffBook {
        &self.app.diff_books[SYMBOL]
    }

    fn tracker(&self) -> &FastDepthTracker<BinanceEvent> {
        &self.diff_book().fast_depth
    }

    fn book_state(&self) -> &BinanceBookState {
        &self.app.markets[SYMBOL].book_state
    }

    fn received_ns(&self, arrival_ms: i64) -> i64 {
        self.base_ns + arrival_ms * MS
    }

    /// Receive `frame` at its arrival time.
    fn receive(&mut self, frame: &Frame) {
        let received_ns = self.received_ns(frame.arrival_ms);
        let text = frame.text(self.base_ns / MS);
        self.app.handle_text(&text, received_ns).unwrap();
        self.live
            .insert(received_ns, self.book_state().consumer_image());
    }

    /// Accept a REST snapshot of `image` at `last_update_id`.
    fn snapshot(&mut self, last_update_id: i64, (bids, asks): Image) {
        self.app
            .handle_depth_snapshot(SnapshotResult {
                symbol: SYMBOL.to_string(),
                snapshot: Ok(DepthSnapshot {
                    last_update_id,
                    event_time_ms: None,
                    transaction_time_ms: None,
                    bids,
                    asks,
                }),
            })
            .unwrap();
        let diff_book = self.app.diff_books.get_mut(SYMBOL).unwrap();
        assert!(diff_book.request.start());
        let accepted_ns = diff_book.last_book_received_ns.unwrap();
        assert!(accepted_ns < self.base_ns);
        self.live
            .insert(accepted_ns, self.book_state().consumer_image());
    }

    /// Check that the consumer book is `book_at` the update id it claims to
    /// hold, uncrossed, and return that id; `None` while unseeded.
    fn check(&self, book_at: impl Fn(i64) -> Image) -> Option<i64> {
        let state = self.book_state();
        let at = state.latest_update_id()?;
        let image = state.consumer_image();
        assert_eq!(image, book_at(at), "consumer book at u={at}");
        if let (Some(bid), Some(ask)) = (image.0.first(), image.1.first()) {
            assert!(bid.price < ask.price, "crossed at u={at}: {image:?}");
        }
        Some(at)
    }

    /// Close the archive: its rows, in order.
    fn finish(mut self) -> (Vec<Value>, BTreeMap<i64, Image>) {
        self.app.flush_live().unwrap();
        self.app.close_writers().unwrap();
        let rows = std::mem::take(&mut *self.rows.lock().unwrap());
        (rows, self.live)
    }
}

/// One `@depth` frame: `(previous, last]` with `first` as `U`.
#[derive(Clone, Debug)]
struct Frame {
    fast: bool,
    arrival_ms: i64,
    first: i64,
    last: i64,
    previous: i64,
    changes: Vec<LevelChange>,
}

impl Frame {
    fn text(&self, base_ms: i64) -> String {
        let side = |side: Side| {
            self.changes
                .iter()
                .filter(|change| change.side == side)
                .map(|change| [change.price.to_string(), change.size.to_string()])
                .collect::<Vec<_>>()
        };
        let stream = if self.fast {
            "depth@0ms"
        } else {
            "depth@100ms"
        };
        let venue_ms = base_ms + self.arrival_ms - 1;
        json!({
            "stream": format!("btcusdt@{stream}"),
            "data": {
                "e": "depthUpdate", "E": venue_ms, "T": venue_ms, "s": SYMBOL,
                "U": self.first, "u": self.last, "pu": self.previous,
                "b": side(Side::Buy), "a": side(Side::Sell)
            }
        })
        .to_string()
    }
}

/// Each update's changes folded into one diff: the last quantity of each
/// level, bids then asks.
fn fold<'a>(updates: impl IntoIterator<Item = &'a [LevelChange]>) -> Vec<LevelChange> {
    let mut levels = BTreeMap::new();
    for changes in updates {
        for change in changes {
            levels.insert(
                (change.side == Side::Sell, change.price.to_bits()),
                change.clone(),
            );
        }
    }
    levels.into_values().collect()
}

fn bid(price: f64, size: f64) -> LevelChange {
    LevelChange {
        side: Side::Buy,
        price,
        size,
    }
}

fn ask(price: f64, size: f64) -> LevelChange {
    LevelChange {
        side: Side::Sell,
        price,
        size,
    }
}

/// A small book whose update `i` (from 101) sets the bid at
/// `90 + i % 5` to `i`, for hand-written scenarios.
struct Ladder;

impl Ladder {
    const SNAPSHOT_U: i64 = 100;

    fn update(id: i64) -> Vec<LevelChange> {
        vec![bid(90.0 + (id % 5) as f64, id as f64)]
    }

    fn book_at(id: i64) -> Image {
        let mut book = LocalBook::default();
        book.apply(&[
            bid(90.0, 1.0),
            bid(91.0, 1.0),
            bid(92.0, 1.0),
            bid(93.0, 1.0),
            bid(94.0, 1.0),
            ask(101.0, 6.0),
            ask(102.0, 7.0),
        ]);
        for update in 1..=id {
            book.apply(&Self::update(update));
        }
        book.image()
    }

    /// A frame of the updates in `(previous, last]`.
    fn frame(fast: bool, arrival_ms: i64, previous: i64, last: i64) -> Frame {
        let updates: Vec<_> = (previous + 1..=last).map(Self::update).collect();
        Frame {
            fast,
            arrival_ms,
            first: previous + 1,
            last,
            previous,
            changes: fold(updates.iter().map(Vec::as_slice)),
        }
    }

    /// A recorder in sync at `Ladder::SNAPSHOT_U`, then at `canonical_u` after
    /// the first canonical diff.
    fn synced(canonical_u: i64) -> Recorder {
        let mut recorder = Recorder::new();
        // `U` is the snapshot's id: the diff bridges it.
        recorder.receive(&Self::frame(false, 0, Self::SNAPSHOT_U - 1, canonical_u));
        recorder.snapshot(Self::SNAPSHOT_U, Self::book_at(Self::SNAPSHOT_U));
        assert_eq!(recorder.check(Self::book_at), Some(canonical_u));
        recorder
    }
}

/// `(event type, fast, u, received at, venue time)` of each archive row.
fn row_summary(rows: &[Value]) -> Vec<(String, bool, Option<i64>, i64, i64)> {
    let field = |row: &'_ Value, name: &str| -> Value {
        let Value::Record(fields) = row else {
            panic!("not a record: {row:?}");
        };
        fields
            .iter()
            .find(|(field, _)| field == name)
            .unwrap()
            .1
            .clone()
    };
    fn long(value: &Value) -> Option<i64> {
        match value {
            Value::Long(value) => Some(*value),
            Value::Union(_, inner) => long(inner),
            _ => None,
        }
    }
    rows.iter()
        .map(|row| {
            let Value::Enum(_, event_type) = field(row, "eventType") else {
                panic!("no event type");
            };
            let fast = matches!(
                field(row, "fastDepth"),
                Value::Union(_, inner) if *inner == Value::Boolean(true)
            );
            (
                event_type,
                fast,
                long(&field(row, "sourceSequence")),
                long(&field(row, "receivedTimestampNs")).unwrap(),
                long(&field(row, "timestampNs")).unwrap(),
            )
        })
        .collect()
}

/// Replay `rows` as `replay::binance` does: the book after each receive time.
fn replayed_books(rows: &[Value]) -> Vec<(i64, Image)> {
    let mut writer = apache_avro::Writer::with_codec(schema(), Vec::new(), Codec::Null);
    for row in rows {
        writer.append(row.clone()).unwrap();
    }
    let dir = std::env::temp_dir().join(format!(
        "binance-fast-depth-{}-{}",
        std::process::id(),
        now_timestamp_ns().unwrap()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("events.avro");
    std::fs::write(&path, writer.into_inner().unwrap()).unwrap();
    let updates = crate::replay::replay_binance_archive_file(
        &path,
        &monte_core::InstrumentId::from("BINANCE.BTCUSDTP"),
    )
    .unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
    let mut book = LocalBook::default();
    let mut books: Vec<(i64, Image)> = Vec::new();
    for update in updates {
        match &update.payload {
            MarketDataUpdatePayload::Snapshot(SnapshotUpdate::BookSnapshot(snapshot)) => {
                let bids: Vec<_> = snapshot
                    .bids
                    .iter()
                    .map(|level| Level {
                        price: level.price,
                        size: level.quantity(),
                    })
                    .collect();
                let asks: Vec<_> = snapshot
                    .asks
                    .iter()
                    .map(|level| Level {
                        price: level.price,
                        size: level.quantity(),
                    })
                    .collect();
                book.reset(&bids, &asks);
            }
            MarketDataUpdatePayload::Level(LevelUpdate::MultiLevelBookUpdate(update)) => {
                let changes: Vec<_> = update
                    .updates
                    .iter()
                    .map(|level| LevelChange {
                        side: level.side,
                        price: level.price,
                        size: level.qty_after,
                    })
                    .collect();
                book.apply(&changes);
            }
            _ => continue,
        }
        let at = update.timestamp() as i64;
        match books.last_mut() {
            Some((last, image)) if *last == at => *image = book.image(),
            _ => books.push((at, book.image())),
        }
    }
    books
}

/// Replay must leave every packet's book as live envelopes left it.
fn assert_replay_matches_live(rows: &[Value], live: &BTreeMap<i64, Image>) -> usize {
    let books = replayed_books(rows);
    for (at, image) in &books {
        assert_eq!(Some(image), live.get(at), "replayed book at {at}");
    }
    books.len()
}

fn assert_rows_in_receive_order(rows: &[Value]) {
    let received: Vec<i64> = row_summary(rows).iter().map(|row| row.3).collect();
    assert!(
        received.windows(2).all(|pair| pair[0] <= pair[1]),
        "{received:?}"
    );
}

#[test]
fn fast_diffs_leading_a_new_book_go_out_with_the_canonical_diff_that_reaches_them() {
    // In sync at 102; the fast diffs through 108 arrived before the book.
    let mut recorder = Ladder::synced(102);
    let held = [
        Ladder::frame(true, 10, 108, 112),
        Ladder::frame(true, 20, 112, 115),
    ];
    for frame in &held {
        recorder.receive(frame);
        assert_eq!(recorder.check(Ladder::book_at), Some(102));
    }
    assert_eq!(
        recorder.tracker().held_ids(),
        [(Some(108), 112), (Some(112), 115)]
    );
    // The canonical diff to 110 lies inside the first held diff, which takes
    // a book at 110 on to 112.
    recorder.receive(&Ladder::frame(false, 30, 102, 110));
    assert_eq!(recorder.check(Ladder::book_at), Some(115));
    assert_eq!(recorder.tracker().linked_u(), Some(115));
    recorder.receive(&Ladder::frame(true, 40, 115, 118));
    assert_eq!(recorder.check(Ladder::book_at), Some(118));
    recorder.receive(&Ladder::frame(false, 50, 110, 115));
    assert_eq!(recorder.check(Ladder::book_at), Some(118));
    assert_eq!(recorder.tracker().totals(), (0, 1));

    let received = |ms| recorder.received_ns(ms);
    let (at_30, at_40, at_50) = (received(30), received(40), received(50));
    let base_ms = recorder.base_ns / MS;
    let venue = |ms| (base_ms + ms - 1) * MS;
    let (venue_10, venue_20) = (venue(10), venue(20));
    let (rows, live) = recorder.finish();
    let summary = row_summary(&rows);
    let l2 = |fast, u, at, venue| ("L2Update".to_string(), fast, Some(u), at, venue);
    // The snapshot and the diff it bridged, then the canonical diff to 110
    // and the held fast diffs after it in its receive time, each with its own
    // venue time.
    assert_eq!(summary[0].0, "Snapshot");
    assert_eq!(summary[1].2, Some(102));
    assert_eq!(
        summary[2..],
        [
            l2(false, 110, at_30, venue(30)),
            l2(true, 112, at_30, venue_10),
            l2(true, 115, at_30, venue_20),
            l2(true, 118, at_40, venue(40)),
            l2(false, 115, at_50, venue(50)),
        ]
    );
    assert_rows_in_receive_order(&rows);
    assert_replay_matches_live(&rows, &live);
}

#[test]
fn a_second_break_in_the_held_run_releases_only_what_follows_it() {
    let mut recorder = Ladder::synced(102);
    recorder.receive(&Ladder::frame(true, 10, 102, 104));
    assert_eq!(recorder.tracker().linked_u(), Some(104));
    // (104, 106] is lost, then (110, 112].
    for (ms, previous, last) in [
        (20, 106, 108),
        (30, 108, 110),
        (40, 112, 114),
        (50, 114, 116),
    ] {
        recorder.receive(&Ladder::frame(true, ms, previous, last));
        assert_eq!(recorder.check(Ladder::book_at), Some(104));
    }
    assert_eq!(
        recorder.tracker().held_ids(),
        [(Some(112), 114), (Some(114), 116)]
    );
    // Reaching into the dropped part of the run releases nothing.
    recorder.receive(&Ladder::frame(false, 60, 102, 109));
    assert_eq!(recorder.check(Ladder::book_at), Some(109));
    assert_eq!(recorder.tracker().linked_u(), None);
    recorder.receive(&Ladder::frame(false, 70, 109, 113));
    assert_eq!(recorder.check(Ladder::book_at), Some(116));
    assert_eq!(recorder.tracker().totals(), (2, 2));

    let at_70 = recorder.received_ns(70);
    let (rows, live) = recorder.finish();
    let fast: Vec<_> = row_summary(&rows)
        .into_iter()
        .filter(|row| row.1)
        .map(|row| (row.2.unwrap(), row.3 == at_70))
        .collect();
    assert_eq!(fast, [(104, false), (114, true), (116, true)]);
    assert_rows_in_receive_order(&rows);
    assert_replay_matches_live(&rows, &live);
}

#[test]
fn a_lost_canonical_diff_drops_the_held_run_with_the_book() {
    let mut recorder = Ladder::synced(102);
    recorder.receive(&Ladder::frame(true, 10, 102, 104));
    // (104, 106] is lost; these wait for the canonical book.
    recorder.receive(&Ladder::frame(true, 20, 106, 108));
    recorder.receive(&Ladder::frame(true, 30, 108, 110));
    assert_eq!(recorder.tracker().held_ids().len(), 2);
    // A canonical diff is lost too: the book is gone.
    recorder.receive(&Ladder::frame(false, 40, 104, 107));
    assert_eq!(recorder.check(Ladder::book_at), None);
    assert!(recorder.tracker().held_ids().is_empty());
    assert_eq!(recorder.tracker().linked_u(), None);
    // Fast diffs wait for no book.
    recorder.receive(&Ladder::frame(true, 50, 110, 111));
    assert!(recorder.tracker().held_ids().is_empty());
    // A new book at 107 that the held (108, 110] would continue, had it been
    // kept; the canonical diff to 109 then reaches into it.
    recorder.snapshot(107, Ladder::book_at(107));
    assert_eq!(recorder.check(Ladder::book_at), Some(107));
    recorder.receive(&Ladder::frame(false, 60, 107, 109));
    assert_eq!(recorder.check(Ladder::book_at), Some(109));
    assert_eq!(recorder.tracker().linked_u(), None);
    // The lane links to the new book from fast diffs received since.
    recorder.receive(&Ladder::frame(true, 70, 111, 113));
    recorder.receive(&Ladder::frame(false, 80, 109, 112));
    assert_eq!(recorder.check(Ladder::book_at), Some(113));

    let (rows, live) = recorder.finish();
    let summary = row_summary(&rows);
    let fast: Vec<_> = summary
        .iter()
        .filter(|row| row.1)
        .map(|row| row.2)
        .collect();
    assert_eq!(fast, [Some(104), Some(113)]);
    // The empty snapshot that unseeds consumers, then the new book.
    let snapshots: Vec<_> = summary
        .iter()
        .enumerate()
        .filter(|(_, row)| row.0 == "Snapshot")
        .map(|(index, row)| (index, row.2))
        .collect();
    assert_eq!(
        snapshots.iter().map(|s| s.1).collect::<Vec<_>>(),
        [Some(100), None, Some(107)]
    );
    // Snapshots are stamped with the wall clock, frames here with a clock
    // ahead of it, so receive order holds on either side of the new book.
    let new_book = snapshots[2].0;
    assert_rows_in_receive_order(&rows[..new_book]);
    assert_rows_in_receive_order(&rows[new_book..]);
    assert_replay_matches_live(&rows, &live);
}

/// A deterministic generator.
struct Lcg(u64);

impl Lcg {
    fn below(&mut self, bound: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) % bound
    }
}

/// A venue: a book updated every [`Venue::UPDATE_MS`], and the two depth
/// streams Binance cuts from it, in the order they reach the recorder.
struct Venue {
    /// The book after each update, by update id.
    books: BTreeMap<i64, Image>,
    frames: Vec<Frame>,
}

impl Venue {
    const FIRST_ID: i64 = 1_000;
    /// Update ids are not consecutive on USD-M.
    const ID_STEP: i64 = 7;
    const UPDATE_MS: i64 = 5;
    const CANONICAL_MS: i64 = 100;
    /// How far `@depth@100ms` trails `@depth@0ms`.
    const CANONICAL_LAG_MS: i64 = 70;

    /// `updates` updates of one to three levels each, on bids 99.0–99.9
    /// and asks 100.1–101.0, so the book never crosses. Fast diffs fold one
    /// to three updates each, so canonical diffs end both on a fast diff's
    /// `u` and inside one.
    fn new(seed: u64, updates: usize) -> Self {
        let mut rng = Lcg(seed);
        let mut book = LocalBook::default();
        for tick in 0..10 {
            book.apply(&[
                bid((990 + tick) as f64 / 10.0, 1.0),
                ask((1_001 + tick) as f64 / 10.0, 1.0),
            ]);
        }
        let mut books = BTreeMap::new();
        let mut steps = Vec::new();
        for step in 0..updates as i64 {
            let changes: Vec<_> = (0..=rng.below(3))
                .map(|_| {
                    let tick = rng.below(10) as f64;
                    let size = match rng.below(5) {
                        0 => 0.0,
                        _ => (1 + rng.below(50)) as f64 / 10.0,
                    };
                    if rng.below(2) == 0 {
                        bid((990.0 + tick) / 10.0, size)
                    } else {
                        ask((1_001.0 + tick) / 10.0, size)
                    }
                })
                .collect();
            book.apply(&changes);
            let id = Self::FIRST_ID + Self::ID_STEP * step;
            books.insert(id, book.image());
            steps.push((id, Self::UPDATE_MS * step, changes));
        }
        let frame = |fast, arrival_ms, previous, run: &[(i64, i64, Vec<LevelChange>)]| Frame {
            fast,
            arrival_ms,
            first: run[0].0,
            last: run[run.len() - 1].0,
            previous,
            changes: fold(run.iter().map(|step| step.2.as_slice())),
        };
        let mut frames = Vec::new();
        let (mut start, mut previous) = (0, Self::FIRST_ID - Self::ID_STEP);
        while start < steps.len() {
            let end = (start + 1 + rng.below(3) as usize).min(steps.len());
            let run = &steps[start..end];
            frames.push(frame(true, run[run.len() - 1].1 + 1, previous, run));
            previous = run[run.len() - 1].0;
            start = end;
        }
        let mut previous = Self::FIRST_ID - 1;
        for run in steps.chunk_by(|a, b| a.1 / Self::CANONICAL_MS == b.1 / Self::CANONICAL_MS) {
            let window_end = (run[0].1 / Self::CANONICAL_MS + 1) * Self::CANONICAL_MS;
            frames.push(frame(
                false,
                window_end + Self::CANONICAL_LAG_MS,
                previous,
                run,
            ));
            previous = run[run.len() - 1].0;
        }
        frames.sort_by_key(|frame| frame.arrival_ms);
        Self { books, frames }
    }

    fn book_at(&self, id: i64) -> Image {
        self.books[&id].clone()
    }

    /// Indexes of the fast frames arriving first at or after each of `ms`.
    fn fast_frames_at(&self, ms: &[i64]) -> Vec<usize> {
        ms.iter()
            .map(|&ms| {
                self.frames
                    .iter()
                    .position(|frame| frame.fast && frame.arrival_ms >= ms)
                    .unwrap()
            })
            .collect()
    }
}

/// What the recorder held after a frame.
struct Seen {
    index: usize,
    linked_u: Option<i64>,
    gaps: u64,
}

/// Run `venue` through a recorder that starts with the first canonical diff,
/// leaving out the fast frames at `lost`. After every frame the consumer book
/// must be the venue's book as of the update id it claims, and after every
/// canonical one the raw book must be the venue's at that diff's `u`.
fn record(venue: &Venue, lost: &[usize]) -> (Recorder, Vec<Seen>) {
    let mut recorder = Recorder::new();
    let book_at = |id| venue.book_at(id);
    let start = venue.frames.iter().position(|frame| !frame.fast).unwrap();
    recorder.receive(&venue.frames[start]);
    recorder.snapshot(Venue::FIRST_ID, venue.book_at(Venue::FIRST_ID));
    recorder.check(book_at);
    let mut seen = Vec::new();
    for (index, frame) in venue.frames.iter().enumerate().skip(start + 1) {
        if lost.contains(&index) {
            continue;
        }
        recorder.receive(frame);
        let at = recorder.check(book_at).unwrap();
        assert!(at >= frame.last || frame.fast, "behind the canonical book");
        if !frame.fast {
            assert_eq!(
                recorder.book_state().raw_book_image(),
                venue.book_at(frame.last),
                "raw book at canonical u={}",
                frame.last
            );
        }
        seen.push(Seen {
            index,
            linked_u: recorder.tracker().linked_u(),
            gaps: recorder.tracker().totals().0,
        });
    }
    (recorder, seen)
}

/// The fast lane as it was: a gap dropped every fast diff until the next
/// canonical diff re-anchored the lane at its own `u`.
#[derive(Default)]
struct DropAndReanchor {
    fast_u: Option<i64>,
    broken: bool,
    gaps: u64,
}

impl DropAndReanchor {
    fn fast(&mut self, canonical_u: i64, frame: &Frame) {
        if self.broken {
            return;
        }
        let expected = self.fast_u.unwrap_or(canonical_u);
        if frame.last <= expected {
            return;
        }
        if frame.previous != expected {
            self.broken = true;
            self.gaps += 1;
            return;
        }
        self.fast_u = Some(frame.last);
    }

    fn canonical(&mut self, canonical_u: i64) {
        if self.broken || self.fast_u.is_none_or(|fast_u| canonical_u >= fast_u) {
            self.fast_u = Some(canonical_u);
            self.broken = false;
        }
    }
}

#[test]
fn after_a_fast_gap_the_next_canonical_diff_brings_the_lane_back_for_good() {
    let venue = Venue::new(7, 1_200);
    let lost = venue.fast_frames_at(&[2_043]);
    let lost_u = venue.frames[lost[0]].last;
    let (recorder, seen) = record(&venue, &lost);
    // Leading the new book was no gap.
    let before: Vec<_> = seen.iter().filter(|seen| seen.index < lost[0]).collect();
    assert!(before.iter().all(|seen| seen.gaps == 0));
    assert!(before.last().unwrap().linked_u.is_some());
    // The next fast diff shows the gap. The canonical diff that first reaches
    // past the lost one links the lane at the newest fast diff received;
    // until then it is unlinked.
    let after = |index: usize, fast: bool, last: i64| {
        venue
            .frames
            .iter()
            .enumerate()
            .position(|(at, frame)| at > index && frame.fast == fast && frame.last >= last)
            .unwrap()
    };
    let shown = after(lost[0], true, lost_u);
    let bridge = after(lost[0], false, lost_u);
    assert!(shown < bridge);
    let newest_fast_u = |index: usize| {
        venue.frames[..=index]
            .iter()
            .rev()
            .find(|frame| frame.fast)
            .unwrap()
            .last
    };
    for seen in seen.iter().filter(|seen| seen.index >= shown) {
        if seen.index < bridge {
            assert_eq!(seen.linked_u, None, "frame {}", seen.index);
        } else {
            assert_eq!(
                seen.linked_u,
                Some(newest_fast_u(seen.index)),
                "frame {}",
                seen.index
            );
        }
        assert_eq!(seen.gaps, 1, "frame {}", seen.index);
    }
    // Twenty canonical periods after the bridge, and more, with no gap.
    let periods_after = venue.frames[bridge..]
        .iter()
        .filter(|frame| !frame.fast)
        .count();
    assert!(periods_after > 20, "{periods_after}");
    assert_eq!(recorder.tracker().totals().0, 1);

    // The old lane, on the same frames, re-anchors behind the live fast
    // stream on every canonical diff and breaks on the next fast one.
    let mut old = DropAndReanchor::default();
    let start = venue.frames.iter().position(|frame| !frame.fast).unwrap();
    let mut canonical_u = venue.frames[start].last;
    old.canonical(canonical_u);
    let mut gaps_after_bridge = Vec::new();
    for (index, frame) in venue.frames.iter().enumerate().skip(start + 1) {
        if lost.contains(&index) {
            continue;
        }
        if frame.fast {
            old.fast(canonical_u, frame);
        } else {
            canonical_u = frame.last;
            old.canonical(canonical_u);
            if index > bridge {
                gaps_after_bridge.push(old.gaps);
            }
        }
    }
    let twenty = gaps_after_bridge[20] - gaps_after_bridge[0];
    assert!(
        twenty >= 20,
        "the old lane broke {twenty} times in 20 periods"
    );

    let (rows, live) = recorder.finish();
    assert_rows_in_receive_order(&rows);
    assert!(assert_replay_matches_live(&rows, &live) > 100);
}

#[test]
fn bridged_fast_diffs_keep_the_consumer_book_the_venues_through_many_gaps() {
    let venue = Venue::new(11, 4_000);
    // Single losses, two in a row, and a second loss while a run is held.
    let lost = venue.fast_frames_at(&[
        1_003, 2_501, 2_506, 4_000, 4_031, 6_517, 8_800, 9_402, 9_450, 12_222, 15_000, 17_777,
    ]);
    let (recorder, seen) = record(&venue, &lost);
    // Eleven gaps, the two losses in a row being one. Two break a run
    // already held, which the same canonical diff bridges; with catching up
    // at the start, ten bridges.
    assert_eq!(recorder.tracker().totals(), (11, 10));
    // Linked again at the end, where the last canonical diff reaches the
    // last update, so the consumer book is the canonical book.
    let last = venue.frames.iter().map(|frame| frame.last).max().unwrap();
    assert!(seen.last().unwrap().linked_u.is_some());
    assert_eq!(recorder.book_state().latest_update_id(), Some(last));
    assert_eq!(recorder.book_state().consumer_image(), venue.book_at(last));
    assert_eq!(recorder.book_state().raw_book_image(), venue.book_at(last));

    let (rows, live) = recorder.finish();
    let summary = row_summary(&rows);
    let fast_rows = summary.iter().filter(|row| row.1).count();
    let fast_frames = venue.frames.iter().filter(|frame| frame.fast).count();
    assert!(
        fast_rows > fast_frames * 4 / 5,
        "{fast_rows} of {fast_frames}"
    );
    assert_rows_in_receive_order(&rows);
    assert!(assert_replay_matches_live(&rows, &live) > 1_000);
}
