//! The Bitget recorder's connections lost, refused an acknowledgement, or fed
//! a broken book, against a venue each test plays by hand.

use super::sbe::test_encode::encode_public_trade;
use super::tests::{books50, clear_the_minute_boundary, perp_app_of, published, trade};
use super::*;
use crate::recorder_websocket::RECONNECT_LIMIT_ENV;
use crate::test_env::{
    PlayedConnection, PlayedVenue, archived_rows, capturing_nats, frames, live_updates, until,
    with_recorder_env,
};
use serde_json::Value as JsonValue;
use std::path::Path;
use std::sync::Mutex;
use std::sync::atomic::Ordering;

/// Each `(topic, symbol)` a request names.
fn topics(request: &JsonValue) -> Vec<(String, String)> {
    let args = request["args"].as_array().unwrap().iter();
    let text = |value: &JsonValue| value.as_str().unwrap().to_owned();
    let mut topics: Vec<_> = args
        .map(|arg| (text(&arg["topic"]), text(&arg["symbol"])))
        .collect();
    topics.sort();
    topics
}

fn names(request: &JsonValue, topic: &str) -> bool {
    topics(request).iter().any(|(name, _)| name == topic)
}

pub(super) fn has_trades(request: &JsonValue) -> bool {
    names(request, "publicTrade")
}

pub(super) fn has_books(request: &JsonValue) -> bool {
    names(request, "books50")
}

/// Bitget's answer to a request: an acknowledgement of each topic subscribed.
pub(super) fn acknowledge(request: &JsonValue) -> Vec<JsonValue> {
    let args = request["args"].as_array().unwrap().iter();
    args.map(|arg| json!({"event": request["op"], "arg": arg}))
        .collect()
}

/// What a recorder left behind.
pub(super) struct Recorded {
    /// Every line it reported.
    reports: Vec<JsonValue>,
    rows: HashMap<String, Vec<JsonValue>>,
}

impl Recorded {
    pub(super) fn reports(&self, event: &str) -> Vec<&JsonValue> {
        let reports = self.reports.iter();
        reports.filter(|line| line["event"] == event).collect()
    }

    /// The IDs of the trades archived for `symbol`, in order.
    pub(super) fn trade_ids(&self, symbol: &str) -> Vec<&str> {
        let rows = self.rows[symbol].iter();
        rows.filter_map(|row| row["payload"]["tradeId"].as_str())
            .collect()
    }

    /// The book rows archived for `symbol`: the type of each, and `empty` for
    /// one that clears the book.
    fn books(&self, symbol: &str) -> Vec<&str> {
        let rows = self.rows[symbol].iter();
        rows.filter(|row| row["payload"]["tradeId"].is_null())
            .map(|row| match row["payload"]["bids"].as_array() {
                Some(bids) if bids.is_empty() => "empty",
                _ => row["eventType"].as_str().unwrap(),
            })
            .collect()
    }
}

/// Record `symbols` from `venue` until `script`, given what was published
/// live, has played it, then return what was recorded. The recorder must not
/// end by itself. Reconnects are left at their default.
fn record(
    name: &str,
    symbols: &[&str],
    books: Vec<BookChannel>,
    spread: TradeConnection,
    answer: impl Fn(&JsonValue) -> Vec<JsonValue> + Send + Sync + 'static,
    script: impl AsyncFnOnce(&mut PlayedVenue, &Mutex<Vec<Vec<u8>>>),
) -> Recorded {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (nats_url, payloads) = capturing_nats();
    let env = [
        ("MARKET_DATA_NATS_URL", Some(nats_url.as_str())),
        (RECONNECT_LIMIT_ENV, None),
    ];
    let mut recorded = None;
    with_recorder_env::<JsonValue>(name, &[], &env, |root| {
        let venue = runtime.block_on(PlayedVenue::open(answer));
        let app = |url: &str| {
            let symbols: Vec<String> = symbols.iter().map(|&symbol| symbol.to_owned()).collect();
            perp_app_of(root, url, &symbols, books, spread)
        };
        let script = async |venue: &mut PlayedVenue| script(venue, &payloads).await;
        recorded = Some(run_recorder(&runtime, root, venue, app, script));
    });
    recorded.unwrap()
}

/// Run the recorder `app` makes for `venue`'s URL, archiving under `root`,
/// until `script` has played the venue, then stop it as a shutdown does.
pub(super) fn run_recorder(
    runtime: &tokio::runtime::Runtime,
    root: &Path,
    mut venue: PlayedVenue,
    app: impl FnOnce(&str) -> CategoryApp,
    script: impl AsyncFnOnce(&mut PlayedVenue),
) -> Recorded {
    // The `/sbe` endpoint takes both binary data frames and text ones.
    let mut app = app(&format!("{}/sbe", venue.url));
    let failed = runtime.block_on(async {
        tokio::select! {
            ended = app.run_loop(false) => Some(ended),
            () = script(&mut venue) => None,
        }
    });
    assert!(failed.is_none(), "the recorder ended: {failed:?}");
    app.stop().unwrap();
    let rows = app.markets.keys().map(|symbol| {
        let dir = root.join("bitget/perp/events").join(symbol);
        (symbol.clone(), archived_rows(&dir))
    });
    Recorded {
        rows: rows.collect(),
        reports: std::mem::take(&mut app.reports),
    }
}

/// `count` contiguous trades of `symbol` from `first`, one frame each.
pub(super) fn trades(symbol: &str, first: usize, count: usize) -> Vec<Message> {
    frames((first..first + count).map(|id| trade(symbol, id)))
}

pub(super) fn ids(range: std::ops::RangeInclusive<usize>) -> Vec<String> {
    range.map(|id| id.to_string()).collect()
}

/// A connection the venue resets is replaced without the recorder ending,
/// whether or not trades have their own: the book is emptied, everything the
/// connection carried is subscribed again, and the new snapshot seeds it.
#[test]
fn bitget_reset_reconnects_in_process() {
    for spread in [TradeConnection::Shared, TradeConnection::Separate] {
        let recorded = record(
            "bitget_reset",
            &["BTCUSDT"],
            vec![BookChannel::Books50],
            spread,
            acknowledge,
            async |venue, payloads| {
                let published = |count| {
                    let done = move || live_updates(payloads, "BTCUSDTP") >= count;
                    until("BTCUSDT's updates", done)
                };
                let books = venue.connection(has_books).await;
                books.send(frames([books50("BTCUSDT", "snapshot", (0, 100), 2)]));
                published(1).await;
                let subscribed = topics(&books.first);
                books.reset();
                published(2).await;
                let books = venue.connection(has_books).await;
                assert_eq!(topics(&books.first), subscribed);
                books.send(frames([
                    // The end of the subscription lost: of no use.
                    books50("BTCUSDT", "update", (100, 101), 1),
                    books50("BTCUSDT", "snapshot", (0, 200), 2),
                    books50("BTCUSDT", "update", (200, 201), 3),
                ]));
                published(4).await;
                let connections = spread.lanes().len() + 1;
                assert_eq!(venue.connections.load(Ordering::SeqCst), connections);
            },
        );
        assert_eq!(
            recorded.books("BTCUSDT"),
            ["Snapshot", "empty", "Snapshot", "L2Update"],
            "{spread:?}"
        );
        let lost = recorded.reports("bitget_connection_lost");
        let restored = recorded.reports("bitget_connection_restored");
        assert_eq!((lost.len(), restored.len()), (1, 1), "{spread:?}");
        assert_eq!(lost[0]["connection"], restored[0]["connection"]);
        let reason = lost[0]["reason"].as_str().unwrap();
        assert!(reason.to_lowercase().contains("reset"), "{reason}");
        let at = |line: &JsonValue, field: &str| line[field].as_i64().unwrap();
        assert!(at(lost[0], "lost_at_ns") < at(restored[0], "restored_at_ns"));
    }
}

/// Trades go on being recorded, all of them and on the same connection, while
/// the book connection is reset and replaced.
#[test]
fn bitget_trade_lane_survives_book_reset() {
    let recorded = record(
        "bitget_book_reset",
        &["BTCUSDT"],
        vec![BookChannel::Books50],
        TradeConnection::Separate,
        acknowledge,
        async |venue, payloads| {
            let live = || live_updates(payloads, "BTCUSDTP");
            let trade_lane = venue.connection(has_trades).await;
            assert!(!has_books(&trade_lane.first));
            let books = venue.connection(has_books).await;
            assert!(!has_trades(&books.first));
            books.send(frames([books50("BTCUSDT", "snapshot", (0, 100), 2)]));
            trade_lane.send(trades("BTCUSDT", 1, 10));
            until("trades before the reset", || live() >= 11).await;
            // On the wire as the book connection goes, and while it is gone.
            trade_lane.send(trades("BTCUSDT", 11, 10));
            books.reset();
            for first in (21..=100).step_by(10) {
                trade_lane.send(trades("BTCUSDT", first, 10));
                tokio::time::sleep(Duration::from_millis(3)).await;
            }
            let books = venue.connection(has_books).await;
            books.send(frames([books50("BTCUSDT", "snapshot", (0, 200), 2)]));
            trade_lane.send(trades("BTCUSDT", 101, 10));
            until("everything", || live() >= 1 + 1 + 1 + 110).await;
            assert_eq!(venue.connections.load(Ordering::SeqCst), 3);
        },
    );
    assert_eq!(recorded.trade_ids("BTCUSDT"), ids(1..=110));
    assert_eq!(recorded.books("BTCUSDT"), ["Snapshot", "empty", "Snapshot"]);
    let lost = recorded.reports("bitget_connection_lost");
    assert_eq!(lost.len(), 1);
    assert_eq!(lost[0]["connection"], "books");
    assert!(recorded.reports("bitget_trades_lost").is_empty());
}

/// The IDs of the trades published live for `instrument`, in order. Asserts
/// that its envelopes are numbered without a gap.
pub(super) fn live_trade_ids(payloads: &Mutex<Vec<Vec<u8>>>, instrument: &str) -> Vec<String> {
    let mut envelopes = published(payloads);
    envelopes.retain(|envelope| envelope["instrument"] == instrument);
    let numbers = envelopes
        .iter()
        .map(|envelope| envelope["publisher_sequence"].as_u64().unwrap());
    assert!(numbers.eq(0..envelopes.len() as u64), "{envelopes:?}");
    let updates = envelopes
        .iter()
        .flat_map(|envelope| envelope["updates"].as_array().unwrap());
    updates
        .filter_map(|update| update["trade_id"].as_str().map(str::to_owned))
        .collect()
}

/// While the book connection stays down past the gate, trades are archived but
/// no longer published, so a consumer's feed goes silent and it cancels its
/// orders. Each market's go out again once its own book is seeded.
#[test]
fn bitget_book_outage_silences_live_trades_without_dropping_archive() {
    let mut live_ids = Vec::new();
    let recorded = record(
        "bitget_book_outage",
        &["BTCUSDT", "ETHUSDT"],
        vec![BookChannel::Books50],
        TradeConnection::Separate,
        acknowledge,
        async |venue, payloads| {
            let btc = || live_updates(payloads, "BTCUSDTP");
            let eth = || live_updates(payloads, "ETHUSDTP");
            let trade_lane = venue.connection(has_trades).await;
            let books = venue.connection(has_books).await;
            books.send(frames(
                ["BTCUSDT", "ETHUSDT"].map(|symbol| books50(symbol, "snapshot", (0, 100), 2)),
            ));
            trade_lane.send(trades("BTCUSDT", 1, 5));
            until("trades before the outage", || btc() >= 6 && eth() >= 1).await;

            venue.unreachable.store(true, Ordering::SeqCst);
            books.reset();
            until("the emptied books", || btc() >= 7 && eth() >= 2).await;
            trade_lane.send(trades("BTCUSDT", 6, 5));
            until("trades before the gate", || btc() >= 12).await;
            // Even one without updates would keep the feed from going silent.
            let envelopes = || {
                let published = published(payloads).into_iter();
                published
                    .filter(|envelope| envelope["instrument"] == "BTCUSDTP")
                    .count()
            };
            let before = envelopes();

            tokio::time::sleep(LIVE_TRADE_GATE_AFTER_BOOK_DOWN).await;
            trade_lane.send(trades("BTCUSDT", 11, 5));
            venue.unreachable.store(false, Ordering::SeqCst);
            let books = venue.connection(has_books).await;
            // Connected again, but only one of the markets has its book.
            books.send(frames([books50("ETHUSDT", "snapshot", (0, 200), 2)]));
            until("ETHUSDT's book", || eth() >= 3).await;
            // Read after them, so once it is out they have been handled.
            trade_lane.send(trades("BTCUSDT", 16, 5));
            trade_lane.send(trades("ETHUSDT", 1, 1));
            until("ETHUSDT's trade", || eth() >= 4).await;
            assert_eq!(btc(), 12, "no book, so no live trades");
            assert_eq!(envelopes(), before);

            books.send(frames([books50("BTCUSDT", "snapshot", (0, 200), 2)]));
            until("BTCUSDT's book", || btc() >= 13).await;
            trade_lane.send(trades("BTCUSDT", 21, 5));
            until("trades after the outage", || btc() >= 18).await;
            assert_eq!(venue.connections.load(Ordering::SeqCst), 3);
            live_ids = live_trade_ids(payloads, "BTCUSDTP");
        },
    );
    assert_eq!(live_ids, [ids(1..=10), ids(21..=25)].concat());
    assert_eq!(recorded.trade_ids("BTCUSDT"), ids(1..=25));
    assert_eq!(recorded.books("BTCUSDT"), ["Snapshot", "empty", "Snapshot"]);
    let rows = recorded.rows["BTCUSDT"].iter();
    let numbers = rows.map(|row| row["sequenceNumber"].as_i64().unwrap());
    assert!(numbers.is_sorted(), "archived out of order");
    assert!(recorded.reports("bitget_trades_lost").is_empty());
    assert_pause(&recorded, "11");
}

/// Assert that live trades paused and resumed once, for BTCUSDT alone, and
/// that both are reported with the receive time of the row archived then: that
/// of the trade `first_withheld`, and that of the book that ended it.
fn assert_pause(recorded: &Recorded, first_withheld: &str) {
    let rows = &recorded.rows["BTCUSDT"];
    let withheld = rows
        .iter()
        .position(|row| row["payload"]["tradeId"] == first_withheld)
        .unwrap();
    let book = rows[withheld..]
        .iter()
        .find(|row| row["eventType"] == "Snapshot")
        .unwrap();
    for (event, at, row) in [
        ("bitget_live_trades_paused", "paused_at_ns", &rows[withheld]),
        ("bitget_live_trades_resumed", "resumed_at_ns", book),
    ] {
        let line = json!({
            "event": event,
            "category": "perp",
            "symbol": "BTCUSDT",
            at: row["receivedTimestampNs"],
        });
        assert_eq!(recorded.reports(event), [&line]);
    }
}

/// An outage is as long as it lasts, however often the book connection comes
/// back without a book: losing it again does not put the gate off.
#[test]
fn bitget_book_lost_again_before_its_book_keeps_the_gate() {
    let mut live_ids = Vec::new();
    let recorded = record(
        "bitget_book_lost_again",
        &["BTCUSDT"],
        vec![BookChannel::Books50],
        TradeConnection::Separate,
        acknowledge,
        async |venue, payloads| {
            let live = || live_updates(payloads, "BTCUSDTP");
            let trade_lane = venue.connection(has_trades).await;
            let books = venue.connection(has_books).await;
            books.send(frames([books50("BTCUSDT", "snapshot", (0, 100), 2)]));
            until("the book", || live() >= 1).await;
            books.reset();
            until("the emptied book", || live() >= 2).await;
            let lost_at = Instant::now();
            let books = venue.connection(has_books).await;
            tokio::time::sleep_until(lost_at + LIVE_TRADE_GATE_AFTER_BOOK_DOWN * 6 / 10).await;
            books.reset();
            let books = venue.connection(has_books).await;
            tokio::time::sleep_until(lost_at + LIVE_TRADE_GATE_AFTER_BOOK_DOWN * 21 / 20).await;
            trade_lane.send(trades("BTCUSDT", 1, 1));
            // Long enough for it to go out, and short of a gate counted from
            // the second loss.
            tokio::time::sleep(LIVE_TRADE_GATE_AFTER_BOOK_DOWN / 10).await;
            books.send(frames([books50("BTCUSDT", "snapshot", (0, 200), 2)]));
            until("the new book", || live() >= 3).await;
            trade_lane.send(trades("BTCUSDT", 2, 1));
            until("a trade after the outage", || live() >= 4).await;
            live_ids = live_trade_ids(payloads, "BTCUSDTP");
        },
    );
    assert_eq!(recorded.reports("bitget_connection_lost").len(), 2);
    assert_eq!(live_ids, ["2"]);
    assert_eq!(recorded.trade_ids("BTCUSDT"), ids(1..=2));
    assert_pause(&recorded, "1");
}

/// A market whose book keeps breaking waits up to a minute for its rebuild,
/// with its connection up: its live trades stop at the same gate, whichever
/// connection they come on, and no other market's do.
#[test]
fn bitget_seq_gap_rebuild_wait_silences_live_trades() {
    for spread in [TradeConnection::Shared, TradeConnection::Separate] {
        let mut live_ids = Vec::new();
        let recorded = record(
            "bitget_seq_gap_gate",
            &["BTCUSDT", "ETHUSDT"],
            vec![BookChannel::Books50],
            spread,
            acknowledge,
            async |venue, payloads| {
                let btc = || live_updates(payloads, "BTCUSDTP");
                let eth = || live_updates(payloads, "ETHUSDTP");
                let mut books = venue.connection(has_books).await;
                let separate = match spread {
                    TradeConnection::Separate => Some(venue.connection(has_trades).await),
                    TradeConnection::Shared => None,
                };
                books.send(frames([books50("ETHUSDT", "snapshot", (0, 1), 1)]));
                for gap in 1..=GAPS_BEFORE_REBUILD as usize {
                    let seq = 100 * gap as i64;
                    books.send(frames([
                        books50("BTCUSDT", "snapshot", (0, seq), 3),
                        books50("BTCUSDT", "update", (seq + 2, seq + 3), 4),
                    ]));
                    for op in ["unsubscribe", "subscribe"] {
                        assert_eq!(books.request().await["op"], op, "gap {gap}");
                    }
                    until("the emptied book", || btc() >= 2 * gap).await;
                }
                let emptied = btc();
                // Each new book ends the wait: only the last one counts.
                let lost_at = Instant::now();
                let trade_lane = separate.as_ref().unwrap_or(&books);
                trade_lane.send(trades("BTCUSDT", 1, 5));
                until("trades before the gate", || btc() >= emptied + 5).await;
                tokio::time::sleep_until(lost_at + LIVE_TRADE_GATE_AFTER_BOOK_DOWN).await;
                trade_lane.send(trades("BTCUSDT", 6, 5));
                trade_lane.send(trades("ETHUSDT", 1, 1));
                until("ETHUSDT's trade", || eth() >= 2).await;
                assert_eq!(btc(), emptied + 5, "no book, so no live trades");
                books.send(frames([books50("BTCUSDT", "snapshot", (0, 900), 3)]));
                until("the rebuilt book", || btc() >= emptied + 6).await;
                trade_lane.send(trades("BTCUSDT", 11, 5));
                until("trades after the rebuild", || btc() >= emptied + 11).await;
                live_ids = live_trade_ids(payloads, "BTCUSDTP");
            },
        );
        assert_eq!(live_ids, [ids(1..=5), ids(11..=15)].concat(), "{spread:?}");
        assert_eq!(recorded.trade_ids("BTCUSDT"), ids(1..=15), "{spread:?}");
        assert!(recorded.reports("bitget_connection_lost").is_empty());
        assert_pause(&recorded, "6");
    }
}

/// A book connection back before the gate holds back no live trade.
#[test]
fn bitget_brief_book_reconnect_keeps_live_trades_flowing() {
    let mut live_ids = Vec::new();
    let recorded = record(
        "bitget_brief_book_reconnect",
        &["BTCUSDT"],
        vec![BookChannel::Books50],
        TradeConnection::Separate,
        acknowledge,
        async |venue, payloads| {
            let live = || live_updates(payloads, "BTCUSDTP");
            let trade_lane = venue.connection(has_trades).await;
            let books = venue.connection(has_books).await;
            books.send(frames([books50("BTCUSDT", "snapshot", (0, 100), 2)]));
            until("the book", || live() >= 1).await;
            venue.unreachable.store(true, Ordering::SeqCst);
            books.reset();
            until("the emptied book", || live() >= 2).await;
            trade_lane.send(trades("BTCUSDT", 1, 5));
            until("trades while it is down", || live() >= 7).await;
            venue.unreachable.store(false, Ordering::SeqCst);
            let books = venue.connection(has_books).await;
            trade_lane.send(trades("BTCUSDT", 6, 5));
            until("trades before the new book", || live() >= 12).await;
            books.send(frames([books50("BTCUSDT", "snapshot", (0, 200), 2)]));
            until("the new book", || live() >= 13).await;
            // The outage is over: its gate must not close later.
            tokio::time::sleep(LIVE_TRADE_GATE_AFTER_BOOK_DOWN).await;
            trade_lane.send(trades("BTCUSDT", 11, 5));
            until("trades after the new book", || live() >= 18).await;
            live_ids = live_trade_ids(payloads, "BTCUSDTP");
        },
    );
    assert_eq!(live_ids, ids(1..=15));
    assert_eq!(recorded.trade_ids("BTCUSDT"), ids(1..=15));
    assert!(recorded.reports("bitget_live_trades_paused").is_empty());
    assert!(recorded.reports("bitget_live_trades_resumed").is_empty());
}

/// The trade connection is lost alone too, by a reset and by silence while
/// books keep arriving: the book stays, and the trades each market may be
/// missing are reported from the last recorded to the first one after.
#[test]
fn bitget_book_lane_survives_a_lost_trade_connection() {
    let lose: [(&str, fn(PlayedConnection) -> Option<PlayedConnection>); 2] = [
        ("reset", |lane| {
            lane.reset();
            None
        }),
        // Kept, so that nothing but its silence ends it.
        ("silent", |lane| {
            lane.fall_silent();
            Some(lane)
        }),
    ];
    for (why, lose) in lose {
        let recorded = record(
            "bitget_trade_reset",
            &["BTCUSDT", "ETHUSDT"],
            vec![BookChannel::Books50],
            TradeConnection::Separate,
            acknowledge,
            async |venue, payloads| {
                let live = || live_updates(payloads, "BTCUSDTP");
                let trade_lane = venue.connection(has_trades).await;
                let books = venue.connection(has_books).await;
                books.send(frames([books50("BTCUSDT", "snapshot", (0, 100), 2)]));
                trade_lane.send(trades("BTCUSDT", 1, 7));
                until("trades before the loss", || live() >= 8).await;
                let _open = lose(trade_lane);
                books.send(frames([books50("BTCUSDT", "update", (100, 101), 3)]));
                let trade_lane = venue.connection(has_trades).await;
                trade_lane.send(trades("BTCUSDT", 12, 2));
                until("trades after the loss", || live() >= 11).await;
                assert_eq!(venue.connections.load(Ordering::SeqCst), 3);
            },
        );
        assert_eq!(recorded.books("BTCUSDT"), ["Snapshot", "L2Update"], "{why}");
        let lost = recorded.reports("bitget_connection_lost");
        assert_eq!(lost.len(), 1, "{why}");
        assert_eq!(lost[0]["connection"], "trades");
        assert!(lost[0]["reason"].as_str().unwrap().contains(why));
        let lost_at = &lost[0]["lost_at_ns"];

        let mut last_ids: Vec<_> = recorded
            .reports("bitget_trades_lost")
            .iter()
            .map(|line| (line["symbol"].clone(), line["last_trade_id"].clone()))
            .collect();
        last_ids.sort_by_key(|(symbol, _)| symbol.to_string());
        let never = JsonValue::Null;
        assert_eq!(
            last_ids,
            [(json!("BTCUSDT"), json!("7")), (json!("ETHUSDT"), never)]
        );
        let resumed = recorded.reports("bitget_trades_resumed");
        assert_eq!(resumed.len(), 1, "ETHUSDT has not traded since");
        assert_eq!(resumed[0]["symbol"], "BTCUSDT");
        let gap = &resumed[0]["gap"];
        assert_eq!(&gap["lost_at_ns"], lost_at);
        let restored = recorded.reports("bitget_connection_restored");
        assert_eq!(gap["restored_at_ns"], restored[0]["restored_at_ns"]);
        assert_eq!(
            (&gap["last_trade_id"], &gap["first_trade_id"]),
            (&json!("7"), &json!("12"))
        );
    }
}

/// Every fill of a batch is its own row, in the order they traded, though the
/// venue sends the newest first and one order's fills share their time and
/// price: from JSON and SBE frames, several of them in one read.
#[test]
fn bitget_trade_batch_keeps_every_fill() {
    let ms = now_timestamp_ns().unwrap() / 1_000_000;
    let us = ms as u64 * 1_000;
    let json_batch = |ids: std::ops::RangeInclusive<usize>| {
        let fill = |id: usize| json!({"i": id.to_string(), "p": "5000.1", "v": "0.1", "S": "buy", "T": ms.to_string()});
        let mut batch = trade("BTCUSDT", 0);
        batch["data"] = ids.rev().map(fill).collect();
        frames([batch]).remove(0)
    };
    let sbe_batch = |ids: std::ops::RangeInclusive<u64>| {
        let fills: Vec<_> = ids.rev().map(|id| (us, id, 50_001, 1, 0, false)).collect();
        Message::Binary(encode_public_trade(us, -1, -1, &fills, "BTCUSDT").into())
    };
    let batches = vec![
        json_batch(1..=100),
        sbe_batch(101..=200),
        json_batch(201..=201),
        sbe_batch(202..=600),
    ];
    let recorded = record(
        "bitget_trade_batch",
        &["BTCUSDT"],
        vec![BookChannel::Books50],
        TradeConnection::Separate,
        acknowledge,
        async |venue, payloads| {
            let trade_lane = venue.connection(has_trades).await;
            trade_lane.send(batches);
            let live = || live_updates(payloads, "BTCUSDTP");
            until("every fill", || live() >= 600).await;
            assert_eq!(live(), 600);
        },
    );
    assert_eq!(recorded.trade_ids("BTCUSDT"), ids(1..=600));
    let sizes = recorded.rows["BTCUSDT"].iter();
    let total: f64 = sizes
        .map(|row| row["payload"]["size"].as_f64().unwrap())
        .sum();
    assert!((total - 60.0).abs() < 1e-6, "{total}");
}

/// A topic the venue never acknowledges is reported, and subscribed again
/// until it is; one that sends data all the same is only reported.
#[test]
fn bitget_unacked_topic_is_reported() {
    let ignored = std::sync::atomic::AtomicUsize::new(0);
    let answer = move |request: &JsonValue| {
        let mut acks = acknowledge(request);
        acks.retain(|ack| match ack["arg"]["topic"].as_str() {
            Some("books50") => ack["arg"]["symbol"] != "BTCUSDT",
            // The first request for ETHUSDT's trades goes unanswered.
            Some("publicTrade") if ack["arg"]["symbol"] == "ETHUSDT" => {
                ignored.fetch_add(1, Ordering::SeqCst) > 0
            }
            _ => true,
        });
        acks
    };
    let recorded = record(
        "bitget_unacked",
        &["BTCUSDT", "ETHUSDT"],
        vec![BookChannel::Books50],
        TradeConnection::Separate,
        answer,
        async |venue, payloads| {
            let mut trade_lane = venue.connection(has_trades).await;
            let mut books = venue.connection(has_books).await;
            books.send(frames([books50("BTCUSDT", "snapshot", (0, 100), 2)]));
            let request = trade_lane.request().await;
            assert_eq!(request["op"], "subscribe");
            let eth_trades = ("publicTrade".to_owned(), "ETHUSDT".to_owned());
            assert_eq!(topics(&request), [eth_trades], "only what is missing");
            trade_lane.send(trades("ETHUSDT", 1, 1));
            let live = || live_updates(payloads, "ETHUSDTP");
            until("ETHUSDT's trade", || live() == 1).await;
            // Long enough for a wrong second report.
            tokio::time::sleep(subscriptions::ACK_TIMEOUT * 3).await;
            assert_eq!(trade_lane.unread_requests(), Vec::<JsonValue>::new());
            assert_eq!(books.unread_requests(), Vec::<JsonValue>::new());
            assert_eq!(venue.connections.load(Ordering::SeqCst), 2);
        },
    );
    let mut unacked: Vec<_> = recorded
        .reports("bitget_unacked_topic")
        .iter()
        .map(|line| format!("{} {} {}", line["topic"], line["symbol"], line["action"]))
        .collect();
    unacked.sort();
    assert_eq!(
        unacked,
        [
            r#""books50" "BTCUSDT" "none""#,
            r#""publicTrade" "ETHUSDT" "resubscribe""#
        ]
    );
}

/// A market whose book keeps breaking is resubscribed, and from the third gap
/// in a row emptied and rebuilt whole, over and over if need be. The
/// connection stays, and so do the other markets.
#[test]
fn bitget_single_market_seq_gap_does_not_kill_process() {
    let books1 = |seq: i64| {
        let mut book = books50("BTCUSDT", "snapshot", (0, seq), 1);
        book["arg"]["topic"] = json!("books1");
        book
    };
    let topic = |name: &str| (name.to_owned(), "BTCUSDT".to_owned());
    let recorded = record(
        "bitget_seq_gap",
        &["BTCUSDT", "ETHUSDT"],
        vec![BookChannel::Books1, BookChannel::Books50],
        TradeConnection::Separate,
        acknowledge,
        async |venue, payloads| {
            let mut lane = venue.connection(has_books).await;
            lane.send(frames([
                books50("ETHUSDT", "snapshot", (0, 1), 1),
                books1(10),
            ]));
            for gap in 1..=5 {
                let seq = 100 * gap;
                lane.send(frames([
                    books50("BTCUSDT", "snapshot", (0, seq), 3),
                    // Two updates were lost before this one.
                    books50("BTCUSDT", "update", (seq + 2, seq + 3), 4),
                    books50("ETHUSDT", "update", (gap, gap + 1), gap as usize + 1),
                ]));
                let broken = if gap < 3 {
                    vec![topic("books50")]
                } else {
                    vec![topic("books1"), topic("books50")]
                };
                for op in ["unsubscribe", "subscribe"] {
                    let request = lane.request().await;
                    assert_eq!(request["op"], op, "gap {gap}");
                    assert_eq!(topics(&request), broken, "gap {gap}");
                }
            }
            lane.send(frames([
                books50("BTCUSDT", "snapshot", (0, 900), 3),
                books50("BTCUSDT", "update", (900, 901), 4),
                // No longer in a row: only its own channel again.
                books50("BTCUSDT", "update", (905, 906), 4),
            ]));
            assert_eq!(topics(&lane.request().await), [topic("books50")]);
            let live = || live_updates(payloads, "ETHUSDTP");
            until("ETHUSDT's updates", || live() >= 6).await;
            assert_eq!(venue.connections.load(Ordering::SeqCst), 2);
        },
    );
    let eth = recorded.books("ETHUSDT");
    assert_eq!(eth, [["Snapshot"].as_slice(), &["L2Update"; 5]].concat());
    // `books1` holds the book through two gaps; every later one empties it.
    let btc = recorded.books("BTCUSDT");
    let emptied = btc.iter().filter(|&&row| row == "empty").count();
    assert_eq!(emptied, 4, "gaps 3, 4, 5 and the last: {btc:?}");
    assert!(recorded.reports("bitget_connection_lost").is_empty());
}

#[test]
fn rebuilds_of_one_market_wait_longer_each_time() {
    let delays = [0, 1, 2, 3, 40].map(rebuild_delay);
    let expected = [0, 1, 2, 4, 64].map(|times| REBUILD_DELAY * times);
    assert_eq!(delays, expected);
}

/// With trades on their own connection, markets' minute images that come due
/// together still take turns with the trades that arrive meanwhile.
#[test]
fn trades_on_their_own_connection_go_out_between_minute_images() {
    let books: Vec<String> = (0..16).map(|n| format!("BOOK{n}USDT")).collect();
    // The recorder's own runtime, and the venue's on other threads.
    let runtime = crate::feed_thread::runtime(false).unwrap();
    let venue_runtime = tokio::runtime::Runtime::new().unwrap();
    let mut venue = venue_runtime.block_on(PlayedVenue::open(acknowledge));
    let (nats_url, payloads) = capturing_nats();
    let env = [("MARKET_DATA_NATS_URL", Some(nats_url.as_str()))];
    with_recorder_env::<JsonValue>("bitget_lane_images", &[], &env, |root| {
        let symbols = [books.clone(), vec!["ETHUSDT".to_owned()]].concat();
        let channels = vec![BookChannel::Books50];
        let spread = TradeConnection::Separate;
        let mut app = perp_app_of(root, &venue.url, &symbols, channels, spread);
        for symbol in &books {
            let snapshot = books50(symbol, "snapshot", (0, 100), 1_500).to_string();
            let now_ns = now_timestamp_ns().unwrap();
            app.handle_text(&snapshot, now_ns).unwrap();
            app.flush_live().unwrap();
        }
        clear_the_minute_boundary();
        for symbol in &books {
            app.markets.get_mut(symbol).unwrap().next_image_ns = Some(0);
        }
        venue_runtime.spawn(async move {
            let lane = venue.connection(has_trades).await;
            for id in 1.. {
                lane.send(trades("ETHUSDT", id, 1));
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        });
        runtime.block_on(async {
            // Told by its size: parsing them here would hold up the recorder.
            let imaged = || {
                let payloads = payloads.lock().unwrap();
                let whole = payloads.iter().filter(|payload| payload.len() > 20_000);
                whole.count() == 2 * books.len()
            };
            tokio::select! {
                ended = app.run_loop(true) => panic!("the recorder ended: {ended:?}"),
                () = until("every image", imaged) => {}
            }
        });
        app.flush_live().unwrap();
        app.close_writers().unwrap();
    });
    let published = published(&payloads);
    let images = published[books.len()..].split(|envelope| envelope["instrument"] == "ETHUSDTP");
    let longest = images.map(<[JsonValue]>::len).max().unwrap();
    assert!(longest <= 8, "{longest} of 16 images in a row");
}
