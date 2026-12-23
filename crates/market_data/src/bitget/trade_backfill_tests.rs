//! Trades a recorder missed, fetched from a history each test keeps.

use super::lane_tests::{
    Recorded, acknowledge, has_trades, ids, live_trade_ids, run_recorder, trades,
};
use super::tests::{perp_app_of, trade};
use super::trade_backfill_files::{BackfillFiles, GapRecord};
use super::trade_gap::{TradeGap, Watermark};
use super::trade_history::{HistoryTrade, PAGE_LIMIT, REQUEST_INTERVAL};
use super::*;
use crate::recorder_websocket::RECONNECT_LIMIT_ENV;
use crate::test_env::{
    PlayedVenue, archived_rows, capturing_nats, frames, live_updates, segment_files, serve_json,
    until, with_recorder_env,
};
use serde_json::Value as JsonValue;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tokio::runtime::Runtime;

/// Every trade the venue made, whether or not it was sent: its trade history.
#[derive(Clone, Default)]
struct Tape(Arc<Mutex<Vec<(String, u64, i64)>>>);

impl Tape {
    /// Trade `ids` of `symbol` now, and return the frames that say so.
    fn print(&self, symbol: &str, ids: std::ops::RangeInclusive<usize>) -> Vec<Message> {
        self.print_ago(symbol, ids, Duration::ZERO)
    }

    /// [`Self::print`], `ago`.
    fn print_ago(
        &self,
        symbol: &str,
        ids: std::ops::RangeInclusive<usize>,
        ago: Duration,
    ) -> Vec<Message> {
        frames(ids.map(|id| {
            let mut frame = trade(symbol, id);
            let ms = frame["ts"].as_i64().unwrap() - ago.as_millis() as i64;
            frame["data"][0]["T"] = json!(ms.to_string());
            let mut tape = self.0.lock().unwrap();
            tape.push((symbol.to_owned(), id as u64, ms));
            frame
        }))
    }

    /// What Bitget answers a request for a page of its history.
    fn page(&self, target: &str) -> (u16, JsonValue) {
        let url = reqwest::Url::parse(&format!("http://venue{target}")).unwrap();
        assert_eq!(url.path(), "/api/v2/mix/market/fills-history");
        let query: HashMap<_, _> = url.query_pairs().into_owned().collect();
        assert_eq!(query["productType"], "usdt-futures");
        let number = |key: &str| query.get(key).map(|value| value.parse::<i64>().unwrap());
        let (start, end) = (number("startTime").unwrap(), number("endTime").unwrap());
        assert!(start < end && end - start <= 7 * 24 * 3_600_000, "{target}");
        let before = number("idLessThan").map_or(u64::MAX, |id| id as u64);
        let tape = self.0.lock().unwrap();
        let mut page: Vec<_> = tape
            .iter()
            .filter(|(symbol, id, ms)| {
                *symbol == query["symbol"] && *id < before && (start..=end).contains(ms)
            })
            .collect();
        page.sort_by_key(|(_, id, _)| std::cmp::Reverse(*id));
        page.truncate(number("limit").unwrap() as usize);
        let rows: Vec<_> = page
            .iter()
            .map(|(symbol, id, ms)| {
                json!({"tradeId": id.to_string(), "price": "5000.1", "size": "0.1",
                    "side": "Buy", "ts": ms.to_string(), "symbol": symbol})
            })
            .collect();
        (
            200,
            json!({"code": "00000", "msg": "success", "data": rows}),
        )
    }
}

/// A recorder's directory and surroundings, for one run or several.
struct Fixture<'a> {
    root: &'a Path,
    runtime: &'a Runtime,
    /// What the first run published live.
    payloads: &'a Mutex<Vec<Vec<u8>>>,
}

/// Run `body` with a history at `rest_url`, made on the runtime given.
fn with_history(
    name: &str,
    vars: &[(&str, Option<&str>)],
    rest_url: impl AsyncFnOnce() -> String,
    body: impl FnOnce(&Fixture<'_>),
) {
    let runtime = Runtime::new().unwrap();
    let rest_url = runtime.block_on(rest_url());
    let (nats_url, payloads) = capturing_nats();
    let mut env = vec![
        ("MARKET_DATA_NATS_URL", Some(nats_url.as_str())),
        (RECONNECT_LIMIT_ENV, None),
        ("BITGET_REST_URL", Some(rest_url.as_str())),
        ("BITGET_TRADE_BACKFILL", None),
    ];
    env.extend_from_slice(vars);
    with_recorder_env::<JsonValue>(name, &[], &env, |root| {
        body(&Fixture {
            root,
            runtime: &runtime,
            payloads: &payloads,
        });
    });
}

impl Fixture<'_> {
    /// Record `symbols` while `script` plays the venue, then shut down.
    fn run(&self, symbols: &[&str], script: impl AsyncFnOnce(&mut PlayedVenue)) -> Recorded {
        let venue = self.runtime.block_on(PlayedVenue::open(acknowledge));
        let symbols: Vec<String> = symbols.iter().map(|&symbol| symbol.to_owned()).collect();
        let books = vec![BookChannel::Books50];
        let app =
            |url: &str| perp_app_of(self.root, url, &symbols, books, TradeConnection::Separate);
        run_recorder(self.runtime, self.root, venue, app, script)
    }

    fn dir(&self) -> std::path::PathBuf {
        self.root.join("bitget/perp")
    }

    fn live(&self, instrument: &str) -> usize {
        live_updates(self.payloads, instrument)
    }

    /// Every line of the gap records, in order.
    fn gap_lines(&self) -> Vec<JsonValue> {
        let Ok(entries) = std::fs::read_dir(self.dir().join("trade_gaps")) else {
            return Vec::new();
        };
        let mut paths: Vec<_> = entries.map(|entry| entry.unwrap().path()).collect();
        paths.sort();
        let lines = |path| {
            let text = std::fs::read_to_string(path).unwrap();
            // One may be half written while a test looks.
            let whole = text.rfind('\n').map_or("", |end| &text[..end]).to_owned();
            let parse = |line: &str| serde_json::from_str(line).unwrap();
            whole.lines().map(parse).collect::<Vec<JsonValue>>()
        };
        paths.into_iter().flat_map(lines).collect()
    }

    /// How each gap stands, by its ID.
    fn gaps(&self) -> BTreeMap<String, JsonValue> {
        let lines = self.gap_lines().into_iter();
        lines
            .map(|line| (line["gap_id"].as_str().unwrap().to_owned(), line))
            .collect()
    }

    /// The one gap there is.
    fn gap(&self) -> JsonValue {
        let gaps = self.gaps();
        assert_eq!(gaps.len(), 1, "{gaps:?}");
        gaps.into_values().next().unwrap()
    }

    async fn closed(&self, count: usize) {
        let closed = || {
            let gaps = self.gaps().into_values();
            gaps.filter(|gap| gap["closed"] == true).count()
        };
        until("the gaps closed", || closed() >= count).await;
    }

    async fn failed(&self, why: &str) {
        let failed = || {
            let mut lines = self.gap_lines().into_iter();
            lines.any(|line| line["error"].as_str().is_some_and(|is| is.contains(why)))
        };
        until(why, failed).await;
    }

    /// The rows of the backfill dataset, by trade ID. A gap is read, and
    /// written, from its end.
    fn backfilled(&self, symbol: &str) -> Vec<JsonValue> {
        let mut rows = archived_rows(&self.dir().join("trade_backfill").join(symbol));
        rows.sort_by_key(|row| row["tradeId"].as_str().unwrap().parse::<u64>().unwrap());
        rows
    }

    fn backfilled_ids(&self, symbol: &str) -> Vec<String> {
        let rows = self.backfilled(symbol).into_iter();
        rows.map(|row| row["tradeId"].as_str().unwrap().to_owned())
            .collect()
    }

    fn watermarks(&self) -> BTreeMap<String, JsonValue> {
        let body = std::fs::read(self.dir().join("trade_watermarks.json")).unwrap();
        serde_json::from_slice(&body).unwrap()
    }
}

/// The trades made while the trade connection was down are fetched, exactly
/// those and each once, into the backfill dataset and nowhere else.
#[test]
fn bitget_backfill_closes_trade_gap() {
    let tape = Tape::default();
    let history = tape.clone();
    let rest = async || serve_json(move |target, _| history.page(target)).await;
    with_history("bitget_backfill", &[], rest, |fixture| {
        let recorded = fixture.run(&["BTCUSDT"], async |venue| {
            let lane = venue.connection(has_trades).await;
            lane.send(tape.print("BTCUSDT", 1..=7));
            until("trades before the loss", || fixture.live("BTCUSDTP") >= 7).await;
            lane.reset();
            // Several pages, and several files.
            tape.print("BTCUSDT", 8..=30);
            let lane = venue.connection(has_trades).await;
            lane.send(tape.print("BTCUSDT", 31..=33));
            fixture.closed(1).await;
            lane.send(tape.print("BTCUSDT", 34..=34));
            until("a trade after", || fixture.live("BTCUSDTP") >= 11).await;
        });
        let received = [ids(1..=7), ids(31..=34)].concat();
        assert_eq!(recorded.trade_ids("BTCUSDT"), received);
        assert_eq!(live_trade_ids(fixture.payloads, "BTCUSDTP"), received);
        assert_eq!(fixture.backfilled_ids("BTCUSDT"), ids(8..=30));

        let printed = tape.0.lock().unwrap().clone();
        for (row, id) in fixture.backfilled("BTCUSDT").iter().zip(8..) {
            let mut row = row.clone();
            let fields = row.as_object_mut().unwrap();
            let fetched_ns = fields.remove("backfilledAtNs").unwrap().as_i64().unwrap();
            let traded_ns = printed[id - 1].2 * 1_000_000;
            assert!(fetched_ns > traded_ns);
            assert_eq!(
                row,
                json!({
                    "source": "rest_backfill", "timestampNs": traded_ns, "category": "perp",
                    "venueSymbol": "BTCUSDT", "symbol": "BTCUSDTP", "side": "Buy",
                    "price": 5000.1, "size": 0.1, "tradeId": id.to_string(),
                }),
                "nothing says it was received live"
            );
        }

        let lost = recorded.reports("bitget_connection_lost")[0];
        let restored = recorded.reports("bitget_connection_restored")[0];
        let lines = fixture.gap_lines();
        assert_eq!(lines.len(), 2, "opened, then closed: {lines:?}");
        assert_eq!(
            (&lines[0]["closed"], &lines[0]["backfilled"]),
            (&json!(false), &json!(0))
        );
        let mut gap = lines[1].clone();
        gap.as_object_mut().unwrap().remove("updated_at_ns");
        assert_eq!(
            gap,
            json!({
                "gap_id": "perp-BTCUSDT-31", "category": "perp", "venue_symbol": "BTCUSDT",
                "instrument": "BITGET.BTCUSDTP", "channel": "publicTrade",
                "lost_at_ns": lost["lost_at_ns"], "restored_at_ns": restored["restored_at_ns"],
                "reason": lost["reason"], "last_trade_id": "7",
                "since_ns": printed[6].2 * 1_000_000, "first_trade_id": "31",
                "first_trade_ns": printed[30].2 * 1_000_000,
                "backfilled": 23, "closed": true, "error": null,
            })
        );
    });
}

/// The venue was behind when the connection went: trades it made long before
/// are missing too. They are looked for from the last trade recorded, not
/// from when the connection was lost.
#[test]
fn bitget_backfill_starts_at_last_recorded_trade() {
    let tape = Tape::default();
    let history = tape.clone();
    let rest = async || serve_json(move |target, _| history.page(target)).await;
    with_history("bitget_backfill_start", &[], rest, |fixture| {
        fixture.run(&["BTCUSDT"], async |venue| {
            let lane = venue.connection(has_trades).await;
            lane.send(tape.print_ago("BTCUSDT", 1..=5, Duration::from_secs(40)));
            until("trades before the loss", || fixture.live("BTCUSDTP") >= 5).await;
            tape.print_ago("BTCUSDT", 6..=9, Duration::from_secs(30));
            lane.reset();
            tape.print("BTCUSDT", 10..=11);
            let lane = venue.connection(has_trades).await;
            lane.send(tape.print("BTCUSDT", 12..=12));
            fixture.closed(1).await;
        });
        assert_eq!(fixture.backfilled_ids("BTCUSDT"), ids(6..=11));
        assert_eq!(fixture.gap()["last_trade_id"], "5");
    });
}

/// A history that takes requests and never answers holds up nothing: trades
/// go on being archived and published at once, and the recorder stops at once.
#[test]
fn bitget_backfill_does_not_block_reads() {
    let asked = Arc::new(AtomicUsize::new(0));
    let accepted = asked.clone();
    let rest = async move || {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            let mut open = Vec::new();
            loop {
                open.push(listener.accept().await.unwrap());
                accepted.fetch_add(1, Ordering::SeqCst);
            }
        });
        url
    };
    with_history("bitget_backfill_hangs", &[], rest, |fixture| {
        let mut played = std::time::Instant::now();
        let recorded = fixture.run(&["BTCUSDT"], async |venue| {
            let lane = venue.connection(has_trades).await;
            lane.send(trades("BTCUSDT", 1, 5));
            until("trades before the loss", || fixture.live("BTCUSDTP") >= 5).await;
            lane.reset();
            let lane = venue.connection(has_trades).await;
            lane.send(trades("BTCUSDT", 10, 1));
            until("a request", || asked.load(Ordering::SeqCst) == 1).await;
            // One at a time: each is out before the next is sent.
            let started = Instant::now();
            for id in 11..=60 {
                lane.send(trades("BTCUSDT", id, 1));
                until("a live trade", || fixture.live("BTCUSDTP") >= id - 4).await;
            }
            assert!(started.elapsed() < Duration::from_secs(5));
            assert_eq!(
                asked.load(Ordering::SeqCst),
                1,
                "still waiting for the first"
            );
            played = std::time::Instant::now();
        });
        assert!(played.elapsed() < Duration::from_secs(5), "stopping waited");
        let received = [ids(1..=5), ids(10..=60)].concat();
        assert_eq!(recorded.trade_ids("BTCUSDT"), received);
        assert_eq!(live_trade_ids(fixture.payloads, "BTCUSDTP"), received);
        assert_eq!(fixture.gap()["closed"], false);
        assert_eq!(fixture.watermarks()["BTCUSDT"]["trade_id"], "60");
    });
}

/// However the history fails, the gap stays open and says why, across a
/// restart too, until the history has all of it.
#[test]
fn bitget_backfill_failure_leaves_gap_open() {
    let refused = json!({"code": "40034", "msg": "Parameter does not exist", "data": []});
    let failures: [(&str, Option<(u16, JsonValue)>); 4] = [
        ("HTTP 500", Some((500, json!({})))),
        ("HTTP 429", Some((429, json!({})))),
        ("Parameter does not exist", Some((200, refused))),
        // The history answers, but without the trades around the gap.
        ("the last trade before the gap is not in the history", None),
    ];
    for (why, failure) in failures {
        let tape = Tape::default();
        let history = tape.clone();
        let failing = Arc::new(AtomicBool::new(true));
        let fails = failing.clone();
        let rest = async move || {
            let route = move |target: &str, _: &JsonValue| {
                let (status, mut page) = history.page(target);
                if !fails.load(Ordering::SeqCst) {
                    return (status, page);
                }
                failure.clone().unwrap_or_else(|| {
                    let rows = page["data"].as_array_mut().unwrap();
                    rows.retain(|row| row["tradeId"] != "5");
                    (status, page)
                })
            };
            serve_json(route).await
        };
        with_history("bitget_backfill_fails", &[], rest, |fixture| {
            fixture.run(&["BTCUSDT"], async |venue| {
                let lane = venue.connection(has_trades).await;
                lane.send(tape.print("BTCUSDT", 1..=5));
                until("trades before the loss", || fixture.live("BTCUSDTP") >= 5).await;
                lane.reset();
                tape.print("BTCUSDT", 6..=9);
                let lane = venue.connection(has_trades).await;
                lane.send(tape.print("BTCUSDT", 10..=10));
                fixture.failed(why).await;
                // Long enough to be tried again.
                tokio::time::sleep(Duration::from_millis(400)).await;
            });
            let lines = fixture.gap_lines();
            assert!(
                lines.iter().all(|line| line["closed"] == false),
                "{lines:?}"
            );
            let gap = fixture.gap();
            assert!(gap["error"].as_str().unwrap().contains(why), "{gap}");
            assert_eq!(gap["last_trade_id"], "5");

            // The next run closes it, though no trade has come since.
            failing.store(false, Ordering::SeqCst);
            fixture.run(&["BTCUSDT"], async |_| fixture.closed(1).await);
            let gap = fixture.gap();
            assert_eq!(
                (&gap["backfilled"], &gap["error"]),
                (&json!(4), &JsonValue::Null)
            );
            assert_eq!(fixture.backfilled_ids("BTCUSDT"), ids(6..=9), "{why}");
        });
    }
}

/// A recorder that stops keeps where it was, and the next one fetches what
/// was traded in between.
#[test]
fn bitget_restart_backfills_from_watermark() {
    let tape = Tape::default();
    let history = tape.clone();
    let rest = async || serve_json(move |target, _| history.page(target)).await;
    with_history("bitget_backfill_restart", &[], rest, |fixture| {
        fixture.run(&["BTCUSDT", "ETHUSDT"], async |venue| {
            let lane = venue.connection(has_trades).await;
            lane.send(tape.print("BTCUSDT", 1..=5));
            until("the first run's trades", || fixture.live("BTCUSDTP") >= 5).await;
        });
        let kept = fixture.watermarks();
        let last_ns = tape.0.lock().unwrap()[4].2 * 1_000_000;
        assert_eq!(kept["BTCUSDT"]["trade_id"], "5");
        assert_eq!(kept["BTCUSDT"]["timestamp_ns"], last_ns);
        assert_eq!(kept["BTCUSDT"]["clean"], true);
        assert_eq!(kept["ETHUSDT"]["trade_id"], JsonValue::Null);
        assert!(fixture.gap_lines().is_empty());

        tape.print("BTCUSDT", 6..=9);
        tape.print("ETHUSDT", 1..=2);
        let recorded = fixture.run(&["BTCUSDT", "ETHUSDT"], async |venue| {
            let lane = venue.connection(has_trades).await;
            lane.send(tape.print("BTCUSDT", 10..=11));
            lane.send(tape.print("ETHUSDT", 3..=3));
            fixture.closed(2).await;
        });
        assert_eq!(fixture.backfilled_ids("BTCUSDT"), ids(6..=9));
        assert_eq!(fixture.backfilled_ids("ETHUSDT"), ids(1..=2));
        assert_eq!(
            recorded.trade_ids("BTCUSDT"),
            [ids(1..=5), ids(10..=11)].concat()
        );
        let gap = &fixture.gaps()["perp-BTCUSDT-10"];
        assert_eq!(
            (&gap["reason"], &gap["last_trade_id"]),
            (&json!("restart"), &json!("5"))
        );
        assert_eq!(gap["lost_at_ns"], kept["BTCUSDT"]["saved_at_ns"]);
        assert_eq!(fixture.watermarks()["BTCUSDT"]["trade_id"], "11");
    });
}

/// A recorder that was killed lost the rows it had not written, and may have
/// written some after its last watermark: the gap starts at the last trade in
/// its segments, whatever the watermark says.
#[test]
fn bitget_restart_after_a_crash_goes_by_the_archive() {
    for (watermark, archived, missed) in [("8", 5, 6..=11), ("3", 5, 6..=11), ("4", 0, 1..=11)] {
        let tape = Tape::default();
        let history = tape.clone();
        let rest = async || serve_json(move |target, _| history.page(target)).await;
        with_history("bitget_backfill_crash", &[], rest, |fixture| {
            fixture.run(&["BTCUSDT"], async |venue| {
                let lane = venue.connection(has_trades).await;
                if archived > 0 {
                    lane.send(tape.print("BTCUSDT", 1..=archived));
                }
                until("the first run's trades", || {
                    fixture.live("BTCUSDTP") >= archived
                })
                .await;
            });
            tape.print("BTCUSDT", archived + 1..=11);
            let mut kept = fixture.watermarks();
            let at_ms = tape.0.lock().unwrap()[watermark.parse::<usize>().unwrap() - 1].2;
            let mark = kept.get_mut("BTCUSDT").unwrap();
            mark["trade_id"] = json!(watermark);
            mark["timestamp_ns"] = json!(at_ms * 1_000_000);
            mark["clean"] = json!(false);
            let path = fixture.dir().join("trade_watermarks.json");
            std::fs::write(path, serde_json::to_vec(&kept).unwrap()).unwrap();

            fixture.run(&["BTCUSDT"], async |venue| {
                let lane = venue.connection(has_trades).await;
                lane.send(tape.print("BTCUSDT", 12..=12));
                fixture.closed(1).await;
            });
            assert_eq!(
                fixture.backfilled_ids("BTCUSDT"),
                ids(missed),
                "{watermark}"
            );
        });
    }
}

/// Every market loses its trades at once, and all are filled by one queue of
/// evenly spaced requests; told to slow down, it asks nothing for a while.
#[test]
fn bitget_backfill_of_many_markets_shares_one_rate_limit() {
    const MARKETS: usize = 20;
    let tape = Tape::default();
    let history = tape.clone();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let seen = requests.clone();
    let at_once = Arc::new(AtomicUsize::new(0));
    let rest = async move || {
        let route = move |target: &str, _: &JsonValue| {
            let count = {
                let mut seen = seen.lock().unwrap();
                seen.push(std::time::Instant::now());
                seen.len()
            };
            assert_eq!(at_once.fetch_add(1, Ordering::SeqCst), 0, "one at a time");
            std::thread::sleep(Duration::from_millis(1));
            at_once.fetch_sub(1, Ordering::SeqCst);
            match count {
                30 => (429, json!({"code": "429", "msg": "Too Many Requests"})),
                _ => history.page(target),
            }
        };
        serve_json(route).await
    };
    let symbols: Vec<String> = (0..MARKETS).map(|n| format!("COIN{n}USDT")).collect();
    let symbols: Vec<&str> = symbols.iter().map(String::as_str).collect();
    let missed = 3 + PAGE_LIMIT;
    with_history("bitget_backfill_many", &[], rest, |fixture| {
        fixture.run(&symbols, async |venue| {
            let live = |count| {
                let mut symbols = symbols.iter();
                symbols.all(|symbol| fixture.live(&format!("{symbol}P")) >= count)
            };
            let lane = venue.connection(has_trades).await;
            for symbol in &symbols {
                lane.send(tape.print(symbol, 1..=2));
            }
            until("trades before the loss", || live(2)).await;
            lane.reset();
            for symbol in &symbols {
                tape.print(symbol, 3..=2 + missed);
            }
            let lane = venue.connection(has_trades).await;
            for symbol in &symbols {
                lane.send(tape.print(symbol, 3 + missed..=3 + missed));
            }
            fixture.closed(MARKETS).await;
        });
        for symbol in &symbols {
            assert_eq!(
                fixture.backfilled_ids(symbol),
                ids(3..=2 + missed),
                "{symbol}"
            );
        }
    });
    let requests = requests.lock().unwrap();
    assert!(
        requests.len() > 2 * MARKETS,
        "two pages each: {}",
        requests.len()
    );
    let took = *requests.last().unwrap() - requests[0];
    let gaps = requests.len() as u32 - 1;
    assert!(took >= REQUEST_INTERVAL * (gaps - 1), "{gaps} in {took:?}");
    // The one refused, and the wait after it.
    let pause = requests[30] - requests[29];
    assert!(pause >= REQUEST_INTERVAL * 9, "asked again after {pause:?}");
}

/// Turned off, the recorder asks the history nothing, but still records what
/// it missed, for a later run to fetch.
#[test]
fn bitget_backfill_turned_off_still_records_gaps() {
    let tape = Tape::default();
    let history = tape.clone();
    let asked = Arc::new(AtomicUsize::new(0));
    let count = asked.clone();
    let rest = async move || {
        let route = move |target: &str, _: &JsonValue| {
            count.fetch_add(1, Ordering::SeqCst);
            history.page(target)
        };
        serve_json(route).await
    };
    let off = [("BITGET_TRADE_BACKFILL", Some("off"))];
    with_history("bitget_backfill_off", &off, rest, |fixture| {
        fixture.run(&["BTCUSDT"], async |venue| {
            let lane = venue.connection(has_trades).await;
            lane.send(tape.print("BTCUSDT", 1..=2));
            until("trades before the loss", || fixture.live("BTCUSDTP") >= 2).await;
            lane.reset();
            tape.print("BTCUSDT", 3..=4);
            let lane = venue.connection(has_trades).await;
            lane.send(tape.print("BTCUSDT", 5..=5));
            fixture.failed("trade backfill is off").await;
            tokio::time::sleep(Duration::from_millis(200)).await;
        });
        assert_eq!(asked.load(Ordering::SeqCst), 0);
        assert_eq!(fixture.gap()["closed"], false);
        assert_eq!(fixture.watermarks()["BTCUSDT"]["trade_id"], "5");
        // SAFETY: `with_history` holds the lock on the environment, and puts
        // the variable back.
        unsafe { std::env::set_var("BITGET_TRADE_BACKFILL", "on") };
        fixture.run(&["BTCUSDT"], async |_| fixture.closed(1).await);
        assert_eq!(fixture.backfilled_ids("BTCUSDT"), ids(3..=4));
    });
    assert!(config::parse_trade_backfill("on").unwrap());
    assert!(!config::parse_trade_backfill("off").unwrap());
    assert!(config::parse_trade_backfill("no").is_err());
}

/// A scratch directory, removed when dropped.
struct Scratch(std::path::PathBuf);

impl Scratch {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("{name}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        Self(dir)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn record_of(first_trade_id: &str) -> GapRecord {
    GapRecord {
        gap_id: format!("perp-BTCUSDT-{first_trade_id}"),
        category: Category::Perp,
        venue_symbol: "BTCUSDT".to_owned(),
        instrument: "BITGET.BTCUSDTP".to_owned(),
        channel: "publicTrade".to_owned(),
        gap: TradeGap {
            lost_at_ns: 1,
            restored_at_ns: 2,
            reason: "reset".to_owned(),
            last_trade_id: Some("1".to_owned()),
            since_ns: 1,
            first_trade_id: first_trade_id.to_owned(),
            first_trade_ns: 3,
            restart: None,
        },
        updated_at_ns: 4,
        backfilled: 0,
        closed: false,
        error: None,
    }
}

/// A line a crash cut short costs neither the lines before nor those after.
#[test]
fn a_cut_gap_line_is_skipped() {
    let scratch = Scratch::new("bitget_gap_lines");
    let files = BackfillFiles::new(&scratch.0, Category::Perp);
    assert!(files.open_gaps(0).unwrap().is_empty());
    let closed = GapRecord {
        closed: true,
        ..record_of("7")
    };
    files.append_gap(&record_of("7")).unwrap();
    files.append_gap(&record_of("8")).unwrap();
    let path = scratch.0.join("perp/trade_gaps/1970-01-01.jsonl");
    let mut text = std::fs::read(&path).unwrap();
    text.extend_from_slice(br#"{"gap_id":"perp-BTC"#);
    std::fs::write(&path, text).unwrap();
    files.append_gap(&closed).unwrap();
    files.append_gap(&record_of("9")).unwrap();
    let open: Vec<_> = files.open_gaps(0).unwrap();
    assert_eq!(open, [record_of("8"), record_of("9")]);
    let day_ns = crate::avro_files::DAY_NS;
    assert!(files.open_gaps(day_ns).unwrap().is_empty(), "too old");
}

/// Trades an earlier file has are not written again, whichever gap they are
/// fetched for.
#[test]
fn overlapping_gaps_are_written_once() {
    let scratch = Scratch::new("bitget_backfill_overlap");
    let files = BackfillFiles::new(&scratch.0, Category::Perp);
    let trades = |ids: std::ops::RangeInclusive<u64>| -> Vec<HistoryTrade> {
        let trade = |number: u64| HistoryTrade {
            number,
            trade_id: number.to_string(),
            // Three to a millisecond.
            timestamp_ns: (number / 3) as i64 * 1_000_000,
            side: monte_core::Side::Sell,
            price: 1.5,
            size: 2.0,
        };
        ids.map(trade).collect()
    };
    for ids in [4..=6, 4..=6, 7..=8, 2..=12, 1..=13] {
        files
            .write_trades(&record_of("20"), trades(ids), Codec::Null, 99)
            .unwrap();
    }
    let dir = scratch.0.join("perp/trade_backfill/BTCUSDT");
    let mut numbers: Vec<u64> = archived_rows(&dir)
        .iter()
        .map(|row| row["tradeId"].as_str().unwrap().parse().unwrap())
        .collect();
    numbers.sort_unstable();
    assert_eq!(numbers, (1..=13).collect::<Vec<_>>());
    assert_eq!(segment_files(&dir).len(), 4);
}

/// Watermarks no one can read cost the gap of one restart, not the recorder.
#[test]
fn unreadable_watermarks_are_set_aside() {
    let scratch = Scratch::new("bitget_bad_watermarks");
    let path = scratch.0.join("perp/trade_watermarks.json");
    let files = BackfillFiles::new(&scratch.0, Category::Perp);
    assert!(files.watermarks().unwrap().is_empty());
    let mark = Watermark {
        trade_id: Some("7".to_owned()),
        timestamp_ns: 1,
        segment_start_ns: 2,
        saved_at_ns: 3,
        clean: true,
        interruption: None,
    };
    let marks = BTreeMap::from([("BTCUSDT".to_owned(), mark)]);
    files.save_watermarks(&marks).unwrap();
    assert_eq!(files.watermarks().unwrap(), marks);

    std::fs::write(&path, "{").unwrap();
    let settings = || BackfillSettings {
        data_dir: scratch.0.clone(),
        rest_url: "http://127.0.0.1:1".to_owned(),
        codec: Codec::Null,
        enabled: true,
    };
    let mut started = TradeBackfill::start(settings(), &[Category::Perp]).unwrap();
    let backfill = started.get_mut(&Category::Perp).unwrap();
    assert_eq!(backfill.take_watermark("BTCUSDT"), None);
    backfill.save(marks.clone().into_iter().collect());
    drop(started);
    assert_eq!(files.watermarks().unwrap(), marks);
    let names = std::fs::read_dir(path.parent().unwrap()).unwrap();
    let aside = names
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .find(|name| name.contains("unreadable"))
        .unwrap();
    let aside = path.with_file_name(aside);
    assert_eq!(std::fs::read_to_string(aside).unwrap(), "{");

    // A market no longer recorded keeps its watermark.
    let mut started = TradeBackfill::start(settings(), &[Category::Perp]).unwrap();
    let backfill = started.get_mut(&Category::Perp).unwrap();
    assert_eq!(
        backfill.take_watermark("BTCUSDT").as_ref(),
        marks.get("BTCUSDT")
    );
    let other = marks["BTCUSDT"].clone();
    backfill.save(vec![("ETHUSDT".to_owned(), other)]);
    drop(started);
    assert_eq!(files.watermarks().unwrap().len(), 2);
}
