//! The Bybit recorder end to end, against a fake `instruments-info` and
//! websockets.

use super::*;
use crate::recorder_websocket::{
    ConnectionHealth, ConnectionLost, HEALTHY_AFTER, RECONNECT_LIMIT_ENV,
};
use crate::test_env::{
    PlayedConnection, PlayedVenue, archived_rows, capturing_nats, frames, live_updates,
    replay_recent, run_until_done, scripted_socket, segment_definition, segment_files, serve_json,
    silent_socket, until, with_recorder_env,
};
use futures_util::StreamExt;
use std::sync::atomic::Ordering;

/// The documented `instruments-info` shapes, trimmed: `BTCUSDT` on spot and
/// linear, and `DOGEUSDT`, which no sidecar names, on linear. Bybit
/// refuses this machine, so these are not copied from live responses.
fn instruments_info(target: &str) -> (u16, JsonValue) {
    let Some(query) = target.strip_prefix("/v5/market/instruments-info?") else {
        return (404, json!({"retCode": 404}));
    };
    let (category, symbol) = query
        .split_once("&symbol=")
        .map(|(category, symbol)| (category.trim_start_matches("category="), symbol))
        .unwrap();
    let base = symbol.trim_end_matches("USDT");
    let listed = matches!(
        (category, symbol),
        ("spot", "BTCUSDT") | ("linear", "BTCUSDT") | ("linear", "DOGEUSDT")
    );
    let list = if listed {
        json!([{
            "symbol": symbol, "baseCoin": base, "quoteCoin": "USDT", "status": "Trading",
            "contractType": if category == "linear" { json!("LinearPerpetual") } else { json!(null) },
            "settleCoin": if category == "linear" { json!("USDT") } else { json!(null) },
            "priceFilter": {"tickSize": "0.00001"},
            "lotSizeFilter": {"basePrecision": "0.1", "qtyStep": "1"}
        }])
    } else {
        json!([])
    };
    (
        200,
        json!({"retCode": 0, "retMsg": "OK", "result": {"category": category, "list": list}}),
    )
}

fn entries(markets: &[(&str, &str)]) -> Vec<JsonValue> {
    markets
        .iter()
        .map(|(category, symbol)| json!({"category": category, "symbol": symbol}))
        .collect()
}

/// Run `body` with the fake `instruments-info`, `markets` recorded, the spot
/// and linear websockets at `spot_ws` and `linear_ws`, depth 1 only, and
/// `category` as `BYBIT_CATEGORY`.
fn with_bybit(
    runtime: &tokio::runtime::Runtime,
    name: &str,
    markets: &[(&str, &str)],
    sockets: (&str, &str),
    category: Option<&str>,
    body: impl FnOnce(&std::path::Path),
) {
    with_bybit_vars(runtime, name, markets, sockets, category, &[], body);
}

/// [`with_bybit`], then `vars` set over its own.
pub(super) fn with_bybit_vars(
    runtime: &tokio::runtime::Runtime,
    name: &str,
    markets: &[(&str, &str)],
    (spot_ws, linear_ws): (&str, &str),
    category: Option<&str>,
    vars: &[(&str, Option<&str>)],
    body: impl FnOnce(&std::path::Path),
) {
    let rest_url = runtime.block_on(serve_json(|target, _| instruments_info(target)));
    with_recorder_env(
        name,
        &entries(markets),
        &[
            ("BYBIT_REST_URL", Some(rest_url.as_str())),
            ("BYBIT_SPOT_WS_URL", Some(spot_ws)),
            ("BYBIT_LINEAR_WS_URL", Some(linear_ws)),
            ("BYBIT_PERP_WS_URL", None),
            ("BYBIT_WS_URL", None),
            ("BYBIT_SPOT_SBE_WS_URL", None),
            ("BYBIT_LINEAR_SBE_WS_URL", None),
            ("BYBIT_PERP_SBE_WS_URL", None),
            ("BYBIT_SBE_WS_URL", None),
            ("BYBIT_ORDERBOOK_DEPTHS", Some("1")),
            ("BYBIT_CATEGORY", category),
        ]
        .into_iter()
        .chain(vars.iter().copied())
        .collect::<Vec<_>>(),
        body,
    );
}

/// Spot's connection closing must end the process, not just spot's loop,
/// or linear keeps the process alive and spot goes unrecorded.
#[test]
fn a_close_frame_on_one_category_ends_the_recorder() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (spot, linear) =
        runtime.block_on(async { (scripted_socket(1, Vec::new()).await, silent_socket().await) });
    with_bybit(
        &runtime,
        "bybit_close",
        &[("spot", "BTCUSDT"), ("linear", "BTCUSDT")],
        (&spot.url, &linear.url),
        None,
        |_| {
            crate::test_env::assert_recorder_stops(
                &runtime,
                run_from_env,
                "Bybit spot websocket closed by the venue",
            )
        },
    );
}

#[test]
fn a_category_recorder_connects_and_claims_only_its_category() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (spot, linear) =
        runtime.block_on(async { (scripted_socket(1, Vec::new()).await, silent_socket().await) });
    with_bybit(
        &runtime,
        "bybit_category",
        &[("spot", "BTCUSDT")],
        (&spot.url, &linear.url),
        Some("spot"),
        |root| {
            run_until_done(&runtime, run_from_env).expect_err("closed");
            let connections = (
                spot.connections.load(Ordering::SeqCst),
                linear.connections.load(Ordering::SeqCst),
            );
            assert_eq!(connections, (1, 0), "linear is another unit's");
            let venue = root.join("market_data").join("bybit");
            assert!(venue.join("spot").join(".writer.lock").exists());
            assert!(!venue.join("linear").exists(), "nothing written for linear");
        },
    );
}

/// The host lists only category and symbol; the recorder names the market by
/// the checked-in rule and writes the definition it looked up into the
/// segment. A market with no sidecar then replays by that name.
#[test]
fn a_newly_listed_market_records_and_replays() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let now_ms = chrono::Utc::now().timestamp_millis();
    let book = json!({
        "topic": "orderbook.1.DOGEUSDT", "type": "snapshot", "ts": now_ms, "cts": now_ms,
        "data": {"s": "DOGEUSDT", "b": [["0.2", "5"]], "a": [["0.2001", "6"]], "u": 1, "seq": 1}
    });
    let linear = runtime.block_on(scripted_socket(1, vec![book]));
    with_bybit(
        &runtime,
        "bybit_definition",
        &[("linear", "DOGEUSDT")],
        ("ws://unused", &linear.url),
        Some("perp"),
        |root| {
            let before_ns = now_timestamp_ns().unwrap() - 60_000_000_000;
            run_until_done(&runtime, run_from_env).expect_err("closed");
            let after_ns = now_timestamp_ns().unwrap() + 60_000_000_000;

            let market_data = root.join("market_data");
            let files = segment_files(&market_data.join("bybit/linear/events/DOGEUSDT"));
            assert_eq!(files.len(), 1, "{files:?}");
            let definition: bybit::MarketDefinition = segment_definition(&files[0]);
            assert_eq!(definition.instrument, "BYBIT.DOGEUSDTP");
            assert_eq!(definition.category, bybit::Category::Linear);
            assert_eq!(definition.qty_step, "1");

            let reader = crate::replay::HistoricalMarketDataReader::new(Some(market_data)).unwrap();
            let packets = reader
                .load_packets(
                    &monte_core::InstrumentId::from("BYBIT.DOGEUSDTP"),
                    before_ns as u64,
                    after_ns as u64,
                )
                .unwrap();
            assert_eq!(packets.len(), 1, "the one book");
        },
    );
}

#[test]
fn unlisted_repeated_and_other_category_entries_are_refused() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    for (markets, category, error) in [
        (
            &[("spot", "DOGEUSDT")][..],
            None,
            "Bybit lists no spot symbol DOGEUSDT",
        ),
        (
            &[("linear", "BTCUSDT"), ("linear", "BTCUSDT")],
            None,
            "listed twice",
        ),
        (
            &[("linear", "BTCUSDT"), ("spot", "BTCUSDT")],
            Some("perp"),
            "BYBIT_CATEGORY=linear records no spot market BTCUSDT",
        ),
    ] {
        with_bybit(
            &runtime,
            "bybit_refused",
            markets,
            ("ws://unused", "ws://unused"),
            category,
            |_| {
                let refused = runtime.block_on(Config::from_env()).err().expect("refused");
                assert!(format!("{refused:#}").contains(error), "{refused:#}");
            },
        );
    }
    // Binance's perp category is not Bybit's.
    with_bybit(
        &runtime,
        "bybit_perp",
        &[("perp", "BTCUSDT")],
        ("ws://unused", "ws://unused"),
        None,
        |_| assert!(runtime.block_on(Config::from_env()).is_err()),
    );
}

/// Startup claims the archive, then the config watcher reloads through
/// `from_env`, which must not claim it again.
#[test]
fn reloading_config_does_not_reclaim_the_archive() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    with_bybit(
        &runtime,
        "bybit_reload",
        &[("spot", "BTCUSDT"), ("linear", "BTCUSDT")],
        ("ws://unused", "ws://unused"),
        None,
        |_| {
            let (config, _) = crate::test_env::startup_and_reload(
                || runtime.block_on(Config::from_env()),
                |config| &config.data_dir,
            );
            let names: Vec<&str> = config
                .markets
                .iter()
                .map(|market| market.instrument_symbol.as_str())
                .collect();
            assert_eq!(names, ["BTCUSDT", "BTCUSDTP"]);
        },
    );
}

/// What the strategy reads off the live stream is what replay builds from
/// the archive, packet for packet: the frames of one socket read (two book
/// deltas and a three-trade message here) are one envelope, so one strategy
/// cycle, as replay merges them into one packet, and each delta stays its
/// own level batch inside it. The trades are one order that filled an RPI
/// order between two ordinary ones.
#[test]
fn live_packets_are_the_packets_replay_builds() {
    use crate::test_env::batched_socket;
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let now_ms = chrono::Utc::now().timestamp_millis();
    let book = |kind: &str, update_id: i64, bids: JsonValue, asks: JsonValue| {
        json!({
            "topic": "orderbook.50.DOGEUSDT", "type": kind, "ts": now_ms, "cts": now_ms,
            "data": {"s": "DOGEUSDT", "b": bids, "a": asks, "u": update_id, "seq": update_id}
        })
    };
    let trade = |id: &str, price: &str, rpi: bool| {
        json!({
            "T": now_ms, "s": "DOGEUSDT", "S": "Buy", "v": "10", "p": price,
            "L": "PlusTick", "i": id, "BT": false, "RPI": rpi, "seq": 3
        })
    };
    let snapshot = book(
        "snapshot",
        1,
        json!([["0.2", "5"], ["0.1999", "7"]]),
        json!([["0.2001", "6"], ["0.2002", "8"]]),
    );
    let sweep = vec![
        book("delta", 2, json!([]), json!([["0.2001", "0"]])),
        book("delta", 3, json!([["0.2", "4"]]), json!([])),
        json!({
            "topic": "publicTrade.DOGEUSDT", "type": "snapshot", "ts": now_ms,
            "data": [
                trade("a", "0.2001", false),
                trade("b", "0.20015", true),
                trade("c", "0.2002", false)
            ]
        }),
    ];
    let linear = runtime.block_on(batched_socket(1, vec![vec![snapshot], sweep]));
    let (nats_url, payloads) = capturing_nats();
    with_bybit_vars(
        &runtime,
        "bybit_live_packets",
        &[("linear", "DOGEUSDT")],
        ("ws://unused", &linear),
        Some("perp"),
        &[
            ("BYBIT_ORDERBOOK_DEPTHS", Some("50")),
            ("MARKET_DATA_NATS_URL", Some(nats_url.as_str())),
        ],
        |root| {
            let before_ns = now_timestamp_ns().unwrap() - 60_000_000_000;
            run_until_done(&runtime, run_from_env).expect_err("closed");
            let after_ns = now_timestamp_ns().unwrap() + 60_000_000_000;

            let instrument = monte_core::InstrumentId::from("BYBIT.DOGEUSDTP");
            let envelopes = crate::test_env::captured_envelopes(&payloads, instrument.as_str(), 2);
            let sequences: Vec<_> = envelopes
                .iter()
                .map(|envelope| envelope.meta.publisher_sequence)
                .collect();
            assert_eq!(
                sequences,
                (0..envelopes.len() as u64).map(Some).collect::<Vec<_>>(),
                "every sequence number published, in order"
            );
            let live: Vec<_> = envelopes
                .into_iter()
                .filter_map(|envelope| envelope.packet)
                .collect();

            let reader =
                crate::replay::HistoricalMarketDataReader::new(Some(root.join("market_data")))
                    .unwrap();
            let replayed = reader
                .load_packets(&instrument, before_ns as u64, after_ns as u64)
                .unwrap();
            // Replay notes each update's venue time for a simulator on venue
            // time; the live stream, which only strategies read, does not
            // carry it.
            assert!(
                replayed
                    .iter()
                    .flat_map(|packet| packet.updates())
                    .all(|update| update.header.venue_timestamp_ns.is_some())
            );
            let replayed: Vec<_> = replayed
                .into_iter()
                .map(|packet| {
                    let mut updates = packet.into_updates();
                    for update in &mut updates {
                        if !matches!(
                            update.payload,
                            monte_engine::MarketDataUpdatePayload::PublicTrade(_)
                        ) {
                            update.header.venue_timestamp_ns = None;
                        }
                    }
                    monte_engine::MarketDataPacket::new(updates)
                })
                .collect();
            assert_eq!(live, replayed);
            crate::test_env::assert_one_aggressor_order(&instrument, &live, 3);

            let sweep = live.last().expect("the sweep's packet").updates();
            assert_eq!(
                sweep
                    .iter()
                    .map(|update| {
                        if update.as_trade_update().is_some() {
                            "trade"
                        } else if update.as_multi_level_book_update().is_some() {
                            "levels"
                        } else {
                            "other"
                        }
                    })
                    .collect::<Vec<_>>(),
                ["levels", "levels", "trade", "trade", "trade"],
                "one cycle for the read, each delta its own level batch"
            );
            let off_book = sweep.iter().filter_map(|update| match &update.payload {
                monte_engine::MarketDataUpdatePayload::PublicTrade(trade) => {
                    Some((trade.is_rpi_trade(), trade.is_book_trade()))
                }
                _ => None,
            });
            assert_eq!(
                off_book.collect::<Vec<_>>(),
                [(false, true), (true, false), (false, true)]
            );
        },
    );
}

/// A connection that stops sending frames (including pongs to our pings),
/// without closing, ends the recorder within the silence limit.
#[test]
fn a_silent_connection_ends_the_recorder() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let linear = runtime.block_on(silent_socket());
    with_bybit(
        &runtime,
        "bybit_silent",
        &[("linear", "BTCUSDT")],
        ("ws://unused", &linear.url),
        Some("perp"),
        |_| {
            crate::test_env::assert_recorder_stops(
                &runtime,
                run_from_env,
                "Bybit linear websocket silent for",
            )
        },
    );
}

/// Reads the next non-ping JSON control frame sent by the recorder.
async fn next_client_op(
    ws: &mut tokio_tungstenite::WebSocketStream<tokio::net::TcpStream>,
) -> Option<JsonValue> {
    while let Some(Ok(frame)) = ws.next().await {
        if let Message::Text(text) = frame {
            let value: JsonValue = serde_json::from_str(&text).unwrap();
            if value.get("op").and_then(JsonValue::as_str) == Some("ping") {
                continue;
            }
            return Some(value);
        }
    }
    None
}

/// Rebuilds the final book state from replayed packets (price -> size).
fn final_replayed_book(
    packets: &[monte_engine::MarketDataPacket],
) -> (
    std::collections::BTreeMap<u64, f64>,
    std::collections::BTreeMap<u64, f64>,
) {
    let mut bids = std::collections::BTreeMap::new();
    let mut asks = std::collections::BTreeMap::new();
    for packet in packets {
        for update in packet.updates() {
            if let Some(snap) = update.as_book_snapshot() {
                bids.clear();
                asks.clear();
                for level in &snap.bids {
                    if level.quantity() > 0.0 {
                        bids.insert(level.price.to_bits(), level.quantity());
                    }
                }
                for level in &snap.asks {
                    if level.quantity() > 0.0 {
                        asks.insert(level.price.to_bits(), level.quantity());
                    }
                }
            } else if let Some(batch) = update.as_multi_level_book_update() {
                for level in &batch.updates {
                    let side = match level.side {
                        Side::Buy => &mut bids,
                        Side::Sell => &mut asks,
                    };
                    if level.qty_after > 0.0 {
                        side.insert(level.price.to_bits(), level.qty_after);
                    } else {
                        side.remove(&level.price.to_bits());
                    }
                }
            }
        }
    }
    (bids, asks)
}

#[test]
fn fast_and_deep_depths_use_separate_connections() {
    use tokio::net::TcpListener;
    use tokio_tungstenite::accept_async;

    let runtime = tokio::runtime::Runtime::new().unwrap();
    let now_ms = chrono::Utc::now().timestamp_millis();
    let deep_snap = json!({
        "topic": "orderbook.1000.DOGEUSDT", "type": "snapshot", "ts": now_ms, "cts": now_ms,
        "data": {
            "s": "DOGEUSDT",
            "b": [["0.2000", "5"], ["0.1990", "9"]],
            "a": [["0.2001", "6"], ["0.2010", "11"]],
            "u": 1, "seq": 1
        }
    });
    let deep_gap = json!({
        "topic": "orderbook.1000.DOGEUSDT", "type": "delta", "ts": now_ms + 5, "cts": now_ms + 5,
        "data": {
            "s": "DOGEUSDT",
            "b": [],
            "a": [["0.2010", "10"]],
            "u": 3, "seq": 1
        }
    });
    let deep_resnap = json!({
        "topic": "orderbook.1000.DOGEUSDT", "type": "snapshot", "ts": now_ms + 8, "cts": now_ms + 8,
        "data": {
            "s": "DOGEUSDT",
            "b": [["0.2000", "5"], ["0.1990", "9"]],
            "a": [["0.2001", "6"], ["0.2010", "11"]],
            "u": 4, "seq": 1
        }
    });
    let fast_snap = json!({
        "topic": "orderbook.1.DOGEUSDT", "type": "snapshot", "ts": now_ms + 10, "cts": now_ms + 10,
        "data": {
            "s": "DOGEUSDT",
            "b": [["0.2000", "8"]],
            "a": [["0.2001", "4"]],
            "u": 2, "seq": 2
        }
    });

    let fast_ops = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let deep_ops = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let (fast_ops_srv, deep_ops_srv) = (fast_ops.clone(), deep_ops.clone());

    let linear_url = runtime.block_on(async move {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            let mut fast_ws = None;
            let mut deep_ws = None;
            for _ in 0..2 {
                let (stream, _) = listener.accept().await.unwrap();
                let mut ws = accept_async(stream).await.unwrap();
                let sub = next_client_op(&mut ws).await.unwrap();
                let is_deep = sub["args"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|v| v.as_str().unwrap().starts_with("orderbook.200."));
                if is_deep {
                    deep_ops_srv.lock().unwrap().push(sub);
                    deep_ws = Some(ws);
                } else {
                    fast_ops_srv.lock().unwrap().push(sub);
                    fast_ws = Some(ws);
                }
            }
            let (mut fast_ws, mut deep_ws) = (fast_ws.unwrap(), deep_ws.unwrap());
            // Send deep snapshot + gap delta, verify deep lane resubscribes, then re-snapshot.
            deep_ws
                .send(Message::Text(deep_snap.to_string().into()))
                .await
                .unwrap();
            deep_ws
                .send(Message::Text(deep_gap.to_string().into()))
                .await
                .unwrap();
            let unsub = next_client_op(&mut deep_ws).await.unwrap();
            let resub = next_client_op(&mut deep_ws).await.unwrap();
            deep_ops_srv.lock().unwrap().extend([unsub, resub]);
            deep_ws
                .send(Message::Text(deep_resnap.to_string().into()))
                .await
                .unwrap();
            // Now send fresher fast touch, give recorder a beat to process it, then close deep.
            fast_ws
                .send(Message::Text(fast_snap.to_string().into()))
                .await
                .unwrap();
            tokio::time::sleep(Duration::from_millis(50)).await;
            let _ = deep_ws.close(None).await;
            std::future::pending::<()>().await;
        });
        url
    });

    with_bybit_vars(
        &runtime,
        "bybit_split_ws",
        &[("linear", "DOGEUSDT")],
        ("ws://unused", &linear_url),
        Some("perp"),
        &[("BYBIT_ORDERBOOK_DEPTHS", Some("1,50,200,1000"))],
        |root| {
            let before_ns = now_timestamp_ns().unwrap() - 60_000_000_000;
            let err = run_until_done(&runtime, run_from_env).expect_err("deep closed");
            assert!(
                err.to_string()
                    .contains("Bybit linear websocket closed by the venue (deep)"),
                "{err:#}"
            );
            let after_ns = now_timestamp_ns().unwrap() + 60_000_000_000;

            assert_eq!(
                *fast_ops.lock().unwrap(),
                vec![json!({
                    "op": "subscribe",
                    "args": [
                        "orderbook.1.DOGEUSDT",
                        "orderbook.50.DOGEUSDT",
                        "publicTrade.DOGEUSDT",
                    ]
                })]
            );
            assert_eq!(
                *deep_ops.lock().unwrap(),
                vec![
                    json!({
                        "op": "subscribe",
                        "args": ["orderbook.200.DOGEUSDT", "orderbook.1000.DOGEUSDT"]
                    }),
                    json!({"op": "unsubscribe", "args": ["orderbook.1000.DOGEUSDT"]}),
                    json!({"op": "subscribe", "args": ["orderbook.1000.DOGEUSDT"]}),
                ]
            );

            let reader =
                crate::replay::HistoricalMarketDataReader::new(Some(root.join("market_data")))
                    .unwrap();
            let packets = reader
                .load_packets(
                    &monte_core::InstrumentId::from("BYBIT.DOGEUSDTP"),
                    before_ns as u64,
                    after_ns as u64,
                )
                .unwrap();
            let (bids, asks) = final_replayed_book(&packets);
            assert_eq!(bids.get(&0.2000_f64.to_bits()), Some(&8.0));
            assert_eq!(bids.get(&0.1990_f64.to_bits()), Some(&9.0));
            assert_eq!(asks.get(&0.2001_f64.to_bits()), Some(&4.0));
            assert_eq!(asks.get(&0.2010_f64.to_bits()), Some(&11.0));
        },
    );
}

#[test]
fn sbe_fast_lane_merges_with_json_deep_lane_and_records_trades() {
    use super::sbe::test_encode::{self, TradeSpec};
    use tokio::net::TcpListener;
    use tokio::sync::oneshot;
    use tokio_tungstenite::accept_async;

    let runtime = tokio::runtime::Runtime::new().unwrap();
    let now_us = chrono::Utc::now().timestamp_micros();
    let now_ms = now_us / 1_000;

    let ob50_snap = test_encode::ob_l50(
        now_us,
        1,
        now_us,
        1,
        4,
        0,
        true,
        &[(2001, 6), (2002, 8)],
        &[(2000, 5), (1999, 7)],
        "DOGEUSDT",
    );
    // Depth-1 SBE BBO at seq=2 with RPI prices that must be ignored.
    let bbo = test_encode::best_ob_rpi(
        now_us + 500,
        2,
        now_us + 400,
        2,
        (2001, 4),
        (2000, 999),
        (2000, 9),
        (2001, 999),
        4,
        0,
        "DOGEUSDT",
    );
    // Lost delta on ob.50.sbe (u jumps from 1 to 3) triggers unsubscribe + subscribe on SBE fast lane.
    let ob50_gap = test_encode::ob_l50(
        now_us + 700,
        3,
        now_us + 650,
        3,
        4,
        0,
        false,
        &[(2001, 3)],
        &[],
        "DOGEUSDT",
    );
    let trade = test_encode::public_trade(
        now_us + 900,
        4,
        0,
        &[TradeSpec {
            fill_time_us: now_us + 850,
            price: 2001,
            size: 10,
            seq: 4,
            side: Side::Buy,
            block_trade: Some(false),
            rpi: Some(false),
            exec_id: "sbe-t1",
        }],
        "DOGEUSDT",
    );
    let deep_snap = json!({
        "topic": "orderbook.200.DOGEUSDT", "type": "snapshot", "ts": now_ms, "cts": now_ms,
        "data": {
            "s": "DOGEUSDT",
            "b": [["0.2000", "5"], ["0.1999", "7"], ["0.1990", "20"]],
            "a": [["0.2001", "6"], ["0.2002", "8"], ["0.2010", "25"]],
            "u": 1, "seq": 1
        }
    });

    let sbe_ops = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let deep_ops = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let (sbe_ops_srv, deep_ops_srv) = (sbe_ops.clone(), deep_ops.clone());

    let (sbe_url, deep_url) = runtime.block_on(async move {
        let sbe_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let deep_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let sbe_url = format!("ws://{}", sbe_listener.local_addr().unwrap());
        let deep_url = format!("ws://{}", deep_listener.local_addr().unwrap());
        let (deep_ready_tx, deep_ready_rx) = oneshot::channel::<()>();

        tokio::spawn(async move {
            let (stream, _) = deep_listener.accept().await.unwrap();
            let mut ws = accept_async(stream).await.unwrap();
            let sub = next_client_op(&mut ws).await.unwrap();
            deep_ops_srv.lock().unwrap().push(sub);
            ws.send(Message::Text(deep_snap.to_string().into()))
                .await
                .unwrap();
            let _ = deep_ready_tx.send(());
            std::future::pending::<()>().await;
        });

        tokio::spawn(async move {
            let (stream, _) = sbe_listener.accept().await.unwrap();
            let mut ws = accept_async(stream).await.unwrap();
            let sub = next_client_op(&mut ws).await.unwrap();
            sbe_ops_srv.lock().unwrap().push(sub);
            // Wait until the deep lane has subscribed and sent its JSON snapshot.
            let _ = deep_ready_rx.await;
            tokio::time::sleep(Duration::from_millis(50)).await;
            for frame in [ob50_snap, bbo, ob50_gap, trade] {
                ws.send(Message::Binary(frame.into())).await.unwrap();
            }
            let unsub = next_client_op(&mut ws).await.unwrap();
            let resub = next_client_op(&mut ws).await.unwrap();
            sbe_ops_srv.lock().unwrap().extend([unsub, resub]);
            let _ = ws.close(None).await;
        });

        (sbe_url, deep_url)
    });

    with_bybit_vars(
        &runtime,
        "bybit_sbe_fast_lane",
        &[("linear", "DOGEUSDT")],
        ("ws://unused", &deep_url),
        Some("perp"),
        &[
            ("BYBIT_LINEAR_SBE_WS_URL", Some(sbe_url.as_str())),
            ("BYBIT_ORDERBOOK_DEPTHS", Some("1,50,200")),
        ],
        |root| {
            let before_ns = now_timestamp_ns().unwrap() - 60_000_000_000;
            let err = run_until_done(&runtime, run_from_env).expect_err("sbe closed");
            assert!(
                err.to_string()
                    .contains("Bybit linear websocket closed by the venue (fast-sbe)"),
                "{err:#}"
            );
            let after_ns = now_timestamp_ns().unwrap() + 60_000_000_000;

            assert_eq!(
                *sbe_ops.lock().unwrap(),
                vec![
                    json!({
                        "op": "subscribe",
                        "args": [
                            "ob.rpi.1.sbe.DOGEUSDT",
                            "ob.50.sbe.DOGEUSDT",
                            "publicTrade.sbe.DOGEUSDT",
                        ]
                    }),
                    json!({"op": "unsubscribe", "args": ["ob.50.sbe.DOGEUSDT"]}),
                    json!({"op": "subscribe", "args": ["ob.50.sbe.DOGEUSDT"]}),
                ]
            );
            assert_eq!(
                *deep_ops.lock().unwrap(),
                vec![json!({"op": "subscribe", "args": ["orderbook.200.DOGEUSDT"]})]
            );

            let reader =
                crate::replay::HistoricalMarketDataReader::new(Some(root.join("market_data")))
                    .unwrap();
            let packets = reader
                .load_packets(
                    &monte_core::InstrumentId::from("BYBIT.DOGEUSDTP"),
                    before_ns as u64,
                    after_ns as u64,
                )
                .unwrap();

            // Verify cross-lane merged book: SBE normal BBO (RPI 999 ignored) + JSON L200 deep levels.
            let (bids, asks) = final_replayed_book(&packets);
            assert_eq!(bids.get(&0.2000_f64.to_bits()), Some(&9.0));
            assert_eq!(bids.get(&0.1999_f64.to_bits()), Some(&7.0));
            assert_eq!(bids.get(&0.1990_f64.to_bits()), Some(&20.0));
            assert_eq!(asks.get(&0.2001_f64.to_bits()), Some(&4.0));
            assert_eq!(asks.get(&0.2002_f64.to_bits()), Some(&8.0));
            assert_eq!(asks.get(&0.2010_f64.to_bits()), Some(&25.0));
            assert!(
                !bids.values().any(|&s| s == 999.0) && !asks.values().any(|&s| s == 999.0),
                "RPI sizes must not appear in the merged book"
            );

            let trade_updates: Vec<_> = packets
                .iter()
                .flat_map(|p| p.updates())
                .filter_map(|u| {
                    u.as_trade_update()
                        .map(|t| (u.header.venue_timestamp_ns, t.price, t.size, t.side))
                })
                .collect();
            assert_eq!(
                trade_updates,
                vec![(Some((now_us + 850) as u64 * 1_000), 0.2001, 10.0, Side::Buy)]
            );
        },
    );
}

/// Whether `request` subscribes something of `depth`.
fn subscribes(request: &JsonValue, depth: u16) -> bool {
    let prefix = format!("orderbook.{depth}.");
    let topics = request["args"].as_array().unwrap();
    topics
        .iter()
        .any(|topic| topic.as_str().unwrap().starts_with(&prefix))
}

/// A `DOGEUSDT` book message with `bids` and one far ask.
fn doge_book(
    depth: u16,
    kind: &str,
    (update_id, seq): (i64, i64),
    bids: &[(&str, &str)],
) -> Vec<Message> {
    let ms = chrono::Utc::now().timestamp_millis();
    frames([json!({
        "topic": format!("orderbook.{depth}.DOGEUSDT"), "type": kind, "ts": ms, "cts": ms,
        "data": {"s": "DOGEUSDT", "b": bids, "a": [["0.3", "1"]], "u": update_id, "seq": seq}
    })])
}

/// Each lane reset by the venue in turn, under the default reconnect limit:
/// only its own depths leave the book, the other lane keeps recording on the
/// connection it had, spot keeps recording on its own, and the lane's
/// snapshot on a new connection brings its depths back.
#[test]
fn bybit_one_lane_reset_keeps_other_lane() {
    // Bids after each step, as `price:size`.
    let after_fast_loss = [
        "0.2:5 0.1999:6 0.199:20",
        "0.2:4 0.1999:6 0.199:20",
        "0.2:4 0.1999:6 0.199:21",
        "0.2:8 0.1999:6 0.199:21",
    ];
    let after_deep_loss = [
        "0.2:5 0.1999:6 0.199:20",
        "0.2:5",
        "0.2:9",
        "0.2:9 0.1999:6 0.199:30",
    ];
    // One level fills depth 1, so the deep lane supplies the bids below it.
    let deep = |last| [("0.2000", "4"), ("0.1999", "6"), ("0.1990", last)];
    for (lost, states) in [(1, after_fast_loss), (200, after_deep_loss)] {
        let kept = if lost == 1 { 200 } else { 1 };
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let (mut linear, mut spot) = runtime.block_on(async {
            let ok = |_: &JsonValue| vec![json!({"op": "subscribe", "success": true})];
            (PlayedVenue::open(ok).await, PlayedVenue::open(ok).await)
        });
        let (nats_url, payloads) = capturing_nats();
        let (spot_url, linear_url) = (spot.url.clone(), linear.url.clone());
        with_bybit_vars(
            &runtime,
            "bybit_one_lane_reset",
            &[("linear", "DOGEUSDT"), ("spot", "BTCUSDT")],
            (&spot_url, &linear_url),
            None,
            &[
                ("BYBIT_ORDERBOOK_DEPTHS", Some("1,200")),
                ("MARKET_DATA_NATS_URL", Some(nats_url.as_str())),
                (RECONNECT_LIMIT_ENV, None),
            ],
            |root| {
                let config = runtime.block_on(Config::from_env()).unwrap();
                let schema = include_str!("../../schemas/bybit_market_event.avsc");
                let schema = Box::leak(Box::new(Schema::parse_str(schema).unwrap()));
                let mut apps = CategoryApp::from_config(config, schema).unwrap();
                let published = |instrument: &str| live_updates(&payloads, instrument);
                let script = async {
                    let mut doge = 0;
                    // Send `messages`, and wait for them to be recorded.
                    let mut step = async |lane: &PlayedConnection, messages| {
                        lane.send(messages);
                        doge = published("DOGEUSDTP") + 1;
                        until("DOGEUSDT's update", || published("DOGEUSDTP") >= doge).await;
                    };
                    let spot_trade = |id: usize| {
                        let mut trade = linear_trade(id);
                        trade["topic"] = json!("publicTrade.BTCUSDT");
                        trade["data"][0]["s"] = json!("BTCUSDT");
                        frames([trade])
                    };
                    let spot_fast = spot.connection(|first| subscribes(first, 1)).await;
                    let lost_lane = linear.connection(|first| subscribes(first, lost)).await;
                    let kept_lane = linear.connection(|first| subscribes(first, kept)).await;
                    let (fast_lane, deep_lane) = if lost == 1 {
                        (&lost_lane, &kept_lane)
                    } else {
                        (&kept_lane, &lost_lane)
                    };
                    step(
                        fast_lane,
                        doge_book(1, "snapshot", (1, 2), &[("0.2000", "5")]),
                    )
                    .await;
                    let snapshot = deep("20");
                    step(deep_lane, doge_book(200, "snapshot", (1, 1), &snapshot)).await;

                    let subscribed = lost_lane.first.clone();
                    let before = published("DOGEUSDTP");
                    lost_lane.reset();
                    until("the lost depths to go", || published("DOGEUSDTP") > before).await;
                    spot_fast.send(spot_trade(1));
                    until("spot's trade", || published("BTCUSDT") == 1).await;
                    let update = if kept == 200 {
                        doge_book(200, "delta", (2, 3), &[("0.1990", "21")])
                    } else {
                        doge_book(1, "snapshot", (2, 3), &[("0.2000", "9")])
                    };
                    step(&kept_lane, update).await;

                    let restored = linear.connection(|first| subscribes(first, lost)).await;
                    assert_eq!(restored.first, subscribed, "all it carried, again");
                    let snapshot = if lost == 1 {
                        doge_book(1, "snapshot", (1, 4), &[("0.2000", "8")])
                    } else {
                        doge_book(200, "snapshot", (1, 2), &deep("30"))
                    };
                    step(&restored, snapshot).await;
                    spot_fast.send(spot_trade(2));
                    until("spot's trade", || published("BTCUSDT") == 2).await;
                };
                let failed = runtime.block_on(async {
                    let recording = try_join_all(apps.iter_mut().map(|app| app.run_loop(false)));
                    tokio::select! {
                        ended = recording => Some(ended.map(|_| ())),
                        () = script => None,
                    }
                });
                assert!(failed.is_none(), "the recorder ended: {failed:?}");
                for app in &mut apps {
                    app.flush_live().unwrap();
                    app.close_writers().unwrap();
                }
                // Two lanes each, and the lost lane's second connection.
                assert_eq!(linear.connections.load(Ordering::SeqCst), 3);
                assert_eq!(spot.connections.load(Ordering::SeqCst), 2);

                let market_data = root.join("market_data");
                let packets = replay_recent(&market_data, "BYBIT.DOGEUSDTP").unwrap();
                let mut books: Vec<String> = (1..=packets.len())
                    .map(|count| {
                        let (bids, _) = final_replayed_book(&packets[..count]);
                        let levels = bids
                            .iter()
                            .rev()
                            .map(|(price, size)| format!("{}:{size}", f64::from_bits(*price)));
                        levels.collect::<Vec<_>>().join(" ")
                    })
                    .collect();
                books.dedup();
                // The first book is the fast lane's alone.
                assert_eq!(books.remove(0), "0.2:5");
                assert_eq!(books, states, "depth {lost}'s connection lost");
                let spot_rows = archived_rows(&market_data.join("bybit/spot/events/BTCUSDT"));
                assert_eq!(spot_rows.len(), 2, "both spot trades");
            },
        );
    }
}

/// The one app that records `config`'s only category.
fn only_app(config: Config) -> CategoryApp {
    let schema = include_str!("../../schemas/bybit_market_event.avsc");
    let schema = Box::leak(Box::new(Schema::parse_str(schema).unwrap()));
    let mut apps = CategoryApp::from_config(config, schema).unwrap();
    assert_eq!(apps.len(), 1);
    apps.pop().unwrap()
}

/// Both lanes reset at once, twice: the book empties each time, and both new
/// connections' snapshots rebuild all of it. One reconnect in a row is
/// allowed, so the second loss is survived only because each lane was healthy
/// again in between, which starts its count over.
#[test]
fn both_lanes_lost_rebuild_the_whole_book_and_start_the_retry_count_over() {
    const ROUNDS: i64 = 3;
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let mut linear = runtime.block_on(PlayedVenue::open(|_| {
        vec![json!({"op": "subscribe", "success": true})]
    }));
    let (nats_url, payloads) = capturing_nats();
    let linear_url = linear.url.clone();
    with_bybit_vars(
        &runtime,
        "bybit_both_lanes_reset",
        &[("linear", "DOGEUSDT")],
        ("ws://unused", &linear_url),
        None,
        &[
            ("BYBIT_ORDERBOOK_DEPTHS", Some("1,200")),
            ("MARKET_DATA_NATS_URL", Some(nats_url.as_str())),
            (RECONNECT_LIMIT_ENV, Some("1")),
        ],
        |root| {
            let mut app = only_app(runtime.block_on(Config::from_env()).unwrap());
            let published = || live_updates(&payloads, "DOGEUSDTP");
            let script = async {
                let step = async |lane: &PlayedConnection, messages| {
                    let wanted = published() + 1;
                    lane.send(messages);
                    until("DOGEUSDT's update", || published() >= wanted).await;
                };
                for round in 0..ROUNDS {
                    let fast = linear.connection(|first| subscribes(first, 1)).await;
                    let deep = linear.connection(|first| subscribes(first, 200)).await;
                    let seq = |step: i64| round * 10 + step;
                    let bids = [("0.2000", "4"), ("0.1999", "6"), ("0.1990", "20")];
                    let book = doge_book(1, "snapshot", (1, seq(2)), &[("0.2000", "5")]);
                    step(&fast, book).await;
                    let book = doge_book(200, "snapshot", (1, seq(1)), &bids);
                    step(&deep, book).await;
                    tokio::time::sleep(HEALTHY_AFTER).await;
                    let book = doge_book(200, "delta", (2, seq(3)), &[("0.1990", "21")]);
                    step(&deep, book).await;
                    let book = doge_book(1, "snapshot", (2, seq(4)), &[("0.2000", "9")]);
                    step(&fast, book).await;
                    if round + 1 < ROUNDS {
                        // Each lane's loss changes the book once.
                        let wanted = published() + 2;
                        fast.reset();
                        deep.reset();
                        until("the book to empty", || published() >= wanted).await;
                    }
                }
            };
            let failed = runtime.block_on(async {
                tokio::select! {
                    ended = app.run_loop(false) => Some(ended),
                    () = script => None,
                }
            });
            assert!(failed.is_none(), "the recorder ended: {failed:?}");
            app.flush_live().unwrap();
            app.close_writers().unwrap();
            assert_eq!(linear.connections.load(Ordering::SeqCst), 6);

            let packets = replay_recent(&root.join("market_data"), "BYBIT.DOGEUSDTP").unwrap();
            let mut books: Vec<String> = (1..=packets.len())
                .map(|count| {
                    let (bids, _) = final_replayed_book(&packets[..count]);
                    let levels = bids
                        .iter()
                        .rev()
                        .map(|(price, size)| format!("{}:{size}", f64::from_bits(*price)));
                    levels.collect::<Vec<_>>().join(" ")
                })
                .collect();
            books.dedup();
            let whole = "0.2:9 0.1999:6 0.199:21";
            let rebuilt: Vec<&String> = books
                .iter()
                .filter(|book| book.is_empty() || *book == whole)
                .collect();
            assert_eq!(rebuilt, [whole, "", whole, "", whole], "{books:?}");
            assert_eq!(books.last().unwrap(), whole);
        },
    );
}

/// A hot-added market is recorded from the moment anything is subscribed for
/// it: the venue answers the subscription with its snapshot at once, and a lane
/// that is down during the add subscribes it with the rest when it is back.
#[test]
fn a_hot_added_market_is_registered_before_it_is_subscribed() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let mut linear = runtime.block_on(PlayedVenue::open(|request| {
        let mut answers = vec![json!({"op": "subscribe", "success": true})];
        let asked = request["args"].as_array();
        if asked.is_some_and(|topics| topics.contains(&json!("orderbook.200.DOGEUSDT"))) {
            let book = doge_book(200, "snapshot", (1, 1), &[("0.2000", "4")]);
            answers.extend(
                book.iter()
                    .map(|frame| serde_json::from_str(frame.to_text().unwrap()).unwrap()),
            );
        }
        answers
    }));
    let linear_url = linear.url.clone();
    with_bybit_vars(
        &runtime,
        "bybit_hot_add_order",
        &[("linear", "BTCUSDT")],
        ("ws://unused", &linear_url),
        None,
        &[
            ("BYBIT_ORDERBOOK_DEPTHS", Some("1,200")),
            (RECONNECT_LIMIT_ENV, None),
        ],
        |_| {
            let initial = runtime.block_on(Config::from_env()).unwrap();
            let mut with_doge = initial.clone();
            let mut doge = initial.markets[0].clone();
            doge.symbol = "DOGEUSDT".to_string();
            doge.instrument_symbol = "DOGEUSDTP".to_string();
            with_doge.markets.push(doge);
            let mut app = only_app(initial);
            runtime.block_on(async {
                let mut lanes = app.connect().await.unwrap();
                let _fast = linear.connection(|first| subscribes(first, 1)).await;
                let mut deep = linear.connection(|first| subscribes(first, 200)).await;
                let lost = ConnectionLost("the test drops it".to_string());
                app.lose(&mut lanes[0], lost.into()).unwrap();
                app.refresh_config(&mut lanes, with_doge).await.unwrap();

                // The lane that is up asks for the new market only.
                let asked = deep.request().await;
                assert_eq!(asked["args"], json!(["orderbook.200.DOGEUSDT"]));
                // Its answer is recorded, and the other lane comes back.
                let played = async {
                    while !app.markets["DOGEUSDT"].book.is_started() || lanes[0].link().is_none() {
                        let (index, event) = next_event(&mut lanes, 0).await;
                        app.handle_event(&mut lanes[index], event).await.unwrap();
                    }
                };
                tokio::time::timeout(Duration::from_secs(10), played)
                    .await
                    .expect("DOGEUSDT's book and the lost lane");
                let restored = linear.connection(|first| subscribes(first, 1)).await;
                let topics = restored.first["args"].as_array().unwrap();
                for topic in [
                    "orderbook.1.BTCUSDT",
                    "publicTrade.BTCUSDT",
                    "orderbook.1.DOGEUSDT",
                    "publicTrade.DOGEUSDT",
                ] {
                    assert!(topics.contains(&json!(topic)), "{topic}: {topics:?}");
                }
            });
            app.close_writers().unwrap();
        },
    );
}

/// A book or trade frame, JSON or SBE, says nothing about a connection's
/// health if its symbol is not recorded.
#[test]
fn frames_of_unrecorded_symbols_are_not_market_data() {
    use super::sbe::test_encode::{self, TradeSpec};

    let runtime = tokio::runtime::Runtime::new().unwrap();
    with_bybit_vars(
        &runtime,
        "bybit_unrecorded_symbols",
        &[("linear", "DOGEUSDT")],
        ("ws://unused", "ws://unused"),
        None,
        &[("BYBIT_ORDERBOOK_DEPTHS", Some("1,50,200"))],
        |_| {
            let mut app = only_app(runtime.block_on(Config::from_env()).unwrap());
            let (json_fast, sbe_fast) = (
                WsLane::Fast(FastProtocol::Json),
                WsLane::Fast(FastProtocol::Sbe),
            );
            let now_us = chrono::Utc::now().timestamp_micros();
            let messages = |symbol: &str| {
                let renamed = |message: Message| {
                    let text = message.to_text().unwrap().replace("DOGEUSDT", symbol);
                    Message::Text(text.into())
                };
                let book = |depth| {
                    let book = doge_book(depth, "snapshot", (1, 1), &[("0.2000", "4")]);
                    renamed(book.into_iter().next().unwrap())
                };
                let trade = renamed(Message::Text(linear_trade(1).to_string().into()));
                let sbe_trade = TradeSpec {
                    fill_time_us: now_us,
                    price: 2001,
                    size: 10,
                    seq: 4,
                    side: Side::Buy,
                    block_trade: Some(false),
                    rpi: Some(false),
                    exec_id: "t1",
                };
                let (asks, bids) = ([(2001, 6)], [(2000, 5)]);
                let sbe_bbo = test_encode::best_ob_rpi(
                    now_us, 2, now_us, 2, asks[0], asks[0], bids[0], bids[0], 4, 0, symbol,
                );
                let sbe_book =
                    test_encode::ob_l50(now_us, 3, now_us, 1, 4, 0, true, &asks, &bids, symbol);
                let sbe_trades = test_encode::public_trade(now_us, 4, 0, &[sbe_trade], symbol);
                [
                    ("JSON fast book", json_fast, book(1)),
                    ("JSON deep book", WsLane::Deep, book(200)),
                    ("JSON trade", json_fast, trade),
                    ("SBE top of book", sbe_fast, Message::Binary(sbe_bbo.into())),
                    ("SBE book", sbe_fast, Message::Binary(sbe_book.into())),
                    ("SBE trade", sbe_fast, Message::Binary(sbe_trades.into())),
                ]
            };
            let mut unrecorded = ConnectionHealth::new();
            let mut recorded: Vec<_> = (0..6).map(|_| ConnectionHealth::new()).collect();
            std::thread::sleep(HEALTHY_AFTER);
            let read_ns = now_timestamp_ns().unwrap();
            for (what, lane, message) in messages("XRPUSDT") {
                let handled = app.handle_message(message, lane, read_ns).unwrap();
                assert_eq!(handled, Handled::Control, "{what}");
                unrecorded.note(handled);
                assert!(!unrecorded.is_healthy(), "{what}");
            }
            for ((what, lane, message), health) in
                messages("DOGEUSDT").into_iter().zip(&mut recorded)
            {
                let handled = app.handle_message(message, lane, read_ns).unwrap();
                assert_eq!(handled, Handled::MarketData, "{what}");
                health.note(handled);
                assert!(health.is_healthy(), "{what}");
            }
            app.close_writers().unwrap();
        },
    );
}

/// Connections that carry only frames of a symbol not recorded never count as
/// healthy, however long they last, so losing them runs out of reconnects.
#[test]
fn connections_carrying_only_unrecorded_symbols_run_out_of_reconnects() {
    let book = doge_book(1, "snapshot", (1, 1), &[("0.2000", "4")]);
    let trade = frames([linear_trade(1)]);
    for (case, messages) in [("book", book), ("trade", trade)] {
        let messages: Vec<Message> = messages
            .iter()
            .map(|frame| frame.to_text().unwrap().replace("DOGEUSDT", "XRPUSDT"))
            .map(|text| Message::Text(text.into()))
            .collect();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let mut linear = runtime.block_on(PlayedVenue::open(|_| {
            vec![json!({"op": "subscribe", "success": true})]
        }));
        let linear_url = linear.url.clone();
        with_bybit_vars(
            &runtime,
            "bybit_only_unrecorded",
            &[("linear", "DOGEUSDT")],
            ("ws://unused", &linear_url),
            None,
            &[(RECONNECT_LIMIT_ENV, Some("1"))],
            |_| {
                let mut app = only_app(runtime.block_on(Config::from_env()).unwrap());
                let script = async {
                    for _ in 0..2 {
                        let lane = linear.connection(|first| subscribes(first, 1)).await;
                        tokio::time::sleep(HEALTHY_AFTER).await;
                        lane.send(messages.clone());
                        // A reset drops what the recorder has not read yet.
                        tokio::time::sleep(Duration::from_millis(200)).await;
                        lane.reset();
                    }
                };
                let (ended, ()) = runtime.block_on(async {
                    let limit = Duration::from_secs(20);
                    let recording = tokio::time::timeout(limit, app.run_loop(false));
                    tokio::join!(recording, script)
                });
                let error = ended.expect("the recorder to end").unwrap_err();
                let gave_up = "gave up after 1 reconnects in a row";
                assert_eq!(error.to_string(), gave_up, "{case}: {error:#}");
                app.close_writers().unwrap();
            },
        );
    }
}

/// Silence on the deep lane ends the recorder even while the fast lane stays active.
#[test]
fn a_silent_deep_lane_ends_the_recorder() {
    use tokio::net::TcpListener;
    use tokio_tungstenite::accept_async;

    let runtime = tokio::runtime::Runtime::new().unwrap();
    let deep = runtime.block_on(silent_socket());
    let fast_url = runtime.block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = accept_async(stream).await.unwrap();
            let _ = next_client_op(&mut ws).await;
            let mut tick = tokio::time::interval(Duration::from_millis(200));
            loop {
                tick.tick().await;
                if ws
                    .send(Message::Text(
                        json!({"op": "pong", "success": true}).to_string().into(),
                    ))
                    .await
                    .is_err()
                {
                    break;
                }
            }
        });
        url
    });
    with_bybit_vars(
        &runtime,
        "bybit_silent_deep",
        &[("linear", "BTCUSDT")],
        ("ws://unused", &deep.url),
        Some("perp"),
        &[
            ("BYBIT_LINEAR_SBE_WS_URL", Some(fast_url.as_str())),
            ("BYBIT_ORDERBOOK_DEPTHS", Some("1,200")),
        ],
        |_| {
            let error = run_until_done(&runtime, run_from_env).expect_err("deep silent");
            assert!(
                error
                    .to_string()
                    .contains("Bybit linear websocket silent for")
                    && error.to_string().contains("(deep)"),
                "{error:#}"
            );
        },
    );
}

#[test]
fn refresh_config_subscribes_new_markets_on_both_lanes_and_guards_sbe_url_changes() {
    use futures_util::sink;

    let runtime = tokio::runtime::Runtime::new().unwrap();
    with_bybit_vars(
        &runtime,
        "bybit_refresh_dual",
        &[("linear", "BTCUSDT")],
        ("ws://unused", "ws://deep"),
        Some("perp"),
        &[
            ("BYBIT_LINEAR_SBE_WS_URL", Some("ws://sbe")),
            ("BYBIT_ORDERBOOK_DEPTHS", Some("1,50,200")),
        ],
        |_| {
            let schema = Box::leak(Box::new(
                Schema::parse_str(include_str!("../../schemas/bybit_market_event.avsc")).unwrap(),
            ));
            let initial = runtime.block_on(Config::from_env()).unwrap();
            let mut app = CategoryApp::from_config(initial.clone(), schema)
                .unwrap()
                .pop()
                .unwrap();

            // Build a new config that adds DOGEUSDT with the same connection settings.
            let mut added_cfg = initial.clone();
            let mut doge = initial.markets[0].clone();
            doge.symbol = "DOGEUSDT".to_string();
            doge.instrument_symbol = "DOGEUSDTP".to_string();
            added_cfg.markets.push(doge);

            let fast_sent = std::sync::Arc::new(std::sync::Mutex::new(Vec::<JsonValue>::new()));
            let deep_sent = std::sync::Arc::new(std::sync::Mutex::new(Vec::<JsonValue>::new()));
            let make_sink = |out: std::sync::Arc<std::sync::Mutex<Vec<JsonValue>>>| {
                sink::unfold(out, |out, msg: Message| async move {
                    if let Message::Text(text) = msg {
                        out.lock()
                            .unwrap()
                            .push(serde_json::from_str(&text).unwrap());
                    }
                    Ok::<_, WsError>(out)
                })
            };
            let mut fast_sink = Box::pin(make_sink(fast_sent.clone()));
            let mut deep_sink = Box::pin(make_sink(deep_sent.clone()));

            let mut hot_add = |app: &mut CategoryApp, config: Config| {
                let added = app.add_new_markets(&config).unwrap();
                runtime.block_on(async {
                    let fast = WsLane::Fast(FastProtocol::Sbe);
                    app.subscribe(&mut fast_sink, fast, &added).await.unwrap();
                    app.subscribe(&mut deep_sink, WsLane::Deep, &added)
                        .await
                        .unwrap();
                });
            };
            hot_add(&mut app, added_cfg);
            assert!(app.markets.contains_key("DOGEUSDT"));
            assert_eq!(
                *fast_sent.lock().unwrap(),
                vec![json!({
                    "op": "subscribe",
                    "args": [
                        "ob.rpi.1.sbe.DOGEUSDT",
                        "ob.50.sbe.DOGEUSDT",
                        "publicTrade.sbe.DOGEUSDT",
                    ]
                })]
            );
            assert_eq!(
                *deep_sent.lock().unwrap(),
                vec![json!({"op": "subscribe", "args": ["orderbook.200.DOGEUSDT"]})]
            );

            // Changing sbe_ws_url must not hot-subscribe additional markets (restart required).
            let mut changed_sbe_cfg = initial;
            changed_sbe_cfg.linear_sbe_ws_url = Some("ws://sbe-other".to_string());
            let mut extra = changed_sbe_cfg.markets[0].clone();
            extra.symbol = "ETHUSDT".to_string();
            extra.instrument_symbol = "ETHUSDTP".to_string();
            changed_sbe_cfg.markets.push(extra);

            fast_sent.lock().unwrap().clear();
            deep_sent.lock().unwrap().clear();
            hot_add(&mut app, changed_sbe_cfg);
            assert!(!app.markets.contains_key("ETHUSDT"));
            assert!(fast_sent.lock().unwrap().is_empty());
            assert!(deep_sent.lock().unwrap().is_empty());
        },
    );
}

fn linear_trade(id: usize) -> JsonValue {
    let now_ms = chrono::Utc::now().timestamp_millis();
    json!({
        "topic": "publicTrade.DOGEUSDT", "type": "snapshot", "ts": now_ms,
        "data": [{
            "T": now_ms, "s": "DOGEUSDT", "S": "Buy", "v": "10", "p": "0.2",
            "L": "PlusTick", "i": id.to_string(), "BT": false, "seq": id
        }]
    })
}

/// Wait out the end of a minute: an image made due by hand comes due again on
/// the boundary, which a test counting images must not cross.
fn clear_the_minute_boundary() {
    let now_ns = now_timestamp_ns().unwrap();
    let left = Duration::from_nanos((next_image_ns(now_ns) - now_ns) as u64);
    if left < Duration::from_secs(5) {
        std::thread::sleep(left);
    }
}

/// The instruments of the envelopes a recorder publishes, in order, when
/// `books` markets' minute images come due as the venue starts on `steps`, a
/// millisecond apart. Checks that every image went out, once, as its market's
/// second envelope.
fn publish_with_images_due(name: &str, books: usize, steps: Vec<Vec<JsonValue>>) -> Vec<String> {
    // The recorder's own runtime: its one thread also polls the sockets.
    let runtime = crate::feed_thread::runtime(false).unwrap();
    let subscribes = (2 * (books + 1)).div_ceil(MAX_SUBSCRIBE_ARGS_PER_REQUEST);
    let (linear, _) = runtime.block_on(crate::latency_bench::paced_socket(subscribes, steps));
    let (nats_url, payloads) = crate::test_env::capturing_nats();
    let symbols: Vec<String> = (0..books).map(|n| format!("BOOK{n}USDT")).collect();
    with_bybit_vars(
        &runtime,
        name,
        &[("linear", "DOGEUSDT")],
        ("ws://unused", &linear),
        Some("perp"),
        &[
            ("BYBIT_ORDERBOOK_DEPTHS", Some("50")),
            ("MARKET_DATA_NATS_URL", Some(nats_url.as_str())),
        ],
        |root| {
            let config = runtime.block_on(Config::from_env()).unwrap();
            let schema = include_str!("../../schemas/bybit_market_event.avsc");
            let schema = Box::leak(Box::new(Schema::parse_str(schema).unwrap()));
            let mut app = CategoryApp::from_config(config.clone(), schema)
                .unwrap()
                .remove(0);
            let side = |sign: f64| {
                (1..=1_500)
                    .map(|n| {
                        [
                            format!("{:.1}", 5_000.0 + sign * n as f64 * 0.1),
                            "1.5".into(),
                        ]
                    })
                    .collect::<Vec<[String; 2]>>()
            };
            for symbol in &symbols {
                let mut market = config.markets[0].clone();
                market.symbol = symbol.clone();
                market.instrument_symbol = format!("{symbol}P");
                app.add_market(&config, market).unwrap();
                let now_ns = now_timestamp_ns().unwrap();
                let snapshot = json!({
                    "topic": format!("orderbook.50.{symbol}"), "type": "snapshot",
                    "ts": now_ns / 1_000_000, "cts": now_ns / 1_000_000,
                    "data": {"s": symbol, "b": side(-1.0), "a": side(1.0), "u": 1, "seq": 1}
                });
                let lane = WsLane::Fast(FastProtocol::Json);
                app.handle_text(&snapshot.to_string(), lane, now_ns)
                    .unwrap();
                app.flush_live().unwrap();
                app.markets.get_mut(symbol).unwrap().next_image_ns = Some(0);
            }
            clear_the_minute_boundary();
            run_until_done(&runtime, || app.run_loop(true)).expect_err("closed");
            app.flush_live().unwrap();
            app.close_writers().unwrap();
            for symbol in &symbols {
                let files =
                    segment_files(&root.join("market_data/bybit/linear/events").join(symbol));
                let rows = files.iter().map(|file| crate::test_env::segment_rows(file));
                assert_eq!(rows.sum::<usize>(), 2, "{symbol}'s snapshot and image");
            }
        },
    );
    std::thread::sleep(Duration::from_millis(500));
    let mut sequences: HashMap<String, Vec<u64>> = HashMap::new();
    let mut published = Vec::new();
    for payload in payloads.lock().unwrap().iter() {
        let envelope: JsonValue = serde_json::from_slice(payload).unwrap();
        // The publisher's instrument lists carry no sequence.
        let Some(sequence) = envelope["publisher_sequence"].as_u64() else {
            continue;
        };
        let instrument = envelope["instrument"].as_str().unwrap().to_owned();
        sequences
            .entry(instrument.clone())
            .or_default()
            .push(sequence);
        published.push(instrument);
    }
    let trades = sequences.remove("DOGEUSDTP").unwrap();
    assert_eq!(trades, (0..trades.len() as u64).collect::<Vec<_>>());
    assert_eq!(sequences.len(), books);
    assert!(
        sequences.values().all(|image| image == &[0, 1]),
        "{sequences:?}"
    );
    published.split_off(books)
}

/// Markets' minute images come due together, but the updates that arrive
/// while one is written go out before the next.
#[test]
fn live_updates_go_out_between_minute_images() {
    let steps = (0..400).map(|id| vec![linear_trade(id)]).collect();
    let published = publish_with_images_due("bybit_image_turns", 16, steps);
    let runs = published.split(|instrument| instrument == "DOGEUSDTP");
    let longest = runs.map(<[String]>::len).max().unwrap();
    assert!(longest <= 8, "{longest} of 16 images in a row");
}

/// A socket that never runs dry delays the images but does not stop them.
#[test]
fn a_flood_of_frames_does_not_stop_the_minute_images() {
    let flood = (0..30_000).map(linear_trade).collect();
    let published = publish_with_images_due("bybit_image_flood", 4, vec![flood]);
    let last = published
        .iter()
        .rposition(|instrument| instrument != "DOGEUSDTP")
        .unwrap();
    assert!(
        last < published.len() / 2,
        "the last image went out {last} envelopes into {}",
        published.len()
    );
}

/// A minute image's envelope, byte for byte, and its archive row: what
/// consumers and replay read does not depend on the turn that writes it.
#[test]
fn a_minute_images_envelope_and_row_are_fixed() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (nats_url, payloads) = crate::test_env::capturing_nats();
    with_bybit_vars(
        &runtime,
        "bybit_image_bytes",
        &[("linear", "DOGEUSDT")],
        ("ws://unused", "ws://unused"),
        Some("perp"),
        &[
            ("BYBIT_ORDERBOOK_DEPTHS", Some("50")),
            ("MARKET_DATA_NATS_URL", Some(nats_url.as_str())),
        ],
        |root| {
            let config = runtime.block_on(Config::from_env()).unwrap();
            let schema = include_str!("../../schemas/bybit_market_event.avsc");
            let schema = Box::leak(Box::new(Schema::parse_str(schema).unwrap()));
            let mut app = CategoryApp::from_config(config, schema).unwrap().remove(0);
            let received_ns = now_timestamp_ns().unwrap();
            let image_ns = next_image_ns(received_ns);
            let ms = received_ns / 1_000_000;
            let snapshot = json!({
                "topic": "orderbook.50.DOGEUSDT", "type": "snapshot", "ts": ms, "cts": ms,
                "data": {"s": "DOGEUSDT", "u": 7, "seq": 9,
                         "b": [["0.2", "5"], ["0.1999", "7"]], "a": [["0.2001", "6"]]}
            });
            app.handle_text(
                &snapshot.to_string(),
                WsLane::Fast(FastProtocol::Json),
                received_ns,
            )
            .unwrap();
            app.flush_live().unwrap();
            app.write_due_images(image_ns).unwrap();
            app.flush_live().unwrap();
            app.close_writers().unwrap();

            crate::test_env::captured_envelopes(&payloads, "BYBIT.DOGEUSDTP", 2);
            let payload = payloads
                .lock()
                .unwrap()
                .iter()
                .map(|payload| String::from_utf8(payload.clone()).unwrap())
                .rfind(|payload| payload.contains(r#""publisher_sequence":1,"#))
                .unwrap();
            let envelope: JsonValue = serde_json::from_str(&payload).unwrap();
            let session = envelope["publisher_session_id"].as_str().unwrap();
            let published_ns = &envelope["published_ts_ns"];
            assert_eq!(
                payload,
                format!(
                    concat!(
                        r#"{{"schema_version":1,"feed_id":"BYBIT.DOGEUSDTP.default","exchange":"BYBIT","instrument":"DOGEUSDTP","market_type":"linear","channel":"default","#,
                        r#""publisher_sequence":1,"publisher_session_id":"{session}","#,
                        r#""packet_type":"Data","event_ts_ns":{received_ns},"received_ts_ns":{received_ns},"normalized_ts_ns":{received_ns},"#,
                        r#""source":{{"source_sequence":9}},"#,
                        r#""updates":[{{"#,
                        r#""asks":[{{"price":0.2001,"quantity":6.0}}],"#,
                        r#""bids":[{{"price":0.2,"quantity":5.0}},{{"price":0.1999,"quantity":7.0}}],"type":"BookSnapshot"}}],"#,
                        r#""published_ts_ns":{published_ns}}}"#,
                    ),
                    session = session,
                    received_ns = received_ns,
                    published_ns = published_ns,
                )
            );
            let file = segment_files(root).pop().unwrap();
            let rows = apache_avro::Reader::new(std::fs::File::open(file).unwrap()).unwrap();
            let row = JsonValue::try_from(rows.last().unwrap().unwrap()).unwrap();
            assert_eq!(
                row,
                json!({
                    "eventType": "Snapshot", "sequenceNumber": 1, "sourceSequence": 9,
                    "updateId": null, "bookDepth": null, "timestampNs": image_ns,
                    "receivedTimestampNs": image_ns, "category": "linear", "symbol": "DOGEUSDT",
                    "payload": {"bids": [{"price": 0.2, "size": 5.0}, {"price": 0.1999, "size": 7.0}], "asks": [{"price": 0.2001, "size": 6.0}]}
                })
            );
        },
    );
}
