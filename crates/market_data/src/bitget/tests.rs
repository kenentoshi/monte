//! End-to-end Bitget recorder tests against a fake REST API and scripted WebSocket.

use super::*;
use crate::recorder_websocket::RECONNECT_LIMIT_ENV;
use crate::replay::HistoricalMarketDataReader;
use crate::test_env::{
    Hangup, Pace, assert_gave_up, assert_idle_unhealthy, assert_recorder_stops, frames,
    reconnect_books, reconnecting_socket, replayed_best_bid, run_until_done, scripted_socket,
    segment_definition, segment_files, serve_json, with_recorder_env,
};
use futures_util::StreamExt;
use monte_core::{InstrumentId, Side};
use monte_engine::{MarketDataUpdatePayload, PublicTradeUpdate, SnapshotUpdate};
use serde_json::{Value as JsonValue, json};
use std::sync::atomic::Ordering;

fn rest_response(target: &str) -> (u16, JsonValue) {
    if target == "/api/v3/market/instruments?category=SPOT" {
        (
            200,
            json!({
                "code": "00000",
                "msg": "success",
                "requestTime": 1796656706259_i64,
                "data": [
                    {
                        "symbol": "BTCUSDT",
                        "category": "SPOT",
                        "baseCoin": "BTC",
                        "quoteCoin": "USDT",
                        "pricePrecision": "2",
                        "quantityPrecision": "6",
                        "minOrderQty": "0",
                        "minOrderAmount": "1",
                        "status": "online"
                    },
                    {
                        "symbol": "ETHUSDT",
                        "category": "SPOT",
                        "baseCoin": "ETH",
                        "quoteCoin": "USDT",
                        "pricePrecision": "2",
                        "quantityPrecision": "4",
                        "minOrderQty": "0.0005",
                        "minOrderAmount": "1",
                        "status": "online"
                    }
                ]
            }),
        )
    } else if target == "/api/v3/market/instruments?category=USDT-FUTURES" {
        (
            200,
            json!({
                "code": "00000",
                "msg": "success",
                "requestTime": 1796656706571_i64,
                "data": [
                    {
                        "symbol": "BTCUSDT",
                        "category": "USDT-FUTURES",
                        "baseCoin": "BTC",
                        "quoteCoin": "USDT",
                        "pricePrecision": "1",
                        "quantityPrecision": "4",
                        "priceMultiplier": "0.1",
                        "quantityMultiplier": "0.0001",
                        "minOrderQty": "0.0001",
                        "minOrderAmount": "5",
                        "type": "perpetual",
                        "status": "online"
                    }
                ]
            }),
        )
    } else {
        (404, json!({"code": "40404", "msg": target}))
    }
}

fn with_bitget(
    runtime: &tokio::runtime::Runtime,
    name: &str,
    entries: &[JsonValue],
    ws_url: &str,
    category: Option<&str>,
    body: impl FnOnce(&std::path::Path),
) {
    let rest_url = runtime.block_on(serve_json(|target, _| rest_response(target)));
    with_recorder_env(
        name,
        entries,
        &[
            ("BITGET_REST_URL", Some(rest_url.as_str())),
            ("BITGET_WS_URL", Some(ws_url)),
            ("BITGET_SPOT_WS_URL", None),
            ("BITGET_PERP_WS_URL", None),
            ("BITGET_BOOK_CHANNEL", None),
            ("BITGET_BOOK_CHANNELS", None),
            ("BITGET_CATEGORY", category),
            // Most tests script one connection for everything.
            ("BITGET_TRADE_CONNECTION", Some("shared")),
        ],
        body,
    );
}

#[test]
fn a_close_frame_ends_the_recorder() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let socket = runtime.block_on(scripted_socket(1, Vec::new()));
    with_bitget(
        &runtime,
        "bitget_close",
        &[json!({"category": "spot", "symbol": "BTCUSDT"})],
        &socket.url,
        Some("spot"),
        |_| {
            let err = run_until_done(&runtime, run_from_env).expect_err("closed");
            assert!(
                err.to_string().contains("websocket closed by the venue"),
                "{err:#}"
            );
        },
    );
}

/// A closed, then a reset connection are recovered into the one open segment, each loss
/// unseeding the book until a new snapshot; then the recorder gives up on a venue that is down.
/// Acknowledgements, pongs, pings and empty trade batches do not make a connection healthy.
#[test]
fn lost_connections_reconnect_in_process() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let rest_url = runtime.block_on(serve_json(|target, _| rest_response(target)));
    let markets = [json!({"category": "spot", "symbol": "BTCUSDT"})];
    // Record spot `BTCUSDT` `books50` from `ws_url`, check the root, and tell how it ended.
    let record = |ws_url: &str, limit: &str, check: &mut dyn FnMut(&std::path::Path)| {
        let vars = [
            ("BITGET_REST_URL", Some(rest_url.as_str())),
            ("BITGET_WS_URL", Some(ws_url)),
            ("BITGET_SPOT_WS_URL", None),
            ("BITGET_PERP_WS_URL", None),
            ("BITGET_BOOK_CHANNEL", None),
            ("BITGET_BOOK_CHANNELS", Some("books50")),
            ("BITGET_CATEGORY", Some("spot")),
            ("BITGET_TRADE_CONNECTION", Some("shared")),
            (RECONNECT_LIMIT_ENV, Some(limit)),
        ];
        let mut ended = None;
        with_recorder_env("bitget_reconnect", &markets, &vars, |root| {
            ended = Some(run_until_done(&runtime, run_from_env));
            check(root);
        });
        ended.unwrap()
    };
    let now_ms = now_timestamp_ns().unwrap() / 1_000_000;
    // A snapshot (`pseq` 0) or update, its bid at 49000 + `seq`.
    let book = |seq: i64, pseq: i64| {
        let action = if pseq == 0 { "snapshot" } else { "update" };
        json!({
            "action": action,
            "arg": {"instType": "spot", "topic": "books50", "symbol": "BTCUSDT"},
            "data": [{
                "a": [["60000", "1"]], "b": [[(49_000 + seq).to_string(), "1"]],
                "seq": seq, "pseq": pseq, "ts": (now_ms + seq).to_string()
            }],
            "ts": now_ms + seq
        })
    };
    let first = frames([book(1000, 0), book(1005, 1000)]);
    let second = frames([book(1006, 1005), book(2000, 0), book(2001, 2000)]);
    let scripts = vec![(first, Hangup::Away), (second, Hangup::Drop)];
    let socket = runtime.block_on(reconnecting_socket(1, Pace::Now, scripts));
    let result = record(&socket.url, "3", &mut |root| {
        let rows = reconnect_books(&root.join("market_data/bitget/spot/events/BTCUSDT"));
        let first = ["Snapshot [50000.0]", "L2Update []", "Snapshot []"];
        let second = ["Snapshot [51000.0]", "L2Update []", "Snapshot []"];
        assert_eq!(rows, [first, second].concat());
    });
    assert_gave_up(result, &socket, 3, "failed to connect");

    let arg = json!({"instType": "SPOT", "topic": "books50", "symbol": "BTCUSDT"});
    let mut control = frames([json!({"event": "subscribe", "arg": arg})]);
    control.push(Message::Text("pong".into()));
    control.push(Message::Ping(Vec::new().into()));
    let trades = json!({"instType": "SPOT", "topic": "publicTrade", "symbol": "BTCUSDT"});
    let no_trades = frames([json!({"action": "update", "arg": trades, "data": [], "ts": 1})]);
    let idle = (1, Hangup::Away, "closed by the venue");
    assert_idle_unhealthy(&runtime, idle, vec![vec![], control, no_trades], |url| {
        record(url, "1", &mut |_| {})
    });
}

#[test]
fn a_category_recorder_connects_only_its_category() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let socket = runtime.block_on(scripted_socket(1, Vec::new()));
    with_bitget(
        &runtime,
        "bitget_category_only",
        &[
            json!({"category": "spot", "symbol": "BTCUSDT"}),
            json!({"category": "perp", "symbol": "BTCUSDT"}),
        ],
        &socket.url,
        Some("perp"),
        |_| {
            let _ = run_until_done(&runtime, run_from_env);
        },
    );
    assert_eq!(socket.connections.load(Ordering::SeqCst), 1);
}

#[test]
fn records_spot_snapshot_updates_trades_and_replays_from_segment_definition() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let now_ms = now_timestamp_ns().unwrap() / 1_000_000;
    let frames = vec![
        json!({
            "event": "subscribe",
            "arg": {"instType": "spot", "topic": "books50", "symbol": "BTCUSDT"}
        }),
        // Initial 50-level venue snapshot
        json!({
            "action": "snapshot",
            "arg": {"instType": "spot", "topic": "books50", "symbol": "BTCUSDT"},
            "data": [{
                "a": [["50001.00", "1.5"], ["50002.00", "2.0"]],
                "b": [["50000.00", "1.25"], ["49999.00", "3.0"]],
                "seq": 1000,
                "pseq": 0,
                "ts": (now_ms + 1).to_string()
            }],
            "ts": now_ms + 2
        }),
        // Contiguous incremental update (pseq == 1000)
        json!({
            "action": "update",
            "arg": {"instType": "spot", "topic": "books50", "symbol": "BTCUSDT"},
            "data": [{
                "a": [["50001.00", "0"], ["50001.50", "0.75"]],
                "b": [["50000.00", "2.0"]],
                "seq": 1005,
                "pseq": 1000,
                "ts": (now_ms + 21).to_string()
            }],
            "ts": now_ms + 23
        }),
        // Historical trade snapshot (defensively ignored)
        json!({
            "action": "snapshot",
            "arg": {"instType": "spot", "topic": "publicTrade", "symbol": "BTCUSDT"},
            "data": [{
                "i": "old-1",
                "p": "49000.00",
                "v": "9.9",
                "S": "buy",
                "T": (now_ms + 1).to_string()
            }],
            "ts": now_ms + 2
        }),
        // Two trades in newest-first order (replay reverses the batch)
        json!({
            "action": "update",
            "arg": {"instType": "spot", "topic": "publicTrade", "symbol": "BTCUSDT"},
            "data": [
                {
                    "i": "t-2",
                    "p": "50001.50",
                    "v": "0.25",
                    "S": "buy",
                    "T": (now_ms + 32).to_string()
                },
                {
                    "i": "t-1",
                    "p": "50000.00",
                    "v": "0.10",
                    "S": "sell",
                    "T": (now_ms + 30).to_string()
                }
            ],
            "ts": now_ms + 33
        }),
    ];

    let socket = runtime.block_on(scripted_socket(1, frames));
    with_bitget(
        &runtime,
        "bitget_spot_e2e",
        &[json!({"category": "spot", "symbol": "BTCUSDT"})],
        &socket.url,
        Some("spot"),
        |root| {
            let err = run_until_done(&runtime, run_from_env).expect_err("closed after script");
            assert!(
                err.to_string().contains("websocket closed by the venue"),
                "{err:#}"
            );

            let market_data = root.join("market_data");
            let segments = segment_files(&market_data.join("bitget/spot/events/BTCUSDT"));
            assert_eq!(segments.len(), 1);
            let raw = crate::test_env::archived_rows(&segments[0]);
            assert_eq!(raw.len(), 4);
            // The depths are merged before they are archived, so no row says
            // which one it is of, and the trades are in time order already.
            for row in &raw {
                for field in ["sourceChannel", "bookMode", "previousFinalUpdateId"] {
                    assert!(row[field].is_null(), "{field} of {row}");
                }
            }
            assert_eq!(raw[2]["payload"]["tradeId"], "t-1");
            assert_eq!(raw[3]["payload"]["tradeId"], "t-2");
            assert_eq!(raw[2]["payload"]["batchStart"], false);
            assert_eq!(raw[3]["payload"]["batchStart"], false);
            let def: bitget::MarketDefinition = segment_definition(&segments[0]);
            assert_eq!(def.instrument, "BITGET.BTCUSDT");
            assert_eq!(def.tick_size, "0.01");
            assert_eq!(def.qty_step, "0.000001");

            // Replay through HistoricalMarketDataReader using the segment's own market_definition.
            let reader = HistoricalMarketDataReader::new(Some(market_data)).unwrap();
            let instrument = InstrumentId::new("BITGET.BTCUSDT");
            let before_ns = ((now_ms - 60_000) * 1_000_000) as u64;
            let after_ns = ((now_ms + 60_000) * 1_000_000) as u64;
            let packets = reader
                .load_packets(&instrument, before_ns, after_ns)
                .unwrap();
            let updates: Vec<_> = packets.iter().flat_map(|p| p.updates()).collect();
            assert_eq!(updates.len(), 4, "expected snapshot + L2Update + 2 trades");

            // 1. Snapshot
            match &updates[0].payload {
                MarketDataUpdatePayload::Snapshot(SnapshotUpdate::BookSnapshot(snapshot)) => {
                    assert_eq!(snapshot.bids.len(), 2);
                    assert_eq!(snapshot.asks.len(), 2);
                    assert_eq!(snapshot.bids[0].price, 50000.0);
                    assert_eq!(snapshot.asks[0].price, 50001.0);
                }
                other => panic!("expected Snapshot, got {other:?}"),
            }
            assert_eq!(
                updates[0].header.venue_timestamp_ns,
                Some(((now_ms + 1) * 1_000_000) as u64)
            );

            // 2. L2Update (multi-level batch)
            assert!(matches!(
                updates[1].payload,
                MarketDataUpdatePayload::Level(_)
            ));

            // 3 & 4. Trades in chronological order (t-1 before t-2; old-1 skipped)
            match &updates[2].payload {
                MarketDataUpdatePayload::PublicTrade(PublicTradeUpdate::TradeUpdate(trade)) => {
                    assert_eq!(trade.side, Side::Sell);
                    assert_eq!(trade.price, 50000.0);
                    assert!((trade.size - 0.10).abs() < 1e-12);
                }
                other => panic!("expected first Trade t-1, got {other:?}"),
            }
            match &updates[3].payload {
                MarketDataUpdatePayload::PublicTrade(PublicTradeUpdate::TradeUpdate(trade)) => {
                    assert_eq!(trade.side, Side::Buy);
                    assert_eq!(trade.price, 50001.5);
                    assert!((trade.size - 0.25).abs() < 1e-12);
                }
                other => panic!("expected second Trade t-2, got {other:?}"),
            }
        },
    );
}

#[test]
fn records_perp_snapshot_and_replays_in_base_units() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let now_ms = now_timestamp_ns().unwrap() / 1_000_000;
    let frames = vec![
        json!({
            "action": "snapshot",
            "arg": {"instType": "usdt-futures", "topic": "books50", "symbol": "BTCUSDT"},
            "data": [{
                "a": [["50010.5", "0.5"]],
                "b": [["50010.0", "1.2"]],
                "seq": 500,
                "pseq": 0,
                "ts": (now_ms + 1).to_string()
            }],
            "ts": now_ms + 2
        }),
        json!({
            "action": "update",
            "arg": {"instType": "usdt-futures", "topic": "publicTrade", "symbol": "BTCUSDT"},
            "data": [{
                "i": "p-1",
                "p": "50010.5",
                "v": "0.0025",
                "S": "buy",
                "T": (now_ms + 5).to_string(),
                "isRPI": "no"
            }, {
                "i": "p-0",
                "p": "50010.2",
                "v": "0.5",
                "S": "sell",
                "T": (now_ms + 4).to_string(),
                "isRPI": "yes"
            }],
            "ts": now_ms + 6
        }),
    ];

    let socket = runtime.block_on(scripted_socket(1, frames));
    with_bitget(
        &runtime,
        "bitget_perp_e2e",
        &[json!({"category": "perp", "symbol": "BTCUSDT"})],
        &socket.url,
        Some("perp"),
        |root| {
            let err = run_until_done(&runtime, run_from_env).expect_err("closed after script");
            assert!(
                err.to_string().contains("websocket closed by the venue"),
                "{err:#}"
            );

            let market_data = root.join("market_data");
            let segments = segment_files(&market_data.join("bitget/perp/events/BTCUSDT"));
            assert_eq!(segments.len(), 1);
            let def: bitget::MarketDefinition = segment_definition(&segments[0]);
            assert_eq!(def.instrument, "BITGET.BTCUSDTP");
            assert_eq!(def.tick_size, "0.1");
            assert_eq!(def.qty_step, "0.0001");

            let reader = HistoricalMarketDataReader::new(Some(market_data)).unwrap();
            let instrument = InstrumentId::new("BITGET.BTCUSDTP");
            let before_ns = ((now_ms - 60_000) * 1_000_000) as u64;
            let after_ns = ((now_ms + 60_000) * 1_000_000) as u64;
            let packets = reader
                .load_packets(&instrument, before_ns, after_ns)
                .unwrap();
            let updates: Vec<_> = packets.iter().flat_map(|p| p.updates()).collect();
            assert_eq!(updates.len(), 3);
            match &updates[1].payload {
                MarketDataUpdatePayload::PublicTrade(trade) => {
                    assert!(!trade.is_book_trade() && trade.is_rpi_trade(), "{trade:?}");
                    assert_eq!(trade.trade_update().price, 50010.2);
                }
                other => panic!("expected RPI trade, got {other:?}"),
            }
            match &updates[2].payload {
                MarketDataUpdatePayload::PublicTrade(PublicTradeUpdate::TradeUpdate(trade)) => {
                    assert_eq!(trade.side, Side::Buy);
                    assert_eq!(trade.price, 50010.5);
                    assert!((trade.size - 0.0025).abs() < 1e-12);
                }
                other => panic!("expected perp trade, got {other:?}"),
            }
        },
    );
}

#[test]
fn venue_error_frame_exits_the_recorder() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let frames = vec![json!({
        "event": "error",
        "code": "30001",
        "msg": "invalid topic"
    })];
    let socket = runtime.block_on(scripted_socket(1, frames));
    with_bitget(
        &runtime,
        "bitget_error_frame",
        &[json!({"category": "spot", "symbol": "BTCUSDT"})],
        &socket.url,
        Some("spot"),
        |_| {
            let err = run_until_done(&runtime, run_from_env).expect_err("venue error");
            assert!(
                err.to_string().contains("Bitget spot websocket error"),
                "{err:#}"
            );
        },
    );
}

#[test]
fn parse_message_handles_pong_control_frame() {
    assert!(matches!(
        parse_message("pong").unwrap(),
        ParsedMessage::Control
    ));
    assert!(matches!(
        parse_message("ping").unwrap(),
        ParsedMessage::Control
    ));
}

#[test]
fn parse_message_handles_null_outer_ts_and_multi_entry_books() {
    let raw = json!({
        "action": "update",
        "arg": {"instType": "spot", "topic": "books50", "symbol": "BTCUSDT"},
        "data": [
            {"a": [["50001.00", "1.0"]], "b": [], "seq": 10, "pseq": 9, "ts": "1796656738169"},
            {"a": [["50001.00", "2.0"]], "b": [], "seq": 11, "pseq": 10, "ts": "1796656738189"}
        ],
        "ts": null
    })
    .to_string();
    let ParsedMessage::Books(books) = parse_message(&raw).unwrap() else {
        panic!("expected ParsedMessage::Books");
    };
    assert_eq!(books.len(), 2);
    assert_eq!(books[0].event_timestamp_ns, None);
    assert_eq!(books[0].seq, 10);
    assert_eq!(books[1].seq, 11);
    assert_eq!(books[1].pseq, Some(10));
}

#[test]
fn arbitrates_books1_and_books5_over_books50() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let now_ms = now_timestamp_ns().unwrap() / 1_000_000;
    let frames = vec![
        // 1. Initial books50 snapshot at seq=100
        json!({
            "action": "snapshot",
            "arg": {"instType": "spot", "topic": "books50", "symbol": "BTCUSDT"},
            "data": [{
                "b": [
                    ["50000.00", "2.0"],
                    ["49999.00", "3.0"],
                    ["49998.00", "4.0"],
                    ["49997.00", "5.0"],
                    ["49996.00", "6.0"],
                    ["49995.00", "10.0"]
                ],
                "a": [
                    ["50001.00", "2.0"],
                    ["50002.00", "3.0"],
                    ["50003.00", "4.0"],
                    ["50004.00", "5.0"],
                    ["50005.00", "6.0"],
                    ["50006.00", "10.0"]
                ],
                "seq": 100,
                "pseq": 0,
                "ts": (now_ms + 1).to_string()
            }],
            "ts": now_ms + 2
        }),
        // 2. Faster books1 at seq=102 wipes 50000.00 bid and updates 49999.00 bid to 1.5
        json!({
            "action": "snapshot",
            "arg": {"instType": "spot", "topic": "books1", "symbol": "BTCUSDT"},
            "data": [{
                "b": [["49999.00", "1.5"]],
                "a": [["50001.00", "1.25"]],
                "seq": 102,
                "pseq": 0,
                "ts": (now_ms + 5).to_string()
            }],
            "ts": now_ms + 6
        }),
        // 3. books5 at seq=101 (older than books1=102, newer than books50=100):
        // updates level 3 (49998.00 -> 4.5) without reverting books1's fresher BBO
        json!({
            "action": "snapshot",
            "arg": {"instType": "spot", "topic": "books5", "symbol": "BTCUSDT"},
            "data": [{
                "b": [
                    ["50000.00", "2.0"],
                    ["49999.00", "3.0"],
                    ["49998.00", "4.5"],
                    ["49997.00", "5.0"],
                    ["49996.00", "6.0"]
                ],
                "a": [
                    ["50001.00", "2.0"],
                    ["50002.00", "3.5"],
                    ["50003.00", "4.0"],
                    ["50004.00", "5.0"],
                    ["50005.00", "6.0"]
                ],
                "seq": 101,
                "pseq": 0,
                "ts": (now_ms + 7).to_string()
            }],
            "ts": now_ms + 8
        }),
        // 4. books50 catches up to seq=102 with identical state -> suppressed (no duplicate diff)
        json!({
            "action": "update",
            "arg": {"instType": "spot", "topic": "books50", "symbol": "BTCUSDT"},
            "data": [{
                "b": [
                    ["50000.00", "0"],
                    ["49999.00", "1.5"],
                    ["49998.00", "4.5"]
                ],
                "a": [
                    ["50001.00", "1.25"],
                    ["50002.00", "3.5"]
                ],
                "seq": 102,
                "pseq": 100,
                "ts": (now_ms + 20).to_string()
            }],
            "ts": now_ms + 21
        }),
    ];

    let socket = runtime.block_on(scripted_socket(1, frames));
    let rest_url = runtime.block_on(serve_json(|target, _| rest_response(target)));
    with_recorder_env(
        "bitget_arbitrate_books1_books5",
        &[json!({"category": "spot", "symbol": "BTCUSDT"})],
        &[
            ("BITGET_REST_URL", Some(rest_url.as_str())),
            ("BITGET_WS_URL", Some(socket.url.as_str())),
            ("BITGET_SPOT_WS_URL", None),
            ("BITGET_PERP_WS_URL", None),
            ("BITGET_BOOK_CHANNEL", None),
            ("BITGET_BOOK_CHANNELS", Some("books1,books5,books50")),
            ("BITGET_CATEGORY", Some("spot")),
            ("BITGET_TRADE_CONNECTION", Some("shared")),
        ],
        |root| {
            let err = run_until_done(&runtime, run_from_env).expect_err("closed after script");
            assert!(
                err.to_string().contains("websocket closed by the venue"),
                "{err:#}"
            );

            let reader = HistoricalMarketDataReader::new(Some(root.join("market_data"))).unwrap();
            let before_ns = ((now_ms - 60_000) * 1_000_000) as u64;
            let after_ns = ((now_ms + 60_000) * 1_000_000) as u64;
            let packets = reader
                .load_packets(&InstrumentId::new("BITGET.BTCUSDT"), before_ns, after_ns)
                .unwrap();
            let updates: Vec<_> = packets.iter().flat_map(|p| p.updates()).collect();
            // 1 snapshot (books50) + 1 L2Update (books1) + 1 L2Update (books5); books50 catch-up suppressed
            assert_eq!(
                updates.len(),
                3,
                "expected snapshot + books1 diff + books5 diff (catch-up suppressed), got {}",
                updates.len()
            );
            assert!(matches!(
                updates[0].payload,
                MarketDataUpdatePayload::Snapshot(SnapshotUpdate::BookSnapshot(_))
            ));
            match &updates[1].payload {
                MarketDataUpdatePayload::Level(
                    monte_engine::LevelUpdate::MultiLevelBookUpdate(batch),
                ) => {
                    assert_eq!(batch.updates.len(), 3);
                    assert!(batch.updates.iter().any(|u| {
                        u.side == Side::Buy && u.price == 50000.0 && u.qty_after == 0.0
                    }));
                    assert!(batch.updates.iter().any(|u| {
                        u.side == Side::Buy && u.price == 49999.0 && u.qty_after == 1.5
                    }));
                    assert!(batch.updates.iter().any(|u| {
                        u.side == Side::Sell && u.price == 50001.0 && u.qty_after == 1.25
                    }));
                }
                other => panic!("expected books1 L2Update, got {other:?}"),
            }
            match &updates[2].payload {
                MarketDataUpdatePayload::Level(
                    monte_engine::LevelUpdate::MultiLevelBookUpdate(batch),
                ) => {
                    assert_eq!(batch.updates.len(), 2);
                    assert!(batch.updates.iter().any(|u| {
                        u.side == Side::Buy && u.price == 49998.0 && u.qty_after == 4.5
                    }));
                    assert!(batch.updates.iter().any(|u| {
                        u.side == Side::Sell && u.price == 50002.0 && u.qty_after == 3.5
                    }));
                }
                other => panic!("expected books5 L2Update, got {other:?}"),
            }
        },
    );
}

/// `books1` often shows a fill before its trade arrives, so the trade must not
/// come off the book again.
#[test]
fn a_trade_books1_already_showed_leaves_the_book_alone() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let now_ms = now_timestamp_ns().unwrap() / 1_000_000;
    let book = |topic: &str, seq: i64, bid_size: &str| {
        json!({
            "action": "snapshot",
            "arg": {"instType": "usdt-futures", "topic": topic, "symbol": "BTCUSDT"},
            "data": [{
                "b": [["50000.0", bid_size]],
                "a": [["50000.1", "1.0"]],
                "seq": seq,
                "pseq": 0,
                "ts": now_ms.to_string()
            }],
            "ts": now_ms
        })
    };
    let trade = json!({
        "action": "update",
        "arg": {"instType": "usdt-futures", "topic": "publicTrade", "symbol": "BTCUSDT"},
        "data": [{
            "i": "p-1", "p": "50000.0", "v": "1.5", "S": "sell", "T": now_ms.to_string()
        }],
        "ts": now_ms
    });
    let frames = vec![
        book("books50", 100, "2.0"),
        book("books1", 102, "0.5"),
        trade,
    ];
    let socket = runtime.block_on(scripted_socket(1, frames));
    with_bitget(
        &runtime,
        "bitget_books1_before_trade",
        &[json!({"category": "perp", "symbol": "BTCUSDT"})],
        &socket.url,
        Some("perp"),
        |root| {
            assert_recorder_stops(&runtime, run_from_env, "closed by the venue");
            let best_bid = replayed_best_bid(&root.join("market_data"), "BITGET.BTCUSDTP");
            assert_eq!(best_bid, (50000.0, 0.5));
        },
    );
}

#[test]
fn records_sbe_books1_over_books50_and_public_trades() {
    use super::sbe::test_encode::{encode_books1, encode_books50, encode_public_trade};
    use tokio::net::TcpListener;
    use tokio_tungstenite::accept_async;

    let runtime = tokio::runtime::Runtime::new().unwrap();
    let now_us = (now_timestamp_ns().unwrap() / 1_000) as u64;
    let listener = runtime.block_on(TcpListener::bind("127.0.0.1:0")).unwrap();
    let ws_url = format!("ws://{}/v3/ws/public/sbe", listener.local_addr().unwrap());

    let server = runtime.spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();
        let sub = ws.next().await.unwrap().unwrap();
        let sub_text = sub.to_text().unwrap();
        assert!(sub_text.contains("\"books1\""), "{sub_text}");
        assert!(sub_text.contains("\"books50\""), "{sub_text}");
        assert!(sub_text.contains("\"publicTrade\""), "{sub_text}");

        // Subscribe ack (JSON text frame)
        ws.send(Message::Text(
            json!({"event": "subscribe", "arg": {"instType": "usdt-futures", "topic": "books50", "symbol": "BTCUSDT"}})
                .to_string()
                .into(),
        ))
        .await
        .unwrap();

        // 1. SBE books50 snapshot at seq=100
        let snap = encode_books50(
            now_us + 1_000,
            now_us + 1_500,
            100,
            0,
            true,
            -1,
            -4,
            &[(500_010, 20_000), (500_020, 30_000)],
            &[(500_000, 20_000), (499_990, 30_000)],
            "BTCUSDT",
        );
        ws.send(Message::Binary(snap.into())).await.unwrap();

        // 2. SBE books1 BBO snapshot at seq=102 wipes 50000.0 bid and updates 49999.0 to 1.5
        let bbo = encode_books1(
            now_us + 4_000,
            now_us + 4_400,
            102,
            499_990,
            15_000,
            500_010,
            12_500,
            -1,
            -4,
            "BTCUSDT",
        );
        ws.send(Message::Binary(bbo.into())).await.unwrap();

        // 3. SBE books50 incremental catch-up to seq=102 (identical state -> suppressed)
        let catchup = encode_books50(
            now_us + 20_000,
            now_us + 20_500,
            102,
            100,
            false,
            -1,
            -4,
            &[(500_010, 12_500)],
            &[(500_000, 0), (499_990, 15_000)],
            "BTCUSDT",
        );
        ws.send(Message::Binary(catchup.into())).await.unwrap();

        // 4. SBE publicTrade batch (newest first on the wire)
        let trades = encode_public_trade(
            now_us + 25_000,
            -1,
            -4,
            &[
                (now_us + 24_000, 2002, 500_010, 2_500, 0, false), // newer buy
                (now_us + 23_000, 2001, 499_990, 1_000, 1, false), // older sell
                (now_us + 22_000, 2000, 500_005, 4_000, 1, true),  // oldest, RPI
            ],
            "BTCUSDT",
        );
        ws.send(Message::Binary(trades.into())).await.unwrap();

        ws.send(Message::Close(None)).await.unwrap();
    });

    with_bitget(
        &runtime,
        "bitget_sbe_e2e",
        &[json!({"category": "perp", "symbol": "BTCUSDT"})],
        &ws_url,
        Some("perp"),
        |root| {
            let err = run_until_done(&runtime, run_from_env).expect_err("closed after script");
            assert!(
                err.to_string().contains("websocket closed by the venue"),
                "{err:#}"
            );
            let reader = HistoricalMarketDataReader::new(Some(root.join("market_data"))).unwrap();
            let before_ns = now_us.saturating_sub(60_000_000) * 1_000;
            let after_ns = (now_us + 60_000_000) * 1_000;
            let packets = reader
                .load_packets(&InstrumentId::new("BITGET.BTCUSDTP"), before_ns, after_ns)
                .unwrap();
            let updates: Vec<_> = packets.iter().flat_map(|p| p.updates()).collect();
            // 1 snapshot (books50) + 1 L2Update (books1) + 3 trades (catch-up suppressed)
            assert_eq!(updates.len(), 5, "got {} updates", updates.len());
            assert!(matches!(
                updates[0].payload,
                MarketDataUpdatePayload::Snapshot(SnapshotUpdate::BookSnapshot(_))
            ));
            match &updates[1].payload {
                MarketDataUpdatePayload::Level(
                    monte_engine::LevelUpdate::MultiLevelBookUpdate(batch),
                ) => {
                    assert_eq!(batch.updates.len(), 3);
                    assert!(batch.updates.iter().any(|u| {
                        u.side == Side::Buy && u.price == 50000.0 && u.qty_after == 0.0
                    }));
                    assert!(batch.updates.iter().any(|u| {
                        u.side == Side::Buy && u.price == 49999.0 && u.qty_after == 1.5
                    }));
                    assert!(batch.updates.iter().any(|u| {
                        u.side == Side::Sell && u.price == 50001.0 && u.qty_after == 1.25
                    }));
                }
                other => panic!("expected books1 L2Update, got {other:?}"),
            }
            match &updates[2].payload {
                MarketDataUpdatePayload::PublicTrade(trade) => {
                    assert!(!trade.is_book_trade() && trade.is_rpi_trade(), "{trade:?}");
                    assert_eq!(trade.trade_update().price, 50000.5);
                }
                other => panic!("expected RPI trade, got {other:?}"),
            }
            match &updates[3].payload {
                MarketDataUpdatePayload::PublicTrade(PublicTradeUpdate::TradeUpdate(t)) => {
                    assert_eq!(t.side, Side::Sell);
                    assert_eq!(t.price, 49999.0);
                    assert!((t.size - 0.1).abs() < 1e-12);
                }
                other => panic!("expected first trade (sell), got {other:?}"),
            }
            match &updates[4].payload {
                MarketDataUpdatePayload::PublicTrade(PublicTradeUpdate::TradeUpdate(t)) => {
                    assert_eq!(t.side, Side::Buy);
                    assert_eq!(t.price, 50001.0);
                    assert!((t.size - 0.25).abs() < 1e-12);
                }
                other => panic!("expected second trade (buy), got {other:?}"),
            }
        },
    );
    runtime.block_on(server).unwrap();
}

#[test]
fn sbe_endpoint_rejects_unsupported_books5_channel() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let rest_url = runtime.block_on(serve_json(|target, _| rest_response(target)));
    with_recorder_env(
        "bitget_sbe_reject_books5",
        &[json!({"category": "spot", "symbol": "BTCUSDT"})],
        &[
            ("BITGET_REST_URL", Some(rest_url.as_str())),
            ("BITGET_WS_URL", None),
            ("BITGET_SPOT_WS_URL", None),
            ("BITGET_PERP_WS_URL", None),
            ("BITGET_BOOK_CHANNEL", None),
            ("BITGET_BOOK_CHANNELS", Some("books1,books5,books50")),
            ("BITGET_CATEGORY", Some("spot")),
        ],
        |_| {
            let err = runtime.block_on(Config::from_env()).unwrap_err();
            assert!(err.to_string().contains("Bitget SBE"), "{err:#}");
        },
    );
}

#[test]
fn single_category_json_override_and_legacy_book_channel_alias() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let rest_url = runtime.block_on(serve_json(|target, _| rest_response(target)));
    // Spot-only unit overriding BITGET_SPOT_WS_URL to JSON must allow books5 even though
    // unused perp_ws_url defaults to SBE.
    with_recorder_env(
        "bitget_spot_json_books5",
        &[json!({"category": "spot", "symbol": "BTCUSDT"})],
        &[
            ("BITGET_REST_URL", Some(rest_url.as_str())),
            ("BITGET_WS_URL", None),
            (
                "BITGET_SPOT_WS_URL",
                Some("wss://ws.bitget.com/v3/ws/public"),
            ),
            ("BITGET_PERP_WS_URL", None),
            ("BITGET_BOOK_CHANNEL", None),
            ("BITGET_BOOK_CHANNELS", Some("books1,books5,books50")),
            ("BITGET_CATEGORY", Some("spot")),
        ],
        |_| {
            let cfg = runtime.block_on(Config::from_env()).unwrap();
            assert_eq!(
                cfg.book_channels,
                vec![
                    config::BookChannel::Books1,
                    config::BookChannel::Books5,
                    config::BookChannel::Books50,
                ]
            );
        },
    );

    // Legacy BITGET_BOOK_CHANNEL alias works when BITGET_BOOK_CHANNELS is unset.
    with_recorder_env(
        "bitget_legacy_book_channel",
        &[json!({"category": "spot", "symbol": "BTCUSDT"})],
        &[
            ("BITGET_REST_URL", Some(rest_url.as_str())),
            ("BITGET_WS_URL", None),
            ("BITGET_SPOT_WS_URL", None),
            ("BITGET_PERP_WS_URL", None),
            ("BITGET_BOOK_CHANNEL", Some("books50")),
            ("BITGET_BOOK_CHANNELS", None),
            ("BITGET_CATEGORY", Some("spot")),
        ],
        |_| {
            let cfg = runtime.block_on(Config::from_env()).unwrap();
            assert_eq!(cfg.book_channels, vec![config::BookChannel::Books50]);
        },
    );
}

/// Trades have a connection of their own unless `shared` puts them back on
/// the book connection.
#[test]
fn trade_connection_is_separate_unless_shared() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let rest_url = runtime.block_on(serve_json(|target, _| rest_response(target)));
    for (value, expected) in [
        (None, Some(TradeConnection::Separate)),
        (Some("separate"), Some(TradeConnection::Separate)),
        (Some("shared"), Some(TradeConnection::Shared)),
        (Some("both"), None),
    ] {
        with_recorder_env(
            "bitget_trade_connection",
            &[json!({"category": "spot", "symbol": "BTCUSDT"})],
            &[
                ("BITGET_REST_URL", Some(rest_url.as_str())),
                ("BITGET_BOOK_CHANNEL", None),
                ("BITGET_BOOK_CHANNELS", None),
                ("BITGET_CATEGORY", Some("spot")),
                ("BITGET_TRADE_CONNECTION", value),
            ],
            |_| match (runtime.block_on(Config::from_env()), expected) {
                (Ok(config), Some(expected)) => assert_eq!(config.trade_connection, expected),
                (Err(error), None) => {
                    assert!(error.to_string().contains("BITGET_TRADE_CONNECTION"));
                }
                (config, _) => panic!("{value:?}: {config:?}"),
            },
        );
    }
}

#[test]
fn sbe_books50_gap_keeps_books1_live_and_resubscribes_only_books50() {
    use super::sbe::test_encode::{encode_books1, encode_books50};
    use tokio::net::TcpListener;
    use tokio_tungstenite::accept_async;

    let runtime = tokio::runtime::Runtime::new().unwrap();
    let now_us = (now_timestamp_ns().unwrap() / 1_000) as u64;
    let listener = runtime.block_on(TcpListener::bind("127.0.0.1:0")).unwrap();
    let ws_url = format!("ws://{}/v3/ws/public/sbe", listener.local_addr().unwrap());

    let server = runtime.spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();
        let _sub = ws.next().await.unwrap().unwrap();

        // Sync both books50 (seq=100) and books1 (seq=101)
        let snap = encode_books50(
            now_us + 1_000,
            now_us + 1_200,
            100,
            0,
            true,
            -1,
            -4,
            &[(500_010, 10_000), (500_020, 20_000)],
            &[(500_000, 10_000), (499_990, 20_000)],
            "BTCUSDT",
        );
        ws.send(Message::Binary(snap.into())).await.unwrap();

        let bbo = encode_books1(
            now_us + 2_000,
            now_us + 2_200,
            101,
            500_000,
            15_000,
            500_010,
            10_000,
            -1,
            -4,
            "BTCUSDT",
        );
        ws.send(Message::Binary(bbo.into())).await.unwrap();

        // Trigger a books50 gap (pseq=105 != 100)
        let gap = encode_books50(
            now_us + 3_000,
            now_us + 3_200,
            106,
            105,
            false,
            -1,
            -4,
            &[(500_010, 5_000)],
            &[],
            "BTCUSDT",
        );
        ws.send(Message::Binary(gap.into())).await.unwrap();

        // Expect unsubscribe + subscribe for books50 ONLY (not books1)
        let unsub = ws.next().await.unwrap().unwrap();
        let resub = ws.next().await.unwrap().unwrap();
        let unsub_txt = unsub.to_text().unwrap();
        let resub_txt = resub.to_text().unwrap();
        assert!(unsub_txt.contains("\"unsubscribe\"") && unsub_txt.contains("\"books50\""));
        assert!(!unsub_txt.contains("\"books1\""));
        assert!(resub_txt.contains("\"subscribe\"") && resub_txt.contains("\"books50\""));
        assert!(!resub_txt.contains("\"books1\""));

        // Send recovery snapshot at seq=110
        let recovery = encode_books50(
            now_us + 5_000,
            now_us + 5_200,
            110,
            0,
            true,
            -1,
            -4,
            &[(500_010, 12_000), (500_020, 22_000)],
            &[(500_000, 12_000), (499_990, 22_000)],
            "BTCUSDT",
        );
        ws.send(Message::Binary(recovery.into())).await.unwrap();
        ws.send(Message::Close(None)).await.unwrap();
    });

    with_bitget(
        &runtime,
        "bitget_sbe_gap_live_bbo",
        &[json!({"category": "perp", "symbol": "BTCUSDT"})],
        &ws_url,
        Some("perp"),
        |root| {
            let err = run_until_done(&runtime, run_from_env).expect_err("closed after script");
            assert!(
                err.to_string().contains("websocket closed by the venue"),
                "{err:#}"
            );
            let reader = HistoricalMarketDataReader::new(Some(root.join("market_data"))).unwrap();
            let before_ns = now_us.saturating_sub(60_000_000) * 1_000;
            let after_ns = (now_us + 60_000_000) * 1_000;
            let packets = reader
                .load_packets(&InstrumentId::new("BITGET.BTCUSDTP"), before_ns, after_ns)
                .unwrap();
            let snapshots: Vec<(usize, usize)> = packets
                .iter()
                .flat_map(|p| p.updates())
                .filter_map(|u| match &u.payload {
                    MarketDataUpdatePayload::Snapshot(SnapshotUpdate::BookSnapshot(s)) => {
                        Some((s.bids.len(), s.asks.len()))
                    }
                    _ => None,
                })
                .collect();
            // No empty (0, 0) unseed snapshot emitted because books1 stayed synced during the gap
            assert_eq!(snapshots, vec![(2, 2), (2, 2)]);
        },
    );
    runtime.block_on(server).unwrap();
}

fn live_perp_app(root: &std::path::Path) -> CategoryApp {
    let schema = include_str!("../../schemas/bitget_market_event.avsc");
    let schema = Box::leak(Box::new(Schema::parse_str(schema).unwrap()));
    let config = Config {
        data_dir: root.join("bitget"),
        spot_ws_url: "ws://127.0.0.1:1".to_owned(),
        perp_ws_url: "ws://127.0.0.1:1".to_owned(),
        rest_url: "http://127.0.0.1:1".to_owned(),
        book_channels: vec![BookChannel::Books1, BookChannel::Books50],
        trade_connection: TradeConnection::Shared,
        trade_backfill: true,
        run_seconds: None,
        segment_duration: None,
        initial_lookback: Duration::from_secs(5),
        avro_codec: crate::recorder_common::AvroCodecChoice::Null,
        category: Some(Category::Perp),
        markets: vec![MarketConfig {
            category: Category::Perp,
            venue_symbol: "ETHUSDT".to_owned(),
            instrument_symbol: "ETHUSDTP".to_owned(),
            instrument: "BITGET.ETHUSDTP".to_owned(),
            definition_json: json!({"instrument":"BITGET.ETHUSDTP"}).to_string(),
        }],
    };
    CategoryApp::from_config(config, schema).unwrap().remove(0)
}

/// A consumer that subscribed after the venue snapshot sees updates, which never
/// seed a Bitget feed, and seeds on the minute image.
#[test]
fn the_minute_image_is_published_live_as_a_whole_book() {
    let (nats_url, payloads) = crate::test_env::capturing_nats();
    let env = [("MARKET_DATA_NATS_URL", Some(nats_url.as_str()))];
    with_recorder_env::<JsonValue>("bitget_minute_image_live", &[], &env, |root| {
        let mut app = live_perp_app(root);
        let recv_ns = now_timestamp_ns().unwrap();
        let ms = recv_ns / 1_000_000;
        for (action, seq, pseq, bid, asks) in [
            ("snapshot", 100, 0, "1.1", json!([["1.2", "18.7"]])),
            ("update", 101, 100, "1.0", json!([])),
        ] {
            let row = json!({"b": [[bid, "4.9"]], "a": asks, "seq": seq, "pseq": pseq, "ts": ms.to_string()});
            let arg = json!({"instType": "usdt-futures", "topic": "books50", "symbol": "ETHUSDT"});
            let frame = json!({"action": action, "arg": arg, "data": [row], "ts": ms});
            app.handle_text(&frame.to_string(), recv_ns).unwrap();
            app.flush_live().unwrap();
        }
        app.write_due_images(next_image_ns(recv_ns)).unwrap();
        app.flush_live().unwrap();
        app.close_writers().unwrap();

        // Instrument lists can arrive between the three market data envelopes.
        let published = crate::test_env::captured_envelopes(&payloads, "BITGET.ETHUSDTP", 3);
        let books = published.into_iter().map(|envelope| {
            let packet = envelope.packet.expect("book packet");
            let book = packet.updates()[0].as_book_snapshot();
            book.map(|book| (book.bids.len(), book.asks.len()))
        });
        let want = [Some((1, 1)), None, Some((2, 1))];
        assert_eq!(books.collect::<Vec<_>>(), want, "snapshot, update, image");
    });
}

/// A perp recorder of `symbols`, reading `ws_url` and archiving under `root`.
fn perp_app(root: &std::path::Path, ws_url: &str, symbols: &[String]) -> CategoryApp {
    let books = vec![BookChannel::Books50];
    perp_app_of(root, ws_url, symbols, books, TradeConnection::Shared)
}

/// [`perp_app`], with its book channels and connections.
pub(super) fn perp_app_of(
    root: &std::path::Path,
    ws_url: &str,
    symbols: &[String],
    book_channels: Vec<BookChannel>,
    trade_connection: TradeConnection,
) -> CategoryApp {
    let schema = include_str!("../../schemas/bitget_market_event.avsc");
    let schema = Box::leak(Box::new(Schema::parse_str(schema).unwrap()));
    let config = Config {
        data_dir: root.join("bitget"),
        spot_ws_url: "ws://127.0.0.1:1".to_owned(),
        perp_ws_url: ws_url.to_owned(),
        // A test that means history to be read sets another.
        rest_url: std::env::var("BITGET_REST_URL").unwrap_or("http://127.0.0.1:1".to_owned()),
        book_channels,
        trade_connection,
        trade_backfill: std::env::var("BITGET_TRADE_BACKFILL").as_deref() != Ok("off"),
        run_seconds: None,
        segment_duration: None,
        initial_lookback: Duration::from_secs(60),
        avro_codec: crate::recorder_common::AvroCodecChoice::Null,
        category: Some(Category::Perp),
        markets: symbols
            .iter()
            .map(|symbol| MarketConfig {
                category: Category::Perp,
                venue_symbol: symbol.clone(),
                instrument_symbol: format!("{symbol}P"),
                instrument: format!("BITGET.{symbol}P"),
                definition_json: "{}".to_owned(),
            })
            .collect(),
    };
    CategoryApp::from_config(config, schema).unwrap().remove(0)
}

pub(super) fn books50(
    symbol: &str,
    action: &str,
    (pseq, seq): (i64, i64),
    levels: usize,
) -> JsonValue {
    let ms = now_timestamp_ns().unwrap() / 1_000_000;
    let side = |sign: f64| {
        (1..=levels)
            .map(|n| {
                [
                    format!("{:.1}", 5_000.0 + sign * n as f64 * 0.1),
                    "1.5".to_owned(),
                ]
            })
            .collect::<Vec<_>>()
    };
    json!({
        "action": action, "ts": ms,
        "arg": {"instType": "usdt-futures", "topic": "books50", "symbol": symbol},
        "data": [{"b": side(-1.0), "a": side(1.0), "seq": seq, "pseq": pseq, "ts": ms.to_string()}]
    })
}

pub(super) fn trade(symbol: &str, id: usize) -> JsonValue {
    let ms = now_timestamp_ns().unwrap() / 1_000_000;
    json!({
        "action": "update", "ts": ms,
        "arg": {"instType": "usdt-futures", "topic": "publicTrade", "symbol": symbol},
        "data": [{"i": id.to_string(), "p": "5000.1", "v": "0.1", "S": "buy", "T": ms.to_string()}]
    })
}

/// The envelopes among `payloads`, in the order they were published.
pub(super) fn published(payloads: &std::sync::Mutex<Vec<Vec<u8>>>) -> Vec<JsonValue> {
    let payloads = payloads.lock().unwrap();
    let envelopes = payloads
        .iter()
        .map(|payload| serde_json::from_slice(payload).unwrap());
    envelopes
        .filter(|envelope: &JsonValue| envelope["publisher_sequence"].is_u64())
        .collect()
}

/// Wait up to five seconds for `count` envelopes, and return what there is.
fn await_published(payloads: &std::sync::Mutex<Vec<Vec<u8>>>, count: usize) -> Vec<JsonValue> {
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        let envelopes = published(payloads);
        if envelopes.len() >= count || std::time::Instant::now() >= deadline {
            return envelopes;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// Every write to the venue waits on its socket, so a turn's envelopes go out
/// before the answer to a ping and before a lost book's resubscribe.
#[test]
fn a_turn_publishes_before_it_writes_to_the_venue() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (nats_url, payloads) = crate::test_env::capturing_nats();
    let env = [("MARKET_DATA_NATS_URL", Some(nats_url.as_str()))];
    with_recorder_env::<JsonValue>("bitget_turn_order", &[], &env, |root| {
        let symbols = ["BTCUSDT".to_owned(), "ETHUSDT".to_owned()];
        let mut app = perp_app(root, "ws://unused", &symbols);
        let received_ns = now_timestamp_ns().unwrap();
        for frame in [
            books50("BTCUSDT", "snapshot", (0, 100), 2),
            books50("BTCUSDT", "update", (105, 106), 1),
            trade("ETHUSDT", 1),
        ] {
            app.handle_text(&frame.to_string(), received_ns).unwrap();
        }
        // The venue takes a message only once both envelopes are out.
        let mut sent = Vec::new();
        let venue = futures_util::sink::unfold((), |(), message: Message| {
            assert_eq!(
                await_published(&payloads, 2).len(),
                2,
                "{message} went first"
            );
            sent.push(message);
            std::future::ready(Ok::<_, WsError>(()))
        });
        let pong = Message::Pong("7".into());
        runtime
            .block_on(app.finish_turn(
                &mut std::pin::pin!(venue),
                Carries::Everything,
                Some(pong.clone()),
            ))
            .unwrap();
        assert_eq!(sent[0], pong);
        let requests: Vec<_> = sent[1..]
            .iter()
            .map(|request| {
                let request: JsonValue = serde_json::from_str(request.to_text().unwrap()).unwrap();
                (request["op"].clone(), request["args"][0]["symbol"].clone())
            })
            .collect();
        assert_eq!(
            requests,
            [
                (json!("unsubscribe"), json!("BTCUSDT")),
                (json!("subscribe"), json!("BTCUSDT"))
            ]
        );
        app.close_writers().unwrap();
    });
}

/// One market's lost book does not hold up the other markets' updates read
/// with it: they are published before the resubscribe reaches the venue.
#[test]
fn a_lost_book_resubscribes_after_the_updates_read_with_it() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let listener = runtime
        .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
        .unwrap();
    let ws_url = format!("ws://{}", listener.local_addr().unwrap());
    let venue = runtime.spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
        ws.next().await.unwrap().unwrap();
        let text = |frame: JsonValue| Message::Text(frame.to_string().into());
        ws.send(text(books50("BTCUSDT", "snapshot", (0, 100), 2)))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        // One write, so one socket read: the gap, then the other market's trades.
        ws.feed(text(books50("BTCUSDT", "update", (105, 106), 1)))
            .await
            .unwrap();
        for id in 0..40 {
            ws.feed(text(trade("ETHUSDT", id))).await.unwrap();
        }
        ws.flush().await.unwrap();
        let request = ws.next().await.unwrap().unwrap();
        let resubscribed_ns = now_timestamp_ns().unwrap();
        assert!(request.to_text().unwrap().contains("\"unsubscribe\""));
        ws.send(Message::Close(None)).await.unwrap();
        while ws.next().await.is_some() {}
        resubscribed_ns
    });
    let (nats_url, payloads) = crate::test_env::capturing_nats();
    let env = [("MARKET_DATA_NATS_URL", Some(nats_url.as_str()))];
    with_recorder_env::<JsonValue>("bitget_gap_order", &[], &env, |root| {
        let app = perp_app(root, &ws_url, &["BTCUSDT".to_owned(), "ETHUSDT".to_owned()]);
        run_until_done(&runtime, || app.run()).expect_err("closed");
    });
    let resubscribed_ns = runtime.block_on(venue).unwrap();
    let envelopes = await_published(&payloads, 3);
    let trades: Vec<_> = envelopes
        .iter()
        .filter(|envelope| envelope["instrument"] == "ETHUSDTP")
        .collect();
    assert_eq!(trades.len(), 1, "one read, one envelope");
    assert_eq!(trades[0]["updates"].as_array().unwrap().len(), 40);
    let published_ns = trades[0]["published_ts_ns"].as_i64().unwrap();
    assert!(
        published_ns <= resubscribed_ns,
        "the trades waited {} us on the resubscribe",
        (published_ns - resubscribed_ns) / 1_000
    );
}

/// Wait out the end of a minute: an image made due by hand comes due again on
/// the boundary, which a test counting images must not cross.
pub(super) fn clear_the_minute_boundary() {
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
    let mut symbols: Vec<String> = (0..books).map(|n| format!("BOOK{n}USDT")).collect();
    symbols.push("ETHUSDT".to_owned());
    let subscribes = (2 * symbols.len()).div_ceil(20);
    let (ws_url, _) = runtime.block_on(crate::latency_bench::paced_socket(subscribes, steps));
    let (nats_url, payloads) = crate::test_env::capturing_nats();
    let env = [("MARKET_DATA_NATS_URL", Some(nats_url.as_str()))];
    let mut rows = Vec::new();
    with_recorder_env::<JsonValue>(name, &[], &env, |root| {
        let mut app = perp_app(root, &ws_url, &symbols);
        for symbol in &symbols[..books] {
            let snapshot = books50(symbol, "snapshot", (0, 100), 1_500).to_string();
            app.handle_text(&snapshot, now_timestamp_ns().unwrap())
                .unwrap();
            app.flush_live().unwrap();
            app.markets.get_mut(symbol).unwrap().next_image_ns = Some(0);
        }
        clear_the_minute_boundary();
        run_until_done(&runtime, || app.run_loop(true)).expect_err("closed");
        app.flush_live().unwrap();
        app.close_writers().unwrap();
        for symbol in &symbols[..books] {
            let files = segment_files(&root.join("bitget/perp/events").join(symbol));
            rows.push(
                files
                    .iter()
                    .map(|file| crate::test_env::segment_rows(file))
                    .sum::<usize>(),
            );
        }
    });
    assert_eq!(
        rows,
        vec![2; books],
        "each book's snapshot and image archived"
    );
    std::thread::sleep(Duration::from_millis(500));
    let envelopes = published(&payloads);
    for symbol in &symbols {
        let sequences: Vec<_> = envelopes
            .iter()
            .filter(|envelope| envelope["instrument"] == format!("{symbol}P").as_str())
            .map(|envelope| envelope["publisher_sequence"].as_u64().unwrap())
            .collect();
        assert_eq!(sequences, (0..sequences.len() as u64).collect::<Vec<_>>());
        if symbol != "ETHUSDT" {
            assert_eq!(sequences.len(), 2, "{symbol}'s snapshot and image");
        }
    }
    envelopes[books..]
        .iter()
        .map(|envelope| envelope["instrument"].as_str().unwrap().to_owned())
        .collect()
}

/// Markets' minute images come due together, but the updates that arrive
/// while one is written go out before the next.
#[test]
fn live_updates_go_out_between_minute_images() {
    let steps = (0..400).map(|id| vec![trade("ETHUSDT", id)]).collect();
    let published = publish_with_images_due("bitget_image_turns", 16, steps);
    let runs = published.split(|instrument| instrument == "ETHUSDTP");
    let longest = runs.map(<[String]>::len).max().unwrap();
    assert!(longest <= 8, "{longest} of 16 images in a row");
}

/// A socket that never runs dry delays the images but does not stop them.
#[test]
fn a_flood_of_frames_does_not_stop_the_minute_images() {
    let flood = (0..30_000).map(|id| trade("ETHUSDT", id)).collect();
    let published = publish_with_images_due("bitget_image_flood", 4, vec![flood]);
    let last = published
        .iter()
        .rposition(|instrument| instrument != "ETHUSDTP")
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
    let (nats_url, payloads) = crate::test_env::capturing_nats();
    let env = [("MARKET_DATA_NATS_URL", Some(nats_url.as_str()))];
    with_recorder_env::<JsonValue>("bitget_image_bytes", &[], &env, |root| {
        let mut app = perp_app(root, "ws://unused", &["ETHUSDT".to_owned()]);
        let received_ns = now_timestamp_ns().unwrap();
        let image_ns = next_image_ns(received_ns);
        let snapshot = books50("ETHUSDT", "snapshot", (0, 100), 2).to_string();
        let venue_ms: JsonValue = serde_json::from_str(&snapshot).unwrap();
        let venue_ms = venue_ms["ts"].clone();
        app.handle_text(&snapshot, received_ns).unwrap();
        app.flush_live().unwrap();
        app.write_due_images(image_ns).unwrap();
        app.flush_live().unwrap();
        app.close_writers().unwrap();

        let envelope = await_published(&payloads, 2).pop().unwrap();
        let session = envelope["publisher_session_id"].as_str().unwrap();
        let published_ns = &envelope["published_ts_ns"];
        let payload = payloads
            .lock()
            .unwrap()
            .iter()
            .map(|payload| String::from_utf8(payload.clone()).unwrap())
            .rfind(|payload| payload.contains(r#""publisher_sequence":1,"#))
            .unwrap();
        assert_eq!(
            payload,
            format!(
                concat!(
                    r#"{{"schema_version":1,"feed_id":"BITGET.ETHUSDTP.default","exchange":"BITGET","instrument":"ETHUSDTP","market_type":"perp","channel":"default","#,
                    r#""publisher_sequence":1,"publisher_session_id":"{session}","#,
                    r#""packet_type":"Data","event_ts_ns":{received_ns},"received_ts_ns":{received_ns},"normalized_ts_ns":{received_ns},"#,
                    r#""source":{{"source_sequence":100}},"#,
                    r#""book_content":[[0,1,2,[[50,100,{venue_ms}]],[[0,0]],[[18446744073709551615,0]]]],"#,
                    r#""updates":[{{"#,
                    r#""asks":[{{"price":5000.1,"quantity":1.5}},{{"price":5000.2,"quantity":1.5}}],"#,
                    r#""bids":[{{"price":4999.9,"quantity":1.5}},{{"price":4999.8,"quantity":1.5}}],"type":"BookSnapshot"}}],"#,
                    r#""published_ts_ns":{published_ns}}}"#,
                ),
                session = session,
                received_ns = received_ns,
                venue_ms = venue_ms,
                published_ns = published_ns,
            )
        );
        let file = segment_files(root).pop().unwrap();
        let rows = apache_avro::Reader::new(std::fs::File::open(file).unwrap()).unwrap();
        let row = JsonValue::try_from(rows.last().unwrap().unwrap()).unwrap();
        assert_eq!(
            row,
            json!({
                "eventType": "Snapshot", "sequenceNumber": 1, "sourceSequence": 100,
                "previousFinalUpdateId": null, "bookMode": null, "sourceChannel": null,
                "eventTimestampNs": null, "timestampNs": image_ns,
                "receivedTimestampNs": image_ns, "category": "perp",
                "venueSymbol": "ETHUSDT", "symbol": "ETHUSDTP",
                "payload": {"bids": [{"price": 4999.9, "size": 1.5}, {"price": 4999.8, "size": 1.5}], "asks": [{"price": 5000.1, "size": 1.5}, {"price": 5000.2, "size": 1.5}]}
            })
        );
    });
}

/// Bitget sends the newest trade first; they go out, as they are archived, oldest first.
#[test]
fn a_batch_of_trades_goes_out_oldest_first() {
    let (nats_url, payloads) = crate::test_env::capturing_nats();
    let env = [("MARKET_DATA_NATS_URL", Some(nats_url.as_str()))];
    with_recorder_env::<JsonValue>("bitget_filtered_trade", &[], &env, |root| {
        let mut app = live_perp_app(root);
        let recv_ns = now_timestamp_ns().unwrap();
        let ms = recv_ns / 1_000_000;
        let frame = json!({
            "action": "update",
            "arg": {"instType": "usdt-futures", "topic": "publicTrade", "symbol": "ETHUSDT"},
            "data": [
                {"i":"3","p":"103","v":"0","S":"buy","T":ms.to_string()},
                {"i":"2","p":"102","v":"1","S":"buy","T":(ms-1).to_string()},
                {"i":"1","p":"101","v":"1","S":"buy","T":(ms-2).to_string()}
            ],
            "ts": ms
        });
        app.handle_text(&frame.to_string(), recv_ns).unwrap();
        app.flush_live().unwrap();
        app.close_writers().unwrap();

        let published = crate::test_env::captured_envelopes(&payloads, "BITGET.ETHUSDTP", 1);
        let envelope = &published[0];
        let packet = envelope.packet.as_ref().unwrap();
        let prices: Vec<_> = packet
            .updates()
            .iter()
            .map(|u| u.as_trade_update().unwrap().price)
            .collect();
        assert_eq!(prices, [101.0, 102.0]);
    });
}

#[test]
fn recorded_depths_match_live_replay_and_windowed_replay() {
    use crate::test_env::{
        assert_live_replay_equivalence, captured_envelopes, parity_signals, replay_recent,
    };
    // Consecutive public ETHUSDT frames. Both channels report seq 1172067398836.
    let frames = std::fs::read_to_string(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../tests/fixtures/bitget/ethusdt_depth.jsonl"
    ))
    .unwrap();
    let (url, payloads) = crate::test_env::capturing_nats();
    let env = [("MARKET_DATA_NATS_URL", Some(url.as_str()))];
    with_recorder_env::<JsonValue>("bitget_recorded_depths", &[], &env, |root| {
        let mut app = live_perp_app(root);
        let now = now_timestamp_ns().unwrap();
        for (i, frame) in frames.lines().enumerate() {
            app.handle_text(frame, now + i as i64).unwrap();
            app.flush_live().unwrap();
        }
        app.close_writers().unwrap();
        let name = "BITGET.ETHUSDTP";
        let id = InstrumentId::new(name);
        // Two books50 frames only repeat the best levels that a books1 frame
        // of the same sequence showed, so they change nothing and send nothing.
        let live = captured_envelopes(&payloads, name, frames.lines().count() - 2)
            .into_iter()
            .filter(|e| e.packet.is_some())
            .collect::<Vec<_>>();
        let packets = replay_recent(root, name).unwrap();
        let run = crate::replay::HistoricalReplayRun::new(
            HistoricalMarketDataReader::new(Some(root.to_owned())).unwrap(),
            [id.clone()],
            now as u64,
            now as u64 + frames.lines().count() as u64,
        )
        .unwrap();
        let chunked = run
            .load_continuous_feed_windows(8)
            .unwrap()
            .flat_map(|window| window.unwrap().into_iter().map(|(_, p)| p))
            .collect::<Vec<_>>();
        assert_eq!(packets.len(), chunked.len());
        for (one, many) in packets.iter().zip(chunked.iter()) {
            assert_eq!(one.updates(), many.updates());
        }
        assert_live_replay_equivalence(id, live, packets, &parity_signals(name));
    });
}

/// A flagged RPI trade is off-book on the live stream too, as in replay, and
/// counts as one order with the ordinary fill it came with.
#[test]
fn live_and_replay_match_for_rpi_trades() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let rest_url = runtime.block_on(serve_json(|target, _| rest_response(target)));
    let (nats_url, payloads) = crate::test_env::capturing_nats();
    let entries = [json!({"category": "perp", "symbol": "BTCUSDT"})];
    let env = [
        ("BITGET_REST_URL", Some(rest_url.as_str())),
        ("BITGET_CATEGORY", Some("perp")),
        ("MARKET_DATA_NATS_URL", Some(nats_url.as_str())),
    ];
    with_recorder_env("bitget_rpi_live", &entries, &env, |root| {
        let config = runtime.block_on(Config::from_env()).unwrap();
        let schema = include_str!("../../schemas/bitget_market_event.avsc");
        let schema = Box::leak(Box::new(Schema::parse_str(schema).unwrap()));
        let mut app = CategoryApp::from_config(config, schema).unwrap().remove(0);
        let received = now_timestamp_ns().unwrap();
        let ms = received / 1_000_000 - 5;
        let time = ms.to_string();
        let book = json!([{
            "b": [["50010.0", "1.2"]], "a": [["50010.5", "0.5"]],
            "seq": 500, "pseq": 0, "ts": time
        }]);
        // Newest first, as Bitget sends them.
        let trades = json!([
            {"i": "2", "p": "50010.0", "v": "0.5", "S": "sell", "T": time, "isRPI": "no"},
            {"i": "1", "p": "50010.2", "v": "0.5", "S": "sell", "T": time, "isRPI": "yes"}
        ]);
        for (action, topic, data) in [
            ("snapshot", "books50", book),
            ("update", "publicTrade", trades),
        ] {
            let arg = json!({"instType": "usdt-futures", "topic": topic, "symbol": "BTCUSDT"});
            let frame = json!({"action": action, "arg": arg, "data": data, "ts": ms});
            app.handle_text(&frame.to_string(), received).unwrap();
        }
        app.flush_live().unwrap();
        app.close_writers().unwrap();

        let instrument = InstrumentId::new("BITGET.BTCUSDTP");
        let live = crate::test_env::captured_envelopes(&payloads, instrument.as_str(), 1);
        let reader = HistoricalMarketDataReader::new(Some(root.join("market_data"))).unwrap();
        let packets = reader
            .load_packets(&instrument, received as u64, received as u64 + 1)
            .unwrap();
        let rpi = packets[0].updates()[1..]
            .iter()
            .map(|update| match &update.payload {
                MarketDataUpdatePayload::PublicTrade(trade) => trade.is_rpi_trade(),
                other => panic!("expected a trade, got {other:?}"),
            });
        assert_eq!(rpi.collect::<Vec<_>>(), [true, false]);
        crate::test_env::assert_one_aggressor_order(&instrument, &packets, 2);
        let signals = crate::test_env::parity_signals(instrument.as_str());
        crate::test_env::assert_live_replay_equivalence(instrument, live, packets, &signals);
    });
}
