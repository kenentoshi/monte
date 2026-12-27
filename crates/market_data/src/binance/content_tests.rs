//! What a consumer of the live stream is told about where each book row's
//! levels came from, from websocket text to the published envelope.

use super::recorder_tests::with_binance_vars;
use super::*;
use monte_core::Side;
use monte_engine::MarketDataUpdate;

type Payloads = std::sync::Arc<std::sync::Mutex<Vec<Vec<u8>>>>;

/// A diff-depth recorder of one market, seeded from REST at update 5 and from
/// the diff of updates 1 to 9 that was waiting for it.
struct Recorder {
    app: CategoryApp,
    payloads: Payloads,
    instrument: &'static str,
    /// Lowercase, as in stream names.
    symbol: &'static str,
    /// Later than the REST book's match time by 7 ms.
    ms: i64,
    /// Envelopes read so far.
    read: usize,
}

impl Recorder {
    /// Runs `body` on a recorder and the updates its first envelope had.
    fn run(category: BinanceCategory, body: impl FnOnce(Self, Vec<MarketDataUpdate>)) {
        let (config, symbol, instrument) = match category {
            BinanceCategory::Spot => ("spot", "btcusdt", "BINANCE.BTCUSDT"),
            BinanceCategory::Usdm => ("perp", "dogeusdt", "BINANCE.DOGEUSDTP"),
        };
        let upper = symbol.to_uppercase();
        let ms = now_timestamp_ns().unwrap() / 1_000_000;
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let (nats_url, payloads) = crate::test_env::capturing_nats();
        with_binance_vars(
            &runtime,
            &format!("binance_content_{config}"),
            &[(config, upper.as_str())],
            ("ws://unused", "ws://unused"),
            Some(config),
            Some(json!({"lastUpdateId": 5, "E": ms, "T": ms - 7,
                        "bids": [["0.2", "5"], ["0.1999", "7"]], "asks": [["0.2001", "6"]]})),
            &[
                ("BINANCE_BOOK_STREAM", Some("diff")),
                ("MARKET_DATA_NATS_URL", Some(&nats_url)),
            ],
            |_| {
                let config = runtime.block_on(Config::from_env()).unwrap();
                let schema = include_str!("../../schemas/binance_market_event.avsc");
                let schema = Box::leak(Box::new(Schema::parse_str(schema).unwrap()));
                let mut app = CategoryApp::from_config(config, schema).unwrap().remove(0);
                let mut snapshots = app.snapshot_results.take().unwrap();
                let mut recorder = Self {
                    app,
                    payloads,
                    instrument,
                    symbol,
                    ms,
                    read: 0,
                };
                runtime.block_on(async {
                    recorder.take("depth@100ms", recorder.depth(1, 9, 0, Some(ms + 1), "2"));
                    let snapshot = snapshots.recv().await.unwrap();
                    recorder.app.handle_depth_snapshot(snapshot).unwrap();
                    let seeded = recorder.published(1);
                    body(recorder, seeded);
                });
            },
        );
    }

    /// Updates `first` to `last`, which leave `qty` at the best bid. Sent 40
    /// ms after what they say of the match, if anything.
    fn depth(&self, first: i64, last: i64, pu: i64, matched: Option<i64>, qty: &str) -> JsonValue {
        let mut data = json!({"e": "depthUpdate", "E": self.ms + 40, "s": self.symbol.to_uppercase(),
                              "U": first, "u": last, "pu": pu, "b": [["0.2", qty]], "a": []});
        if let Some(matched) = matched {
            data["T"] = json!(matched);
        }
        data
    }

    fn bbo(&self, update_id: i64, matched: Option<i64>, bid_qty: &str) -> JsonValue {
        let mut data = json!({"e": "bookTicker", "E": self.ms + 40, "s": self.symbol.to_uppercase(),
                              "u": update_id, "b": "0.2", "B": bid_qty, "a": "0.2001", "A": "6"});
        if let Some(matched) = matched {
            data["T"] = json!(matched);
        }
        data
    }

    fn trade(&self, id: i64, matched: i64, trade_type: Option<&str>) -> JsonValue {
        let mut data = json!({"e": "trade", "E": self.ms + 40, "T": matched, "m": true, "t": id,
                              "s": self.symbol.to_uppercase(), "p": "0.2", "q": "1"});
        if let Some(trade_type) = trade_type {
            data["X"] = json!(trade_type);
        }
        data
    }

    fn take(&mut self, stream: &str, data: JsonValue) {
        let stream = format!("{}@{stream}", self.symbol);
        let text = json!({"stream": stream, "data": data}).to_string();
        self.app
            .handle_text(&text, (self.ms + 50) * 1_000_000)
            .unwrap();
    }

    /// The updates of the next `envelopes`, once everything taken is out.
    fn published(&mut self, envelopes: usize) -> Vec<MarketDataUpdate> {
        self.app.flush_live().unwrap();
        let expected = self.read + envelopes;
        let all = crate::test_env::captured_envelopes(&self.payloads, self.instrument, expected);
        let new = all.into_iter().skip(self.read);
        self.read = expected;
        new.filter_map(|envelope| envelope.packet)
            .flat_map(|packet| packet.into_updates())
            .collect()
    }

    /// The one update that `data` publishes.
    fn one(&mut self, stream: &str, data: JsonValue) -> MarketDataUpdate {
        self.take(stream, data);
        let mut updates = self.published(1);
        assert_eq!(updates.len(), 1, "{updates:?}");
        updates.remove(0)
    }
}

/// The update id and match time of each depth a row's content names.
fn stamps(update: &MarketDataUpdate) -> Option<Vec<(u64, i64)>> {
    let content = update.header.book_content.as_deref()?;
    let depths = content.depths.iter();
    Some(
        depths
            .map(|stamp| (stamp.seq, stamp.content_ts_ms))
            .collect(),
    )
}

fn assert_voided(update: &MarketDataUpdate) {
    let book = update.as_book_snapshot().unwrap();
    assert!(book.bids.is_empty() && book.asks.is_empty());
    let content = update.header.book_content.as_deref().unwrap();
    assert!(content.is_depth_invalidation && !content.is_full_snapshot);
    assert!(content.depths.is_empty());
}

#[test]
fn a_usdm_row_is_as_of_the_match_time_and_never_the_send_time() {
    Recorder::run(BinanceCategory::Usdm, |mut recorder, seeded| {
        let ms = recorder.ms;
        assert_eq!(seeded.len(), 2, "{seeded:?}");
        assert_eq!(stamps(&seeded[0]), Some(vec![(5, ms - 7)]));
        assert!(
            seeded[0]
                .header
                .book_content
                .as_ref()
                .unwrap()
                .is_full_snapshot
        );
        assert_eq!(stamps(&seeded[1]), Some(vec![(9, ms + 1)]));
        assert!(
            !seeded[1]
                .header
                .book_content
                .as_ref()
                .unwrap()
                .is_full_snapshot
        );

        let ahead = recorder.one("bookTicker", recorder.bbo(12, Some(ms + 2), "3"));
        assert_eq!(stamps(&ahead).unwrap().len(), 2);
        let content = ahead.header.book_content.as_ref().unwrap();
        let owner = |px| content.owner(Side::Buy, px).unwrap();
        assert_eq!((owner(0.2).seq, owner(0.2).content_ts_ms), (12, ms + 2));
        assert_eq!(
            (owner(0.1999).seq, owner(0.1999).content_ts_ms),
            (9, ms + 1)
        );

        // One without a match time says nothing, though it was sent at `E`.
        let untimed = recorder.one("bookTicker", recorder.bbo(13, None, "4"));
        assert_eq!(stamps(&untimed), None);
        let depth = recorder.depth(10, 14, 9, Some(ms + 4), "5");
        assert_eq!(
            stamps(&recorder.one("depth@100ms", depth)),
            Some(vec![(14, ms + 4)])
        );
        let depth = recorder.depth(15, 16, 14, None, "6");
        assert_eq!(stamps(&recorder.one("depth@100ms", depth)), None);
        let depth = recorder.depth(17, 18, 16, Some(ms + 6), "7");
        assert_eq!(
            stamps(&recorder.one("depth@100ms", depth)),
            Some(vec![(18, ms + 6)])
        );

        // An update was missed, so nothing said before it holds.
        recorder.take("depth@100ms", recorder.depth(21, 22, 20, Some(ms + 8), "8"));
        let voided = recorder.published(1);
        assert_voided(&voided[0]);
    });
}

/// Binance documents no match time for a Spot book, so one that turned up in
/// a field of that name would not be trusted either.
#[test]
fn a_spot_row_never_says_where_its_levels_came_from() {
    Recorder::run(BinanceCategory::Spot, |mut recorder, seeded| {
        let ms = recorder.ms;
        assert_eq!(seeded.len(), 2, "{seeded:?}");
        assert!(seeded.iter().all(|update| stamps(update).is_none()));
        let bbo = recorder.one("bookTicker", recorder.bbo(12, Some(ms + 2), "3"));
        assert_eq!(stamps(&bbo), None);
        let depth = recorder.depth(10, 14, 9, Some(ms + 4), "5");
        assert_eq!(stamps(&recorder.one("depth@100ms", depth)), None);

        recorder.take("depth@100ms", recorder.depth(21, 22, 20, Some(ms + 8), "8"));
        let voided = recorder.published(1);
        assert_voided(&voided[0]);
        // Spot trades do have one.
        let trade = recorder.one("trade", recorder.trade(1, ms + 9, None));
        let trade = trade.as_trade_update().unwrap();
        assert_eq!(trade.venue_timestamp_ns, Some((ms + 9) as u64 * 1_000_000));
    });
}

#[test]
fn a_usdm_trade_has_its_match_time_or_none() {
    Recorder::run(BinanceCategory::Usdm, |mut recorder, _| {
        let ms = recorder.ms;
        let trade = recorder.one("trade", recorder.trade(1, ms + 3, Some("MARKET")));
        let trade = trade.as_trade_update().unwrap();
        assert_eq!(trade.venue_timestamp_ns, Some((ms + 3) as u64 * 1_000_000));

        // These did not print on the book, so their envelopes are empty.
        for (id, trade_type) in [(2, "NA"), (3, "INSURANCE_FUND"), (4, "ADL")] {
            recorder.take("trade", recorder.trade(id, ms + 3, Some(trade_type)));
            assert!(recorder.published(1).is_empty(), "{trade_type}");
        }

        // The decoder refuses a trade without `T`; were one to get past it,
        // no other clock would stand in.
        let mut untimed = recorder.trade(5, ms + 3, Some("MARKET"));
        untimed.as_object_mut().unwrap().remove("T");
        let text = json!({"stream": "dogeusdt@trade", "data": untimed}).to_string();
        assert!(recorder.app.handle_text(&text, ms * 1_000_000).is_err());
        let market = recorder.app.markets.get_mut("DOGEUSDT").unwrap();
        market
            .append_event(BinanceEvent {
                timestamp_ns: ms * 1_000_000,
                event_timestamp_ns: Some(ms * 1_000_000),
                received_timestamp_ns: (ms + 50) * 1_000_000,
                category: BinanceCategory::Usdm,
                symbol: "DOGEUSDT".into(),
                source_sequence: Some(5),
                first_update_id: None,
                previous_final_update_id: None,
                st: None,
                fast_depth: false,
                match_ts_ms: None,
                payload: BinancePayload::Trade {
                    side: Side::Sell,
                    price: 0.2,
                    size: 1.0,
                    trade_id: "5".into(),
                    extra: BinanceTradeExtra {
                        buyer_is_maker: true,
                        trade_type: Some("MARKET".into()),
                        ignore: None,
                    },
                },
            })
            .unwrap();
        let trade = recorder.published(1).remove(0);
        assert_eq!(trade.as_trade_update().unwrap().venue_timestamp_ns, None);
    });
}
