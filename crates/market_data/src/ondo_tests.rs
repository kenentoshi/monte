use super::*;
use crate::replay::HistoricalMarketDataReader;
use monte_core::InstrumentId;
use monte_engine::{
    LevelUpdate, MarketDataEngine, MarketDataUpdatePayload, PublicTradeUpdate, SnapshotUpdate,
    SourceExchange,
};
use monte_signals::SignalRegistry;

const SEGMENT_NS: i64 = 900 * 1_000_000_000;
const MS: i64 = 1_000_000;
const SECOND: i64 = 1_000_000_000;

fn level(price: f64, size: f64) -> Level {
    Level { price, size }
}

fn image(bids: &[(f64, f64)], asks: &[(f64, f64)]) -> BookImage {
    let side = |levels: &[(f64, f64)]| -> Vec<Level> {
        levels.iter().map(|(p, s)| level(*p, *s)).collect()
    };
    BookImage::new(&side(bids), &side(asks))
}

fn change(side: Side, price: f64, size: f64) -> LevelChange {
    LevelChange { side, price, size }
}

/// The archive holds a whole image first, then only the levels each image
/// changed (a level gone at size zero), nothing for an unchanged image, and
/// a whole image again a minute on and in each new segment.
#[test]
fn book_state_writes_a_snapshot_then_compact_changes() {
    let mut state = BookState::default();
    let first = image(&[(100.0, 1.0), (99.0, 2.0)], &[(101.0, 1.0), (102.0, 3.0)]);
    assert_eq!(
        state.record(first.clone(), 0, 0),
        BookRecord::Snapshot {
            bids: vec![level(100.0, 1.0), level(99.0, 2.0)],
            asks: vec![level(101.0, 1.0), level(102.0, 3.0)],
        }
    );
    assert_eq!(state.record(first, 250 * MS, 0), BookRecord::Unchanged);

    let moved = image(&[(100.0, 1.5), (98.0, 4.0)], &[(101.0, 1.0), (102.5, 3.0)]);
    assert_eq!(
        state.record(moved.clone(), 500 * MS, 0),
        BookRecord::Changes(vec![
            change(Side::Buy, 100.0, 1.5),
            change(Side::Buy, 99.0, 0.0),
            change(Side::Buy, 98.0, 4.0),
            change(Side::Sell, 102.0, 0.0),
            change(Side::Sell, 102.5, 3.0),
        ])
    );

    // A minute after the last snapshot, the image is whole again.
    let later = image(&[(100.0, 1.5)], &[(101.0, 1.0)]);
    assert!(matches!(
        state.record(later.clone(), IMAGE_INTERVAL_NS - 1, 0),
        BookRecord::Changes(_)
    ));
    assert!(matches!(
        state.record(later.clone(), IMAGE_INTERVAL_NS, 0),
        BookRecord::Snapshot { .. }
    ));
    // So is the first image of a new segment, however soon.
    assert!(matches!(
        state.record(later, IMAGE_INTERVAL_NS + MS, SEGMENT_NS),
        BookRecord::Snapshot { .. }
    ));
}

/// A deterministic xorshift, so the table below is the same every run.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

/// A random uncrossed image on a 0.01 grid: up to 20 bids below 100.00 and
/// asks above it, sizes from a few values so levels often keep their size.
fn random_image(rng: &mut Rng) -> BookImage {
    let mut side = |below: bool| -> Vec<Level> {
        (0..rng.below(21))
            .map(|_| {
                let ticks = 1 + rng.below(40) as i64;
                let cents = if below {
                    10_000 - ticks
                } else {
                    10_000 + ticks
                };
                level(
                    cents as f64 / 100.0,
                    [0.5, 1.0, 2.0, 7.25][rng.below(4) as usize],
                )
            })
            .collect()
    };
    let bids = side(true);
    let asks = side(false);
    BookImage::new(&bids, &asks)
}

fn apply(book: &mut BookImage, record: &BookRecord) {
    match record {
        BookRecord::Snapshot { bids, asks } => *book = BookImage::new(bids, asks),
        BookRecord::Changes(changes) => {
            for change in changes {
                let side = match change.side {
                    Side::Buy => &mut book.bids,
                    Side::Sell => &mut book.asks,
                };
                let key = PriceKey::new(change.price);
                let before = side.get(&key).copied();
                assert_ne!(
                    before.unwrap_or(0.0),
                    change.size,
                    "a change that changes nothing"
                );
                if change.size == 0.0 {
                    side.remove(&key);
                } else {
                    side.insert(key, change.size);
                }
            }
        }
        BookRecord::Unchanged => {}
    }
}

/// Every sequence of images, at any spacing and across segments, archives
/// as records that rebuild each image exactly; a snapshot comes first, after
/// a minute, and in every new segment, and nowhere a level is restated
/// unchanged. 2000 sequences of up to 60 images, one compile.
#[test]
fn every_image_sequence_round_trips_through_the_archive() {
    let mut rng = Rng(0x3416_0dd0_cafe_f00d);
    let (mut snapshots, mut updates, mut unchanged) = (0, 0, 0);
    for _ in 0..2000 {
        let mut state = BookState::default();
        let mut book = BookImage::default();
        let mut now = 0i64;
        let mut segment = 0i64;
        let mut last_snapshot: Option<(i64, i64)> = None;
        let mut previous: Option<BookImage> = None;
        for _ in 0..1 + rng.below(60) {
            now += [MS, 250 * MS, SECOND, 59 * SECOND, 61 * SECOND][rng.below(5) as usize];
            if rng.below(20) == 0 {
                segment += SEGMENT_NS;
            }
            // Half the time the next image repeats or barely moves the last.
            let image = match (&previous, rng.below(4)) {
                (Some(prev), 0) => prev.clone(),
                _ => random_image(&mut rng),
            };
            let record = state.record(image.clone(), now, segment);
            let due = last_snapshot
                .is_none_or(|(at, seg)| seg != segment || now - at >= IMAGE_INTERVAL_NS);
            match &record {
                BookRecord::Snapshot { .. } => {
                    assert!(due, "snapshot only when due");
                    last_snapshot = Some((now, segment));
                    snapshots += 1;
                }
                BookRecord::Changes(_) => {
                    assert!(!due, "a due snapshot was written as changes");
                    updates += 1;
                }
                BookRecord::Unchanged => {
                    assert!(!due && previous.as_ref() == Some(&image));
                    unchanged += 1;
                }
            }
            apply(&mut book, &record);
            assert_eq!(book, image);
            previous = Some(image);
        }
    }
    assert!(
        snapshots > 0 && updates > 0 && unchanged > 0,
        "{snapshots} {updates} {unchanged}"
    );
}

#[test]
fn a_one_sided_or_crossed_image_is_told_apart() {
    assert!(!image(&[(100.0, 1.0)], &[]).is_crossed());
    assert!(image(&[(101.0, 1.0)], &[(101.0, 1.0)]).is_crossed());
    assert!(image(&[(101.5, 1.0)], &[(101.0, 1.0)]).is_crossed());
}

#[test]
fn recent_trade_ids_drop_repeats_and_forget_the_oldest() {
    let mut ids = RecentIds::default();
    assert!(ids.insert("first"));
    assert!(!ids.insert("first"));
    for n in 0..RECENT_TRADE_IDS {
        assert!(ids.insert(&format!("id-{n}")));
    }
    assert!(ids.insert("first"), "the oldest id is forgotten");
    assert!(!ids.insert(&format!("id-{}", RECENT_TRADE_IDS - 1)));
}

#[test]
fn parse_levels_keeps_positive_levels_and_refuses_negatives() {
    let raw: Vec<wire::RawLevel<'_>> =
        serde_json::from_str(r#"[["3701.11","1.5"],["3701.10","0"]]"#).unwrap();
    assert_eq!(
        parse_levels(&raw, "bid").unwrap(),
        vec![level(3701.11, 1.5)]
    );
    let negative: Vec<wire::RawLevel<'_>> = serde_json::from_str(r#"[["1","-1"]]"#).unwrap();
    assert!(parse_levels(&negative, "bid").is_err());
}

fn definition() -> MarketDefinition {
    MarketDefinition {
        schema_version: ondo::DEFINITION_SCHEMA_VERSION,
        instrument: "ONDO.XAUUSDP".to_owned(),
        market: "XAU-USD.P".to_owned(),
        base: "XAU".to_owned(),
        quote: "USD".to_owned(),
        base_increment: "0.001".to_owned(),
        quote_increment: "0.01".to_owned(),
        maker_fee: Some("0.0002".to_owned()),
        taker_fee: Some("0.0005".to_owned()),
    }
}

type Side2 = [(&'static str, &'static str)];

fn depth_frame(sequence: u64, venue_ns: i64, bids: &Side2, asks: &Side2) -> String {
    let time = chrono::DateTime::from_timestamp_nanos(venue_ns)
        .to_rfc3339_opts(chrono::SecondsFormat::Nanos, true);
    serde_json::json!({
        "type": "update",
        "channel": "depthBooksPerps",
        "sequence": sequence,
        "data": [{"market": "XAU-USD.P", "time": time, "bids": bids, "asks": asks, "limit": 20}],
    })
    .to_string()
}

fn trade_frame(sequence: u64, venue_ns: i64, id: &str) -> String {
    let time = chrono::DateTime::from_timestamp_nanos(venue_ns)
        .to_rfc3339_opts(chrono::SecondsFormat::Nanos, true);
    serde_json::json!({
        "type": "update",
        "channel": "tradesPerps",
        "sequence": sequence,
        "data": [{"market": "XAU-USD.P", "price": "3701.11", "size": "1.621", "cost": "5999.49931",
                  "aggressor_side": "buy", "time": time, "id": id}],
    })
    .to_string()
}

fn as_image(bids: &Side2, asks: &Side2) -> BookImage {
    let side = |levels: &Side2| -> Vec<Level> {
        levels
            .iter()
            .map(|(p, s)| level(p.parse().unwrap(), s.parse().unwrap()))
            .collect()
    };
    BookImage::new(&side(bids), &side(asks))
}

/// The book `engine` holds for `instrument`, as levels.
fn engine_book(engine: &MarketDataEngine, instrument: &InstrumentId) -> (Vec<Level>, Vec<Level>) {
    let books = engine.aggregate_books();
    let book = books.get(instrument).expect("engine holds the book");
    let levels = |side: &[monte_core::BookLevel]| -> Vec<Level> {
        side.iter().map(|l| level(l.price, l.quantity)).collect()
    };
    (levels(&book.bids), levels(&book.asks))
}

/// Records depth images and trades as `handle_text` would receive them,
/// reads them back through `OndoHistoricalSource`, and rebuilds the book in
/// the engine's feed: after every archived image the feed holds that image
/// level for level, and a replay started mid-recording seeds from the
/// newest snapshot before it.
#[test]
fn records_and_replays_every_image_level_for_level() {
    let dir = std::env::temp_dir().join(format!(
        "monte-ondo-recorder-test-{}-{}",
        std::process::id(),
        now_timestamp_ns().unwrap()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    crate::test_env::with_env(&[("MARKET_DATA_SEGMENT_SPOOL", Some("none"))], || {
        let schema = Box::leak(Box::new(
            Schema::parse_str(include_str!("../schemas/ondo_market_event.avsc")).unwrap(),
        ));
        let def = definition();
        let config = Config {
            data_dir: dir.join("ondo"),
            ws_url: "wss://example.invalid".to_owned(),
            run_seconds: None,
            segment_duration: Some(Duration::from_secs(900)),
            initial_lookback: Duration::from_secs(3600 * 24 * 365 * 10),
            avro_codec: AvroCodecChoice::Null,
            depth_limit: ondo::DEFAULT_DEPTH_LIMIT,
            selection: MarketSelection::All,
            markets: vec![MarketConfig::new(&def).unwrap()],
        };
        // A recording that began a second into a 15-minute window two hours ago.
        let now = now_timestamp_ns().unwrap();
        let window = now.div_euclid(SEGMENT_NS) * SEGMENT_NS - 8 * SEGMENT_NS;
        let start = window + SECOND;
        let mut app = App::new(config, schema, start).unwrap();

        let a: (&Side2, &Side2) = (
            &[("3701.10", "1.5"), ("3701.00", "2"), ("3700.90", "3")],
            &[("3701.20", "1"), ("3701.30", "2"), ("3701.40", "3")],
        );
        // 3701.00 gone, 3700.80 new, 3701.10 resized; the asks move up a tick.
        let b: (&Side2, &Side2) = (
            &[("3701.10", "0.5"), ("3700.90", "3"), ("3700.80", "7")],
            &[("3701.30", "2"), ("3701.40", "3"), ("3701.50", "9")],
        );
        let c: (&Side2, &Side2) = (&[("3701.10", "0.5")], &[("3701.15", "4"), ("3701.30", "2")]);
        let crossed: (&Side2, &Side2) = (&[("3702.00", "1")], &[("3701.00", "1")]);
        let d: (&Side2, &Side2) = (&[("3699.00", "1")], &[("3699.50", "1")]);
        let e: (&Side2, &Side2) = (&[("3699.00", "2")], &[("3699.50", "1")]);
        let f: (&Side2, &Side2) = (&[("3698.00", "2")], &[("3699.50", "1"), ("3700.00", "5")]);

        // (received, frame), in receive order.
        let next_window = window + SEGMENT_NS;
        let frames = [
            (start + MS, depth_frame(10, start, a.0, a.1)),
            (
                start + 250 * MS,
                depth_frame(11, start + 249 * MS, b.0, b.1),
            ),
            // Unchanged: no row.
            (
                start + 500 * MS,
                depth_frame(12, start + 499 * MS, b.0, b.1),
            ),
            // Older than one already archived: skipped.
            (
                start + 600 * MS,
                depth_frame(11, start + 599 * MS, a.0, a.1),
            ),
            (start + 700 * MS, trade_frame(500, start + 690 * MS, "t-1")),
            // The same trade sent again: archived once.
            (start + 710 * MS, trade_frame(501, start + 690 * MS, "t-1")),
            (
                start + 750 * MS,
                depth_frame(13, start + 749 * MS, c.0, c.1),
            ),
            (
                start + 800 * MS,
                depth_frame(14, start + 799 * MS, crossed.0, crossed.1),
            ),
            // A minute after the first snapshot: whole again.
            (
                start + 61 * SECOND,
                depth_frame(15, start + 61 * SECOND - MS, d.0, d.1),
            ),
            (
                start + 62 * SECOND,
                depth_frame(16, start + 62 * SECOND - MS, e.0, e.1),
            ),
            // The first image of the next segment: whole again.
            (next_window + 5 * MS, depth_frame(17, next_window, f.0, f.1)),
            (
                next_window + 300 * MS,
                depth_frame(18, next_window + 299 * MS, e.0, e.1),
            ),
        ];
        for (received, frame) in &frames {
            app.handle_text(frame, *received).unwrap();
            app.flush_live().unwrap();
        }
        app.close_writers().unwrap();
        assert_eq!(app.stats.stale_books, 1);
        assert_eq!(app.stats.crossed_books, 1);
        assert_eq!(app.stats.unchanged, 1);
        assert_eq!(app.stats.duplicate_trades, 1);

        let instrument = InstrumentId::from("ONDO.XAUUSDP");
        let reader = HistoricalMarketDataReader::new(Some(dir.clone())).unwrap();
        let end = (next_window + SEGMENT_NS) as u64;
        let packets = reader.load_packets(&instrument, start as u64, end).unwrap();

        // What each packet should be, in receive order.
        enum Expect {
            Snapshot(BookImage),
            Update(BookImage),
            Trade,
        }
        let archived: Vec<Expect> = vec![
            Expect::Snapshot(as_image(a.0, a.1)),
            Expect::Update(as_image(b.0, b.1)),
            Expect::Trade,
            Expect::Update(as_image(c.0, c.1)),
            Expect::Snapshot(as_image(d.0, d.1)),
            Expect::Update(as_image(e.0, e.1)),
            Expect::Snapshot(as_image(f.0, f.1)),
            Expect::Update(as_image(e.0, e.1)),
        ];
        assert_eq!(packets.len(), archived.len());

        let mut engine = MarketDataEngine::from_signal_configs(
            &[],
            [instrument.clone()],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();
        let mut zero_size_changes = 0;
        for (packet, expect) in packets.iter().zip(&archived) {
            let update = &packet.updates()[0];
            assert_eq!(
                update.header.source_exchange,
                SourceExchange::Other("ONDO".to_owned())
            );
            assert!(update.header.venue_timestamp_ns.is_some());
            match (&update.payload, expect) {
                (
                    MarketDataUpdatePayload::Snapshot(SnapshotUpdate::BookSnapshot(_)),
                    Expect::Snapshot(_),
                ) => {}
                (
                    MarketDataUpdatePayload::Level(LevelUpdate::MultiLevelBookUpdate(batch)),
                    Expect::Update(_),
                ) => {
                    zero_size_changes +=
                        batch.updates.iter().filter(|u| u.qty_after == 0.0).count();
                }
                (
                    MarketDataUpdatePayload::PublicTrade(PublicTradeUpdate::TradeUpdate(trade)),
                    Expect::Trade,
                ) => {
                    assert_eq!(trade.side, Side::Buy);
                    assert_eq!((trade.price, trade.size), (3701.11, 1.621));
                }
                (payload, _) => panic!("unexpected {payload:?}"),
            }
            let _ = engine.on_packet(packet.clone());
            if let Expect::Snapshot(want) | Expect::Update(want) = expect {
                assert_eq!(
                    engine_book(&engine, &instrument),
                    (want.bid_levels(), want.ask_levels()),
                    "the feed's book after {:?}",
                    packet.timestamp()
                );
            }
        }
        // b drops 3701.00, 3701.20; c drops 3700.90, 3700.80, 3701.40, 3701.50;
        // e drops nothing; e after f drops 3698.00 and 3700.00.
        assert_eq!(zero_size_changes, 8);

        // A replay that starts after the minute snapshot seeds from it.
        let seeded = reader
            .load_packets(&instrument, (start + 61 * SECOND + MS) as u64, end)
            .unwrap();
        let first = &seeded[0].updates()[0];
        assert!(matches!(
            first.payload,
            MarketDataUpdatePayload::Snapshot(SnapshotUpdate::BookSnapshot(_))
        ));
        let mut engine = MarketDataEngine::from_signal_configs(
            &[],
            [instrument.clone()],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();
        let _ = engine.on_packet(seeded[0].clone());
        let want = as_image(d.0, d.1);
        assert_eq!(
            engine_book(&engine, &instrument),
            (want.bid_levels(), want.ask_levels())
        );
    });
    let _ = std::fs::remove_dir_all(&dir);
}

/// ONDO replays and samples through `Other("ONDO")`, but no simulator queue
/// model or venue clock is enabled for it, so a simulation on it is refused
/// until its book lead is measured.
#[test]
fn ondo_is_an_unsimulated_level_venue() {
    let instrument = InstrumentId::from("ONDO.XAUUSDP");
    assert_eq!(
        SourceExchange::from_instrument(&instrument),
        SourceExchange::Other("ONDO".to_owned())
    );
    assert!(!SourceExchange::from_instrument(&instrument).trades_lead_the_book());
    assert!(!monte_simulator::OrderBookExchangeSimulator::simulates(
        &instrument
    ));
    assert!(!monte_simulator::supports_venue_time(&instrument));
}
