//! Which of an engine's books `near_book` reaches, and for how long: the one
//! instrument whose settings ask for it, only with a depth cap, through every
//! snapshot, until settings without it are applied.

use monte_config::{FeedConfig, FeedSettings, NearBookSettings};
use monte_core::{InstrumentId, Side};
use monte_engine::{BookSnapshot, MarketDataEngine, MarketDataPacket};
use monte_feed::{BookUpdate, Feed, FeedBookLevel, MultiLevelBookUpdate, NearBook};
use monte_signals::SignalRegistry;
use serde_json::json;
use std::collections::BTreeMap;

const DEEP: &str = "BYBIT.BTCUSDT";
const OTHER: &str = "BYBIT.ETHUSDT";
const NEAR: NearBook = NearBook {
    levels: 64,
    price_decimals: 1,
};

fn asked() -> FeedSettings {
    FeedSettings {
        max_book_depth_bps: Some(500.0),
        near_book: Some(NearBookSettings {
            levels: NEAR.levels,
            price_decimals: NEAR.price_decimals,
        }),
        ..FeedSettings::default()
    }
}

/// An engine over both books, `settings` applied to the first of them.
fn engine(settings: Option<FeedSettings>) -> MarketDataEngine {
    let feeds: Vec<FeedConfig> =
        serde_json::from_value(json!([{"instrument": DEEP}, {"instrument": OTHER}])).unwrap();
    let registry = SignalRegistry::with_builtins();
    let mut engine =
        MarketDataEngine::from_signal_configs_and_feeds(&[], &feeds, &registry).unwrap();
    if let Some(settings) = settings {
        engine.apply_feed_settings(&BTreeMap::from([(InstrumentId::from(DEEP), settings)]));
    }
    engine
}

fn feed<'a>(engine: &'a MarketDataEngine, instrument: &str) -> &'a Feed {
    &engine.feeds[&InstrumentId::from(instrument)]
}

/// 300 levels a side, a tenth apart, `up` tenths from 100,000.0.
fn snapshot(instrument: &str, timestamp: u64, up: i64) -> MarketDataPacket {
    let side = |from: i64, by: i64| -> Vec<FeedBookLevel> {
        (0..300)
            .map(|k| FeedBookLevel::aggregate((from + by * k) as f64 / 10.0, 1.0 + k as f64))
            .collect()
    };
    MarketDataPacket::book_snapshot(BookSnapshot {
        timestamp,
        instrument: InstrumentId::from(instrument),
        bids: side(1_000_000 + up, -1),
        asks: side(1_000_001 + up, 1),
        curves: None,
    })
}

/// A change among the first levels, one far down, and one that takes a level.
fn changes(instrument: &str, timestamp: u64, up: i64) -> MarketDataPacket {
    let buy = |tenths: i64, quantity: f64| {
        BookUpdate::new(
            timestamp,
            Side::Buy,
            (tenths + up) as f64 / 10.0,
            0.0,
            quantity,
        )
    };
    let batch = vec![buy(999_999, 9.0), buy(999_990, 0.0), buy(999_800, 7.5)];
    MarketDataPacket::multi_level_book_update(
        instrument,
        MultiLevelBookUpdate::new(timestamp, batch),
    )
}

fn run(engine: &mut MarketDataEngine, packet: MarketDataPacket) {
    engine.on_packet(packet);
    engine.on_before_end_of_packet();
    engine.on_after_packet();
}

#[test]
fn every_book_is_whole_unless_its_own_settings_ask() {
    for settings in [None, Some(FeedSettings::default())] {
        let mut engine = engine(settings);
        for instrument in [DEEP, OTHER] {
            run(&mut engine, snapshot(instrument, 1, 0));
            assert_eq!(feed(&engine, instrument).near_book(), None);
            assert_eq!(feed(&engine, instrument).buy_book().levels().len(), 300);
        }
    }
    let mut engine = engine(Some(asked()));
    for instrument in [DEEP, OTHER] {
        run(&mut engine, snapshot(instrument, 1, 0));
    }
    assert_eq!(feed(&engine, DEEP).near_book(), Some(NEAR));
    assert_eq!(feed(&engine, DEEP).buy_book().levels().len(), NEAR.levels);
    assert_eq!(feed(&engine, OTHER).near_book(), None);
    assert_eq!(feed(&engine, OTHER).buy_book().levels().len(), 300);
}

#[test]
fn a_feed_made_after_the_settings_takes_them_too() {
    let registry = SignalRegistry::with_builtins();
    let mut engine = MarketDataEngine::from_signal_configs_and_feeds(&[], &[], &registry).unwrap();
    engine.apply_feed_settings(&BTreeMap::from([(InstrumentId::from(DEEP), asked())]));
    engine.ensure_feed(DEEP);
    engine.ensure_feed(OTHER);
    assert_eq!(feed(&engine, DEEP).near_book(), Some(NEAR));
    assert_eq!(feed(&engine, OTHER).near_book(), None);
}

/// Without a cap a venue's side is wider than what holds the rest of it, so
/// the setting does nothing, and says nothing.
#[test]
fn a_book_without_a_depth_cap_stays_whole() {
    for uncapped in [
        FeedSettings {
            max_book_depth_bps: Some(0.0),
            ..asked()
        },
        FeedSettings {
            caps_book_depth: Some(false),
            ..asked()
        },
    ] {
        let mut engine = engine(Some(uncapped));
        assert_eq!(feed(&engine, DEEP).max_book_depth_bps(), None);
        run(&mut engine, snapshot(DEEP, 1, 0));
        assert_eq!(feed(&engine, DEEP).near_book(), None);
        assert_eq!(feed(&engine, DEEP).buy_book().levels().len(), 300);
    }
}

#[test]
fn a_book_is_kept_near_through_every_snapshot_until_told_otherwise() {
    let mut near = engine(Some(asked()));
    let mut whole = engine(Some(FeedSettings {
        near_book: None,
        ..asked()
    }));
    for (k, up) in [0, 40, -25, 300].into_iter().enumerate() {
        let timestamp = 10 * (k as u64 + 1);
        for engine in [&mut near, &mut whole] {
            run(engine, snapshot(DEEP, timestamp, up));
            run(engine, changes(DEEP, timestamp + 1, up));
        }
        let (kept, all) = (feed(&near, DEEP), feed(&whole, DEEP));
        assert_eq!(kept.near_book(), Some(NEAR), "snapshot {k}");
        assert!(!kept.near_book_suspended(), "snapshot {k}");
        assert_eq!(all.near_book(), None);
        let (shown, levels) = (kept.buy_book().levels(), all.buy_book().levels());
        assert!((NEAR.levels / 2..levels.len()).contains(&shown.len()));
        assert!(
            shown.iter().eq(levels.iter().take(shown.len())),
            "snapshot {k}"
        );
        let far = (999_800 + up) as f64 / 10.0;
        assert_eq!(kept.buy_book().quantity_at(far), 7.5);
    }
    // Settings without it, applied to a running engine, put the book back.
    near.apply_feed_settings(&BTreeMap::from([(
        InstrumentId::from(DEEP),
        FeedSettings {
            near_book: None,
            ..asked()
        },
    )]));
    assert_eq!(feed(&near, DEEP).near_book(), None);
    assert_eq!(feed(&near, DEEP).buy_book(), feed(&whole, DEEP).buy_book());
    assert_eq!(
        feed(&near, DEEP).sell_book(),
        feed(&whole, DEEP).sell_book()
    );
}
