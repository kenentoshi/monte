//! What a signal reads of the engine's books at a packet's end: each as the
//! packet's last update left it, the same for every signal that asks, and
//! before anything is cleaned up after the packet.

use monte_config::{FeedConfig, SignalConfig};
use monte_core::{InstrumentId, Side, SignalId};
use monte_engine::{MarketDataEngine, MarketDataPacket, MarketDataUpdate};
use monte_feed::{BookUpdate, TradeUpdate};
use monte_signals::{
    BuildError, PacketFeeds, Signal, SignalContext, SignalRegistry, SignalUpdate, SignalValue,
    required_id,
};
use serde_json::json;
use std::cell::RefCell;

const BOOK: &str = "BYBIT.ETHUSDT";
const OTHER: &str = "BYBIT.BTCUSDT";

/// One thing a [`Reads`] did.
#[derive(Clone, Debug, PartialEq)]
enum Did {
    /// The best bid and ask of [`BOOK`], price and quantity, at a packet's
    /// end; `None` for a side with no level.
    Read(String, [Option<(f64, f64)>; 2]),
    /// Whether it found [`OTHER`], and an instrument no feed is for.
    Found(bool, bool),
    CleanedUp(String),
}

thread_local! {
    static LOG: RefCell<Vec<Did>> = const { RefCell::new(Vec::new()) };
}

/// Reads [`BOOK`] at each packet's end, with no subscription to its updates.
struct Reads {
    id: SignalId,
    best_bid: f64,
}

impl Signal for Reads {
    fn id(&self) -> &SignalId {
        &self.id
    }

    fn dependencies(&self) -> &[SignalId] {
        &[]
    }

    fn before_end_of_packet_subscribed(&self) -> bool {
        true
    }

    fn after_packet_subscribed(&self) -> bool {
        true
    }

    fn on_before_end_of_packet_with_feeds(
        &mut self,
        _ctx: &SignalContext,
        feeds: &dyn PacketFeeds,
    ) -> SignalUpdate {
        let id = self.id.as_str().to_owned();
        let Some(feed) = feeds.feed(&InstrumentId::from(BOOK)) else {
            LOG.with_borrow_mut(|log| log.push(Did::Read(id, [None, None])));
            return SignalUpdate::none();
        };
        let best = [feed.best_bid(), feed.best_ask()];
        let best = best.map(|level| level.map(|level| (level.price, level.quantity)));
        let found = |instrument: &str| feeds.feed(&InstrumentId::from(instrument)).is_some();
        LOG.with_borrow_mut(|log| {
            log.push(Did::Read(id, best));
            log.push(Did::Found(found(OTHER), found("BYBIT.NOWHERE")));
        });
        let before = self.best_bid;
        self.best_bid = best[0].map_or(0.0, |(price, _)| price);
        SignalUpdate {
            value_dirty: self.best_bid != before,
            validity_changed: false,
        }
    }

    fn on_after_packet(&mut self, _ctx: &SignalContext) -> SignalUpdate {
        LOG.with_borrow_mut(|log| log.push(Did::CleanedUp(self.id.as_str().to_owned())));
        SignalUpdate::none()
    }

    fn value(&self) -> SignalValue {
        SignalValue::Number(self.best_bid)
    }

    fn is_valid(&self) -> bool {
        true
    }
}

fn build_reads(config: &SignalConfig) -> Result<Box<dyn Signal>, BuildError> {
    Ok(Box::new(Reads {
        id: required_id(config)?,
        best_bid: 0.0,
    }))
}

fn engine() -> MarketDataEngine {
    let mut registry = SignalRegistry::with_builtins();
    registry.register("Reads", build_reads);
    let signals: Vec<SignalConfig> =
        serde_json::from_value(json!([{"id": "A", "type": "Reads"}, {"id": "B", "type": "Reads"}]))
            .unwrap();
    let feeds: Vec<FeedConfig> =
        serde_json::from_value(json!([{"instrument": BOOK}, {"instrument": OTHER}])).unwrap();
    MarketDataEngine::from_signal_configs_and_feeds(&signals, &feeds, &registry).unwrap()
}

fn level(timestamp: u64, side: Side, price: f64, quantity: f64) -> MarketDataUpdate {
    MarketDataUpdate::book_update(BOOK, BookUpdate::new(timestamp, side, price, 0.0, quantity))
}

/// Runs `packet` to its end and past it; what the signals did meanwhile, and
/// the value the graph holds for the first of them in between.
fn run(engine: &mut MarketDataEngine, packet: MarketDataPacket) -> (Vec<Did>, SignalValue) {
    LOG.take();
    let mut said = Vec::new();
    engine.on_packet_signal_notifications_into(packet, &mut said);
    assert_eq!(LOG.take(), [], "nothing is read before the packet's end");
    engine.on_before_end_of_packet_into(&mut said);
    let value = engine.signal_snapshot(&SignalId::from("A")).unwrap().value;
    engine.on_after_packet_into(&mut said);
    (LOG.take(), value)
}

/// Both signals read `bid` and `ask`, and only then is either cleaned up.
fn both_read(bid: Option<(f64, f64)>, ask: Option<(f64, f64)>) -> Vec<Did> {
    let read = |id: &str| {
        [
            Did::Read(id.to_owned(), [bid, ask]),
            Did::Found(true, false),
        ]
    };
    let cleaned = ["A", "B"].map(|id| Did::CleanedUp(id.to_owned()));
    [read("A"), read("B"), cleaned].concat()
}

#[test]
fn every_signal_reads_the_book_the_packet_s_last_update_left() {
    let mut engine = engine();
    // Three updates; the best bid after each is another, 99 then 100 then 98.
    let packet = MarketDataPacket::new(vec![
        level(1, Side::Buy, 99.0, 1.0),
        level(1, Side::Buy, 100.0, 2.0),
        MarketDataUpdate::multi_level_book_update(
            BOOK,
            monte_feed::MultiLevelBookUpdate::new(
                1,
                vec![
                    BookUpdate::new(1, Side::Buy, 100.0, 0.0, 0.0),
                    BookUpdate::new(1, Side::Buy, 99.0, 0.0, 0.0),
                    BookUpdate::new(1, Side::Buy, 98.0, 0.0, 3.0),
                    BookUpdate::new(1, Side::Sell, 101.0, 0.0, 4.0),
                ],
            ),
        ),
    ]);
    let (did, value) = run(&mut engine, packet);
    assert_eq!(did, both_read(Some((98.0, 3.0)), Some((101.0, 4.0))));
    assert_eq!(
        value,
        SignalValue::Number(98.0),
        "and what it made of it is told"
    );

    // The next packet's own end, not the last one's: the quantity alone moves.
    let packet = MarketDataPacket::new(vec![
        level(2, Side::Buy, 98.0, 7.0),
        level(2, Side::Sell, 101.0, 0.0),
        level(2, Side::Buy, 98.0, 5.0),
    ]);
    let (did, _) = run(&mut engine, packet);
    assert_eq!(did, both_read(Some((98.0, 5.0)), None));

    // One that brings the book nothing reads it as it stands.
    let trade = TradeUpdate::new(3, Side::Buy, 50.0, 1.0);
    let (did, _) = run(&mut engine, MarketDataPacket::trade_update(OTHER, trade));
    assert_eq!(did, both_read(Some((98.0, 5.0)), None));
}

#[test]
fn the_other_way_in_hands_over_the_same_books() {
    let mut engine = engine();
    engine.on_packet(MarketDataPacket::new(vec![level(1, Side::Buy, 99.0, 1.5)]));
    LOG.take();
    engine.on_before_end_of_packet();
    engine.on_after_packet();
    assert_eq!(LOG.take(), both_read(Some((99.0, 1.5)), None));
}
