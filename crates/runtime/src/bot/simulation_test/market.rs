//! The market everyone else makes: a hidden true price that random-walks
//! and can jump, and each instrument's public book and trades around it. Decided by the
//! plan alone, before the run starts, so the strategy cannot change it.

use super::plan::{BookPlan, Plan, TICK_SIZE};
use super::rng::Rng;
use monte_core::{InstrumentId, Side};
use monte_feed::SourceExchange;

/// These recorders publish the maker's remaining order with each fill.
pub(super) fn reports_maker_fill(exchange: &SourceExchange) -> bool {
    matches!(exchange, SourceExchange::Kuru2 | SourceExchange::Crystal)
}

#[derive(Clone, Debug, PartialEq)]
pub(super) struct Book {
    /// Best first, as (price, quantity).
    pub(super) bids: Vec<(f64, f64)>,
    pub(super) asks: Vec<(f64, f64)>,
}

#[derive(Clone, Debug, PartialEq)]
pub(super) enum MarketEventKind {
    /// The instrument's whole public book.
    Book(Book),
    /// A public trade; `side` is the aggressor's.
    Trade {
        side: Side,
        price: f64,
        quantity: f64,
        /// Best price left on the maker's side for incoming orders.
        best_after: Option<f64>,
    },
}

#[derive(Clone, Debug, PartialEq)]
pub(super) struct MarketEvent {
    pub(super) at_ns: u64,
    pub(super) instrument: String,
    pub(super) kind: MarketEventKind,
}

pub(super) fn generate(plan: &Plan) -> Vec<MarketEvent> {
    let market = &plan.market;
    let mut walk = Rng::new(plan.seed, "market:walk");
    let mut timing = Rng::new(plan.seed, "market:timing");
    let mut books = [
        (
            market.traded_instrument.as_str(),
            &market.traded,
            Rng::new(plan.seed, "market:traded"),
            None,
        ),
        (
            market.reference_instrument.as_str(),
            &market.reference,
            Rng::new(plan.seed, "market:reference"),
            None,
        ),
    ];

    let end_ns = plan.run.start_ns + plan.run.duration_ms * 1_000_000;
    let mut at_ns = plan.run.start_ns + 1_000_000;
    let mut price = market.start_price;
    let ms = |at_ms: u64| plan.run.start_ns + at_ms * 1_000_000;
    let mut jumps: Vec<(u64, f64)> = market
        .jumps
        .iter()
        .map(|jump| (ms(jump.at_ms), jump.bps))
        .collect();
    jumps.sort_by_key(|(at_ns, _)| *at_ns);
    let mut jumps = jumps.into_iter().peekable();
    let mut events = Vec::new();
    let mut first = true;
    while at_ns < end_ns {
        while let Some((_, bps)) = jumps.next_if(|(jump_ns, _)| *jump_ns <= at_ns) {
            price *= 1.0 + bps / 10_000.0;
        }
        for (instrument, book_plan, rng, last_book) in &mut books {
            // Every instrument starts with a book, so its feed seeds.
            if !first && !rng.bool(0.7) {
                continue;
            }
            let book = book_around(price, book_plan, rng, last_book.as_ref());
            let mut remaining = book.clone();
            let trade = rng.bool(book_plan.trade_rate).then(|| {
                let side = rng.pick(&[Side::Buy, Side::Sell]);
                let (price, available) = match side {
                    Side::Buy => book.asks[0],
                    Side::Sell => book.bids[0],
                };
                let (low, high) = book_plan.trade_quantity;
                // The simulated book has one maker per price. A maker fill
                // cannot exceed the quantity resting at that price.
                let mut quantity = round_quantity(rng.float(low, high));
                if reports_maker_fill(&SourceExchange::from_instrument(&InstrumentId::from(
                    *instrument,
                ))) {
                    quantity = quantity.min(available);
                }
                MarketEventKind::Trade {
                    side,
                    price,
                    quantity,
                    best_after: take_traded_quantity(&mut remaining, side, quantity),
                }
            });
            events.push(MarketEvent {
                at_ns,
                instrument: (*instrument).to_owned(),
                kind: MarketEventKind::Book(book),
            });
            *last_book = Some(remaining);
            if let Some(kind) = trade {
                events.push(MarketEvent {
                    at_ns,
                    instrument: (*instrument).to_owned(),
                    kind,
                });
            }
        }
        first = false;

        let (low, high) = market.update_interval_ms;
        let interval_ms = timing.int(low, high);
        at_ns += interval_ms * 1_000_000;
        let step = market.volatility_bps / 10_000.0 * (interval_ms as f64 / 1_000.0).sqrt();
        price *= (step * walk.normal()).exp();
    }
    events
}

/// The book around `true_price`. A level the last book also had keeps its
/// quantity unless it is one of the `level_change_rate` share that changes,
/// so a recorder sends only the levels that moved, as a venue does. Every
/// level draws the same either way, so the rate changes nothing else.
fn book_around(true_price: f64, plan: &BookPlan, rng: &mut Rng, last: Option<&Book>) -> Book {
    let mid = true_price * (1.0 + plan.basis_bps / 10_000.0);
    let half_spread = mid * plan.spread_bps / 20_000.0;
    let best_bid = ((mid - half_spread) / TICK_SIZE).floor() as i64;
    let best_ask = (((mid + half_spread) / TICK_SIZE).ceil() as i64).max(best_bid + 1);
    let spacing = ((mid * plan.level_spacing_bps / 10_000.0 / TICK_SIZE).round() as i64).max(1);
    let (low, high) = plan.level_quantity;
    let mut level = |ticks: i64, last_side: Option<&[(f64, f64)]>| {
        let price = ticks as f64 * TICK_SIZE;
        let changes = rng.bool(plan.level_change_rate);
        let drawn = round_quantity(rng.float(low, high));
        let kept = last_side
            .and_then(|levels| levels.iter().find(|(last_price, _)| *last_price == price))
            .map(|&(_, quantity)| quantity);
        (price, kept.filter(|_| !changes).unwrap_or(drawn))
    };
    let bids = (0..plan.levels as i64)
        .map(|k| best_bid - k * spacing)
        .take_while(|ticks| *ticks > 0)
        .map(|ticks| level(ticks, last.map(|book| book.bids.as_slice())))
        .collect();
    let asks = (0..plan.levels as i64)
        .map(|k| best_ask + k * spacing)
        .map(|ticks| level(ticks, last.map(|book| book.asks.as_slice())))
        .collect();
    Book { bids, asks }
}

/// What a trade took stays taken: the next book starts from the level it
/// left, or draws the level afresh if the trade emptied it.
fn take_traded_quantity(book: &mut Book, aggressor: Side, quantity: f64) -> Option<f64> {
    let levels = match aggressor {
        Side::Buy => &mut book.asks,
        Side::Sell => &mut book.bids,
    };
    // Generated trades always hit the first level.
    let left = round_quantity(levels[0].1 - quantity);
    if left > 0.0 {
        levels[0].1 = left;
    } else {
        levels.remove(0);
    }
    levels.first().map(|(price, _)| *price)
}

fn round_quantity(quantity: f64) -> f64 {
    (quantity * 100.0).round() / 100.0
}
