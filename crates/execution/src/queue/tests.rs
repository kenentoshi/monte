//! What the order manager tells the queue trackers. How a tracker bounds the
//! queue is tested in `monte-core`.

use crate::{
    CancelOrderIdentifier, FillLiquidity, OrderEvent, OrderManager, OrderRequest, RejectReason,
    Replacement,
};
use monte_actors::OrderIntent;
use monte_core::book_content::{BookContent, DepthStamp, OwnerBand};
use monte_core::queue_position::{BookRowChange, QueueQuality, RowLevels};
use monte_core::{ActorId, InstrumentId, InternalOrderId, Side, VenueOrderId};

const PIPELINED: &str = "HYPERLIQUID.MONUSDCP";
const CEX: &str = "BITGET.ETHUSDTP";
const PX: f64 = 99.5;
const MS: u64 = 1_000_000;

struct Level(f64, f64);

impl RowLevels for Level {
    fn qty_after(&self, side: Side, px: f64) -> Option<f64> {
        (side == Side::Buy && px == self.0).then_some(self.1)
    }

    fn is_empty(&self) -> bool {
        false
    }
}

/// An order manager with one tracked bid of 10 at [`PX`].
struct Rig {
    manager: OrderManager,
    instrument: InstrumentId,
    id: InternalOrderId,
    requests: Vec<OrderRequest>,
    seq: u64,
}

impl Rig {
    fn new(instrument: &str, post_only: bool) -> Self {
        let instrument = InstrumentId::from(instrument);
        let mut manager = OrderManager::new("Strategy:test")
            .with_cancel_identifier(CancelOrderIdentifier::InternalOrderId);
        manager.track_queue_on(instrument.clone(), 0.01);
        let submit = OrderIntent::SubmitLimit {
            actor_id: ActorId::from("Quoter:q1"),
            instrument: instrument.clone(),
            side: Side::Buy,
            price: PX,
            quantity: 10.0,
            post_only,
        };
        let requests = manager.apply_intents([submit], 900 * MS).unwrap();
        let id = requests[0].internal_order_id().clone();
        Self {
            manager,
            instrument,
            id,
            requests,
            seq: 0,
        }
    }

    /// The bid entered at 1000 with 5 ahead of it.
    fn five_ahead(instrument: &str) -> Self {
        let mut rig = Self::new(instrument, true);
        rig.accept(Some(1_000));
        rig.row(1_001, PX, 15.0);
        assert_eq!(rig.upper(), Some(5.0));
        rig
    }

    fn accept(&mut self, venue_ms: Option<u64>) {
        let event = OrderEvent::Accepted {
            timestamp: 1_100 * MS,
            internal_order_id: self.id.clone(),
            venue_order_id: VenueOrderId::from("venue-1"),
            transaction_hash: None,
        };
        self.event(event, venue_ms);
    }

    fn event(&mut self, event: OrderEvent, venue_ms: Option<u64>) {
        let venue_ts = venue_ms.map(|ms| ms * MS);
        self.manager
            .apply_timed_order_event(event, venue_ts)
            .unwrap();
    }

    fn fill(&mut self, fill_id: &str, quantity: f64, venue_ms: u64) {
        let event = OrderEvent::Filled {
            timestamp: 1_200 * MS,
            internal_order_id: self.id.clone(),
            fill_id: fill_id.to_owned(),
            liquidity: FillLiquidity::Passive,
            side: Side::Buy,
            price: PX,
            quantity,
            fee_quote: 0.0,
            transaction_hash: None,
            left_book: false,
        };
        self.event(event, Some(venue_ms));
    }

    fn intend(&mut self, intent: OrderIntent) {
        self.requests = self.manager.apply_intents([intent], 1_100 * MS).unwrap();
        assert_eq!(self.requests.len(), 1);
    }

    fn cancel(&mut self) {
        self.intend(OrderIntent::Cancel {
            actor_id: ActorId::from("Quoter:q1"),
            instrument: self.instrument.clone(),
            side: Side::Buy,
        });
    }

    /// Asks for the bid at `price`, and returns the new version of it.
    fn modify(&mut self, price: f64) -> InternalOrderId {
        self.intend(OrderIntent::ModifyLimit {
            actor_id: ActorId::from("Quoter:q1"),
            instrument: self.instrument.clone(),
            side: Side::Buy,
            price,
            quantity: 10.0,
        });
        let [OrderRequest::Replace(replace)] = self.requests.as_slice() else {
            panic!("expected one replace, got {:?}", self.requests);
        };
        replace.submit.internal_order_id.clone()
    }

    fn revert(&mut self) {
        let requests = std::mem::take(&mut self.requests);
        self.manager.revert_unsent_requests(&requests);
    }

    /// The venue's book, whose only depth reaches everywhere, sets `price`.
    fn row(&mut self, ms: i64, price: f64, quantity: f64) {
        self.seq += 1;
        let mut content = BookContent::default();
        content.depths.push(DepthStamp {
            depth_id: 50,
            seq: self.seq,
            content_ts_ms: ms,
        });
        content.bid_bands.push(OwnerBand {
            limit_px_bits: 0,
            depth: 0,
        });
        content.is_full_snapshot = self.seq == 1;
        let level = Level(price, quantity);
        let change = match content.is_full_snapshot {
            true => BookRowChange::Snapshot(&level),
            false => BookRowChange::Delta(&level),
        };
        let tracker = self.manager.queue_tracker_mut(&self.instrument).unwrap();
        tracker.on_book_row(Some(&content), change);
    }

    /// The bound an actor sees on its only order that has one.
    fn upper(&self) -> Option<f64> {
        let orders = self
            .manager
            .resting_orders_for(&ActorId::from("Quoter:q1"), &self.instrument);
        let mut bounds = orders.iter().filter_map(|order| order.queue);
        let bound = bounds.next().map(|queue| queue.ahead_qty_upper);
        assert!(bounds.next().is_none());
        bound
    }

    fn quality(&self) -> Option<QueueQuality> {
        let tracker = self.manager.queue_tracker(&self.instrument).unwrap();
        tracker.quality(&self.id)
    }
}

/// Only the venue's own time of entry lets a row bound the queue.
#[test]
fn an_acceptance_without_a_venue_time_gives_no_estimate() {
    let mut rig = Rig::new(CEX, true);
    rig.accept(None);
    rig.row(2_000, PX, 15.0);
    assert_eq!(
        (rig.quality(), rig.upper()),
        (Some(QueueQuality::AwaitingBook), None)
    );
}

/// An order that is not post-only may be reported accepted at the time of an
/// acknowledgment, from before it was in the book.
#[test]
fn an_order_that_may_take_is_not_tracked() {
    let mut rig = Rig::new(CEX, false);
    rig.accept(Some(1_000));
    rig.row(1_001, PX, 15.0);
    assert_eq!((rig.quality(), rig.upper()), (None, None));
}

/// T-03: while a cancel is unanswered the order may be gone, so nothing in
/// the level is certainly ours.
#[test]
fn an_unanswered_cancel_takes_our_own_quantity_out_of_the_bound() {
    let mut rig = Rig::new(CEX, true);
    rig.accept(Some(1_000));
    rig.cancel();
    rig.row(1_001, PX, 15.0);
    assert_eq!(rig.upper(), Some(15.0));

    // Never sent: the order still rests whole.
    rig.revert();
    rig.row(1_002, PX, 15.0);
    assert_eq!(rig.upper(), Some(5.0));

    rig.cancel();
    let refused = OrderEvent::CancelRejected {
        timestamp: 1_200 * MS,
        internal_order_id: rig.id.clone(),
        reason: RejectReason::VenueError("busy".to_owned()),
        transaction_hash: None,
    };
    rig.event(refused, Some(1_003));
    rig.row(1_004, PX, 14.0);
    assert_eq!(rig.upper(), Some(4.0));

    rig.cancel();
    let taken = OrderEvent::CancelAccepted {
        timestamp: 1_300 * MS,
        internal_order_id: rig.id.clone(),
        transaction_hash: None,
    };
    rig.event(taken, Some(1_005));
    assert_eq!(rig.quality(), None);
}

/// T-05: the same fill reported twice counts once, before the row that shows
/// it or after.
#[test]
fn a_repeated_fill_report_counts_once() {
    let mut rig = Rig::five_ahead(CEX);
    for _ in 0..2 {
        rig.fill("fill-1", 7.5, 1_002);
        assert_eq!(
            rig.manager.live_order(&rig.id).unwrap().remaining_quantity,
            2.5
        );
    }
    rig.row(1_003, PX, 32.5);
    // Our fill shows nothing was ahead of us; what joined since is behind.
    assert!(
        rig.upper()
            .is_some_and(|upper| (0.0..=5.0).contains(&upper))
    );

    rig.fill("fill-2", 2.5, 1_004);
    assert_eq!(rig.quality(), None);
}

#[test]
fn an_order_that_was_never_sent_is_forgotten() {
    let mut rig = Rig::new(CEX, true);
    assert_eq!(rig.quality(), Some(QueueQuality::AwaitingBook));
    rig.revert();
    assert_eq!(rig.quality(), None);
}

/// A modify may lose the place in the queue, so the estimate ends when it is
/// sent. If the venue refuses it, or it never left, the order is where it was.
#[test]
fn a_modify_ends_the_estimate_until_it_is_refused() {
    for sent in [true, false] {
        let mut rig = Rig::five_ahead(PIPELINED);
        let child = rig.modify(99.4);
        assert_eq!(
            (rig.quality(), rig.upper()),
            (Some(QueueQuality::AwaitingBook), None)
        );
        rig.row(1_002, PX, 14.0);
        if sent {
            let events = Replacement {
                parent: rig.id.clone(),
                child,
            }
            .rejected(
                1_200 * MS,
                RejectReason::VenueError("busy".to_owned()),
                None,
            );
            for event in events {
                rig.event(event, Some(1_003));
            }
        } else {
            rig.revert();
        }
        rig.row(1_004, PX, 14.0);
        assert_eq!(rig.upper(), Some(4.0), "sent: {sent}");
    }
}

/// The answer to a modify says when it was taken, not when the order entered
/// its new place. That needs the private row of the amended order.
#[test]
fn the_answer_to_a_modify_gives_no_time_of_entry() {
    let mut rig = Rig::five_ahead(PIPELINED);
    let child = rig.modify(99.4);
    let events = Replacement {
        parent: rig.id.clone(),
        child,
    }
    .accepted(1_200 * MS, VenueOrderId::from("venue-1"), None);
    for event in events {
        rig.event(event, Some(1_003));
    }
    rig.row(1_010, 99.4, 13.0);
    assert_eq!(
        (rig.quality(), rig.upper()),
        (Some(QueueQuality::AwaitingBook), None)
    );

    let tracker = rig.manager.queue_tracker_mut(&rig.instrument).unwrap();
    tracker.on_amend_effective(&rig.id, 1_005);
    rig.row(1_011, 99.4, 13.0);
    assert_eq!(rig.upper(), Some(3.0));
}

/// The bid modified in place by what a venue that keeps the order and reports
/// what is left of it says: `dated` by the row that first showed it modified.
fn apply_in_place(
    rig: &mut Rig,
    parent: &InternalOrderId,
    child: &InternalOrderId,
    dated: Option<u64>,
) {
    let applied = Replacement {
        parent: parent.clone(),
        child: child.clone(),
    }
    .accepted(1_200 * MS, VenueOrderId::from("venue-1"), None);
    for event in applied {
        rig.event(event, dated);
    }
    rig.event(capacity(child, 10.0), dated);
}

fn capacity(id: &InternalOrderId, remaining: f64) -> OrderEvent {
    OrderEvent::AmendCapacity {
        timestamp: 1_200 * MS,
        internal_order_id: id.clone(),
        remaining,
    }
}

/// T-62: the row that first shows the modify applied says when the order
/// entered its new place. Only a book from then on bounds the queue there, and
/// what is reported later moves nothing.
#[test]
fn the_row_that_shows_a_modify_applied_gives_the_time_of_entry() {
    let mut rig = Rig::five_ahead(CEX);
    let (root, child) = (rig.id.clone(), rig.modify(99.6));
    apply_in_place(&mut rig, &root, &child, Some(1_005));
    rig.row(1_004, 99.6, 13.0);
    assert_eq!(
        (rig.quality(), rig.upper()),
        (Some(QueueQuality::AwaitingBook), None)
    );
    rig.row(1_006, 99.6, 13.0);
    assert_eq!(rig.upper(), Some(3.0));

    rig.event(capacity(&child, 10.0), Some(1_050));
    rig.row(1_007, 99.6, 12.0);
    assert_eq!(rig.upper(), Some(2.0));
}

/// T-62: a fill that tells of the modify does not say when it applied, so the
/// estimate waits for the row that does.
#[test]
fn a_modify_applied_at_an_unknown_time_awaits_the_row_that_dates_it() {
    let mut rig = Rig::five_ahead(CEX);
    let (root, child) = (rig.id.clone(), rig.modify(99.6));
    apply_in_place(&mut rig, &root, &child, None);
    rig.row(1_006, 99.6, 13.0);
    assert_eq!(
        (rig.quality(), rig.upper()),
        (Some(QueueQuality::AwaitingBook), None)
    );
    rig.event(capacity(&child, 10.0), Some(1_005));
    rig.row(1_007, 99.6, 13.0);
    assert_eq!(rig.upper(), Some(3.0));
}

/// T-62: the order is one at the venue, so two modifies in turn keep its one
/// estimate, under the ID it was placed as; a refused one gives back the place
/// it had, and its time of entry.
#[test]
fn modifies_in_turn_keep_one_estimate_and_a_refused_one_restores_it() {
    let mut rig = Rig::five_ahead(CEX);
    let (root, second) = (rig.id.clone(), rig.modify(99.6));
    apply_in_place(&mut rig, &root, &second, Some(1_005));
    rig.row(1_006, 99.6, 13.0);
    let third = rig.modify(99.7);
    assert_eq!(
        (rig.quality(), rig.upper()),
        (Some(QueueQuality::AwaitingBook), None)
    );
    let refused = Replacement {
        parent: second.clone(),
        child: third,
    }
    .rejected(
        1_300 * MS,
        RejectReason::VenueError("busy".to_owned()),
        None,
    );
    for event in refused {
        rig.event(event, Some(1_010));
    }
    rig.row(1_011, 99.6, 13.0);
    assert_eq!(rig.upper(), Some(3.0));

    let fourth = rig.modify(99.8);
    apply_in_place(&mut rig, &second, &fourth, Some(1_015));
    rig.row(1_016, 99.8, 11.0);
    assert_eq!(rig.upper(), Some(1.0));
    rig.event(
        OrderEvent::Expired {
            timestamp: 1_400 * MS,
            internal_order_id: fourth,
            transaction_hash: None,
        },
        Some(1_020),
    );
    assert_eq!(rig.quality(), None);
}
