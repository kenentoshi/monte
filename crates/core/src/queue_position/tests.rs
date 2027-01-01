//! What the tracker makes of rows, trades, and order reports handed to it
//! directly. Tests through the recorder and the wire are in `monte-runtime`.

use super::*;
use crate::book_content::{DepthStamp, NO_OWNER, OwnerBand};
use smallvec::smallvec;

const PX: f64 = 100.0;
const STEP: f64 = 0.01;
const MS: Timestamp = 1_000_000;

#[derive(Default)]
struct Levels(Vec<(Side, f64, f64)>);

impl RowLevels for Levels {
    fn qty_after(&self, side: Side, px: f64) -> Option<f64> {
        let mut levels = self.0.iter();
        levels
            .find(|level| level.0 == side && level.1 == px)
            .map(|level| level.2)
    }

    fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

fn root() -> InternalOrderId {
    InternalOrderId::from("root")
}

/// `books1` covering the bid at `best` alone, `books50` everything.
fn content(books1: Option<(u64, i64, f64)>, books50: Option<(u64, i64)>) -> BookContent {
    let mut content = BookContent::default();
    if let Some((seq, content_ts_ms, best)) = books1 {
        content.depths.push(DepthStamp {
            depth_id: 1,
            seq,
            content_ts_ms,
        });
        content.bid_bands.push(OwnerBand {
            limit_px_bits: best.to_bits(),
            depth: 0,
        });
    }
    if let Some((seq, content_ts_ms)) = books50 {
        content.bid_bands.push(OwnerBand {
            limit_px_bits: 0,
            depth: content.depths.len() as u8,
        });
        content.depths.push(DepthStamp {
            depth_id: 50,
            seq,
            content_ts_ms,
        });
    }
    content
}

/// One resting bid of 1.0 at [`PX`], and a book of one depth whose sequence
/// is its content time.
struct Rig {
    tracker: QueueTracker,
    now: Timestamp,
}

impl Rig {
    fn submitted() -> Self {
        let mut tracker = QueueTracker::new(STEP);
        tracker.on_submit(root(), Side::Buy, PX, 1.0, 0);
        Self { tracker, now: 0 }
    }

    fn accepted(created_ms: i64) -> Self {
        let mut rig = Self::submitted();
        rig.tracker.on_accepted(&root(), created_ms);
        rig
    }

    fn packet(&mut self) -> &mut QueueTracker {
        self.now += MS;
        self.tracker.on_packet(self.now);
        &mut self.tracker
    }

    fn wait(&mut self, ms: u64) {
        self.now += ms * MS;
        self.tracker.on_packet(self.now);
    }

    fn row(&mut self, content: &BookContent, levels: &[(Side, f64, f64)]) {
        let levels = Levels(levels.to_vec());
        self.packet()
            .on_book_row(Some(content), BookRowChange::Delta(&levels));
    }

    /// A frame at `ts_ms` that leaves `qty` at our price.
    fn frame(&mut self, ts_ms: i64, qty: f64) {
        self.frame_at(ts_ms, PX, qty);
    }

    fn frame_at(&mut self, ts_ms: i64, px: f64, qty: f64) {
        let content = content(None, Some((ts_ms as u64, ts_ms)));
        self.row(&content, &[(Side::Buy, px, qty)]);
    }

    /// A frame at `ts_ms` that changes a level nobody asked about.
    fn quiet(&mut self, ts_ms: i64) {
        self.frame_at(ts_ms, 90.0, ts_ms as f64);
    }

    fn whole_book(&mut self, ts_ms: i64, qty: f64) {
        let content = BookContent {
            is_full_snapshot: true,
            ..content(None, Some((ts_ms as u64, ts_ms)))
        };
        let levels = Levels(vec![(Side::Buy, PX, qty)]);
        self.packet()
            .on_book_row(Some(&content), BookRowChange::Snapshot(&levels));
    }

    fn trade(&mut self, id: u64, exch_ms: i64, qty: f64) {
        self.packet()
            .on_trade(Some(id), PX, qty, Side::Sell, Some(exch_ms));
    }

    fn upper(&self) -> Option<f64> {
        self.tracker
            .get(&root())
            .map(|queue| (queue.ahead_qty_upper * 1e9).round() / 1e9)
    }

    fn quality(&self) -> QueueQuality {
        self.tracker.quality(&root()).unwrap()
    }

    /// The counters without those of how much was looked at: what remains is
    /// zero unless something was wrong or matched.
    fn findings(&self) -> QueueCounters {
        QueueCounters {
            tracked_orders_total: 0,
            bounded_entries_buy_total: 0,
            bounded_entries_sell_total: 0,
            settled_windows_total: 0,
            bounded_rows_total: 0,
            unowned_rows_total: 0,
            recovered_restarts_total: 0,
            ..self.tracker.counters()
        }
    }
}

/// T-01: a frame from before the order entered does not contain it, so
/// nothing is taken off that frame; the first one after is the bound.
#[test]
fn a_frame_from_before_entry_gives_no_estimate() {
    let mut rig = Rig::accepted(1_000);
    rig.frame(999, 10.0);
    assert_eq!(rig.upper(), None);
    assert_eq!(rig.tracker.pre_entry_max(&root()), Some(10.0));
    rig.frame(1_000, 10.0);
    assert_eq!(rig.upper(), None, "one from the entry's own millisecond");
    rig.frame(1_001, 11.0);
    assert_eq!(rig.upper(), Some(10.0));
}

/// T-02 without the recorder: the book shows a trade first, so the trade
/// takes nothing off.
#[test]
fn a_trade_the_book_already_shows_is_not_taken_off_again() {
    let mut rig = Rig::accepted(1_000);
    rig.frame(1_001, 11.0);
    rig.frame(1_005, 9.0);
    assert_eq!(rig.upper(), Some(8.0));
    rig.trade(1, 1_005, 2.0);
    assert_eq!(rig.upper(), Some(8.0));

    let mut rig = Rig::accepted(1_000);
    rig.frame(1_001, 11.0);
    rig.trade(1, 1_005, 2.0);
    assert_eq!(rig.upper(), Some(8.0), "a leading trade shows at once");
    assert_eq!(rig.tracker.base_upper(&root()), Some(10.0));
    rig.frame(1_005, 9.0);
    assert_eq!(rig.upper(), Some(8.0));
    assert_eq!(rig.tracker.base_upper(&root()), Some(8.0));
    assert_eq!(rig.tracker.counters().upper_breach_total, 0);
}

/// Taking a leading trade off for good lets the next frame, from before the
/// trade, take it off once more.
#[test]
fn a_leading_trade_outlives_a_frame_from_before_it() {
    let mut rig = Rig::accepted(1_000);
    rig.frame(1_001, 11.0);
    rig.trade(1, 1_010, 2.0);
    rig.frame(1_005, 9.0);
    assert_eq!(
        rig.upper(),
        Some(8.0),
        "the frame says nothing of the trade, and the bound stays safe"
    );
    rig.frame(1_012, 7.0);
    assert_eq!(rig.upper(), Some(6.0));
}

/// T-03: with a cancel in flight the order may already be gone, so nothing is
/// taken off the level for it.
#[test]
fn an_order_being_canceled_is_not_taken_off_the_level() {
    let mut rig = Rig::accepted(1_000);
    rig.frame(1_001, 11.0);
    rig.tracker.on_own_qty_changed(&root(), 1.0, 0.0);
    rig.frame(1_010, 5.0);
    assert_eq!(rig.upper(), Some(5.0));
}

/// T-03: an amendment that keeps the queue counts the smaller quantity until
/// it is answered; one that loses it starts over.
#[test]
fn an_amendment_in_flight_counts_what_is_certain() {
    let mut rig = Rig::accepted(1_000);
    rig.frame(1_001, 11.0);
    rig.tracker
        .on_amended(&root(), PX, 0.4, QueueOnAmend::KeepsQueue);
    rig.frame(1_010, 8.0);
    assert_eq!(rig.upper(), Some(7.6));

    for effect in [QueueOnAmend::LosesQueue, QueueOnAmend::Unknown] {
        let mut rig = Rig::accepted(1_000);
        rig.frame(1_001, 11.0);
        rig.tracker.on_amended(&root(), PX, 0.4, effect);
        assert_eq!(rig.quality(), QueueQuality::AwaitingBook);
        rig.frame(1_010, 8.0);
        assert_eq!(
            (rig.quality(), rig.upper()),
            (QueueQuality::AwaitingBook, None)
        );
    }
}

/// T-04: a trade delivered twice counts once, with an ID or without.
#[test]
fn a_repeated_trade_counts_once() {
    let mut rig = Rig::accepted(1_000);
    rig.frame(1_001, 11.0);
    rig.trade(7, 1_005, 2.0);
    rig.trade(7, 1_005, 2.0);
    assert_eq!(rig.upper(), Some(8.0));

    let mut rig = Rig::accepted(1_000);
    rig.frame(1_001, 11.0);
    for _ in 0..2 {
        // Two like prints in one packet are two trades; the packet again is
        // a repeat.
        let tracker = rig.packet();
        for _ in 0..2 {
            tracker.on_trade(None, PX, 2.0, Side::Sell, Some(1_005));
        }
    }
    assert_eq!(rig.upper(), Some(6.0));
}

/// T-04: after a sequence gap only a whole-book snapshot from the venue
/// restores the estimate, and only one from after the order's entry.
#[test]
fn a_gap_ends_the_estimate_until_a_whole_book_from_after_entry() {
    let mut rig = Rig::accepted(1_000);
    rig.frame(1_001, 11.0);
    rig.tracker.on_gap(1);
    assert_eq!((rig.quality(), rig.upper()), (QueueQuality::Stale, None));
    rig.frame(1_010, 9.0);
    rig.trade(1, 1_011, 2.0);
    assert_eq!((rig.quality(), rig.upper()), (QueueQuality::Stale, None));
    rig.whole_book(1_020, 7.0);
    assert_eq!(rig.upper(), Some(6.0));
    assert_eq!(rig.tracker.base_stamp(&root()).unwrap().conn_epoch, 1);

    // A venue whose resubscription first sends a book it had cached.
    let mut rig = Rig::accepted(1_000);
    rig.frame(1_001, 11.0);
    rig.tracker.on_gap(1);
    rig.whole_book(995, 20.0);
    assert_eq!(
        (rig.quality(), rig.upper()),
        (QueueQuality::AwaitingBook, None)
    );
    rig.quiet(1_005);
    assert_eq!(rig.upper(), Some(19.0));
}

/// T-04: a row from before the last one of its depth is dropped, and the
/// level it touched is no longer known.
#[test]
fn a_row_that_goes_back_is_dropped() {
    let mut rig = Rig::accepted(1_000);
    rig.frame(1_010, 11.0);
    rig.frame(1_005, 3.0);
    assert_eq!(rig.upper(), None);
    assert_eq!(rig.tracker.counters().regressed_rows_total, 1);
    rig.frame(1_020, 9.0);
    assert_eq!(rig.upper(), Some(8.0));
}

/// T-04: sequences of two depths interleave, each rising by itself.
#[test]
fn two_depths_with_interleaved_sequences_are_no_regression() {
    let mut rig = Rig::accepted(1_000);
    let books =
        |fast: (u64, i64), deep: (u64, i64)| content(Some((fast.0, fast.1, 101.0)), Some(deep));
    rig.row(&books((30, 1_006), (20, 1_001)), &[(Side::Buy, PX, 11.0)]);
    rig.row(&books((30, 1_006), (25, 1_003)), &[(Side::Buy, PX, 10.0)]);
    rig.row(&books((31, 1_007), (25, 1_003)), &[(Side::Buy, 101.0, 1.0)]);
    rig.row(&books((31, 1_007), (28, 1_004)), &[(Side::Buy, PX, 9.0)]);
    assert_eq!(rig.upper(), Some(8.0));
    assert_eq!(rig.tracker.counters().regressed_rows_total, 0);
}

/// T-05: three quarters of us filled, then 3.0 joined behind. Whichever of
/// the frame and the report comes first, we never go below zero.
#[test]
fn a_partial_fill_leaves_the_bound_at_or_above_zero() {
    for report_first in [true, false] {
        let mut rig = Rig::accepted(1_000);
        rig.frame(1_001, 1.0);
        assert_eq!(rig.upper(), Some(0.0));
        let fill = |rig: &mut Rig| {
            rig.tracker
                .on_own_fill(&root(), 0.75, Some(1_005), 0.25, 0.25);
        };
        if report_first {
            fill(&mut rig);
        }
        rig.frame(1_010, 3.25);
        if !report_first {
            fill(&mut rig);
        }
        assert_eq!(rig.upper(), Some(0.0), "a bound never rises");
        rig.quiet(1_020);
        assert_eq!(rig.upper(), Some(0.0));
        rig.wait(3_000);
        assert_eq!(rig.findings(), QueueCounters::default());
    }
    // First seen after the fill, the level holds 0.25 of ours.
    let mut rig = Rig::accepted(1_000);
    rig.tracker
        .on_own_fill(&root(), 0.75, Some(1_005), 0.25, 0.25);
    rig.frame(1_010, 3.25);
    assert_eq!(rig.upper(), Some(3.0));
}

/// T-61: 5 joined between the last frame before our entry and the entry
/// itself. The first frame after it is the bound, whatever was shown before.
#[test]
fn the_first_frame_after_entry_is_the_bound_not_the_least_seen() {
    let mut rig = Rig::submitted();
    rig.frame(980, 10.0);
    rig.tracker.on_accepted(&root(), 990);
    assert_eq!(rig.upper(), None);
    rig.frame(1_000, 16.0);
    assert_eq!(rig.upper(), Some(15.0));

    // A: the frame arrives before the report. The next row, which does not
    // mention the price, supplies the bound.
    let mut rig = Rig::submitted();
    rig.frame(980, 10.0);
    rig.frame(1_000, 16.0);
    rig.tracker.on_accepted(&root(), 990);
    assert_eq!(rig.upper(), None);
    rig.quiet(1_020);
    assert_eq!(rig.upper(), Some(15.0));
}

/// T-61 B: without the venue's time of entry there is no estimate, however
/// late the frames are; a second report does not move the entry.
#[test]
fn without_an_entry_time_there_is_no_estimate() {
    let mut rig = Rig::submitted();
    rig.frame(5_000, 16.0);
    rig.quiet(6_000);
    assert_eq!(
        (rig.quality(), rig.upper()),
        (QueueQuality::AwaitingBook, None)
    );
    rig.tracker.on_accepted(&root(), 6_500);
    rig.tracker.on_accepted(&root(), 100);
    rig.quiet(6_400);
    assert_eq!(rig.upper(), None);
    rig.quiet(6_501);
    assert_eq!(rig.upper(), Some(15.0));
}

/// T-61 C: a frame from after the entry we were told that does not hold us
/// disproves it, unless our own fill accounts for what is missing.
#[test]
fn a_level_smaller_than_our_order_disproves_the_entry_time() {
    let mut rig = Rig::accepted(970);
    rig.frame(980, 0.5);
    assert_eq!(
        (rig.quality(), rig.upper()),
        (QueueQuality::AwaitingBook, None)
    );
    rig.wait(1_999);
    assert_eq!(rig.tracker.counters().upper_gate_falsified_total, 0);
    rig.wait(1);
    assert_eq!(rig.tracker.counters().upper_gate_falsified_total, 1);
    assert!(rig.tracker.upper_disabled());
    rig.frame(5_000, 20.0);
    assert_eq!(rig.upper(), None);

    let mut rig = Rig::accepted(970);
    rig.frame(980, 0.5);
    rig.tracker.on_own_fill(&root(), 0.5, Some(979), 0.5, 0.5);
    rig.wait(3_000);
    assert_eq!(rig.tracker.counters().upper_gate_falsified_total, 0);
    rig.quiet(990);
    assert_eq!(rig.upper(), Some(0.0));
}

/// T-62: an amendment that loses the queue moves the order to the back of its
/// new level at a time only the effective row knows.
#[test]
fn a_lost_queue_waits_for_a_frame_from_after_the_amendment() {
    for new_px in [PX - 1.0, PX] {
        let mut rig = Rig::accepted(990);
        rig.frame(1_000, 16.0);
        assert_eq!(rig.upper(), Some(15.0));
        rig.tracker
            .on_amended(&root(), new_px, 1.0, QueueOnAmend::LosesQueue);
        rig.frame_at(2_010, new_px, 30.0);
        // A report of the order as it was is not the amendment's.
        rig.tracker.on_accepted(&root(), 990);
        rig.frame_at(2_020, new_px, 31.0);
        assert_eq!(
            (rig.quality(), rig.upper()),
            (QueueQuality::AwaitingBook, None)
        );
        rig.tracker.on_amend_effective(&root(), 2_025);
        assert_eq!(rig.upper(), None);
        rig.frame_at(2_040, new_px, 41.0);
        assert_eq!(rig.upper(), Some(40.0));
        // Whichever of REST and the private stream comes second is ignored,
        // as is the creation time it repeats.
        rig.tracker.on_amend_effective(&root(), 2_500);
        rig.tracker.on_accepted(&root(), 990);
        rig.frame_at(2_060, new_px, 40.0);
        assert_eq!(rig.upper(), Some(39.0));
    }
}

/// T-62: a refused amendment puts the order back where it was, with the entry
/// time it had.
#[test]
fn a_refused_amendment_restores_price_and_entry_time() {
    let mut rig = Rig::accepted(990);
    rig.frame(1_000, 16.0);
    rig.tracker
        .on_amended(&root(), PX - 1.0, 2.0, QueueOnAmend::LosesQueue);
    rig.frame(2_010, 14.0);
    rig.tracker.on_amend_rejected(&root());
    assert_eq!(
        (rig.quality(), rig.upper()),
        (QueueQuality::AwaitingBook, None)
    );
    rig.frame(2_030, 12.0);
    assert_eq!(rig.upper(), Some(11.0));

    // Lost continuity in the meantime is still lost.
    rig.tracker
        .on_amended(&root(), PX - 1.0, 2.0, QueueOnAmend::LosesQueue);
    rig.tracker.on_gap(1);
    rig.tracker.on_amend_rejected(&root());
    rig.frame(2_040, 12.0);
    assert_eq!((rig.quality(), rig.upper()), (QueueQuality::Stale, None));
}

/// A fill larger than what the amendment would leave still comes off the
/// order the refusal restores.
#[test]
fn a_refused_reduction_restores_what_the_fills_left() {
    let mut rig = Rig::accepted(990);
    rig.tracker
        .on_amended(&root(), PX, 0.4, QueueOnAmend::KeepsQueue);
    rig.tracker.on_own_fill(&root(), 0.5, Some(1_005), 0.0, 0.0);
    rig.tracker.on_amend_rejected(&root());
    rig.frame(1_010, 3.0);
    assert_eq!(rig.upper(), Some(2.5));
}

/// An order filled whole while it was being amended seems to have some left
/// until the refusal says otherwise, so the empty level disproves nothing.
#[test]
fn a_refused_amendment_explains_an_empty_level() {
    let mut rig = Rig::accepted(990);
    rig.tracker
        .on_amended(&root(), PX, 1.2, QueueOnAmend::KeepsQueue);
    rig.tracker.on_own_fill(&root(), 1.0, Some(1_005), 0.2, 0.2);
    rig.frame(1_010, 0.0);
    rig.tracker.on_amend_rejected(&root());
    rig.tracker.on_removed(&root());
    assert_eq!(rig.findings(), QueueCounters::default());
}

/// T-62: two amendments in a row use one slot, and undo in turn.
#[test]
fn two_amendments_share_the_orders_slot() {
    let mut rig = Rig::accepted(990);
    for n in 1..=2 {
        rig.tracker
            .on_amended(&root(), PX - f64::from(n), 1.0, QueueOnAmend::LosesQueue);
    }
    rig.tracker.on_amend_effective(&root(), 2_025);
    rig.frame_at(2_040, PX - 2.0, 5.0);
    assert_eq!(rig.upper(), Some(4.0));

    let mut rig = Rig::accepted(990);
    for n in 1..=2 {
        rig.tracker
            .on_amended(&root(), PX - f64::from(n), 1.0, QueueOnAmend::LosesQueue);
    }
    rig.tracker.on_amend_rejected(&root());
    rig.frame(2_000, 9.0);
    rig.frame_at(2_010, PX - 1.0, 9.0);
    assert_eq!(rig.upper(), None, "the first is still in flight");
    rig.tracker.on_amend_rejected(&root());
    rig.frame(2_020, 9.0);
    assert_eq!(rig.upper(), Some(8.0));
}

/// T-71: the recorder's minute image is stamped with its own clock and holds
/// quantities from before our entry. It changes nothing in any state.
#[test]
fn a_minute_image_changes_nothing() {
    let image = |rig: &mut Rig| {
        let content = BookContent {
            is_synthetic_image: true,
            ..content(None, Some((9_999, 9_999)))
        };
        let levels = Levels(vec![(Side::Buy, PX, 10.0)]);
        rig.packet()
            .on_book_row(Some(&content), BookRowChange::Snapshot(&levels));
    };
    let mut awaiting = Rig::accepted(990);
    image(&mut awaiting);
    assert_eq!(awaiting.quality(), QueueQuality::AwaitingBook);
    assert_eq!(awaiting.tracker.pre_entry_max(&root()), Some(0.0));
    awaiting.quiet(1_000);
    assert_eq!(awaiting.upper(), None, "it supplied no quantity either");

    let mut bounded = Rig::accepted(990);
    bounded.frame(1_000, 16.0);
    let before = (
        bounded.tracker.get(&root()),
        bounded.tracker.base_stamp(&root()),
    );
    image(&mut bounded);
    let after = (
        bounded.tracker.get(&root()),
        bounded.tracker.base_stamp(&root()),
    );
    assert_eq!(after, before);

    let mut stale = Rig::accepted(990);
    stale.tracker.on_gap(1);
    image(&mut stale);
    assert_eq!(
        (stale.quality(), stale.upper()),
        (QueueQuality::Stale, None)
    );
}

/// T-71: rows of a publisher that does not say when they are from never give
/// an estimate, and end one.
#[test]
fn a_row_without_content_gives_no_estimate() {
    let bare = |rig: &mut Rig, qty| {
        let levels = Levels(vec![(Side::Buy, PX, qty)]);
        rig.packet()
            .on_book_row(None, BookRowChange::Delta(&levels));
        rig.packet()
            .on_book_row(None, BookRowChange::Snapshot(&levels));
    };
    let mut rig = Rig::accepted(990);
    bare(&mut rig, 10.0);
    assert_eq!(
        (rig.quality(), rig.upper()),
        (QueueQuality::AwaitingBook, None)
    );
    rig.quiet(1_000);
    assert_eq!(rig.upper(), None);
    rig.frame(1_010, 5.0);
    assert_eq!(rig.upper(), Some(4.0));
    bare(&mut rig, 3.0);
    assert_eq!((rig.quality(), rig.upper()), (QueueQuality::Stale, None));
}

/// T-70 without the recorder: a depth that loses its place ends the estimate,
/// also when only the next row of the other depth shows it.
#[test]
fn a_lost_depth_ends_the_estimate() {
    let both = |ts: i64| content(Some((ts as u64, ts, PX)), Some((ts as u64, ts)));
    for announced in [true, false] {
        let mut rig = Rig::accepted(990);
        rig.row(&both(1_000), &[(Side::Buy, PX, 16.0)]);
        assert_eq!(rig.upper(), Some(15.0));
        let left = BookContent {
            is_depth_invalidation: announced,
            ..content(Some((1_010, 1_010, PX)), None)
        };
        rig.row(&left, &[(Side::Buy, 99.0, 0.0)]);
        assert_eq!((rig.quality(), rig.upper()), (QueueQuality::Stale, None));
        rig.row(
            &content(Some((1_020, 1_020, PX)), None),
            &[(Side::Buy, PX, 9.0)],
        );
        assert_eq!(rig.quality(), QueueQuality::Stale);
        rig.whole_book(1_030, 9.0);
        assert_eq!(rig.upper(), Some(8.0));
    }
}

/// A price no depth reaches has no estimate, rather than one of zero, and its
/// quantity is unknown when the book reaches it again.
#[test]
fn a_price_past_every_depth_has_no_estimate() {
    let mut rig = Rig::accepted(990);
    rig.frame(1_000, 16.0);
    let shallow = |ts: i64, floor: f64| BookContent {
        bid_bands: smallvec![OwnerBand {
            limit_px_bits: floor.to_bits(),
            depth: 0
        }],
        ..content(None, Some((ts as u64, ts)))
    };
    rig.row(&shallow(1_010, PX + 0.1), &[(Side::Buy, PX, 0.0)]);
    assert_eq!(
        (rig.quality(), rig.upper()),
        (QueueQuality::AwaitingBook, None)
    );
    rig.row(&shallow(1_020, PX), &[(Side::Buy, 101.0, 0.0)]);
    assert_eq!(rig.upper(), None);
    rig.row(&shallow(1_030, PX), &[(Side::Buy, PX, 12.0)]);
    assert_eq!(rig.upper(), Some(11.0));
}

/// A side holds eight orders. A ninth is not estimated, and takes no place.
#[test]
fn an_order_past_the_eighth_is_not_tracked() {
    let mut tracker = QueueTracker::new(STEP);
    let id = |n: usize| InternalOrderId::from(format!("o{n}"));
    for n in 0..9 {
        tracker.on_submit(id(n), Side::Buy, PX, 1.0, 0);
    }
    tracker.on_submit(id(9), Side::Sell, PX + 1.0, 1.0, 0);
    assert_eq!(tracker.counters().untracked_total, 1);
    assert_eq!(tracker.quality(&id(8)), None);
    assert!((0..8).chain([9]).all(|n| tracker.quality(&id(n)).is_some()));
    tracker.on_removed(&id(0));
    tracker.on_submit(id(8), Side::Buy, PX, 1.0, 0);
    assert!(tracker.quality(&id(8)).is_some());
}

/// More traded at our price than was ahead, and we were not filled: the bound
/// was too low. An own fill that explains it may be up to two seconds late.
#[test]
fn trades_past_the_bound_withdraw_the_estimate() {
    let breached = |filled_after: Option<u64>| {
        let mut rig = Rig::accepted(990);
        rig.frame(1_000, 3.0);
        rig.trade(1, 1_005, 2.5);
        if let Some(ms) = filled_after {
            rig.wait(ms);
            rig.tracker.on_own_fill(&root(), 0.5, Some(1_005), 0.5, 0.5);
        }
        rig.wait(2_000);
        rig
    };
    let rig = breached(None);
    assert_eq!(rig.tracker.counters().upper_breach_total, 1);
    assert!(rig.tracker.upper_disabled());
    assert_eq!(rig.upper(), None);
    let rig = breached(Some(1_500));
    assert_eq!(rig.tracker.counters().upper_breach_total, 0);
    assert_eq!(rig.upper(), Some(0.0));

    // A trade past our price would have filled us whole.
    let mut rig = Rig::accepted(990);
    rig.frame(1_000, 30.0);
    rig.packet()
        .on_trade(Some(1), PX - 0.1, 0.1, Side::Sell, Some(1_005));
    rig.wait(2_000);
    assert_eq!(rig.tracker.counters().upper_breach_total, 1);
}

/// T-02 B without the recorder: a trade with no venue time takes nothing off,
/// and voids at most one breach sample per frame.
#[test]
fn a_trade_without_a_venue_time_takes_nothing_off() {
    let mut rig = Rig::accepted(990);
    rig.frame(1_000, 10.0);
    for id in 1..=3 {
        rig.packet().on_trade(Some(id), PX, 9.0, Side::Sell, None);
    }
    assert_eq!(rig.upper(), Some(9.0));
    rig.wait(3_000);
    let counters = rig.tracker.counters();
    assert_eq!(counters.void_missing_trade_ts_total, 1);
    assert_eq!(counters.upper_breach_void_total, 1);
    assert_eq!(counters.upper_breach_total, 0);
}

/// A frame that already reflects a fill of ours from after its content time
/// disproves the order of trades and frames, not the bound: trades stop
/// lowering anything.
#[test]
fn a_frame_showing_a_later_fill_stops_the_use_of_trades() {
    let mut rig = Rig::accepted(990);
    rig.frame(1_000, 1.0);
    rig.frame(1_005, 0.4);
    rig.tracker.on_own_fill(&root(), 0.6, Some(1_006), 0.4, 0.4);
    rig.wait(2_000);
    let counters = rig.tracker.counters();
    assert_eq!(counters.trade_book_order_falsified_total, 1);
    assert_eq!(counters.upper_gate_falsified_total, 0);
    assert!(rig.tracker.trades_disabled());
    rig.frame(4_000, 5.0);
    let upper = rig.upper().unwrap();
    rig.trade(9, 4_010, 2.0);
    assert_eq!(rig.upper(), Some(upper));
}

/// Cancels ahead of or behind us are not told apart: only the diagnosis
/// takes a share of them off.
#[test]
fn cancels_lower_the_diagnosis_before_the_bound() {
    let mut rig = Rig::accepted(990);
    rig.frame(1_000, 11.0);
    rig.frame(1_010, 21.0);
    rig.frame(1_020, 16.0);
    let queue = rig.tracker.get(&root()).unwrap();
    assert_eq!(queue.ahead_qty_upper, 10.0);
    assert!((queue.ahead_qty_est - 7.5).abs() < 1e-9, "{queue:?}");
    assert!(queue.ahead_qty_upper_tight <= queue.ahead_qty_upper);
    assert_eq!(queue.level_qty, 16.0);
}

/// A price worked out from a tick size meets the level the venue's decimal
/// string names.
#[test]
fn a_computed_price_meets_the_venues() {
    let computed = 3.0 * 0.1;
    assert_ne!(computed, 0.3);
    assert_eq!(venue_price(computed), 0.3);
    for px in [0.000_012_34, 1.0, 5_000.1, 123_456.789] {
        assert_eq!(venue_price(px), px);
    }
}

/// Without a public trade no window has put the bound to the test, however
/// many packets and frames went by.
#[test]
fn a_window_without_a_trade_is_not_settled() {
    let mut rig = Rig::accepted(1_000);
    rig.frame(1_001, 11.0);
    for _ in 0..1_000 {
        rig.wait(1);
    }
    for ts_ms in 1_002..1_102 {
        rig.frame(ts_ms, 11.0);
    }
    let counters = rig.tracker.counters();
    assert_eq!(counters.settled_windows_total, 0);
    assert_eq!(counters.bounded_entries_buy_total, 1);
    assert_eq!(counters.bounded_entries_sell_total, 0);
    assert_eq!(counters.bounded_rows_total, 101);
}

/// A window is settled by the later frame that ends it, once.
#[test]
fn a_window_with_a_trade_is_settled_once() {
    let mut rig = Rig::accepted(1_000);
    rig.frame(1_001, 11.0);
    rig.trade(1, 1_005, 2.0);
    rig.frame(1_001, 11.0);
    assert_eq!(
        rig.tracker.counters().settled_windows_total,
        0,
        "a frame no later than the last ends no window"
    );
    rig.frame(1_010, 9.0);
    for _ in 0..100 {
        rig.wait(1);
    }
    rig.quiet(1_011);
    assert_eq!(rig.tracker.counters().settled_windows_total, 1);
    assert_eq!(rig.tracker.counters().upper_breach_total, 0);
}

/// A window whose trade has no venue time was not judged.
#[test]
fn a_voided_window_is_not_settled() {
    let mut rig = Rig::accepted(1_000);
    rig.frame(1_001, 11.0);
    rig.trade(1, 1_005, 2.0);
    rig.packet().on_trade(Some(2), PX, 1.0, Side::Sell, None);
    rig.frame(1_010, 8.0);
    assert_eq!(rig.tracker.counters().settled_windows_total, 0);
    assert_eq!(rig.tracker.counters().void_missing_trade_ts_total, 1);
}

/// An order filled within a window ends it with nothing left to explain. One
/// canceled may have left the level before the trades did.
#[test]
fn a_fill_settles_the_open_window_and_a_cancel_does_not() {
    for filled in [true, false] {
        let mut rig = Rig::accepted(1_000);
        rig.frame(1_001, 3.0);
        rig.trade(1, 1_005, 2.0);
        if filled {
            rig.tracker.on_own_fill(&root(), 1.0, Some(1_005), 0.0, 0.0);
        } else {
            rig.tracker.on_own_qty_changed(&root(), 1.0, 0.0);
        }
        rig.tracker.on_removed(&root());
        let counters = rig.tracker.counters();
        assert_eq!(counters.settled_windows_total, u64::from(filled));
    }
}

/// Orders at prices no depth has are never judged, and count as such.
#[test]
fn orders_without_an_owner_are_only_counted_as_unowned() {
    let mut tracker = QueueTracker::new(STEP);
    for index in 0..50_u32 {
        let id = InternalOrderId::from(format!("order-{index}"));
        let side = if index % 2 == 0 {
            Side::Buy
        } else {
            Side::Sell
        };
        tracker.on_submit(id.clone(), side, PX, 1.0, 0);
        tracker.on_accepted(&id, 1_000);
    }
    let mut content = content(None, Some((1, 1_001)));
    content.bid_bands[0].depth = NO_OWNER;
    for seq in 1..=10 {
        tracker.on_packet(seq * MS);
        content.depths[0].seq = seq;
        content.depths[0].content_ts_ms = 1_000 + seq as i64;
        let levels = Levels(vec![(Side::Buy, PX, 5.0), (Side::Sell, PX, 5.0)]);
        tracker.on_book_row(Some(&content), BookRowChange::Delta(&levels));
        let ms = Some(1_000 + seq as i64);
        tracker.on_trade(Some(seq), PX, 9.0, Side::Sell, ms);
    }
    tracker.on_packet(10 * CONFIRM_NS);
    assert_eq!(
        tracker.counters(),
        QueueCounters {
            tracked_orders_total: 16,
            untracked_total: 34,
            unowned_rows_total: 160,
            ..QueueCounters::default()
        }
    );
    assert!(tracker.snapshot().bounded_entries_by_depth.is_empty());
}

/// Only an order that a snapshot brought back counts as recovered, and only
/// once the book bounds it again.
#[test]
fn a_reseeded_order_counts_as_recovered_once_it_is_bounded() {
    let mut tracker = QueueTracker::new(STEP);
    let first = BookContent {
        is_full_snapshot: true,
        ..content(None, Some((1, 900)))
    };
    let levels = Levels(vec![(Side::Buy, PX, 10.0)]);
    tracker.on_packet(MS);
    tracker.on_book_row(Some(&first), BookRowChange::Snapshot(&levels));
    assert_eq!(tracker.counters(), QueueCounters::default());

    let mut rig = Rig { tracker, now: MS };
    rig.tracker.on_submit(root(), Side::Buy, PX, 1.0, rig.now);
    rig.tracker.on_accepted(&root(), 1_000);
    rig.frame(1_001, 11.0);
    let cleared = BookContent {
        is_depth_invalidation: true,
        ..BookContent::default()
    };
    rig.packet()
        .on_book_row(Some(&cleared), BookRowChange::Snapshot(&Levels::default()));
    assert_eq!(rig.quality(), QueueQuality::Stale);
    assert_eq!(rig.tracker.counters().recovered_restarts_total, 0);

    // A snapshot from before the order entered bounds nothing yet.
    rig.whole_book(1_000, 9.0);
    assert_eq!(rig.quality(), QueueQuality::AwaitingBook);
    assert_eq!(rig.tracker.counters().recovered_restarts_total, 0);
    rig.whole_book(1_010, 9.0);
    assert_eq!(rig.upper(), Some(8.0));
    assert_eq!(rig.tracker.counters().recovered_restarts_total, 1);
    rig.whole_book(1_020, 8.0);
    let counters = rig.tracker.counters();
    assert_eq!(counters.recovered_restarts_total, 1);
    assert_eq!(counters.bounded_entries_buy_total, 2);
}

/// What the tracker says of itself names the depth each bound came from, and
/// survives being written out and read back.
#[test]
fn a_snapshot_counts_bounds_by_depth_and_side() {
    let mut rig = Rig::accepted(1_000);
    rig.tracker
        .on_submit(InternalOrderId::from("ask"), Side::Sell, 101.0, 1.0, 0);
    rig.tracker
        .on_accepted(&InternalOrderId::from("ask"), 1_000);
    let mut both = content(Some((7, 1_002, PX)), Some((5, 1_001)));
    both.ask_bands.push(OwnerBand {
        limit_px_bits: u64::MAX,
        depth: 1,
    });
    rig.row(&both, &[(Side::Buy, PX, 3.0), (Side::Sell, 101.0, 4.0)]);
    let snapshot = rig.tracker.snapshot();
    assert_eq!(snapshot.bounded_entries_by_depth[..], [(1, 1), (50, 1)]);
    assert_eq!(snapshot.counters.bounded_entries_buy_total, 1);
    assert_eq!(snapshot.counters.bounded_entries_sell_total, 1);
    assert!(!snapshot.upper_disabled && !snapshot.trades_disabled);
    let text = serde_json::to_string(&snapshot).unwrap();
    assert_eq!(
        serde_json::from_str::<QueueTrackerSnapshot>(&text).unwrap(),
        snapshot
    );
}
