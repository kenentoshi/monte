//! What ends the wait for a whole book after lost messages.

use super::*;
use crate::BookSnapshot;
use monte_core::Side;
use monte_feed::{BookContent, BookUpdate, FeedBookLevel, TradeUpdate};
use monte_signals::SignalRegistry;
use std::sync::Arc;

const OKX: &str = "OKX.ETHUSDT";
const HOLD_NS: u64 = 10_000_000_000;
const NOW: u64 = 1_000_000_000_000;

fn market_data() -> MarketDataEngine {
    let feeds = [InstrumentId::from(OKX)];
    MarketDataEngine::from_signal_configs(&[], feeds, &SignalRegistry::with_builtins()).unwrap()
}

fn envelope(instrument: &InstrumentId, sequence: u64) -> FeedEnvelopeRef<'_> {
    FeedEnvelopeRef {
        instrument,
        publisher_sequence: Some(sequence),
        publisher_session_id: Some("a"),
        event_ts_ns: None,
    }
}

fn level() -> MarketDataUpdate {
    MarketDataUpdate::book_update(OKX, BookUpdate::new(NOW, Side::Buy, 98.0, 1.0, 2.0))
}

fn trade() -> MarketDataUpdate {
    MarketDataUpdate::trade_update(OKX, TradeUpdate::new(NOW, Side::Buy, 101.0, 1.0))
}

fn snapshot(levels: usize) -> MarketDataUpdate {
    let side = |price| vec![FeedBookLevel::aggregate(price, 5.0); levels];
    MarketDataUpdate::book_snapshot(BookSnapshot::new(NOW, OKX, side(99.0), side(101.0)))
}

/// A recorder's snapshot of the depths it has so far.
fn partial() -> MarketDataUpdate {
    let mut update = snapshot(1);
    update.header.book_content = Some(Arc::new(BookContent::default()));
    update
}

/// Until a whole book has come, nothing less ends the wait for one, even where
/// the sequence would take any book update. Without that demand, a level does.
#[test]
fn a_feed_that_needs_a_whole_book_takes_no_level_for_it() {
    let okx = InstrumentId::from(OKX);
    let cases = [
        ("a level", vec![level()], false),
        ("a trade", vec![trade()], false),
        ("a trade and a level", vec![trade(), level()], false),
        ("an empty snapshot", vec![snapshot(0)], false),
        ("part of a book", vec![partial()], false),
        ("a whole book", vec![snapshot(1)], true),
    ];
    for (label, updates, is_whole) in cases {
        for recovery in [BookRecovery::AnyBookUpdate, BookRecovery::SnapshotOnly] {
            let mut md = market_data();
            let mut sequences = FeedSequences::default();
            sequences.observe(&mut md, envelope(&okx, 7), NOW, HOLD_NS);
            sequences.mark_reseed_hold(&mut md, &okx, NOW, HOLD_NS, true);
            sequences.feeds.get_mut(&okx).unwrap().recovery = recovery;
            let packet = MarketDataPacket::new(updates.clone());

            sequences.note_packet(&packet, envelope(&okx, 7));
            let tracked = &sequences.feeds[&okx];
            assert_eq!(tracked.awaiting_book, !is_whole, "{label} {recovery:?}");
            assert_eq!(
                tracked.requires_full_snapshot, !is_whole,
                "{label} {recovery:?}"
            );

            // An envelope that may not take part never ends the wait.
            sequences.mark_reseed_hold(&mut md, &okx, NOW, HOLD_NS, false);
            sequences.note_packet(&packet, envelope(&okx, 7));
            assert!(sequences.feeds[&okx].awaiting_book, "{label}");
        }
    }

    let mut md = market_data();
    let mut sequences = FeedSequences::default();
    sequences.observe(&mut md, envelope(&okx, 7), NOW, HOLD_NS);
    sequences.observe(&mut md, envelope(&okx, 9), NOW, HOLD_NS);
    sequences.observe(&mut md, envelope(&okx, 10), NOW, HOLD_NS);
    let tracked = &sequences.feeds[&okx];
    assert!(tracked.awaiting_book && !tracked.requires_full_snapshot);
    sequences.note_packet(&MarketDataPacket::single(level()), envelope(&okx, 10));
    assert!(!sequences.feeds[&okx].awaiting_book);
}

/// The envelope that reveals a gap may carry the book that repairs it, and the
/// hold then lasts its least length and no longer. Where there is no such
/// envelope, the next one in sequence is the first that may.
#[test]
fn a_whole_book_counts_from_the_first_envelope_that_can_be_read() {
    let okx = InstrumentId::from(OKX);
    let whole = MarketDataPacket::single(snapshot(1));
    for current_envelope_eligible in [true, false] {
        let mut md = market_data();
        let mut sequences = FeedSequences::default();
        sequences.observe(&mut md, envelope(&okx, 7), NOW, HOLD_NS);
        assert!(sequences.mark_reseed_hold(&mut md, &okx, NOW, HOLD_NS, current_envelope_eligible));
        assert!(md.feed_is_gapped(&okx) && sequences.reseeding().contains(&okx));
        assert_eq!(sequences.next_hold_expiry_ns(), None);

        sequences.note_packet(&whole, envelope(&okx, 7));
        if !current_envelope_eligible {
            let far = NOW + 100 * HOLD_NS;
            assert!(sequences.release_expired(&mut md, far, HOLD_NS).is_empty());
            sequences.observe(&mut md, envelope(&okx, 8), NOW, HOLD_NS);
            sequences.note_packet(&whole, envelope(&okx, 8));
        }
        let end = NOW + HOLD_NS;
        assert_eq!(sequences.next_hold_expiry_ns(), Some(end));
        assert!(
            sequences
                .release_expired(&mut md, end - 1, HOLD_NS)
                .is_empty()
        );
        assert_eq!(sequences.release_expired(&mut md, end, HOLD_NS).len(), 1);
        assert!(!md.feed_is_gapped(&okx));
    }
}
