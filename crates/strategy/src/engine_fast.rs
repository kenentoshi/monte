//! Zero-allocation scratch caches and O(1) index fast paths for
//! [`StrategyEngine`](crate::StrategyEngine) hot cycles.
//!
//! Eliminates per-cycle `BTreeMap` allocations, `SignalId` string hashing,
//! `InstrumentId` cloning, and redundant `SubmitRejectPolicy::blocked_sides` /
//! `RateLimitBackoff::submit_muted_venues` rebuilds with bit-exact parity.
//! 100% safe Rust.

use crate::rate_limit_backoff::RateLimitBackoff;
use crate::runtime::StrategyRuntime;
use crate::submit_reject_policy::SubmitRejectPolicy;
use monte_core::{ActorId, BookEvent, InstrumentId, SignalId, Timestamp};
use monte_engine::{FeedIndex, MarketDataEngine};
use monte_signals::SignalSnapshot;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

/// Pre-resolved indices and reusable scratch maps owned by the engine.
#[derive(Debug, Default)]
pub(crate) struct StrategyFastScratch {
    /// How many Actors the indices below cover; `None` until they are built.
    /// Actors can be added to a built engine, never removed.
    indexed_actors: Option<usize>,
    /// Deduplicated fair-value signal IDs with pre-resolved `SignalGraph` indices.
    fair_value_indices: Vec<(SignalId, Option<usize>)>,
    /// Deduplicated actor instruments with pre-resolved `Feeds` indices.
    actor_feed_indices: Vec<(InstrumentId, Option<FeedIndex>)>,
    /// Reusable actor book map refreshed in place via `with_actor_books`.
    pub(crate) actor_books_scratch: BTreeMap<InstrumentId, BookEvent>,
    /// Last synced `SubmitRejectPolicy::side_blocks_generation()`.
    synced_side_blocks_gen: u64,
    /// Whether `synced_side_blocks_gen` has been initialized.
    synced_side_blocks_valid: bool,
    /// Room for the next packet's signal notifications, from how many the
    /// packets before it made.
    notification_capacity: usize,
}

/// The most notifications room is made for ahead of a packet.
const MAX_NOTIFICATION_CAPACITY: usize = 256;

/// The room after a packet that made `made` notifications with `room` ready:
/// none after a packet that made none; else the recent most, easing off by a
/// sixteenth a packet.
fn next_notification_capacity(room: usize, made: usize) -> usize {
    if made == 0 {
        return 0;
    }
    made.next_power_of_two()
        .max(room - room / 16)
        .min(MAX_NOTIFICATION_CAPACITY)
}

impl StrategyFastScratch {
    pub(crate) fn new(
        market_data: &MarketDataEngine,
        strategy: &StrategyRuntime,
        pnl_mark_signals: &BTreeMap<InstrumentId, SignalId>,
    ) -> Self {
        let mut seen_signals = BTreeSet::new();
        let mut fair_value_indices = Vec::new();
        for signal_id in pnl_mark_signals
            .values()
            .chain(strategy.actors().iter().flat_map(|slot| slot.valuations()))
        {
            if seen_signals.insert(signal_id.clone()) {
                let idx = market_data.signal_index(signal_id);
                fair_value_indices.push((signal_id.clone(), idx));
            }
        }

        let mut seen_instruments = BTreeSet::new();
        let mut actor_feed_indices = Vec::new();
        for slot in strategy.actors() {
            if seen_instruments.insert(slot.instrument.clone()) {
                let idx = market_data.feeds.index_of(&slot.instrument);
                actor_feed_indices.push((slot.instrument.clone(), idx));
            }
        }

        Self {
            indexed_actors: Some(strategy.actors().len()),
            fair_value_indices,
            actor_feed_indices,
            actor_books_scratch: BTreeMap::new(),
            synced_side_blocks_gen: 0,
            synced_side_blocks_valid: false,
            notification_capacity: 0,
        }
    }

    /// Build the indices, or build them again once an Actor was added.
    #[inline]
    pub(crate) fn ensure_initialized(
        &mut self,
        market_data: &MarketDataEngine,
        strategy: &StrategyRuntime,
        pnl_mark_signals: &BTreeMap<InstrumentId, SignalId>,
    ) {
        if self.indexed_actors != Some(strategy.actors().len()) {
            *self = Self::new(market_data, strategy, pnl_mark_signals);
        }
    }

    #[inline]
    pub(crate) fn refresh_fair_values(
        &self,
        market_data: &MarketDataEngine,
        fair_values: &mut BTreeMap<SignalId, SignalSnapshot>,
    ) {
        for (id, idx_opt) in &self.fair_value_indices {
            let snapshot = match idx_opt {
                Some(idx) => market_data.signal_snapshot_by_index(*idx).cloned(),
                None => market_data.signal_snapshot(id),
            };
            match snapshot {
                Some(snapshot) => match fair_values.get_mut(id) {
                    Some(entry) => *entry = snapshot,
                    None => {
                        fair_values.insert(id.clone(), snapshot);
                    }
                },
                None => {
                    fair_values.remove(id);
                }
            }
        }
    }

    #[inline]
    pub(crate) fn refresh_actor_books(
        &self,
        market_data: &MarketDataEngine,
        books: &mut BTreeMap<InstrumentId, BookEvent>,
    ) {
        for (instrument, idx_opt) in &self.actor_feed_indices {
            let feed = match idx_opt {
                Some(idx) => Some(market_data.feeds.at(*idx)),
                None => market_data.feeds.get(instrument),
            };
            match feed.filter(|f| f.has_book_data()) {
                // What `Feed::to_book_event` gives, kept in place.
                Some(feed) => match books.get_mut(instrument) {
                    Some(entry) => {
                        let bids = feed.buy_book().aggregate_levels();
                        let asks = feed.sell_book().aggregate_levels();
                        if !Arc::ptr_eq(&entry.bids, &bids) {
                            entry.bids = bids;
                        }
                        if !Arc::ptr_eq(&entry.asks, &asks) {
                            entry.asks = asks;
                        }
                        entry.timestamp = feed.last_book_timestamp();
                    }
                    None => {
                        books.insert(instrument.clone(), feed.to_book_event());
                    }
                },
                None => {
                    books.remove(instrument);
                }
            }
        }
    }

    #[inline]
    pub(crate) fn sync_muted_state(
        &mut self,
        rate_limit_backoff: &RateLimitBackoff,
        submit_reject_policy: Option<&SubmitRejectPolicy>,
        timestamp: Timestamp,
        submit_muted_venues: &mut BTreeSet<String>,
        submit_muted_sides: &mut BTreeMap<(ActorId, InstrumentId), [bool; 2]>,
    ) {
        if rate_limit_backoff.has_no_venues() {
            if !submit_muted_venues.is_empty() {
                submit_muted_venues.clear();
            }
        } else {
            *submit_muted_venues = rate_limit_backoff.submit_muted_venues(timestamp);
        }

        match submit_reject_policy {
            None => {
                if !submit_muted_sides.is_empty() {
                    submit_muted_sides.clear();
                }
                self.synced_side_blocks_valid = false;
            }
            Some(policy) => {
                if policy.side_blocks_is_empty() {
                    if !submit_muted_sides.is_empty() {
                        submit_muted_sides.clear();
                    }
                    self.synced_side_blocks_gen = policy.side_blocks_generation();
                    self.synced_side_blocks_valid = true;
                } else {
                    let generation = policy.side_blocks_generation();
                    if !(self.synced_side_blocks_valid
                        && self.synced_side_blocks_gen == generation
                        && policy.all_side_blocks_active(timestamp))
                    {
                        *submit_muted_sides = policy.blocked_sides(timestamp);
                        self.synced_side_blocks_gen = generation;
                        self.synced_side_blocks_valid = policy.all_side_blocks_active(timestamp);
                    }
                }
            }
        }
    }
}

impl crate::StrategyEngine {
    /// The signal notifications `packet` makes, in a buffer sized for what
    /// recent packets made. The buffer leaves with the cycle, so it cannot be
    /// reused; only how much room it starts with is remembered.
    pub(crate) fn packet_signal_notifications(
        &mut self,
        packet: monte_engine::MarketDataPacket,
    ) -> Vec<monte_signals::SignalNotification> {
        let room = self.fast_scratch.notification_capacity;
        let mut notifications = Vec::with_capacity(room);
        self.market_data
            .on_packet_signal_notifications_into(packet, &mut notifications);
        self.fast_scratch.notification_capacity =
            next_notification_capacity(room, notifications.len());
        notifications
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ActorSlot, RuntimeBuildOptions, StrategyEngine, SubmitRejectPolicyConfig};
    use monte_actors::{Actor, ActorContext, OrderIntent};
    use monte_config::StrategyConfig;
    use monte_core::{InternalOrderId, Side};
    use monte_engine::{BookSnapshot, MarketDataPacket};
    use monte_execution::{OrderEvent, OrderRequest, RejectReason};
    use monte_feed::{BookUpdate, FeedBookLevel, MultiLevelBookUpdate};
    use monte_signals::SignalRegistry;

    const QUOTED: &str = "BITGET.BTCUSDTP";
    const OTHER: &str = "REF.BTCUSD";
    const SECOND: Timestamp = 1_000_000_000;

    fn engine() -> StrategyEngine {
        let config = StrategyConfig::from_json(&format!(
            r#"{{
              "actors": [{{
                "id": "Quoter:q", "type": "Quoter", "valuation": "Midpoint:fair",
                "instrument": "{QUOTED}", "quantity": 1, "iterations_widen": 3,
                "iterations_max": 6, "baseline_edge_bps": 2.0, "prop_skew_entry": 0.5,
                "prop_skew_exit": 0.25, "prop_maintain": 0.3
              }}],
              "signals": [
                {{"id": "Midpoint:fair", "type": "Midpoint", "instrument": "{QUOTED}"}},
                {{"id": "Midpoint:other", "type": "Midpoint", "instrument": "{OTHER}"}}
              ],
              "feeds": [{{"instrument": "{QUOTED}"}}, {{"instrument": "{OTHER}"}}],
              "pnl_monitor_params": {{
                "drawdown_reduce": 1000000, "drawdown_shutdown": 2000000,
                "pnl_mark_resume_delay_seconds": 0
              }}
            }}"#
        ))
        .unwrap();
        let mut policy = SubmitRejectPolicyConfig::minimal_live();
        policy.side_reject_threshold = 1;
        policy.side_cooldown_ns = SECOND;
        let options = RuntimeBuildOptions::new(0.1).with_submit_reject_policy(policy);
        StrategyEngine::from_config(&config, &options, &SignalRegistry::with_builtins()).unwrap()
    }

    fn snapshot(instrument: &str, timestamp: Timestamp, bid: f64, ask: f64) -> MarketDataPacket {
        MarketDataPacket::book_snapshot(BookSnapshot::new(
            timestamp,
            InstrumentId::from(instrument),
            vec![FeedBookLevel::aggregate(bid, 5.0)],
            vec![FeedBookLevel::aggregate(ask, 5.0)],
        ))
    }

    fn moved(instrument: &str, timestamp: Timestamp, bid: f64, ask: f64) -> MarketDataPacket {
        MarketDataPacket::multi_level_book_update(
            InstrumentId::from(instrument),
            MultiLevelBookUpdate::new(
                timestamp,
                vec![
                    BookUpdate::new(timestamp, Side::Buy, bid, 0.0, 5.0),
                    BookUpdate::new(timestamp, Side::Sell, ask, 0.0, 5.0),
                ],
            ),
        )
    }

    fn submit_on(requests: &[OrderRequest], side: Side) -> Option<InternalOrderId> {
        requests.iter().find_map(|request| match request {
            OrderRequest::Submit(submit) if submit.side == side => {
                Some(submit.internal_order_id.clone())
            }
            _ => None,
        })
    }

    /// What the engine keeps between cycles is what collecting it afresh
    /// gives: the fair values, the Actors' books, and the mutes at `now`.
    fn assert_matches_fresh(engine: &mut StrategyEngine, now: Timestamp, what: &str) {
        let mut scratch = std::mem::take(&mut engine.fast_scratch);
        scratch.ensure_initialized(
            &engine.market_data,
            &engine.strategy,
            &engine.pnl_mark_signals,
        );
        let mut fair_values = engine.fair_values_scratch.clone();
        scratch.refresh_fair_values(&engine.market_data, &mut fair_values);
        assert_eq!(
            fair_values,
            engine
                .market_data
                .signal_snapshots_for(engine.fair_value_signal_ids()),
            "{what}: fair values"
        );
        let mut books = scratch.actor_books_scratch.clone();
        engine.fast_scratch = scratch;
        engine.refresh_aggregate_books(&mut books);
        assert_eq!(books, engine.aggregate_books(), "{what}: books");
        assert_eq!(
            engine.strategy.submit_muted_venues,
            engine.rate_limit_backoff.submit_muted_venues(now),
            "{what}: muted venues"
        );
        assert_eq!(
            engine.strategy.submit_muted_sides,
            engine
                .submit_reject_policy
                .as_ref()
                .map(|policy| policy.blocked_sides(now))
                .unwrap_or_default(),
            "{what}: muted sides"
        );
    }

    /// `count` books in one packet, each moving `OTHER`'s midpoint; `round`
    /// keeps one packet's first from repeating the last one's.
    fn books(round: u64, count: usize) -> MarketDataPacket {
        let updates = (0..count).flat_map(|i| {
            let bid = 100.0 + i as f64 + (round % 4) as f64 * 0.25;
            snapshot(OTHER, SECOND + round, bid, bid + 1.0).into_updates()
        });
        MarketDataPacket::new(updates.collect())
    }

    #[test]
    fn the_room_kept_follows_the_packets_before() {
        let next = next_notification_capacity;
        assert_eq!(next(0, 0), 0);
        assert_eq!(
            next(512, 0),
            0,
            "a quiet packet is followed by no room at all"
        );
        assert_eq!(next(0, 1), 1);
        assert_eq!(next(0, 5), 8);
        assert_eq!(next(8, 8), 8);
        assert_eq!(next(8, 9), 16);
        assert_eq!(next(128, 3), 120, "eases off by a sixteenth");
        assert_eq!(next(16, 3), 15);
        assert_eq!(next(15, 3), 15, "and not below sixteen");
        assert_eq!(
            next(0, MAX_NOTIFICATION_CAPACITY + 1),
            MAX_NOTIFICATION_CAPACITY
        );
        assert_eq!(
            next(MAX_NOTIFICATION_CAPACITY, 5_000),
            MAX_NOTIFICATION_CAPACITY
        );
    }

    #[test]
    fn notifications_are_the_same_in_a_list_made_ready() {
        let (mut sized, mut grown) = (engine(), engine());
        let mut last = 0.0;
        for (round, count) in (0..).zip([1, 5, 40, 1, 1, 700, 3, 0, 2, 2_000, 1, 9]) {
            // The same touch again moves no midpoint, so nothing is notified.
            let packet = match count {
                0 => snapshot(OTHER, SECOND + round, last, last + 1.0),
                _ => books(round, count),
            };
            if let Some(update) = count.checked_sub(1) {
                last = 100.0 + update as f64 + (round % 4) as f64 * 0.25;
            }
            let ours = sized.packet_signal_notifications(packet.clone());
            assert_eq!(
                ours,
                grown.market_data.on_packet_signal_notifications(packet),
                "round {round}"
            );
            assert_eq!(ours.len(), count, "round {round}");
        }
    }

    #[test]
    fn a_steady_flow_finds_its_room_ready_and_a_burst_does_not_keep_its_own() {
        let mut engine = engine();
        assert_eq!(engine.packet_signal_notifications(books(0, 5)).len(), 5);
        for round in 1..20 {
            let room = engine.fast_scratch.notification_capacity;
            assert_eq!(room, 8, "round {round}");
            let made = engine.packet_signal_notifications(books(round, 5));
            assert_eq!((made.len(), made.capacity()), (5, room), "round {round}");
        }
        assert_eq!(
            engine.packet_signal_notifications(books(20, 2_000)).len(),
            2_000
        );
        let after = engine.packet_signal_notifications(books(21, 1));
        assert_eq!(after.len(), 1);
        assert!(
            after.capacity() <= MAX_NOTIFICATION_CAPACITY,
            "{}",
            after.capacity()
        );
        println!(
            "size_of SignalNotification = {}, room for at most {MAX_NOTIFICATION_CAPACITY}",
            std::mem::size_of::<monte_signals::SignalNotification>()
        );
    }

    /// Both ways a packet reaches the engine keep the one room; a clock tick,
    /// which makes as many notifications as there are clocks, leaves it.
    #[test]
    fn packets_keep_the_room_and_clock_ticks_leave_it() {
        let mut engine = engine();
        engine.on_market_data_packet(books(0, 5)).unwrap();
        assert_eq!(engine.fast_scratch.notification_capacity, 8);
        engine
            .on_market_data_packet_with_start_time(books(1, 20), 0)
            .unwrap();
        assert_eq!(engine.fast_scratch.notification_capacity, 32);
        engine.on_time_clock(SECOND + 2, &[]).unwrap();
        assert_eq!(engine.fast_scratch.notification_capacity, 32);
        engine.warm_up_market_data_packet(books(3, 1));
        assert_eq!(engine.fast_scratch.notification_capacity, 32);
    }

    #[test]
    fn cached_state_matches_a_fresh_read_through_blocks_mutes_and_releases() {
        let mut engine = engine();
        assert!(engine.on_order_events(Vec::new()).unwrap().is_empty());
        let mut now = SECOND;
        engine
            .on_market_data_packet(snapshot(OTHER, now, 99.0, 102.0))
            .unwrap();
        assert_matches_fresh(&mut engine, now, "one feed seeded");
        let cycle = engine
            .on_market_data_packet(snapshot(QUOTED, now, 100.0, 101.0))
            .unwrap();
        assert_matches_fresh(&mut engine, now, "seeded");
        let mut bid = submit_on(&cycle.order_requests, Side::Buy).expect("a first bid");
        for (reason, what) in [
            (
                RejectReason::NoFreeSlot("no free order slot".to_owned()),
                "side block",
            ),
            (RejectReason::RateLimited("429".to_owned()), "venue mute"),
        ] {
            now += SECOND / 10;
            engine
                .on_order_events(vec![OrderEvent::Rejected {
                    timestamp: now,
                    internal_order_id: bid.clone(),
                    reason,
                    transaction_hash: None,
                }])
                .unwrap();
            let refused = now;
            let mut next_bid = None;
            for step in 1..=20_u64 {
                now += SECOND / 10;
                let shift = step as f64 * 0.1;
                let cycle = engine
                    .on_market_data_packet(moved(QUOTED, now, 100.0 + shift, 101.0 + shift))
                    .unwrap();
                assert_matches_fresh(&mut engine, now, &format!("{what} step {step}"));
                let sent = submit_on(&cycle.order_requests, Side::Buy);
                if now < refused + SECOND {
                    assert_eq!(sent, None, "{what} step {step}: a bid went out while held");
                }
                next_bid = next_bid.or(sent);
            }
            bid = next_bid.unwrap_or_else(|| panic!("{what}: no bid after it ended"));
        }
    }

    struct IdleActor(ActorId);

    impl Actor for IdleActor {
        fn id(&self) -> &ActorId {
            &self.0
        }

        fn on_signal_update(&self, _: &ActorContext) -> Vec<OrderIntent> {
            Vec::new()
        }

        fn on_signal_valid_update(&self, _: &ActorContext) -> Vec<OrderIntent> {
            Vec::new()
        }
    }

    /// An Actor an application adds to a built engine gets its valuation and
    /// its book like one from the config.
    #[test]
    fn an_actor_added_after_the_build_is_indexed() {
        let mut engine = engine();
        for (instrument, bid, ask) in [(QUOTED, 100.0, 101.0), (OTHER, 99.0, 102.0)] {
            engine
                .on_market_data_packet(snapshot(instrument, SECOND, bid, ask))
                .unwrap();
        }
        assert!(
            !engine
                .actor_books()
                .contains_key(&InstrumentId::from(OTHER))
        );
        engine.strategy.add_actor(ActorSlot::new(
            Box::new(IdleActor(ActorId::from("Idle:i"))),
            "Midpoint:other",
            OTHER,
            0.1,
        ));
        assert!(
            engine
                .actor_books()
                .contains_key(&InstrumentId::from(OTHER))
        );
        assert_matches_fresh(&mut engine, SECOND, "an Actor added");
    }
}
