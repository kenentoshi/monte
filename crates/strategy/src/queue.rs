//! Bounds the queue position of our resting orders from the book rows and
//! trades of each packet, read before the feeds apply them: a feed takes a
//! trade that leads the book off its levels, which would count it twice.

use crate::{MarketDataPacket, StrategyEngine, StrategyRuntime};
use monte_core::{InstrumentId, Timestamp};

impl StrategyEngine {
    /// Hands `packet` to the queue trackers, and starts one for each traded
    /// instrument whose rows say when their quantities are from.
    pub(crate) fn track_queues(&mut self, packet: &MarketDataPacket, now: Timestamp) {
        let updates = packet.updates();
        if !self.order_manager.tracks_queues()
            && updates
                .iter()
                .all(|update| update.header.book_content.is_none())
        {
            return;
        }
        #[cfg(feature = "profiling")]
        let start = crate::profile::profile_start(self.profile.enabled());
        for run in updates.chunk_by(|a, b| a.instrument() == b.instrument()) {
            let instrument = run[0].instrument();
            if self.order_manager.queue_tracker(instrument).is_none()
                && run
                    .iter()
                    .any(|update| update.header.book_content.is_some())
                && self.strategy.trades(instrument)
            {
                let rules = self.strategy.order_rules_for_instrument(instrument);
                let step_size = rules.size_units.map_or(0.0, |units| 1.0 / units);
                self.order_manager
                    .track_queue_on(instrument.clone(), step_size);
            }
        }
        for tracker in self.order_manager.queue_trackers_mut() {
            tracker.on_packet(now);
        }
        for run in updates.chunk_by(|a, b| a.instrument() == b.instrument()) {
            if let Some(tracker) = self.order_manager.queue_tracker_mut(run[0].instrument()) {
                for update in run {
                    monte_feed::track_queue(tracker, update);
                }
            }
        }
        self.strategy.refresh_queue_estimates(&self.order_manager);
        #[cfg(feature = "profiling")]
        crate::profile::record_profile_counter(&mut self.profile.queue_track, start);
    }

    /// The publisher's book of `instrument` may have changed without our
    /// seeing it. Call before applying the packet that revealed it.
    pub fn on_book_gap(&mut self, instrument: &InstrumentId) {
        let Some(tracker) = self.order_manager.queue_tracker_mut(instrument) else {
            return;
        };
        tracker.on_gap(tracker.conn_epoch().wrapping_add(1));
        self.strategy.refresh_queue_estimates(&self.order_manager);
    }

    /// Updates of `instrument` were lost, or its publisher restarted. Tells
    /// the signals that listen for it, on any feed whether traded or not, and
    /// then does what [`Self::on_book_gap`] does. Call before applying the
    /// packet that revealed it.
    pub fn on_feed_gap(&mut self, instrument: &InstrumentId) {
        self.market_data.on_feed_gap(instrument);
        self.on_book_gap(instrument);
    }
}

impl StrategyRuntime {
    fn trades(&self, instrument: &InstrumentId) -> bool {
        self.actors()
            .iter()
            .any(|slot| &slot.instrument == instrument)
    }
}
