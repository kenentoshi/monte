//! What a session does with the queued requests its pacer holds back: give up
//! openings that waited too long, rank the cancels, and tell how both went.

use super::pacer::{PacerDecision, RequestClass};
use super::{Session, SessionEnd, Transport};
use std::time::Duration;

impl<T: Transport> Session<T> {
    /// Drop the queued openings the order cap has held back for as long as one
    /// may wait. Those that wait for the dead-man switch, or for an answer to
    /// an earlier request, are not the cap's to drop.
    pub(super) fn drop_overdue_openings(&mut self) -> Result<(), SessionEnd> {
        if self.pacer.open_max_wait().is_none() || self.openings_locked() {
            return Ok(());
        }
        let clock = self.epoch.elapsed();
        while let Some(queued) = self.opening_queued_at() {
            let waited = clock.saturating_sub(queued);
            let decision = self.pacer.check(RequestClass::OpenReprice, waited, clock);
            let PacerDecision::Drop { waited } = decision else {
                break;
            };
            self.orders.drop_oldest_opening(waited, self.now());
        }
        self.report(Ok(()))
    }

    /// How long until [`Self::drop_overdue_openings`] has one to drop, if the
    /// cap still holds it back then.
    pub(super) fn next_drop_in(&mut self, clock: Duration) -> Option<Duration> {
        let longest = self.pacer.open_max_wait()?;
        if self.openings_locked() {
            return None;
        }
        let queued = self.opening_queued_at()?;
        self.pacer.next_at(RequestClass::OpenReprice, clock)?;
        Some((queued + longest).saturating_sub(clock))
    }

    /// When the oldest queued opening was queued, by the session's clock. The
    /// order state counts whole milliseconds: the end of the one it was queued
    /// in, so that none is dropped early.
    fn opening_queued_at(&self) -> Option<Duration> {
        let queued_ms = self.orders.oldest_opening_ms()?;
        Some(Duration::from_millis(queued_ms + 1))
    }

    /// Rank the queued cancels, where the reserves of each class are set.
    pub(super) fn rank_cancels(&mut self) {
        if self.config.class_reserve.is_some() {
            self.orders.rank_cancels();
        }
    }

    /// Log what the pacing did, if that is due.
    pub(super) fn log_pacing(&mut self) {
        let now_ms = self.now().mono_ms;
        for line in self.orders.pacing.lines_due(now_ms) {
            eprintln!("{line}");
        }
    }
}
