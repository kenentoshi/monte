//! What a split session counts of its connections' troubles, as lines of one
//! fixed form each on stderr, for a log to be searched by.

use crate::bitget::orders::TradeLane;
use std::time::Duration;
use tokio::time::Instant;

const SUMMARY_PERIOD: Duration = Duration::from_secs(600);

/// How the check of a silent connection went.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Probe {
    Entered,
    PongOk,
    /// None came before the connection was lost.
    PongTimeout,
}

/// Each method counts what it is named for and returns the line that says so.
pub(super) struct SplitMetrics {
    pub(super) full_recoveries: u64,
    pub(super) single_lane_reconnects: u64,
    pub(super) suspect_probes: u64,
    next_summary: Instant,
}

/// `reason` in one line.
fn line(reason: &str) -> String {
    reason.replace(['\n', '\r'], " ")
}

impl SplitMetrics {
    pub(super) fn new() -> Self {
        Self {
            full_recoveries: 0,
            single_lane_reconnects: 0,
            suspect_probes: 0,
            next_summary: Instant::now() + SUMMARY_PERIOD,
        }
    }

    #[must_use]
    pub(super) fn full_recovery(&mut self, reason: &str) -> String {
        self.full_recoveries += 1;
        let (total, reason) = (self.full_recoveries, line(reason));
        format!("Bitget split_metric event=full_recovery total={total} reason={reason}")
    }

    #[must_use]
    pub(super) fn lane_reconnect(&mut self, lane: TradeLane, reason: &str) -> String {
        self.single_lane_reconnects += 1;
        let (total, reason) = (self.single_lane_reconnects, line(reason));
        format!(
            "Bitget split_metric event=lane_reconnect lane={lane} total={total} reason={reason}"
        )
    }

    /// Counted once a check, as it starts.
    #[must_use]
    pub(super) fn suspect_probe(&mut self, lane: TradeLane, probe: Probe) -> String {
        self.suspect_probes += u64::from(probe == Probe::Entered);
        let outcome = match probe {
            Probe::Entered => "entered",
            Probe::PongOk => "pong_ok",
            Probe::PongTimeout => "pong_timeout",
        };
        let total = self.suspect_probes;
        format!(
            "Bitget split_metric event=suspect_probe lane={lane} outcome={outcome} total={total}"
        )
    }

    #[must_use]
    pub(super) fn summary(&self, early_cancel_overtakes: u64) -> String {
        let (full, single) = (self.full_recoveries, self.single_lane_reconnects);
        let probes = self.suspect_probes;
        format!(
            "Bitget split_metrics_summary full_recoveries={full} single_lane_reconnects={single} \
             suspect_probes={probes} early_cancel_overtakes={early_cancel_overtakes}"
        )
    }

    /// [`Self::summary`], once every [`SUMMARY_PERIOD`].
    #[must_use]
    pub(super) fn summary_if_due(&mut self, early_cancel_overtakes: u64) -> Option<String> {
        let now = Instant::now();
        if now < self.next_summary {
            return None;
        }
        self.next_summary = now + SUMMARY_PERIOD;
        Some(self.summary(early_cancel_overtakes))
    }
}
