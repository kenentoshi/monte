//! What pacing does to the requests of a Bitget session: how long cancels sat
//! queued before they were written, and how many placements and modifies were
//! dropped. Told in a log line every so often, and at once when a cancel waited too long.

use std::collections::BTreeMap;

/// Between two summaries.
const SUMMARY_PERIOD_MS: u64 = 600_000;
/// A cancel queued longer than this is worth an alert.
const CANCEL_WAIT_ALERT_MS: u64 = 500;

/// The figures since the last summary.
#[derive(Debug, Default)]
pub(crate) struct PacingStats {
    /// How many cancels waited each number of milliseconds.
    cancel_waits: BTreeMap<u64, u64>,
    /// Openings dropped for waiting too long.
    pub(crate) dropped_openings: u64,
    /// What was dropped at once, failing fast.
    pub(crate) dropped_fail_fast_openings: u64,
    pub(crate) dropped_fail_fast_reducings: u64,
    pub(crate) dropped_fail_fast_amends: u64,
    alerted: bool,
    summed_up_ms: u64,
}

impl PacingStats {
    /// A cancel was written `waited_ms` after it was queued.
    pub(crate) fn cancel_waited(&mut self, waited_ms: u64) {
        *self.cancel_waits.entry(waited_ms).or_default() += 1;
    }

    /// The P99 (nearest rank) and maximum `cancel_queue_wait`, in
    /// milliseconds, and how many cancels they are of; `None` without any.
    pub(crate) fn cancel_queue_wait(&self) -> Option<(u64, u64, u64)> {
        let (&max, _) = self.cancel_waits.last_key_value()?;
        let count = self.cancel_waits.values().sum::<u64>();
        let rank = (count * 99).div_ceil(100);
        let mut seen = 0;
        let p99 = self.cancel_waits.iter().find(|(_, cancels)| {
            seen += **cancels;
            seen >= rank
        });
        Some((*p99?.0, max, count))
    }

    /// The lines to log at `now_ms`: an alert, once a period, and the summary
    /// if one is due.
    pub(crate) fn lines_due(&mut self, now_ms: u64) -> Vec<String> {
        let mut lines = Vec::new();
        let longest = self.cancel_waits.last_key_value().map(|(&max, _)| max);
        if let Some(max) = longest.filter(|max| *max > CANCEL_WAIT_ALERT_MS && !self.alerted) {
            self.alerted = true;
            lines.push(format!(
                "Bitget pacer_alert event=cancel_queue_wait max_ms={max} \
                 limit_ms={CANCEL_WAIT_ALERT_MS}"
            ));
        }
        if now_ms.saturating_sub(self.summed_up_ms) >= SUMMARY_PERIOD_MS {
            lines.extend(self.sum_up());
            self.summed_up_ms = now_ms;
        }
        lines
    }

    /// The summary, starting the figures over; `None` if there is nothing to
    /// tell.
    pub(crate) fn sum_up(&mut self) -> Option<String> {
        let (dropped, waits) = (self.dropped_openings, self.cancel_queue_wait());
        let at_once = [
            self.dropped_fail_fast_openings,
            self.dropped_fail_fast_reducings,
            self.dropped_fail_fast_amends,
        ];
        let summed_up_ms = self.summed_up_ms;
        *self = Self {
            summed_up_ms,
            ..Self::default()
        };
        let fail_fast = match at_once {
            [0, 0, 0] => String::new(),
            [openings, reducings, amends] => format!(
                " dropped_fail_fast_openings={openings} \
                 dropped_fail_fast_reducings={reducings} dropped_fail_fast_amends={amends}"
            ),
        };
        if dropped == 0 && waits.is_none() && fail_fast.is_empty() {
            return None;
        }
        let (p99, max, cancels) = waits.unwrap_or_default();
        Some(format!(
            "Bitget pacer_summary cancel_queue_wait_ms_p99={p99} cancel_queue_wait_ms_max={max} \
             cancels={cancels} dropped_openings={dropped}{fail_fast}"
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// T-32: the P99 is the nearest rank, so one slow cancel in a hundred
    /// moves only the maximum and two move both.
    #[test]
    fn cancel_queue_wait_tells_its_p99_and_maximum() {
        let mut stats = PacingStats::default();
        assert_eq!(stats.cancel_queue_wait(), None);
        stats.cancel_waited(7);
        assert_eq!(stats.cancel_queue_wait(), Some((7, 7, 1)));
        for _ in 0..98 {
            stats.cancel_waited(3);
        }
        stats.cancel_waited(480);
        assert_eq!(stats.cancel_queue_wait(), Some((7, 480, 100)));
        stats.cancel_waited(470);
        assert_eq!(stats.cancel_queue_wait(), Some((470, 480, 101)));
    }

    /// One summary a period, over that period alone, and none with nothing to
    /// tell; one alert a period, over 500 ms and not at it.
    #[test]
    fn each_period_is_summed_up_and_alerts_once() {
        let mut stats = PacingStats::default();
        assert!(stats.lines_due(SUMMARY_PERIOD_MS).is_empty());
        stats.cancel_waited(500);
        stats.dropped_openings = 4;
        assert!(stats.lines_due(SUMMARY_PERIOD_MS + 1).is_empty());
        stats.cancel_waited(501);
        let alert = "Bitget pacer_alert event=cancel_queue_wait max_ms=501 limit_ms=500";
        assert_eq!(stats.lines_due(SUMMARY_PERIOD_MS + 2), [alert]);
        assert!(stats.lines_due(2 * SUMMARY_PERIOD_MS - 1).is_empty());
        assert_eq!(
            stats.lines_due(2 * SUMMARY_PERIOD_MS),
            ["Bitget pacer_summary cancel_queue_wait_ms_p99=501 \
              cancel_queue_wait_ms_max=501 cancels=2 dropped_openings=4"]
        );
        assert!(stats.lines_due(3 * SUMMARY_PERIOD_MS).is_empty());
        stats.cancel_waited(900);
        assert_eq!(stats.lines_due(3 * SUMMARY_PERIOD_MS + 1).len(), 1);
        assert!(
            stats
                .sum_up()
                .unwrap()
                .contains("max=900 cancels=1 dropped_openings=0")
        );
        assert_eq!(stats.sum_up(), None);
        stats.dropped_fail_fast_reducings = 2;
        let told = " dropped_openings=0 dropped_fail_fast_openings=0 \
                    dropped_fail_fast_reducings=2 dropped_fail_fast_amends=0";
        assert!(stats.sum_up().unwrap().ends_with(told));
        assert_eq!(stats.sum_up(), None);
    }
}
