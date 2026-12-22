//! Arbitrating USD-M `@depth@0ms` fast diffs against the canonical
//! `@depth@100ms` book.
//!
//! `@depth@0ms` is undocumented. It carries the same book's update ids as
//! `@depth@100ms` but reaches us 50–100 ms sooner. Its diffs follow the same
//! rules as the canonical ones: each holds the absolute quantity, as of `u`,
//! of every level that changed in `(pu, u]`, and names the previous fast
//! diff's `u` as its `pu`. So a fast diff with `pu <= x < u` takes a book
//! holding every update through `x` to `u`. Levels it repeats from before
//! `x` hold the quantity the book already has. This is the rule that bridges a
//! REST snapshot to the diff stream (`book_sync`), applied to a book at `x`,
//! whether `x` is the last fast diff published or the last canonical diff.
//!
//! [`FastDepthTracker`] publishes a fast diff only when it continues what the
//! consumer book holds:
//!
//! - **Linked:** the last fast diff published is at or ahead of the canonical
//!   book. The next fast diff must name its `u` as `pu`.
//! - **Unlinked:** at the start, after a fast diff that does not link, or once
//!   the canonical book passes the fast lane. A fast diff that bridges the
//!   canonical book on arrival (`pu <= canonical u < u`) is published and links
//!   the lane. Later ones are held, as one contiguous run, until a canonical
//!   diff reaches into the run. The diffs it leaves past it then go out after
//!   it, and the lane links at the run's end.
//!
//! The fast lane leads, so the canonical diff after a fast gap ends behind
//! fast diffs that have already arrived. Dropping those, and expecting the
//! next fast diff to follow the canonical one, can never link again: each
//! canonical diff re-anchors the lane behind the live fast stream, and the
//! next fast diff breaks it. Holding the run is what lets the lane catch up.

use std::collections::VecDeque;

/// Fast diffs held while the lane is unlinked. `@depth@0ms` leads by about
/// 100 ms, far fewer diffs than this; past it the oldest go, and the run
/// waits for a canonical diff to reach the diffs left.
pub(super) const MAX_HELD_FAST_DIFFS: usize = 256;

/// How often a market logs `@depth@0ms` gaps: the first at once, then the
/// rest counted into one line at most this often.
pub(super) const GAP_REPORT_INTERVAL_NS: i64 = 60_000_000_000;

/// What to do with an arriving fast diff.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum FastAdmit {
    /// It continues the consumer book: publish it now.
    Publish,
    /// It is past the canonical book but not linked to it: hand it to
    /// [`FastDepthTracker::hold`].
    Hold,
    /// The book already holds it, or it repeats a held diff.
    Drop,
}

/// One log line's worth of `@depth@0ms` gaps.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct GapReport {
    /// Gaps since the last report, this one's included.
    pub gaps: u64,
    /// Times the lane linked again since the last report.
    pub bridges: u64,
    /// Gaps and links since the recorder started.
    pub total_gaps: u64,
    pub total_bridges: u64,
    /// The latest gap's `pu`.
    pub previous_final_update_id: Option<i64>,
    /// The `u` the latest gap should have named as its `pu`.
    pub expected: i64,
    /// When the last report went out; `None` for a market's first.
    pub since_ns: Option<i64>,
    /// When this one goes out.
    pub at_ns: i64,
}

impl GapReport {
    pub(super) fn message(&self, venue: &str, category: &str, symbol: &str) -> String {
        let pu = self.previous_final_update_id;
        let expected = self.expected;
        match self.since_ns {
            None => format!(
                "{venue} {category} {symbol} @depth@0ms gap (pu={pu:?}, expected={expected}); \
                 holding fast diffs until a canonical diff bridges them, and counting further \
                 gaps into a line a minute"
            ),
            Some(since_ns) => format!(
                "{venue} {category} {symbol} @depth@0ms: {} gaps and {} bridges in the last {}s, \
                 {} and {} since start (latest pu={pu:?}, expected={expected})",
                self.gaps,
                self.bridges,
                self.at_ns.saturating_sub(since_ns) / 1_000_000_000,
                self.total_gaps,
                self.total_bridges
            ),
        }
    }
}

/// Counts `@depth@0ms` gaps between reports.
#[derive(Debug, Default)]
struct GapLog {
    /// When the last report went out, once one has.
    reported_ns: Option<i64>,
    /// Since the last report.
    gaps: u64,
    bridges: u64,
    /// Since the recorder started.
    total_gaps: u64,
    total_bridges: u64,
    /// The latest gap's `pu` and the `u` it should have named.
    latest: Option<(Option<i64>, i64)>,
}

impl GapLog {
    fn gap(&mut self, now_ns: i64, pu: Option<i64>, expected: i64) -> Option<GapReport> {
        self.gaps += 1;
        self.total_gaps += 1;
        self.latest = Some((pu, expected));
        self.due(now_ns)
    }

    fn bridge(&mut self) {
        self.bridges += 1;
        self.total_bridges += 1;
    }

    /// The gaps counted since the last report, once the interval has passed.
    fn due(&mut self, now_ns: i64) -> Option<GapReport> {
        if self.gaps == 0 {
            return None;
        }
        let since_ns = self.reported_ns;
        if since_ns.is_some_and(|at| now_ns.saturating_sub(at) < GAP_REPORT_INTERVAL_NS) {
            return None;
        }
        let (previous_final_update_id, expected) = self.latest?;
        let report = GapReport {
            gaps: self.gaps,
            bridges: self.bridges,
            total_gaps: self.total_gaps,
            total_bridges: self.total_bridges,
            previous_final_update_id,
            expected,
            since_ns,
            at_ns: now_ns,
        };
        self.reported_ns = Some(now_ns);
        self.gaps = 0;
        self.bridges = 0;
        Some(report)
    }
}

/// A fast diff held until a canonical diff reaches it.
struct HeldFastDiff<T> {
    previous_final_update_id: Option<i64>,
    final_update_id: i64,
    value: T,
}

/// One USD-M market's `@depth@0ms` lane: whether it is linked to the consumer
/// book, and the fast diffs held while it is not.
pub(super) struct FastDepthTracker<T> {
    /// While linked, the `u` of the last fast diff published.
    linked_u: Option<i64>,
    /// While unlinked, a contiguous run of fast diffs past the canonical book,
    /// oldest first.
    held: VecDeque<HeldFastDiff<T>>,
    log: GapLog,
}

impl<T> Default for FastDepthTracker<T> {
    fn default() -> Self {
        Self {
            linked_u: None,
            held: VecDeque::new(),
            log: GapLog::default(),
        }
    }
}

impl<T> FastDepthTracker<T> {
    /// Judge a fast diff ending at `u` with `pu`, received at `received_ns`,
    /// against a canonical book at `canonical_u`. A diff that does not link
    /// is a gap, and may come with a report to log.
    pub(super) fn admit(
        &mut self,
        canonical_u: i64,
        pu: Option<i64>,
        u: i64,
        received_ns: i64,
    ) -> (FastAdmit, Option<GapReport>) {
        if let Some(linked_u) = self.linked_u {
            if u <= linked_u {
                return (FastAdmit::Drop, None);
            }
            if pu == Some(linked_u) {
                self.linked_u = Some(u);
                return (FastAdmit::Publish, None);
            }
            self.linked_u = None;
            let report = self.log.gap(received_ns, pu, linked_u);
            return (self.admit_unlinked(canonical_u, pu, u), report);
        }
        let mut report = None;
        if let Some(tail_u) = self.held.back().map(|held| held.final_update_id) {
            if u <= tail_u {
                return (FastAdmit::Drop, None);
            }
            if pu != Some(tail_u) {
                // The run breaks: only what follows the break can still link.
                self.held.clear();
                report = self.log.gap(received_ns, pu, tail_u);
            }
        }
        (self.admit_unlinked(canonical_u, pu, u), report)
    }

    /// [`Self::admit`] while unlinked, once any run the diff breaks is gone.
    fn admit_unlinked(&mut self, canonical_u: i64, pu: Option<i64>, u: i64) -> FastAdmit {
        if u <= canonical_u {
            return FastAdmit::Drop;
        }
        if !self.held.is_empty() {
            return FastAdmit::Hold;
        }
        if pu.is_some_and(|pu| pu <= canonical_u) {
            self.linked_u = Some(u);
            self.log.bridge();
            return FastAdmit::Publish;
        }
        FastAdmit::Hold
    }

    /// Hold a diff [`Self::admit`] said to hold, dropping the oldest held
    /// diff if the run is full.
    pub(super) fn hold(&mut self, pu: Option<i64>, u: i64, value: T) {
        if self.held.len() == MAX_HELD_FAST_DIFFS {
            self.held.pop_front();
        }
        self.held.push_back(HeldFastDiff {
            previous_final_update_id: pu,
            final_update_id: u,
            value,
        });
    }

    /// The canonical book reached `canonical_u`. Returns the held fast diffs
    /// to publish after it, oldest first, with their `u`: the run past it, if
    /// the canonical book now reaches into the run. Held diffs it already holds
    /// are dropped either way.
    pub(super) fn on_canonical(&mut self, canonical_u: i64) -> impl Iterator<Item = (i64, T)> + '_ {
        let bridged = match self.linked_u {
            Some(linked_u) => {
                if canonical_u > linked_u {
                    // The canonical book passed the lane: it links again from
                    // the next fast diff that bridges the canonical book.
                    self.linked_u = None;
                }
                0
            }
            None => self.bridge(canonical_u),
        };
        self.held
            .drain(..bridged)
            .map(|held| (held.final_update_id, held.value))
    }

    /// Drop held diffs a canonical book at `canonical_u` holds, and link the
    /// lane at the end of the run if the book reaches into it. Returns how
    /// many held diffs to publish.
    fn bridge(&mut self, canonical_u: i64) -> usize {
        while self
            .held
            .front()
            .is_some_and(|held| held.final_update_id <= canonical_u)
        {
            self.held.pop_front();
        }
        let Some(head) = self.held.front() else {
            return 0;
        };
        // Updates between the book and the run are missing.
        if head
            .previous_final_update_id
            .is_none_or(|pu| pu > canonical_u)
        {
            return 0;
        }
        self.linked_u = self.held.back().map(|held| held.final_update_id);
        self.log.bridge();
        self.held.len()
    }

    /// Forget the lane: the canonical book is gone, or a new one starts.
    /// Gap counts carry on, so a book lost again and again still logs once a
    /// minute.
    pub(super) fn reset(&mut self) {
        self.linked_u = None;
        self.held.clear();
    }

    /// The gaps counted since the last report, once a report is due.
    pub(super) fn report_due(&mut self, now_ns: i64) -> Option<GapReport> {
        self.log.due(now_ns)
    }

    #[cfg(test)]
    pub(super) fn linked_u(&self) -> Option<i64> {
        self.linked_u
    }

    #[cfg(test)]
    pub(super) fn held_ids(&self) -> Vec<(Option<i64>, i64)> {
        self.held
            .iter()
            .map(|held| (held.previous_final_update_id, held.final_update_id))
            .collect()
    }

    /// Gaps and bridges counted since the last report.
    #[cfg(test)]
    pub(super) fn unreported(&self) -> (u64, u64) {
        (self.log.gaps, self.log.bridges)
    }

    /// Gaps and bridges counted since the tracker started.
    #[cfg(test)]
    pub(super) fn totals(&self) -> (u64, u64) {
        (self.log.total_gaps, self.log.total_bridges)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SECOND: i64 = 1_000_000_000;

    /// Admit a fast diff `(pu, u]` and hold it if told to, as the recorder
    /// does; returns the verdict.
    fn arrive(
        tracker: &mut FastDepthTracker<i64>,
        canonical_u: i64,
        pu: i64,
        u: i64,
        at_ns: i64,
    ) -> FastAdmit {
        let (admit, _) = tracker.admit(canonical_u, Some(pu), u, at_ns);
        if admit == FastAdmit::Hold {
            tracker.hold(Some(pu), u, u);
        }
        admit
    }

    fn bridged(tracker: &mut FastDepthTracker<i64>, canonical_u: i64) -> Vec<i64> {
        tracker
            .on_canonical(canonical_u)
            .map(|(u, value)| {
                assert_eq!(u, value);
                u
            })
            .collect()
    }

    #[test]
    fn a_linked_lane_publishes_each_diff_that_follows_the_last() {
        let mut tracker = FastDepthTracker::default();
        // Bridges the canonical book at 100 on arrival.
        assert_eq!(arrive(&mut tracker, 100, 100, 104, 0), FastAdmit::Publish);
        assert_eq!(tracker.linked_u(), Some(104));
        assert_eq!(arrive(&mut tracker, 100, 104, 110, 0), FastAdmit::Publish);
        // Already published.
        assert_eq!(arrive(&mut tracker, 100, 104, 110, 0), FastAdmit::Drop);
        assert_eq!(arrive(&mut tracker, 100, 100, 104, 0), FastAdmit::Drop);
        // Canonical diffs behind the lane leave it linked.
        assert_eq!(bridged(&mut tracker, 105), Vec::<i64>::new());
        assert_eq!(bridged(&mut tracker, 110), Vec::<i64>::new());
        assert_eq!(tracker.linked_u(), Some(110));
        assert_eq!(arrive(&mut tracker, 110, 110, 120, 0), FastAdmit::Publish);
        assert_eq!(tracker.unreported(), (0, 1));
    }

    #[test]
    fn a_fast_diff_that_spans_the_canonical_book_links_on_arrival() {
        // `pu < canonical u < u`: the diff holds every update past the book.
        let mut tracker = FastDepthTracker::default();
        assert_eq!(arrive(&mut tracker, 100, 95, 104, 0), FastAdmit::Publish);
        assert_eq!(tracker.linked_u(), Some(104));
        // Ending at or before the book: the book holds it.
        let mut tracker = FastDepthTracker::default();
        assert_eq!(arrive(&mut tracker, 100, 95, 100, 0), FastAdmit::Drop);
        assert_eq!(tracker.linked_u(), None);
        assert!(tracker.held_ids().is_empty());
    }

    #[test]
    fn a_gap_holds_the_run_until_a_canonical_diff_reaches_into_it() {
        let mut tracker = FastDepthTracker::default();
        assert_eq!(arrive(&mut tracker, 100, 100, 104, 0), FastAdmit::Publish);
        // 104 -> 105 is lost.
        assert_eq!(arrive(&mut tracker, 100, 105, 107, 0), FastAdmit::Hold);
        assert_eq!(arrive(&mut tracker, 100, 107, 110, 0), FastAdmit::Hold);
        assert_eq!(arrive(&mut tracker, 100, 110, 112, 0), FastAdmit::Hold);
        assert_eq!(tracker.linked_u(), None);
        // A canonical diff short of the missing update reaches nothing.
        assert_eq!(bridged(&mut tracker, 104), Vec::<i64>::new());
        assert_eq!(tracker.held_ids().len(), 3);
        // One ending exactly where a held diff starts.
        assert_eq!(bridged(&mut tracker, 107), vec![110, 112]);
        assert_eq!(tracker.linked_u(), Some(112));
        assert!(tracker.held_ids().is_empty());
        assert_eq!(arrive(&mut tracker, 107, 112, 115, 0), FastAdmit::Publish);
        // A market's first gap is reported at once; the bridge since is not.
        assert_eq!(tracker.unreported(), (0, 1));
    }

    #[test]
    fn a_canonical_diff_inside_a_held_diff_bridges_from_it() {
        let mut tracker = FastDepthTracker::default();
        assert_eq!(arrive(&mut tracker, 100, 103, 107, 0), FastAdmit::Hold);
        assert_eq!(arrive(&mut tracker, 100, 107, 110, 0), FastAdmit::Hold);
        // 108 lies inside `(107, 110]`: that diff takes a book at 108 to 110.
        assert_eq!(bridged(&mut tracker, 108), vec![110]);
        assert_eq!(tracker.linked_u(), Some(110));
    }

    #[test]
    fn the_lane_starts_unlinked_and_catches_up_on_the_next_canonical_diff() {
        // A snapshot at 100, and the fast lane already at 140.
        let mut tracker = FastDepthTracker::default();
        assert_eq!(arrive(&mut tracker, 100, 130, 140, 0), FastAdmit::Hold);
        assert_eq!(arrive(&mut tracker, 100, 140, 150, 0), FastAdmit::Hold);
        assert_eq!(bridged(&mut tracker, 135), vec![140, 150]);
        assert_eq!(tracker.linked_u(), Some(150));
        // Catching up is not a gap.
        assert_eq!(tracker.unreported(), (0, 1));
    }

    #[test]
    fn a_break_inside_the_run_keeps_only_what_follows_it() {
        let mut tracker = FastDepthTracker::default();
        assert_eq!(arrive(&mut tracker, 100, 105, 107, 0), FastAdmit::Hold);
        assert_eq!(arrive(&mut tracker, 100, 107, 110, 0), FastAdmit::Hold);
        // 110 -> 111 is lost too.
        assert_eq!(arrive(&mut tracker, 100, 111, 113, 0), FastAdmit::Hold);
        assert_eq!(arrive(&mut tracker, 100, 113, 116, 0), FastAdmit::Hold);
        assert_eq!(tracker.held_ids(), vec![(Some(111), 113), (Some(113), 116)]);
        // Reaching into the dropped part releases nothing past the break.
        assert_eq!(bridged(&mut tracker, 109), Vec::<i64>::new());
        assert_eq!(bridged(&mut tracker, 110), Vec::<i64>::new());
        assert_eq!(tracker.linked_u(), None);
        assert_eq!(bridged(&mut tracker, 111), vec![113, 116]);
        assert_eq!(tracker.unreported(), (0, 1));
    }

    #[test]
    fn a_repeated_held_diff_is_dropped() {
        let mut tracker = FastDepthTracker::default();
        assert_eq!(arrive(&mut tracker, 100, 105, 107, 0), FastAdmit::Hold);
        assert_eq!(arrive(&mut tracker, 100, 105, 107, 0), FastAdmit::Drop);
        assert_eq!(arrive(&mut tracker, 100, 103, 106, 0), FastAdmit::Drop);
        assert_eq!(tracker.held_ids(), vec![(Some(105), 107)]);
        assert_eq!(tracker.unreported(), (0, 0));
    }

    #[test]
    fn the_run_keeps_its_newest_diffs() {
        let mut tracker = FastDepthTracker::default();
        let total = MAX_HELD_FAST_DIFFS as i64 + 44;
        // Unlinked from 100; diffs `(100 + i, 101 + i]`, none bridging since
        // the first names 101 rather than 100.
        for i in 1..=total {
            assert_eq!(
                arrive(&mut tracker, 100, 100 + i, 101 + i, 0),
                FastAdmit::Hold
            );
        }
        let held = tracker.held_ids();
        assert_eq!(held.len(), MAX_HELD_FAST_DIFFS);
        assert_eq!(held[0], (Some(145), 146));
        assert_eq!(held.last(), Some(&(Some(100 + total), 101 + total)));
        // The dropped diffs leave updates 102..=145 out of the run: a
        // canonical book short of 145 still cannot bridge it.
        assert_eq!(bridged(&mut tracker, 144), Vec::<i64>::new());
        assert_eq!(tracker.held_ids().len(), MAX_HELD_FAST_DIFFS);
        let released = bridged(&mut tracker, 200);
        assert_eq!(released.len(), (101 + total - 200) as usize);
        assert_eq!(released[0], 201);
        assert!(released.windows(2).all(|pair| pair[1] == pair[0] + 1));
        assert_eq!(tracker.linked_u(), Some(101 + total));
    }

    #[test]
    fn a_canonical_book_past_the_lane_unlinks_it() {
        let mut tracker = FastDepthTracker::default();
        assert_eq!(arrive(&mut tracker, 100, 100, 104, 0), FastAdmit::Publish);
        // The fast stream stalls; canonical diffs pass it.
        assert_eq!(bridged(&mut tracker, 110), Vec::<i64>::new());
        assert_eq!(tracker.linked_u(), None);
        // Fast diffs the canonical book holds go nowhere.
        assert_eq!(arrive(&mut tracker, 110, 104, 108, 0), FastAdmit::Drop);
        // The one spanning it links again, with no gap reported.
        assert_eq!(arrive(&mut tracker, 110, 108, 112, 0), FastAdmit::Publish);
        assert_eq!(tracker.unreported(), (0, 2));
    }

    #[test]
    fn reset_forgets_the_lane_and_the_run() {
        let mut tracker = FastDepthTracker::default();
        assert_eq!(arrive(&mut tracker, 100, 105, 107, 0), FastAdmit::Hold);
        tracker.reset();
        assert!(tracker.held_ids().is_empty());
        // A new book at 300 does not take the old run.
        assert_eq!(bridged(&mut tracker, 300), Vec::<i64>::new());
        let mut tracker = FastDepthTracker::default();
        assert_eq!(arrive(&mut tracker, 100, 100, 104, 0), FastAdmit::Publish);
        tracker.reset();
        assert_eq!(tracker.linked_u(), None);
        assert_eq!(arrive(&mut tracker, 300, 104, 110, 0), FastAdmit::Drop);
    }

    #[test]
    fn gaps_are_reported_at_once_then_once_a_minute() {
        let mut tracker = FastDepthTracker::<i64>::default();
        assert_eq!(arrive(&mut tracker, 100, 100, 101, 0), FastAdmit::Publish);
        let mut reports = Vec::new();
        // Ten gaps a second for three minutes and a half: each fast diff
        // skips an update, and the next canonical diff bridges it.
        for step in 0..2_100_i64 {
            let at_ns = step * SECOND / 10;
            let linked_u = tracker.linked_u().unwrap();
            let (admit, report) =
                tracker.admit(linked_u - 1, Some(linked_u + 1), linked_u + 2, at_ns);
            assert_eq!(admit, FastAdmit::Hold);
            tracker.hold(Some(linked_u + 1), linked_u + 2, 0);
            reports.extend(report);
            assert_eq!(tracker.on_canonical(linked_u + 1).count(), 1);
        }
        assert_eq!(
            reports
                .iter()
                .map(|report| (report.at_ns / SECOND, report.gaps, report.bridges))
                .collect::<Vec<_>>(),
            vec![(0, 1, 1), (60, 600, 600), (120, 600, 600), (180, 600, 600)]
        );
        assert_eq!(reports[1].since_ns, Some(0));
        assert_eq!(
            reports[3].previous_final_update_id,
            Some(reports[3].expected + 1)
        );
        // The 299 gaps since are reported by the tick once the minute is up.
        assert_eq!(tracker.unreported(), (299, 300));
        assert_eq!(tracker.report_due(239 * SECOND), None);
        let report = tracker.report_due(240 * SECOND).unwrap();
        assert_eq!((report.gaps, report.bridges), (299, 300));
        assert_eq!(tracker.report_due(400 * SECOND), None);
        assert_eq!(
            report.message("Binance", "usdm", "BTCUSDT"),
            format!(
                "Binance usdm BTCUSDT @depth@0ms: 299 gaps and 300 bridges in the last 60s, \
                 2100 and 2101 since start (latest pu=Some({}), expected={})",
                report.expected + 1,
                report.expected
            )
        );
        assert_eq!(tracker.totals(), (2_100, 2_101));
        assert!(
            reports[0]
                .message("Binance", "usdm", "BTCUSDT")
                .starts_with("Binance usdm BTCUSDT @depth@0ms gap (pu=Some(102), expected=101);")
        );
    }
}
