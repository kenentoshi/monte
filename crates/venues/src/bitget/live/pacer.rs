//! Rolling one-second windows that pace the session's request frames, the
//! way Bitget counts its rate limits: a dedicated cap on `batch-cancel`
//! frames (past it, cancels go one by one rather than wait), and an optional
//! cap on all frames that keeps 30% of each second (rounded up, but never
//! the last frame) for cancels and position-reducing placements.

use std::collections::VecDeque;
use std::time::Duration;
use tokio::time::Instant;

const WINDOW: Duration = Duration::from_secs(1);

/// The frames written in the last second; at most `rate` of them.
struct Window {
    rate: usize,
    sent: VecDeque<Instant>,
}

impl Window {
    fn new(rate: u32) -> Self {
        let rate = rate.max(1) as usize;
        Self {
            rate,
            sent: VecDeque::with_capacity(rate),
        }
    }

    /// Frames the window allows now.
    fn free(&mut self, now: Instant) -> usize {
        while self.sent.front().is_some_and(|at| *at + WINDOW <= now) {
            self.sent.pop_front();
        }
        self.rate.saturating_sub(self.sent.len())
    }

    fn take(&mut self, frames: usize, now: Instant) {
        self.sent.extend(std::iter::repeat_n(now, frames));
    }

    /// How long until `need` frames are free, or `None` if they are now.
    fn wait_for(&mut self, need: usize, now: Instant) -> Option<Duration> {
        let free = self.free(now);
        if free >= need {
            return None;
        }
        // The frame whose leaving frees the `need`th slot.
        let leaving = self.sent.get(need - free - 1)?;
        Some((*leaving + WINDOW).saturating_duration_since(now))
    }
}

/// The cap on all frames and the part of it kept from opening placements.
struct Overall {
    window: Window,
    reserve: usize,
}

/// Paces request frames: `batch-cancel` frames, and optionally all frames
/// with a reserve kept for cancels and position-reducing placements.
pub(crate) struct Pacer {
    batch: Window,
    overall: Option<Overall>,
}

impl Pacer {
    pub(crate) fn new(batch_per_sec: u32, overall_per_sec: Option<u32>) -> Self {
        Self {
            batch: Window::new(batch_per_sec),
            overall: overall_per_sec.map(|rate| {
                let window = Window::new(rate);
                let reserve = (window.rate * 3)
                    .div_ceil(10)
                    .min(window.rate.saturating_sub(1));
                Overall { window, reserve }
            }),
        }
    }

    /// Frames any request may still send now.
    pub(super) fn available(&mut self, now: Instant) -> usize {
        self.overall
            .as_mut()
            .map_or(usize::MAX, |overall| overall.window.free(now))
    }

    /// Whether an opening placement may use a frame without touching the
    /// reserve.
    pub(super) fn opening_allowed(&mut self, now: Instant) -> bool {
        self.overall
            .as_mut()
            .is_none_or(|overall| overall.window.free(now) > overall.reserve)
    }

    pub(super) fn take_batch(&mut self, now: Instant) -> bool {
        if self.batch.free(now) == 0 {
            return false;
        }
        self.batch.take(1, now);
        true
    }

    pub(super) fn spend(&mut self, frames: usize, now: Instant) {
        if let Some(overall) = self.overall.as_mut() {
            overall.window.take(frames, now);
        }
    }

    /// How long until the next queued request may go, when the cap holds it
    /// back: one frame for a cancel or a position-reducing placement
    /// (`urgent`), one past the reserve for an opening one.
    pub(super) fn wait(&mut self, urgent: bool, now: Instant) -> Option<Duration> {
        let overall = self.overall.as_mut()?;
        let need = if urgent { 1 } else { overall.reserve + 1 };
        overall.window.wait_for(need, now)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ms(n: u64) -> Duration {
        Duration::from_millis(n)
    }

    /// Sending whenever allowed never puts more than `rate` frames in any
    /// one second, idle start included.
    #[test]
    fn no_second_carries_more_than_the_rate() {
        for rate in [2_u32, 5, 10, 600] {
            let start = Instant::now();
            let mut pacer = Pacer::new(rate, Some(rate));
            let mut overall = Vec::new();
            let mut batches = Vec::new();
            for step in 0..3_000 {
                let now = start + ms(step);
                while pacer.available(now) > 0 {
                    pacer.spend(1, now);
                    overall.push(now);
                }
                while pacer.take_batch(now) {
                    batches.push(now);
                }
            }
            for sent in [&overall, &batches] {
                for (n, at) in sent.iter().enumerate() {
                    let within = sent[n..]
                        .iter()
                        .take_while(|t| **t < *at + ms(1_000))
                        .count();
                    assert!(within <= rate as usize, "rate {rate}: {within} in a second");
                }
                assert!(
                    sent.len() >= 3 * rate as usize,
                    "rate {rate}: {}",
                    sent.len()
                );
            }
        }
    }

    #[test]
    fn opening_placements_leave_the_reserve_and_never_starve() {
        let start = Instant::now();
        // 30% of 10 is 3 frames kept back.
        let mut pacer = Pacer::new(5, Some(10));
        for _ in 0..7 {
            assert!(pacer.opening_allowed(start));
            pacer.spend(1, start);
        }
        assert!(!pacer.opening_allowed(start));
        assert_eq!(pacer.available(start), 3);
        assert_eq!(pacer.wait(true, start), None);
        assert_eq!(pacer.wait(false, start), Some(ms(1_000)));
        // Two frames a second keep one back and still open.
        let mut pacer = Pacer::new(5, Some(2));
        assert!(pacer.opening_allowed(start));
        pacer.spend(1, start);
        assert!(!pacer.opening_allowed(start));
        assert_eq!(pacer.available(start), 1);
        assert!(pacer.opening_allowed(start + ms(1_000)));
        // Even a cap of one frame (refused by the config) never starves.
        let mut pacer = Pacer::new(5, Some(1));
        assert!(pacer.opening_allowed(start));
    }

    /// The wait is the time until the needed frame leaves the window, not
    /// a short poll.
    #[test]
    fn the_wait_runs_until_a_frame_leaves_the_window() {
        let start = Instant::now();
        let mut pacer = Pacer::new(5, Some(10));
        for n in 0..10 {
            pacer.spend(1, start + ms(n * 10));
        }
        let now = start + ms(400);
        assert_eq!(pacer.wait(true, now), Some(ms(600)));
        // Opening needs four free frames: the fourth oldest leaves at 1030 ms.
        assert_eq!(pacer.wait(false, now), Some(ms(630)));
        assert_eq!(pacer.wait(false, start + ms(1_030)), None);
        assert_eq!(Pacer::new(5, None).wait(false, start), None);
    }
}
