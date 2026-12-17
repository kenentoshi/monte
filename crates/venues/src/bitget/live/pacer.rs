//! Rolling one-second windows that pace the session's request frames, the
//! way Bitget counts its rate limits: a dedicated cap on `batch-cancel`
//! frames (past it, cancels go one by one rather than wait), and an optional
//! cap on all frames that keeps 30% of each second (rounded up, but never
//! the last frame) for cancels and position-reducing placements.
//!
//! The pacer does no I/O and reads no clock. Each question names its time, as
//! the time since any fixed moment, so a replay that asks the same questions
//! at the same times gets the decisions the live session got.

use crate::bitget::orders::MAX_BATCH_CANCEL;
use std::collections::VecDeque;
use std::time::Duration;

const WINDOW: Duration = Duration::from_secs(1);

/// The frames written in the last second; at most `rate` of them.
#[derive(Clone, Debug)]
struct Window {
    rate: usize,
    sent: VecDeque<Duration>,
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
    fn free(&mut self, now: Duration) -> usize {
        while self.sent.front().is_some_and(|at| *at + WINDOW <= now) {
            self.sent.pop_front();
        }
        self.rate.saturating_sub(self.sent.len())
    }

    fn take(&mut self, frames: usize, now: Duration) {
        self.sent.extend(std::iter::repeat_n(now, frames));
    }

    /// When `need` frames are free, or `None` if they are now.
    fn free_at(&mut self, need: usize, now: Duration) -> Option<Duration> {
        let free = self.free(now);
        if free >= need {
            return None;
        }
        // The frame whose leaving frees the `need`th slot.
        let leaving = self.sent.get(need - free - 1)?;
        Some(*leaving + WINDOW)
    }
}

/// The cap on all frames and the part of it kept from opening placements.
#[derive(Clone, Debug)]
struct Overall {
    window: Window,
    reserve: usize,
}

/// The rates a [`BitgetPacer`] keeps.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PacerConfig {
    /// `batch-cancel` frames a second at most; past it cancels go singly.
    pub batch_cancel_per_sec: u32,
    /// An optional cap on request frames in any one second, 30% of it kept
    /// for cancels and position-reducing placements.
    pub orders_per_second: Option<u32>,
}

/// What may be written at the time asked about.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PacerDecision {
    /// Write one frame now, for this many orders; more than one goes as a
    /// `batch-cancel`. It is already counted.
    Allow { orders: usize },
    /// Write nothing before `until`, on the clock the question was asked on.
    Defer { until: Duration },
}

/// Paces request frames; see the module docs.
#[derive(Clone, Debug)]
pub struct BitgetPacer {
    batch: Window,
    overall: Option<Overall>,
}

impl BitgetPacer {
    pub fn new(config: PacerConfig) -> Self {
        Self {
            batch: Window::new(config.batch_cancel_per_sec),
            overall: config.orders_per_second.map(|rate| {
                let window = Window::new(rate);
                let reserve = (window.rate * 3)
                    .div_ceil(10)
                    .min(window.rate.saturating_sub(1));
                Overall { window, reserve }
            }),
        }
    }

    /// Cancel the next of `ready` orders: as many as fit in one
    /// `batch-cancel` frame while its cap allows one, else a single order.
    /// Each order counts as one frame of the cap on all frames.
    pub fn cancel(&mut self, ready: usize, now: Duration) -> PacerDecision {
        let room = match self.overall.as_mut() {
            Some(overall) => match overall.window.free_at(1, now) {
                Some(until) => return PacerDecision::Defer { until },
                None => overall.window.free(now),
            },
            None => usize::MAX,
        };
        let orders = ready.min(MAX_BATCH_CANCEL).min(room).max(1);
        let orders = if orders >= 2 && self.batch.free(now) > 0 {
            self.batch.take(1, now);
            orders
        } else {
            1
        };
        self.spend(orders, now);
        PacerDecision::Allow { orders }
    }

    /// Place an order. One that reduces the position may use every frame; an
    /// opening one leaves the reserve.
    pub fn place(&mut self, reduces_position: bool, now: Duration) -> PacerDecision {
        if let Some(until) = self.next_at(reduces_position, now) {
            return PacerDecision::Defer { until };
        }
        self.spend(1, now);
        PacerDecision::Allow { orders: 1 }
    }

    fn spend(&mut self, frames: usize, now: Duration) {
        if let Some(overall) = self.overall.as_mut() {
            overall.window.take(frames, now);
        }
    }

    /// When the next queued request may go, if the cap holds it back now: a
    /// cancel or a position-reducing placement (`urgent`) needs one free
    /// frame, an opening placement one past the reserve.
    pub(super) fn next_at(&mut self, urgent: bool, now: Duration) -> Option<Duration> {
        let overall = self.overall.as_mut()?;
        let need = if urgent { 1 } else { overall.reserve + 1 };
        overall.window.free_at(need, now)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ms(n: u64) -> Duration {
        Duration::from_millis(n)
    }

    fn pacer(batch_cancel_per_sec: u32, orders_per_second: Option<u32>) -> BitgetPacer {
        BitgetPacer::new(PacerConfig {
            batch_cancel_per_sec,
            orders_per_second,
        })
    }

    const ONE: PacerDecision = PacerDecision::Allow { orders: 1 };

    fn at_most_per_second(sent: &[Duration], rate: u32) {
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

    /// Sending whenever allowed never puts more than `rate` frames in any
    /// one second, idle start included.
    #[test]
    fn no_second_carries_more_than_the_rate() {
        for rate in [2_u32, 5, 10, 600] {
            let mut reducing = pacer(rate, Some(rate));
            let mut batching = pacer(rate, None);
            let mut frames = Vec::new();
            let mut batches = Vec::new();
            for step in 0..3_000 {
                let now = ms(step);
                while reducing.place(true, now) == ONE {
                    frames.push(now);
                }
                // Past the batch cap cancels go singly, and never wait.
                while batching.cancel(3, now) == (PacerDecision::Allow { orders: 3 }) {
                    batches.push(now);
                }
                assert_eq!(batching.cancel(3, now), ONE);
            }
            at_most_per_second(&frames, rate);
            at_most_per_second(&batches, rate);
        }
    }

    #[test]
    fn opening_placements_leave_the_reserve_and_never_starve() {
        // 30% of 10 is 3 frames kept back.
        let mut capped = pacer(5, Some(10));
        for _ in 0..7 {
            assert_eq!(capped.place(false, ms(0)), ONE);
        }
        assert_eq!(
            capped.place(false, ms(0)),
            PacerDecision::Defer { until: ms(1_000) }
        );
        // The three kept back go to cancels and reducing placements. A batch
        // takes a frame for each order, so only what is left fits.
        assert_eq!(capped.place(true, ms(0)), ONE);
        assert_eq!(capped.cancel(5, ms(0)), PacerDecision::Allow { orders: 2 });
        assert_eq!(
            capped.cancel(5, ms(0)),
            PacerDecision::Defer { until: ms(1_000) }
        );
        assert_eq!(
            capped.place(true, ms(10)),
            PacerDecision::Defer { until: ms(1_000) }
        );
        // Two frames a second keep one back and still open.
        let mut two = pacer(5, Some(2));
        assert_eq!(two.place(false, ms(0)), ONE);
        assert_ne!(two.place(false, ms(0)), ONE);
        assert_eq!(two.place(true, ms(0)), ONE);
        assert_eq!(two.place(false, ms(1_000)), ONE);
        // Even a cap of one frame (refused by the config) never starves.
        assert_eq!(pacer(5, Some(1)).place(false, ms(0)), ONE);
        // Without a cap nothing waits, and a batch carries at most 20.
        let mut free = pacer(5, None);
        assert_eq!(free.place(false, ms(0)), ONE);
        assert_eq!(free.cancel(50, ms(0)), PacerDecision::Allow { orders: 20 });
    }

    /// The wait is the time until the needed frame leaves the window, not
    /// a short poll.
    #[test]
    fn the_wait_runs_until_a_frame_leaves_the_window() {
        let mut full = pacer(5, Some(10));
        for n in 0..10 {
            assert_eq!(full.place(true, ms(n * 10)), ONE);
        }
        let now = ms(400);
        assert_eq!(full.next_at(true, now), Some(ms(1_000)));
        // Opening needs four free frames: the fourth oldest leaves at 1030 ms.
        assert_eq!(full.next_at(false, now), Some(ms(1_030)));
        assert_eq!(full.next_at(false, ms(1_030)), None);
        assert_eq!(pacer(5, None).next_at(false, now), None);
    }

    /// The same questions at the same times get the same decisions, whatever
    /// moment the times are counted from.
    #[test]
    fn decisions_depend_only_on_the_times_asked() {
        let run = |origin: Duration| {
            let mut pacer = pacer(2, Some(8));
            (0..400_u64)
                .map(|step| {
                    let now = origin + ms(step * 7);
                    let decision = match step % 3 {
                        0 => pacer.cancel((step % 5) as usize, now),
                        1 => pacer.place(true, now),
                        _ => pacer.place(false, now),
                    };
                    match decision {
                        PacerDecision::Defer { until } => Err(until - origin),
                        PacerDecision::Allow { orders } => Ok(orders),
                    }
                })
                .collect::<Vec<_>>()
        };
        let live = run(ms(0));
        assert_eq!(live, run(Duration::from_secs(1_797_000_000)));
        assert!(live.iter().any(Result::is_err) && live.iter().any(Result::is_ok));
    }
}
