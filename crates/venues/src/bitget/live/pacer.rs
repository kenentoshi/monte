//! Rolling one-second windows that pace requests the way Bitget counts its rate
//! limits: a cap on `batch-cancel` frames, past which cancels go one by one, and
//! an optional cap on every order named that keeps 30% of each second (rounded
//! up, but never the last one) for cancels and position-reducing placements.
//!
//! The pacer does no I/O and reads no clock. Each question names its time, as
//! the time since any fixed moment, so a replay that asks the same questions at
//! the same times gets the decisions the live session got.

use crate::bitget::orders::MAX_BATCH_CANCEL;
use std::collections::VecDeque;
use std::time::Duration;

const WINDOW: Duration = Duration::from_secs(1);

/// What was sent in the last second; at most `rate`.
#[derive(Clone, Debug)]
struct Window {
    rate: usize,
    sent: VecDeque<Duration>,
}

impl Window {
    fn new(rate: u32) -> Self {
        let (rate, sent) = (rate.max(1) as usize, VecDeque::new());
        Self { rate, sent }
    }

    fn free(&mut self, now: Duration) -> usize {
        while self.sent.front().is_some_and(|at| *at + WINDOW <= now) {
            self.sent.pop_front();
        }
        self.rate.saturating_sub(self.sent.len())
    }

    fn take(&mut self, count: usize, now: Duration) {
        self.sent.extend(std::iter::repeat_n(now, count));
    }

    /// When `need` are free, or `None` if they are now.
    fn free_at(&mut self, need: usize, now: Duration) -> Option<Duration> {
        let free = self.free(now);
        // The one whose leaving frees the last slot needed.
        let leaving = need.checked_sub(free + 1)?;
        Some(*self.sent.get(leaving)? + WINDOW)
    }
}

/// The rates a [`BitgetPacer`] keeps.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PacerConfig {
    /// `batch-cancel` frames a second at most; past it cancels go singly.
    pub batch_cancel_per_sec: u32,
    /// An optional cap on the orders named in any one second, 30% of it kept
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
    overall: Option<Window>,
    /// The part of `overall` kept from opening placements.
    reserve: usize,
}

impl BitgetPacer {
    pub fn new(config: PacerConfig) -> Self {
        let overall = config.orders_per_second.map(Window::new);
        let rate = overall.as_ref().map_or(1, |window| window.rate);
        Self {
            batch: Window::new(config.batch_cancel_per_sec),
            overall,
            reserve: (rate * 3).div_ceil(10).min(rate - 1),
        }
    }

    /// Cancel the next of `ready` orders: as many as fit in one `batch-cancel`
    /// frame while its cap allows one, else a single order. Each order counts
    /// once against the cap on all orders.
    pub fn cancel(&mut self, ready: usize, now: Duration) -> PacerDecision {
        let room = match self.overall.as_mut() {
            Some(window) => match window.free_at(1, now) {
                Some(until) => return PacerDecision::Defer { until },
                None => window.free(now),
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

    /// Place an order. One that reduces the position may use every slot; an
    /// opening one leaves the reserve.
    pub fn place(&mut self, reduces_position: bool, now: Duration) -> PacerDecision {
        if let Some(until) = self.next_at(reduces_position, now) {
            return PacerDecision::Defer { until };
        }
        self.spend(1, now);
        PacerDecision::Allow { orders: 1 }
    }

    fn spend(&mut self, orders: usize, now: Duration) {
        if let Some(window) = &mut self.overall {
            window.take(orders, now);
        }
    }

    /// When the next queued request may go, if the cap holds it back now: a
    /// cancel or a position-reducing placement (`urgent`) needs one free slot,
    /// an opening placement one past the reserve.
    pub(super) fn next_at(&mut self, urgent: bool, now: Duration) -> Option<Duration> {
        let need = if urgent { 1 } else { self.reserve + 1 };
        self.overall.as_mut()?.free_at(need, now)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const fn ms(ms: u64) -> Duration {
        Duration::from_millis(ms)
    }

    fn pacer(batch_cancel_per_sec: u32, orders_per_second: Option<u32>) -> BitgetPacer {
        BitgetPacer::new(PacerConfig {
            batch_cancel_per_sec,
            orders_per_second,
        })
    }

    const ONE: PacerDecision = PacerDecision::Allow { orders: 1 };

    /// Sending whenever allowed fills, and never exceeds, the rate in any one
    /// second, idle start included; past the batch cap cancels go singly and
    /// never wait.
    #[test]
    fn no_second_carries_more_than_the_rate() {
        for rate in [2, 5, 600] {
            let mut reducing = pacer(rate as u32, Some(rate as u32));
            let mut batching = pacer(rate as u32, None);
            let (mut overall, mut batches) = (Vec::new(), Vec::new());
            for now in (0..3_000).map(ms) {
                while reducing.place(true, now) == ONE {
                    overall.push(now);
                }
                while batching.cancel(3, now) == (PacerDecision::Allow { orders: 3 }) {
                    batches.push(now);
                }
                assert_eq!(batching.cancel(3, now), ONE);
            }
            for sent in [overall, batches] {
                assert!(sent.len() >= 3 * rate, "rate {rate}: {}", sent.len());
                assert!(sent.windows(rate + 1).all(|w| w[rate] >= w[0] + WINDOW));
            }
        }
    }

    #[test]
    fn openings_leave_the_reserve_wait_for_a_slot_and_never_starve() {
        let now = ms(400);
        // 30% of 10 is 3 kept back.
        let mut capped = pacer(5, Some(10));
        for n in 0..7 {
            assert_eq!(capped.place(false, ms(n * 10)), ONE);
        }
        assert_eq!(
            capped.place(false, now),
            PacerDecision::Defer { until: ms(1_000) }
        );
        assert_eq!(capped.next_at(true, now), None);
        // The three kept back go to cancels and reducing placements; a batch
        // takes a slot for each order it names, so only what is left fits.
        assert_eq!(capped.place(true, now), ONE);
        assert_eq!(capped.cancel(5, now), PacerDecision::Allow { orders: 2 });
        assert_eq!(capped.next_at(true, now), Some(ms(1_000)));
        // An opening needs four: the fourth oldest leaves at 1030 ms.
        assert_eq!(capped.next_at(false, now), Some(ms(1_030)));
        assert_eq!(capped.next_at(false, ms(1_030)), None);
        assert_eq!(pacer(5, None).next_at(false, ms(0)), None);
        // Two a second keep one back and still open, and a cap of one
        // (refused by the config) never starves.
        let mut two = pacer(5, Some(2));
        assert_eq!(two.place(false, ms(0)), ONE);
        assert_ne!(two.place(false, ms(0)), ONE);
        assert_eq!(two.place(true, ms(0)), ONE);
        assert_eq!(two.place(false, ms(1_000)), ONE);
        assert_eq!(pacer(5, Some(1)).place(false, ms(0)), ONE);
        // Without a cap nothing waits, and a batch names at most 20.
        let mut free = pacer(5, None);
        assert_eq!(free.place(false, ms(0)), ONE);
        assert_eq!(free.cancel(50, ms(0)), PacerDecision::Allow { orders: 20 });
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
