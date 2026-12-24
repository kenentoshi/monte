//! Rolling one-second windows that pace requests the way Bitget counts its rate
//! limits: a cap on `batch-cancel` frames, past which cancels go one by one, and
//! an optional cap on every order named, which keeps part of each second from
//! the less urgent requests.
//!
//! What it keeps is a [`ClassReserve`] when one is configured: a request of one
//! [`RequestClass`] leaves the slots reserved for each class before it. Without
//! one, 30% of each second (rounded up, but never the last one) is kept from
//! opening placements, and every other class may use every slot.
//!
//! Only an opening request is ever dropped, and only when
//! [`PacerConfig::open_max_wait`] says how long one may wait. A cancel, a
//! hedge, and a reducing request wait for as long as it takes.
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

/// What a request is for, the most urgent first.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum RequestClass {
    /// A cancel.
    EscapeCancel,
    /// A placement that hedges a position held elsewhere.
    Hedge,
    /// A placement, or a modify, that only reduces the position.
    Reduce,
    /// A placement that opens, or a modify that reprices an opening order.
    OpenReprice,
}

impl RequestClass {
    /// The class of a placement that does, or does not, reduce the position.
    pub(crate) fn of_placement(reduces_position: bool) -> Self {
        if reduces_position {
            Self::Reduce
        } else {
            Self::OpenReprice
        }
    }
}

/// The orders of each second kept for each class from every class after it.
/// Their sum must be under [`PacerConfig::orders_per_second`], or nothing could
/// ever open.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ClassReserve {
    pub cancel: u32,
    pub hedge: u32,
    pub reduce: u32,
}

/// The rates a [`BitgetPacer`] keeps.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PacerConfig {
    /// `batch-cancel` frames a second at most; past it cancels go singly.
    pub batch_cancel_per_sec: u32,
    /// An optional cap on the orders named in any one second.
    pub orders_per_second: Option<u32>,
    /// What each class of request leaves of that cap. `None` keeps 30% of it
    /// for everything but opening placements.
    pub class_reserve: Option<ClassReserve>,
    /// How long the cap may hold back an [`RequestClass::OpenReprice`] before
    /// it is dropped. `None` never drops one.
    pub open_max_wait: Option<Duration>,
}

/// What may be written at the time asked about.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PacerDecision {
    /// Write one frame now, for this many orders; more than one goes as a
    /// `batch-cancel`. It is already counted.
    Allow { orders: usize },
    /// Write nothing before `until`, on the clock the question was asked on.
    Defer { until: Duration },
    /// Give this request up: the cap still holds it back after `waited`, as
    /// long as it may wait. Only an [`RequestClass::OpenReprice`] gets this.
    Drop { waited: Duration },
}

/// Paces request frames; see the module docs.
#[derive(Clone, Debug)]
pub struct BitgetPacer {
    batch: Window,
    overall: Option<Window>,
    /// The slots of `overall` that must be free for a request of each class to
    /// go: its own, and those reserved for the classes before it.
    need: [usize; 4],
    open_max_wait: Option<Duration>,
}

impl BitgetPacer {
    pub fn new(config: PacerConfig) -> Self {
        let overall = config.orders_per_second.map(Window::new);
        let rate = overall.as_ref().map_or(1, |window| window.rate);
        let kept = match config.class_reserve {
            None => [0, 0, 0, (rate * 3).div_ceil(10)],
            Some(ClassReserve {
                cancel,
                hedge,
                reduce,
            }) => {
                let [cancel, hedge, reduce] = [cancel, hedge, reduce].map(|kept| kept as usize);
                [0, cancel, cancel + hedge, cancel + hedge + reduce]
            }
        };
        Self {
            batch: Window::new(config.batch_cancel_per_sec),
            overall,
            // More than the whole rate is never free: a reserve that large,
            // which the config refuses, must not read as no wait at all.
            need: kept.map(|kept| (kept + 1).min(rate)),
            open_max_wait: config.open_max_wait,
        }
    }

    /// Cancel the next of `ready` orders: as many as fit in one `batch-cancel`
    /// frame while its cap allows one, else a single order. Each order counts
    /// once against the cap on all orders. Cancels wait, but are never dropped.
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

    /// Place an order that has not waited yet: an opening one, or one that
    /// reduces the position.
    pub fn place(&mut self, reduces_position: bool, now: Duration) -> PacerDecision {
        let class = RequestClass::of_placement(reduces_position);
        self.request(class, Duration::ZERO, now)
    }

    /// Send one request of `class`, a modify counting as one, that has
    /// `waited` so far. `Allow` has counted it.
    pub fn request(
        &mut self,
        class: RequestClass,
        waited: Duration,
        now: Duration,
    ) -> PacerDecision {
        let decision = self.check(class, waited, now);
        if let PacerDecision::Allow { orders } = decision {
            self.spend(orders, now);
        }
        decision
    }

    /// [`Self::request`], counting nothing.
    pub(super) fn check(
        &mut self,
        class: RequestClass,
        waited: Duration,
        now: Duration,
    ) -> PacerDecision {
        let Some(until) = self.next_at(class, now) else {
            return PacerDecision::Allow { orders: 1 };
        };
        match self.open_max_wait {
            Some(longest) if class == RequestClass::OpenReprice && waited >= longest => {
                PacerDecision::Drop { waited }
            }
            _ => PacerDecision::Defer { until },
        }
    }

    /// How long the cap may hold back an opening request before it is dropped.
    pub(super) fn open_max_wait(&self) -> Option<Duration> {
        self.open_max_wait
    }

    fn spend(&mut self, orders: usize, now: Duration) {
        if let Some(window) = &mut self.overall {
            window.take(orders, now);
        }
    }

    /// When a request of `class` may go, if the cap holds it back now.
    pub(super) fn next_at(&mut self, class: RequestClass, now: Duration) -> Option<Duration> {
        let need = self.need[class as usize];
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
            class_reserve: None,
            open_max_wait: None,
        })
    }

    /// `cancel`, `hedge`, and `reduce` kept of `rate`, openings dropped after
    /// `open_max_wait_ms`.
    fn tiered(rate: u32, kept: [u32; 3], open_max_wait_ms: Option<u64>) -> BitgetPacer {
        let [cancel, hedge, reduce] = kept;
        BitgetPacer::new(PacerConfig {
            batch_cancel_per_sec: 5,
            orders_per_second: Some(rate),
            class_reserve: Some(ClassReserve {
                cancel,
                hedge,
                reduce,
            }),
            open_max_wait: open_max_wait_ms.map(ms),
        })
    }

    const CLASSES: [RequestClass; 4] = [
        RequestClass::EscapeCancel,
        RequestClass::Hedge,
        RequestClass::Reduce,
        RequestClass::OpenReprice,
    ];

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
        assert_eq!(capped.next_at(RequestClass::Reduce, now), None);
        // The three kept back go to cancels and reducing placements; a batch
        // takes a slot for each order it names, so only what is left fits.
        assert_eq!(capped.place(true, now), ONE);
        assert_eq!(capped.cancel(5, now), PacerDecision::Allow { orders: 2 });
        for class in &CLASSES[..3] {
            assert_eq!(capped.next_at(*class, now), Some(ms(1_000)));
        }
        // An opening needs four: the fourth oldest leaves at 1030 ms.
        let opening = RequestClass::OpenReprice;
        assert_eq!(capped.next_at(opening, now), Some(ms(1_030)));
        assert_eq!(capped.next_at(opening, ms(1_030)), None);
        assert_eq!(pacer(5, None).next_at(opening, ms(0)), None);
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
                        PacerDecision::Drop { .. } => panic!("nothing may be dropped"),
                    }
                })
                .collect::<Vec<_>>()
        };
        let live = run(ms(0));
        assert_eq!(live, run(Duration::from_secs(1_797_000_000)));
        assert!(live.iter().any(Result::is_err) && live.iter().any(Result::is_ok));
    }

    /// Without a [`ClassReserve`] the pacer decides exactly as it did when it
    /// knew two tiers only, restated here: 30% kept from openings, one slot
    /// for anything else, and nothing dropped however long it waited.
    #[test]
    fn unconfigured_classes_decide_as_the_two_tiers_did() {
        let mut random = 0x9e37_79b9_7f4a_7c15_u64;
        let mut next = |below: u64| {
            random ^= random << 13;
            random ^= random >> 7;
            random ^= random << 17;
            random % below
        };
        for rate in [
            None,
            Some(1),
            Some(2),
            Some(3),
            Some(10),
            Some(33),
            Some(600),
        ] {
            let mut paced = pacer(5, rate);
            let mut sent: Vec<Duration> = Vec::new();
            let (mut now, mut deferred) = (ms(0), 0);
            for _ in 0..20_000 {
                now += ms(next(rate.map_or(20, |rate| 2_000 / u64::from(rate) + 1)));
                let class = CLASSES[next(4) as usize];
                sent.retain(|at| *at + WINDOW > now);
                let expected = match rate.map(|rate| rate as usize) {
                    None => ONE,
                    Some(rate) => {
                        let reserve = (rate * 3).div_ceil(10).min(rate - 1);
                        let need = match class {
                            RequestClass::OpenReprice => reserve + 1,
                            _ => 1,
                        };
                        match (sent.len() + need).checked_sub(rate + 1) {
                            None => ONE,
                            Some(leaving) => PacerDecision::Defer {
                                until: sent[leaving] + WINDOW,
                            },
                        }
                    }
                };
                let decision = match class {
                    RequestClass::EscapeCancel => paced.cancel(1, now),
                    RequestClass::Hedge => paced.request(class, ms(next(100_000)), now),
                    RequestClass::Reduce => paced.place(true, now),
                    RequestClass::OpenReprice => paced.request(class, ms(next(100_000)), now),
                };
                assert_eq!(decision, expected, "rate {rate:?}, {class:?} at {now:?}");
                match decision {
                    ONE => sent.push(now),
                    _ => deferred += 1,
                }
            }
            assert_eq!(deferred > 0, rate.is_some(), "rate {rate:?}: {deferred}");
        }
    }

    /// Each class leaves what is reserved for every class before it, and no
    /// more: of 10 a second with 2, 1, and 3 kept, openings stop after 4,
    /// reduces after 7, hedges after 8, and cancels take the last two.
    #[test]
    fn each_class_leaves_the_reserves_before_it() {
        let mut paced = tiered(10, [2, 1, 3], None);
        for (class, sent) in [
            (RequestClass::OpenReprice, 4),
            (RequestClass::Reduce, 3),
            (RequestClass::Hedge, 1),
            (RequestClass::EscapeCancel, 2),
        ] {
            for _ in 0..sent {
                assert_eq!(paced.request(class, ms(0), ms(0)), ONE, "{class:?}");
            }
            let defer = PacerDecision::Defer { until: WINDOW };
            assert_eq!(paced.request(class, ms(0), ms(0)), defer, "{class:?}");
        }
        assert_eq!(
            paced.cancel(1, ms(0)),
            PacerDecision::Defer { until: WINDOW }
        );
        // A reserve the config refuses still opens once a whole second is free.
        let mut whole = tiered(10, [10, 10, 10], None);
        assert_eq!(whole.place(false, ms(0)), ONE);
        let defer = PacerDecision::Defer { until: WINDOW };
        assert_eq!(whole.place(false, ms(0)), defer);
    }

    /// An opening is given up once it has waited `open_max_wait` with the cap
    /// still full, not sooner and not if it may go; no other class ever is.
    #[test]
    fn only_an_opening_held_back_too_long_is_dropped() {
        let mut paced = tiered(10, [2, 0, 3], Some(50));
        for _ in 0..5 {
            assert_eq!(
                paced.request(RequestClass::OpenReprice, ms(900), ms(0)),
                ONE
            );
        }
        let opening = |paced: &mut BitgetPacer, waited| {
            paced.request(RequestClass::OpenReprice, ms(waited), ms(10))
        };
        let defer = PacerDecision::Defer { until: WINDOW };
        assert_eq!(opening(&mut paced, 49), defer);
        assert_eq!(
            opening(&mut paced, 50),
            PacerDecision::Drop { waited: ms(50) }
        );
        // A drop counts nothing: the five kept back are all still there.
        while paced.request(RequestClass::EscapeCancel, ms(0), ms(10)) == ONE {}
        assert_eq!(paced.overall.as_ref().unwrap().sent.len(), 10);
        for class in &CLASSES[..3] {
            let decision = paced.request(*class, ms(60_000), ms(10));
            assert_eq!(decision, defer, "{class:?}");
        }
        assert_eq!(paced.cancel(18, ms(10)), defer);
    }

    /// T-31: an emergency cancel of 3 instruments, 3 levels, and both sides
    /// while openings take all they may. 18 kept for cancels let every one go
    /// at once, even one frame each; 15 leave three waiting on the window.
    #[test]
    fn eighteen_cancels_go_at_once_under_a_full_opening_load() {
        for (kept, at_once) in [(18, 18), (15, 15)] {
            let mut paced = tiered(60, [kept, 0, 10], Some(50));
            let mut opened = 0;
            while paced.request(RequestClass::OpenReprice, ms(0), ms(0)) == ONE {
                opened += 1;
            }
            assert_eq!(opened, 60 - 10 - kept);
            // The reduces take theirs too: only the cancels' own are left.
            while paced.place(true, ms(0)) == ONE {}
            let mut sent = 0;
            while sent < 18 {
                match paced.cancel(1, ms(1)) {
                    PacerDecision::Allow { orders } => sent += orders,
                    PacerDecision::Defer { until } => {
                        assert_eq!(until, WINDOW);
                        break;
                    }
                    PacerDecision::Drop { .. } => panic!("a cancel was dropped"),
                }
            }
            assert_eq!(sent, at_once);
        }
    }
}
