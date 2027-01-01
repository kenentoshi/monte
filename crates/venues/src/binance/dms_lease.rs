//! The lease a USD-M session holds on Binance's dead-man switch
//! (`POST /fapi/v1/countdownCancelAll`), without I/O: times are passed in.
//!
//! Binance cancels every open order on the symbol once the countdown runs
//! out. Each request restarts it, and `countdownTime=0` stops it. The lease
//! says how long the orders are known to be guarded, and so when an order may
//! be opened, when to renew, when to pull the orders ourselves, and when the
//! switch may be stopped:
//!
//! - A term runs from when its request was **sent**, never from when the
//!   answer came: the countdown started somewhere in between, so the send is
//!   the only time that cannot overstate it. A late or reordered answer can
//!   therefore never lengthen the lease.
//! - A lease that ran out stays out. Binance may or may not have cancelled the
//!   orders, so the session has to read orders, fills, and position
//!   ([`DmsLease::reconciled`]) before the switch is armed again.
//! - The switch is stopped only once the book is known to be empty, with no
//!   order whose fate is unknown. Otherwise it is left to run out.
//! - Losing the account-and-symbol lock, or seeing an order of another
//!   instance, revokes the lease for good.
//!
//! The switch cancels resting orders. It does nothing for a position, and
//! nothing about an IOC that has already filled.

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::{Read, Write};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

pub const DEFAULT_DMS_COUNTDOWN: Duration = Duration::from_secs(30);
pub const DEFAULT_DMS_REFRESH: Duration = Duration::from_secs(10);
/// With less than this left, a missed renewal stops new resting orders.
const OPEN_FLOOR: Duration = Duration::from_secs(20);
/// With less than this left, the session cancels its orders itself.
const SWEEP_FLOOR: Duration = Duration::from_secs(10);
/// The longest countdown accepted: how long orders may outlive the process.
const MAX_COUNTDOWN: Duration = Duration::from_secs(120);

/// How long the switch counts down, how often it is renewed, and what happens
/// as it runs low.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DmsTiming {
    countdown: Duration,
    refresh: Duration,
    open_floor: Duration,
    sweep_floor: Duration,
}

impl Default for DmsTiming {
    fn default() -> Self {
        Self {
            countdown: DEFAULT_DMS_COUNTDOWN,
            refresh: DEFAULT_DMS_REFRESH,
            open_floor: OPEN_FLOOR,
            sweep_floor: SWEEP_FLOOR,
        }
    }
}

impl DmsTiming {
    /// A countdown renewed every `refresh`. A renewal has to be due while
    /// opening is still allowed, or quoting would stop before each one.
    pub fn new(countdown: Duration, refresh: Duration) -> Result<Self, String> {
        if refresh < Duration::from_secs(1) {
            return Err(format!("dead-man switch refresh {refresh:?} is under 1 s"));
        }
        if countdown > MAX_COUNTDOWN {
            return Err(format!(
                "dead-man switch countdown {countdown:?} is over {MAX_COUNTDOWN:?}"
            ));
        }
        if countdown < refresh + OPEN_FLOOR {
            return Err(format!(
                "dead-man switch countdown {countdown:?} must exceed its refresh {refresh:?} by \
                 at least {OPEN_FLOOR:?}"
            ));
        }
        Ok(Self {
            countdown,
            refresh,
            ..Self::default()
        })
    }

    /// Every time divided by `divisor`, so a test need not wait for real ones.
    #[cfg(test)]
    pub(crate) fn scaled_down(self, divisor: u32) -> Self {
        Self {
            countdown: self.countdown / divisor,
            refresh: self.refresh / divisor,
            open_floor: self.open_floor / divisor,
            sweep_floor: self.sweep_floor / divisor,
        }
    }

    pub(crate) fn countdown_ms(&self) -> u64 {
        u64::try_from(self.countdown.as_millis()).unwrap_or(u64::MAX)
    }

    /// How long one countdown request may take before it counts as failed.
    pub(crate) fn request_timeout(&self) -> Duration {
        self.refresh / 5
    }

    /// How soon a failed renewal, sweep, or close is tried again.
    pub(crate) fn retry(&self) -> Duration {
        self.refresh / 10
    }

    /// How long past its due time a renewal may be sent and confirmed before
    /// it counts as missed for opening orders. It is due just as the lease
    /// reaches the floor, so without this each one would stop quoting until
    /// the session next looks at the lease, and then for a round trip.
    fn on_time(&self) -> Duration {
        self.open_floor / 20
    }

    /// How often the session looks at the lease: often enough that a renewal
    /// leaves with most of [`Self::on_time`] left for its round trip.
    pub(crate) fn tick(&self) -> Duration {
        (self.refresh / 40).min(self.on_time() / 4)
    }

    /// How long after its last send an order Binance does not know may still
    /// arrive: past the 5 s `recvWindow`, Binance refuses it.
    pub(crate) fn late_arrival(&self) -> Duration {
        self.open_floor * 3 / 10
    }

    /// How long closing may take before the switch is left to run out: longer
    /// than [`Self::late_arrival`], so an order in doubt can be settled.
    pub(crate) fn close_limit(&self) -> Duration {
        self.open_floor / 2
    }
}

/// One confirmed countdown: when its request was sent, and until when it is
/// known to run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ArmedTerm {
    sent_at: Instant,
    expires_at: Instant,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DmsState {
    /// No countdown runs, as far as this session knows.
    Disarmed,
    /// The first countdown was sent and is not confirmed.
    Arming,
    Armed {
        term: ArmedTerm,
    },
    /// A renewal is on its way; `term` still guards the orders.
    Refreshing {
        term: ArmedTerm,
    },
    /// The last confirmed term ran out. Binance may have cancelled the orders.
    Expired,
    /// `countdownTime=0` was sent and is not confirmed.
    Disarming,
    /// Another instance may own this market. Final.
    Revoked,
}

/// A countdown request on its way, to be answered with
/// [`DmsLease::confirm`] or [`DmsLease::fail`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct CountdownRequest {
    seq: u64,
}

/// What is known of the orders on the book as the session closes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct BookCheck {
    /// Orders Binance lists as open on the symbol.
    pub(crate) open: usize,
    /// Orders sent whose fate is not known.
    pub(crate) unknown: usize,
}

/// See the module docs.
#[derive(Debug)]
pub(crate) struct DmsLease {
    timing: DmsTiming,
    state: DmsState,
    next_seq: u64,
    /// When each unanswered request was sent.
    outstanding: BTreeMap<u64, Instant>,
    /// A renewal failed since the last one confirmed.
    missed: bool,
    retry_at: Option<Instant>,
    /// Cleared once the switch is stopped or left to run out.
    renewing: bool,
    revoked_because: Option<String>,
}

impl DmsLease {
    pub(crate) fn new(timing: DmsTiming) -> Self {
        Self {
            timing,
            state: DmsState::Disarmed,
            next_seq: 0,
            outstanding: BTreeMap::new(),
            missed: false,
            retry_at: None,
            renewing: true,
            revoked_because: None,
        }
    }

    pub(crate) fn state(&self) -> DmsState {
        self.state
    }

    fn term(&self) -> Option<ArmedTerm> {
        match self.state {
            DmsState::Armed { term } | DmsState::Refreshing { term } => Some(term),
            _ => None,
        }
    }

    /// How much longer the orders are known to be guarded; `None` when they
    /// are not.
    pub(crate) fn remaining(&self, now: Instant) -> Option<Duration> {
        self.term()?
            .expires_at
            .checked_duration_since(now)
            .filter(|left| !left.is_zero())
    }

    /// Move to `Expired` if the last confirmed term has run out.
    pub(crate) fn expire(&mut self, now: Instant) {
        if self.term().is_some_and(|term| now >= term.expires_at) {
            self.state = DmsState::Expired;
        }
    }

    /// Why an order that adds risk may not be sent at `now`, or `None` if it
    /// may. An IOC leaves nothing for the switch to guard, so it is refused
    /// only while the lease is not in force at all.
    pub(crate) fn refuses_opening(&self, now: Instant, ioc: bool) -> Option<String> {
        let Some(left) = self.remaining(now) else {
            return Some(format!(
                "the dead-man switch is not armed ({:?})",
                self.state
            ));
        };
        if ioc || left >= self.timing.open_floor {
            return None;
        }
        // Due and not sent yet, or on its way. Once one failed there is no
        // such allowance.
        let on_time = !self.missed && left + self.timing.on_time() >= self.timing.open_floor;
        (!on_time)
            .then(|| format!("the dead-man switch has {left:?} left and its renewal is overdue"))
    }

    /// From when the session must cancel its own orders, or `None` while no
    /// term is in force.
    pub(crate) fn sweep_at(&self) -> Option<Instant> {
        self.term()
            .map(|term| term.expires_at - self.timing.sweep_floor)
    }

    /// When the next countdown request is due, or `None` if none is to be
    /// sent in this state.
    pub(crate) fn next_renewal(&self, now: Instant) -> Option<Instant> {
        if !self.renewing || !self.outstanding.is_empty() {
            return None;
        }
        match self.state {
            DmsState::Disarmed => Some(self.retry_at.unwrap_or(now)),
            DmsState::Armed { term } => {
                Some(self.retry_at.unwrap_or(term.sent_at + self.timing.refresh))
            }
            _ => None,
        }
    }

    /// A countdown request leaves at `now`. `None` where the switch may not be
    /// armed or renewed: after it ran out, while it is being stopped, and once
    /// revoked.
    pub(crate) fn begin(&mut self, now: Instant) -> Option<CountdownRequest> {
        self.expire(now);
        self.state = match self.state {
            _ if !self.renewing => return None,
            DmsState::Disarmed | DmsState::Arming => DmsState::Arming,
            DmsState::Armed { term } | DmsState::Refreshing { term } => {
                DmsState::Refreshing { term }
            }
            DmsState::Expired | DmsState::Disarming | DmsState::Revoked => return None,
        };
        let seq = self.next_seq;
        self.next_seq += 1;
        self.outstanding.insert(seq, now);
        Some(CountdownRequest { seq })
    }

    /// Binance confirmed `request`, and the answer arrived at `now`.
    pub(crate) fn confirm(&mut self, request: CountdownRequest, now: Instant) {
        let Some(sent_at) = self.outstanding.remove(&request.seq) else {
            return;
        };
        self.expire(now);
        let answered = ArmedTerm {
            sent_at,
            expires_at: sent_at + self.timing.countdown,
        };
        let held = match self.state {
            DmsState::Arming => None,
            DmsState::Armed { term } | DmsState::Refreshing { term } => Some(term),
            // An answer that comes once the lease ran out does not bring it
            // back: the orders may have been cancelled before it.
            _ => return,
        };
        match held {
            // An older request answered last proves nothing newer.
            Some(term) if answered.sent_at <= term.sent_at => self.settle(Some(term)),
            _ if answered.expires_at <= now => self.settle(held),
            _ => {
                self.missed = false;
                self.retry_at = None;
                self.settle(Some(answered));
            }
        }
    }

    /// `request` was refused, timed out, or could not be sent.
    pub(crate) fn fail(&mut self, request: CountdownRequest, now: Instant) {
        if self.outstanding.remove(&request.seq).is_none() {
            return;
        }
        self.expire(now);
        if !matches!(
            self.state,
            DmsState::Arming | DmsState::Armed { .. } | DmsState::Refreshing { .. }
        ) {
            return;
        }
        self.missed = true;
        self.retry_at = Some(now + self.timing.retry());
        self.settle(self.term());
    }

    /// The state with `term` held, given what is still on its way.
    fn settle(&mut self, term: Option<ArmedTerm>) {
        let waiting = !self.outstanding.is_empty();
        self.state = match (term, waiting) {
            (Some(term), true) => DmsState::Refreshing { term },
            (Some(term), false) => DmsState::Armed { term },
            (None, true) => DmsState::Arming,
            (None, false) => DmsState::Disarmed,
        };
    }

    /// Orders, fills, and position were read after the lease ran out and all
    /// agree: the switch may be armed afresh.
    pub(crate) fn reconciled(&mut self) {
        if self.state == DmsState::Expired {
            self.outstanding.clear();
            self.missed = false;
            self.retry_at = None;
            self.state = DmsState::Disarmed;
        }
    }

    /// Another instance may own this market. Final: never armed, renewed, or
    /// stopped again.
    pub(crate) fn revoke(&mut self, because: impl Into<String>) {
        if self.state != DmsState::Revoked {
            self.state = DmsState::Revoked;
            self.renewing = false;
            self.outstanding.clear();
            self.revoked_because = Some(because.into());
        }
    }

    pub(crate) fn revoked(&self) -> Option<&str> {
        self.revoked_because.as_deref()
    }

    /// Whether `countdownTime=0` may be sent now, and if so record that it is
    /// being sent. Refused with an order still open or its fate unknown, with
    /// a renewal on its way that could land after it, and once revoked.
    pub(crate) fn begin_disarm(&mut self, book: BookCheck, now: Instant) -> bool {
        self.expire(now);
        if book
            != (BookCheck {
                open: 0,
                unknown: 0,
            })
            || !self.outstanding.is_empty()
        {
            return false;
        }
        if !matches!(self.state, DmsState::Armed { .. }) {
            return false;
        }
        self.renewing = false;
        self.state = DmsState::Disarming;
        true
    }

    /// Binance confirmed that the countdown was stopped.
    pub(crate) fn disarmed(&mut self) {
        if self.state == DmsState::Disarming {
            self.state = DmsState::Disarmed;
        }
    }

    /// Send no more countdowns: the one running cancels whatever is left.
    pub(crate) fn let_run_out(&mut self) {
        self.renewing = false;
    }
}

/// The exclusive claim on one account's market that the lease depends on: two
/// instances would renew each other's countdown and cancel each other's orders.
#[derive(Debug)]
pub(crate) struct DmsLock {
    file: File,
    path: PathBuf,
}

impl DmsLock {
    /// Claim `symbol` of `account` until the lock is dropped, refusing if
    /// another instance holds it.
    pub(crate) fn acquire(dir: &Path, account: &str, symbol: &str) -> Result<Self, String> {
        for (name, text) in [("account", account), ("symbol", symbol)] {
            if text.is_empty() || !text.chars().all(|c| c.is_alphanumeric() || c == '-') {
                return Err(format!("dead-man switch lock: invalid {name} {text:?}"));
            }
        }
        let path = dir.join(format!("binance-dms-{account}-{symbol}"));
        let failed =
            |error: std::io::Error| format!("dead-man switch lock {}: {error}", path.display());
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW)
            .open(&path)
            .map_err(failed)?;
        match file.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => {
                let mut holder = String::new();
                let _ = (&mut file).take(256).read_to_string(&mut holder);
                return Err(format!(
                    "another instance already trades {symbol} on this account ({}); two would \
                     renew each other's dead-man switch",
                    holder.trim()
                ));
            }
            Err(TryLockError::Error(error)) => return Err(failed(error)),
        }
        file.set_len(0).map_err(failed)?;
        writeln!(file, "pid {}", std::process::id()).map_err(failed)?;
        let lock = Self { file, path };
        if !lock.still_held() {
            return Err(format!(
                "dead-man switch lock {} was replaced while it was taken",
                lock.path.display()
            ));
        }
        Ok(lock)
    }

    /// Whether the locked file is still the one at the path. If it was removed
    /// or replaced, another instance can lock the new one.
    pub(crate) fn still_held(&self) -> bool {
        let (Ok(ours), Ok(there)) = (self.file.metadata(), fs::symlink_metadata(&self.path)) else {
            return false;
        };
        (ours.dev(), ours.ino()) == (there.dev(), there.ino())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    const CLEAR: BookCheck = BookCheck {
        open: 0,
        unknown: 0,
    };

    fn s(secs: f64) -> Duration {
        Duration::from_secs_f64(secs)
    }

    fn armed(t0: Instant) -> DmsLease {
        let mut lease = DmsLease::new(DmsTiming::default());
        let request = lease.begin(t0).unwrap();
        lease.confirm(request, t0 + s(0.05));
        assert!(matches!(lease.state(), DmsState::Armed { .. }));
        lease
    }

    #[test]
    fn nothing_opens_until_the_switch_is_confirmed() {
        let t0 = Instant::now();
        let mut lease = DmsLease::new(DmsTiming::default());
        for ioc in [false, true] {
            assert!(lease.refuses_opening(t0, ioc).is_some());
        }
        let request = lease.begin(t0).unwrap();
        assert_eq!(lease.state(), DmsState::Arming);
        for ioc in [false, true] {
            assert!(lease.refuses_opening(t0, ioc).is_some());
        }
        // Refused: still nothing guards an order, and it is tried again.
        lease.fail(request, t0 + s(0.1));
        assert_eq!(lease.state(), DmsState::Disarmed);
        assert!(lease.refuses_opening(t0 + s(0.1), false).is_some());
        assert_eq!(lease.next_renewal(t0 + s(0.1)), Some(t0 + s(1.1)));

        let request = lease.begin(t0 + s(1.1)).unwrap();
        lease.confirm(request, t0 + s(1.2));
        assert_eq!(lease.refuses_opening(t0 + s(1.2), false), None);
        assert_eq!(lease.remaining(t0 + s(1.2)), Some(s(29.9)));
    }

    #[test]
    fn a_term_runs_from_the_send_however_late_the_answer() {
        let t0 = Instant::now();
        let mut lease = armed(t0);
        let renewal = lease.begin(t0 + s(10.0)).unwrap();
        lease.confirm(renewal, t0 + s(19.0));
        assert_eq!(lease.remaining(t0 + s(19.0)), Some(s(21.0)));
        lease.expire(t0 + s(40.0));
        assert_eq!(lease.state(), DmsState::Expired);
    }

    #[test]
    fn an_older_answer_arriving_last_changes_nothing() {
        let t0 = Instant::now();
        let mut lease = armed(t0);
        let old = lease.begin(t0 + s(10.0)).unwrap();
        let new = lease.begin(t0 + s(12.0)).unwrap();
        lease.confirm(new, t0 + s(12.1));
        assert_eq!(lease.remaining(t0 + s(12.1)), Some(s(29.9)));
        assert!(matches!(lease.state(), DmsState::Refreshing { .. }));
        lease.confirm(old, t0 + s(25.0));
        assert_eq!(lease.remaining(t0 + s(25.0)), Some(s(17.0)));
        assert!(matches!(lease.state(), DmsState::Armed { .. }));
        // An answer is only ever counted once.
        lease.confirm(old, t0 + s(26.0));
        assert_eq!(lease.remaining(t0 + s(26.0)), Some(s(16.0)));
    }

    #[test]
    fn an_answer_after_the_lease_ran_out_does_not_bring_it_back() {
        let t0 = Instant::now();
        let mut lease = armed(t0);
        let renewal = lease.begin(t0 + s(25.0)).unwrap();
        lease.confirm(renewal, t0 + s(30.0));
        assert_eq!(lease.state(), DmsState::Expired);
        assert!(lease.refuses_opening(t0 + s(30.0), true).is_some());
        // Nor can it be armed again before the account was read.
        assert_eq!(lease.next_renewal(t0 + s(31.0)), None);
        assert_eq!(lease.begin(t0 + s(31.0)), None);
        lease.reconciled();
        assert_eq!(lease.state(), DmsState::Disarmed);
        assert!(lease.begin(t0 + s(32.0)).is_some());
    }

    #[test]
    fn an_answer_older_than_its_own_countdown_arms_nothing() {
        let t0 = Instant::now();
        let mut lease = DmsLease::new(DmsTiming::default());
        let request = lease.begin(t0).unwrap();
        lease.confirm(request, t0 + s(30.0));
        assert_eq!(lease.state(), DmsState::Disarmed);
    }

    #[test]
    fn a_renewal_on_time_does_not_stop_quoting() {
        let t0 = Instant::now();
        let mut lease = armed(t0);
        assert_eq!(lease.next_renewal(t0), Some(t0 + s(10.0)));
        let _renewal = lease.begin(t0 + s(10.0)).unwrap();
        assert_eq!(lease.refuses_opening(t0 + s(10.9), false), None);
        // Overdue: resting orders stop, an IOC still goes.
        assert!(lease.refuses_opening(t0 + s(11.1), false).is_some());
        assert_eq!(lease.refuses_opening(t0 + s(11.1), true), None);
    }

    /// The session looks at the lease only every so often, so a renewal leaves
    /// a little after it is due. That must not stop quoting, wherever the
    /// looks fall.
    #[test]
    fn a_renewal_due_but_not_sent_yet_does_not_stop_quoting() {
        let timing = DmsTiming::default();
        assert_eq!(timing.tick(), s(0.25));
        let t0 = Instant::now();
        let lease = armed(t0);
        for at in [10.0, 10.05, 10.25, 11.0] {
            assert!(matches!(lease.state(), DmsState::Armed { .. }));
            assert_eq!(lease.refuses_opening(t0 + s(at), false), None, "{at}");
        }
        // Never sent at all is overdue like one that is not answered.
        assert!(lease.refuses_opening(t0 + s(11.05), false).is_some());
        assert_eq!(lease.refuses_opening(t0 + s(11.05), true), None);

        for first_look in [0.001, 0.05, 0.125, 0.249, 0.25] {
            for round_trip in [0.0, 0.1, 0.7] {
                let mut lease = armed(t0);
                let mut look = t0 + s(first_look);
                let mut on_its_way = None;
                let mut renewals = 0;
                for step in 0..6_000 {
                    let now = t0 + s(0.05) + s(0.01) * step;
                    if let Some((request, answered)) = on_its_way
                        && now >= answered
                    {
                        lease.confirm(request, answered);
                        on_its_way = None;
                        look = answered + timing.tick();
                        renewals += 1;
                    }
                    while on_its_way.is_none() && look <= now {
                        if lease.next_renewal(look).is_some_and(|due| due <= look) {
                            let request = lease.begin(look).unwrap();
                            on_its_way = Some((request, look + s(round_trip)));
                        }
                        look += timing.tick();
                    }
                    let refused = lease.refuses_opening(now, false);
                    assert_eq!(
                        refused,
                        None,
                        "{:?} in, {first_look} {round_trip}",
                        now - t0
                    );
                }
                assert!(renewals >= 5, "{renewals}");
            }
        }
    }

    /// The time allowed for a renewal to be late ends with the first failure,
    /// and never reaches the sweep.
    #[test]
    fn a_renewal_that_fails_or_hangs_gets_no_further_allowance() {
        let t0 = Instant::now();
        let mut lease = armed(t0);
        let renewal = lease.begin(t0 + s(10.2)).unwrap();
        assert_eq!(lease.refuses_opening(t0 + s(10.3), false), None);
        lease.fail(renewal, t0 + s(10.3));
        assert!(matches!(lease.state(), DmsState::Armed { .. }));
        assert!(lease.refuses_opening(t0 + s(10.3), false).is_some());
        assert_eq!(lease.sweep_at(), Some(t0 + s(20.0)));

        let mut lease = armed(t0);
        let _hangs = lease.begin(t0 + s(10.2)).unwrap();
        assert!(lease.refuses_opening(t0 + s(11.05), false).is_some());
        assert_eq!(lease.sweep_at(), Some(t0 + s(20.0)));
    }

    #[test]
    fn a_failed_renewal_stops_quoting_below_twenty_seconds_and_sweeps_below_ten() {
        let t0 = Instant::now();
        let mut lease = armed(t0);
        let renewal = lease.begin(t0 + s(9.0)).unwrap();
        lease.fail(renewal, t0 + s(9.5));
        assert_eq!(lease.next_renewal(t0 + s(9.5)), Some(t0 + s(10.5)));
        assert_eq!(lease.refuses_opening(t0 + s(10.0), false), None);
        assert!(lease.refuses_opening(t0 + s(10.1), false).is_some());
        // The retry is not "on its way" for the first time.
        let retry = lease.begin(t0 + s(10.5)).unwrap();
        assert!(lease.refuses_opening(t0 + s(10.6), false).is_some());
        assert_eq!(lease.sweep_at(), Some(t0 + s(20.0)));
        // One that gets through lifts both.
        lease.confirm(retry, t0 + s(10.7));
        assert_eq!(lease.refuses_opening(t0 + s(10.7), false), None);
        assert_eq!(lease.sweep_at(), Some(t0 + s(30.5)));
    }

    #[test]
    fn the_switch_is_stopped_only_with_nothing_open_and_nothing_unknown() {
        let t0 = Instant::now();
        let mut lease = armed(t0);
        for book in [
            BookCheck {
                open: 1,
                unknown: 0,
            },
            BookCheck {
                open: 0,
                unknown: 1,
            },
        ] {
            assert!(!lease.begin_disarm(book, t0 + s(1.0)));
            assert!(matches!(lease.state(), DmsState::Armed { .. }));
        }
        // A renewal still on its way could start the countdown again.
        let renewal = lease.begin(t0 + s(2.0)).unwrap();
        assert!(!lease.begin_disarm(CLEAR, t0 + s(2.0)));
        lease.confirm(renewal, t0 + s(2.1));
        assert!(lease.begin_disarm(CLEAR, t0 + s(2.2)));
        assert_eq!(lease.state(), DmsState::Disarming);
        assert_eq!(lease.begin(t0 + s(2.3)), None);
        lease.disarmed();
        assert_eq!(lease.state(), DmsState::Disarmed);
        assert_eq!(lease.next_renewal(t0 + s(60.0)), None);
        assert_eq!(lease.begin(t0 + s(60.0)), None);
    }

    #[test]
    fn a_revoked_lease_is_final() {
        let t0 = Instant::now();
        let mut lease = armed(t0);
        let renewal = lease.begin(t0 + s(10.0)).unwrap();
        lease.revoke("lock lost");
        lease.revoke("again");
        assert_eq!(lease.revoked(), Some("lock lost"));
        lease.confirm(renewal, t0 + s(10.1));
        lease.reconciled();
        assert_eq!(lease.state(), DmsState::Revoked);
        assert_eq!(lease.begin(t0 + s(11.0)), None);
        assert!(!lease.begin_disarm(CLEAR, t0 + s(11.0)));
        assert!(lease.refuses_opening(t0 + s(11.0), true).is_some());
    }

    #[test]
    fn timing_keeps_renewals_ahead_of_the_floor() {
        assert_eq!(
            DmsTiming::new(DEFAULT_DMS_COUNTDOWN, DEFAULT_DMS_REFRESH),
            Ok(DmsTiming::default())
        );
        assert!(DmsTiming::new(s(29.0), s(10.0)).is_err());
        assert!(DmsTiming::new(s(30.0), s(0.5)).is_err());
        assert!(DmsTiming::new(s(121.0), s(10.0)).is_err());
        // However rare the renewals, the session looks often enough to send
        // one on time.
        let rare = DmsTiming::new(s(120.0), s(100.0)).unwrap();
        assert_eq!(rare.tick(), s(0.25));
    }

    fn lock_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("monte-dms-{}-{name}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn a_second_instance_on_the_same_market_is_refused() {
        let dir = lock_dir("second");
        let first = DmsLock::acquire(&dir, "42", "BTCUSDT").unwrap();
        let refused = DmsLock::acquire(&dir, "42", "BTCUSDT").unwrap_err();
        assert!(refused.contains("another instance"), "{refused}");
        // Another symbol, or another account, is another lock.
        DmsLock::acquire(&dir, "42", "ETHUSDT").unwrap();
        DmsLock::acquire(&dir, "43", "BTCUSDT").unwrap();
        drop(first);
        DmsLock::acquire(&dir, "42", "BTCUSDT").unwrap();
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn a_replaced_or_removed_lock_file_is_noticed() {
        let dir = lock_dir("replaced");
        let lock = DmsLock::acquire(&dir, "42", "BTCUSDT").unwrap();
        assert!(lock.still_held());
        fs::remove_file(&lock.path).unwrap();
        assert!(!lock.still_held());
        let _taken = DmsLock::acquire(&dir, "42", "BTCUSDT").unwrap();
        assert!(!lock.still_held());
        assert!(DmsLock::acquire(&dir, "../42", "BTCUSDT").is_err());
        fs::remove_dir_all(dir).unwrap();
    }

    #[derive(Clone, Copy, Debug)]
    enum Step {
        Wait(u8),
        Send,
        /// The request at this place among those on their way reaches Binance.
        Reach(u8),
        /// The answer to one that did comes back.
        Answer(u8),
        Lose(u8),
        Reconcile,
    }

    fn step() -> impl Strategy<Value = Step> {
        prop_oneof![
            4 => (1u8..12).prop_map(Step::Wait),
            3 => Just(Step::Send),
            3 => any::<u8>().prop_map(Step::Reach),
            3 => any::<u8>().prop_map(Step::Answer),
            1 => any::<u8>().prop_map(Step::Lose),
            1 => Just(Step::Reconcile),
        ]
    }

    proptest! {
        /// Whatever order requests and answers arrive in, the lease never
        /// says an order is guarded for longer than Binance's countdown runs,
        /// nor across a time Binance may have cancelled everything.
        #[test]
        fn the_lease_never_outlasts_the_countdown(steps in prop::collection::vec(step(), 1..60)) {
            let t0 = Instant::now();
            let countdown = DEFAULT_DMS_COUNTDOWN;
            let mut now = t0;
            let mut lease = DmsLease::new(DmsTiming::default());
            let mut travelling: Vec<CountdownRequest> = Vec::new();
            let mut answered: Vec<CountdownRequest> = Vec::new();
            // When Binance's countdown runs out, and whether it did since the
            // account was last read.
            let mut fires_at: Option<Instant> = None;
            let mut fired = false;
            for step in steps {
                match step {
                    Step::Wait(secs) => {
                        now += Duration::from_secs(u64::from(secs));
                        if fires_at.is_some_and(|at| now >= at) {
                            fires_at = None;
                            fired = true;
                        }
                        lease.expire(now);
                    }
                    Step::Send => {
                        if let Some(request) = lease.begin(now) {
                            travelling.push(request);
                        }
                    }
                    Step::Reach(at) if !travelling.is_empty() => {
                        answered.push(travelling.remove(usize::from(at) % travelling.len()));
                        fires_at = Some(now + countdown);
                    }
                    Step::Answer(at) if !answered.is_empty() => {
                        lease.confirm(answered.remove(usize::from(at) % answered.len()), now);
                    }
                    Step::Lose(at) if !answered.is_empty() => {
                        lease.fail(answered.remove(usize::from(at) % answered.len()), now);
                    }
                    Step::Reconcile => {
                        if lease.state() == DmsState::Expired {
                            fired = false;
                            travelling.clear();
                            answered.clear();
                            fires_at = None;
                        }
                        lease.reconciled();
                    }
                    _ => {}
                }
                if matches!(lease.state(), DmsState::Disarmed | DmsState::Arming) {
                    // Nothing is open yet for a countdown to have cancelled.
                    fired = false;
                }
                if let Some(left) = lease.remaining(now) {
                    let runs = fires_at.map(|at| at - now);
                    prop_assert!(runs.is_some_and(|runs| left <= runs), "{left:?} > {runs:?}");
                    prop_assert!(!fired);
                }
                if lease.refuses_opening(now, true).is_none() {
                    prop_assert!(lease.remaining(now).is_some());
                }
                if lease.refuses_opening(now, false).is_none() {
                    let left = lease.remaining(now).unwrap();
                    prop_assert!(left >= OPEN_FLOOR || (!lease.missed && left >= s(19.0)));
                }
            }
        }
    }
}
