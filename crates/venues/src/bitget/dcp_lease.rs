//! The engine's lease on the account's dead-man switch.
//!
//! The order-entry worker refreshes the switch from its own thread, so on
//! its own it would keep the orders of an engine that hangs alive forever.
//! With a lease, the worker arms and refreshes the switch only while the
//! engine's loop keeps touching the lease. Once the loop has been silent for
//! the lease's term, refreshes stop, and Bitget cancels every open order of
//! the account when the last countdown runs out.
//!
//! A lease touched again after it expired is renewed. The switch may have
//! fired meanwhile, so the worker arms it again at once, and holds opening
//! orders back until Bitget has confirmed that.
//!
//! The lease also decides whether the worker may disarm the switch as it
//! closes: only once whoever took the position over has said that nothing
//! is left to protect, and never after the lease was revoked.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::Notify;

/// How long a lease lasts without a touch, unless set otherwise. With the
/// 15 s refresh and the 30 s countdown, an engine that hangs has its orders
/// cancelled within 40 s.
pub const DEFAULT_DCP_LEASE_STALE_MS: u64 = 10_000;

/// See the module docs. Shared between the engine, which touches it, and the
/// order-entry worker, which checks it before every `countdown-cancel-all`.
#[derive(Debug)]
pub struct DcpLease {
    /// What the touches are measured from; never leaves the lease.
    epoch: Instant,
    last_touch_ms: AtomicU64,
    max_stale_ms: u64,
    /// How often the lease was renewed after it had expired.
    renewals: AtomicU64,
    renewed: Notify,
    revoked: AtomicBool,
    allow_disarm: AtomicBool,
}

impl Default for DcpLease {
    fn default() -> Self {
        Self::new(Duration::from_millis(DEFAULT_DCP_LEASE_STALE_MS))
    }
}

impl DcpLease {
    /// A lease touched now, that expires `max_stale` after its last touch.
    pub fn new(max_stale: Duration) -> Self {
        Self {
            epoch: Instant::now(),
            last_touch_ms: AtomicU64::new(0),
            max_stale_ms: u64::try_from(max_stale.as_millis()).unwrap_or(u64::MAX),
            renewals: AtomicU64::new(0),
            renewed: Notify::new(),
            revoked: AtomicBool::new(false),
            allow_disarm: AtomicBool::new(false),
        }
    }

    fn ms(&self, at: Instant) -> u64 {
        u64::try_from(at.saturating_duration_since(self.epoch).as_millis()).unwrap_or(u64::MAX)
    }

    fn expired(&self, last_touch_ms: u64, now_ms: u64) -> bool {
        now_ms.saturating_sub(last_touch_ms) >= self.max_stale_ms
    }

    /// The engine is alive at `now`. Cheap enough for every pass of its loop.
    pub fn touch(&self, now: Instant) {
        let now_ms = self.ms(now);
        let last = self.last_touch_ms.load(Ordering::Relaxed);
        if now_ms <= last {
            return;
        }
        let renews = self.expired(last, now_ms);
        if renews {
            // Before the touch that makes the lease valid again, so whoever
            // sees it valid also sees that it had expired.
            self.renewals.fetch_add(1, Ordering::Relaxed);
        }
        self.last_touch_ms.fetch_max(now_ms, Ordering::Release);
        if renews {
            self.renewed.notify_one();
        }
    }

    /// Whether the switch may be armed or refreshed at `now`.
    pub fn is_valid(&self, now: Instant) -> bool {
        self.term(now).is_some()
    }

    /// The term the lease is in at `now`, or `None` while it has expired or
    /// been revoked. A renewal starts a new term: the switch armed in an
    /// earlier one may have fired since.
    pub(crate) fn term(&self, now: Instant) -> Option<u64> {
        if self.revoked.load(Ordering::SeqCst) {
            return None;
        }
        let last = self.last_touch_ms.load(Ordering::Acquire);
        (!self.expired(last, self.ms(now))).then(|| self.renewals.load(Ordering::Relaxed))
    }

    /// Waits for the next renewal, or returns at once for one not waited for
    /// yet.
    pub(crate) async fn renewed(&self) {
        self.renewed.notified().await;
    }

    /// Stop renewing the switch for good, and never disarm it: Bitget
    /// cancels every open order of the account once it runs out. Nothing
    /// undoes this.
    pub fn revoke(&self) {
        self.revoked.store(true, Ordering::SeqCst);
        self.allow_disarm.store(false, Ordering::SeqCst);
    }

    pub fn is_revoked(&self) -> bool {
        self.revoked.load(Ordering::SeqCst)
    }

    /// Let the worker disarm the switch as it closes: the position is
    /// confirmed flat and no order is open. Does nothing once revoked.
    pub fn permit_disarm(&self) {
        if !self.is_revoked() {
            self.allow_disarm.store(true, Ordering::SeqCst);
        }
    }

    /// Whether the worker may disarm the switch. Not until
    /// [`Self::permit_disarm`], and never once revoked.
    pub fn can_disarm(&self) -> bool {
        // `revoked` is read too: a permit racing a revoke loses.
        self.allow_disarm.load(Ordering::SeqCst) && !self.is_revoked()
    }
}

/// In which lease term the worker last armed the dead-man switch, so far as
/// Bitget confirmed it. Without a lease there is one term, 0, for good.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct ArmedTerm {
    armed: Option<u64>,
    /// The term a `countdown-cancel-all` now in flight was sent in.
    arming: Option<u64>,
}

impl ArmedTerm {
    /// The switch was armed in `term`, or in none.
    pub(crate) fn confirmed_in(term: Option<u64>) -> Self {
        Self {
            armed: term,
            arming: None,
        }
    }

    /// A `countdown-cancel-all` is leaving in `term`.
    pub(crate) fn sent_in(&mut self, term: u64) {
        self.arming = Some(term);
    }

    /// Bitget confirmed the one in flight.
    pub(crate) fn confirmed(&mut self) {
        self.armed = self.arming.take();
    }

    /// Whether the switch guards an order opened in `term`, the term the
    /// lease is in now, if it is in any.
    pub(crate) fn guards(&self, term: Option<u64>) -> bool {
        term.is_some() && self.armed == term
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ms(n: u64) -> Duration {
        Duration::from_millis(n)
    }

    #[test]
    fn a_lease_expires_without_touches_and_each_renewal_starts_a_term() {
        let lease = DcpLease::default();
        let start = lease.epoch;
        assert_eq!(lease.term(start), Some(0));
        assert!(lease.is_valid(start + ms(9_999)));
        assert!(!lease.is_valid(start + ms(10_000)));
        // Touched in time: the same term goes on.
        lease.touch(start + ms(9_000));
        assert_eq!(lease.term(start + ms(18_999)), Some(0));
        assert_eq!(lease.term(start + ms(19_000)), None);
        // Touched after it expired: valid again, in a new term, even for a
        // worker that never looked while it was expired.
        lease.touch(start + ms(19_000));
        assert_eq!(lease.term(start + ms(19_000)), Some(1));
        lease.touch(start + ms(60_000));
        assert_eq!(lease.term(start + ms(60_001)), Some(2));
        // An older time never takes a touch back.
        lease.touch(start + ms(30_000));
        assert_eq!(lease.term(start + ms(69_999)), Some(2));
    }

    #[test]
    fn a_disarm_needs_a_permit_and_a_revoke_is_final() {
        let lease = DcpLease::default();
        let now = lease.epoch;
        assert!(!lease.can_disarm(), "a new lease forbids the disarm");
        lease.permit_disarm();
        assert!(lease.can_disarm());
        lease.revoke();
        assert!(!lease.can_disarm());
        lease.permit_disarm();
        assert!(
            !lease.can_disarm(),
            "a permit after the revoke does nothing"
        );
        lease.touch(now + ms(1));
        assert!(!lease.is_valid(now + ms(1)), "nor does a touch");
        assert!(lease.is_revoked());
    }

    /// Every history of up to 7 steps: the engine touching or hanging, the
    /// worker calling and being answered or not, and a revoke. The worker does
    /// as it does in the session: it calls only in a term, and lets an opening
    /// go only if the switch guards it.
    #[test]
    fn no_short_history_arms_for_a_hung_engine_or_opens_unguarded() {
        const STEPS: [&str; 7] = [
            "touch",
            "4 s pass",
            "11 s pass",
            "call",
            "confirmed",
            "lost",
            "revoke",
        ];
        const DEPTH: u32 = 7;
        let mut opened = 0_u64;
        let mut held = 0_u64;
        for history in 0..(STEPS.len() as u64).pow(DEPTH) {
            let lease = DcpLease::default();
            let mut gate = ArmedTerm::default();
            let mut now = lease.epoch;
            let mut touched = now;
            // When the engine last resumed after its lease had run out.
            let mut resumed = now;
            let mut revoked = false;
            let mut in_flight = None;
            // When the last call Bitget confirmed was sent.
            let mut armed_at = None;
            let mut rest = history;
            for _ in 0..DEPTH {
                let step = STEPS[(rest % STEPS.len() as u64) as usize];
                rest /= STEPS.len() as u64;
                match step {
                    "touch" => {
                        if now - touched >= ms(DEFAULT_DCP_LEASE_STALE_MS) {
                            resumed = now;
                        }
                        touched = now;
                        lease.touch(now);
                    }
                    "4 s pass" => now += ms(4_000),
                    "11 s pass" => now += ms(11_000),
                    "call" => {
                        if let (Some(term), None) = (lease.term(now), in_flight) {
                            assert!(!revoked, "{history}: armed after the revoke");
                            assert!(
                                now - touched < ms(DEFAULT_DCP_LEASE_STALE_MS),
                                "{history}: armed for an engine silent since {:?}",
                                now - touched
                            );
                            gate.sent_in(term);
                            in_flight = Some(now);
                        }
                    }
                    "confirmed" => {
                        if let Some(at) = in_flight.take() {
                            gate.confirmed();
                            armed_at = Some(at);
                        }
                    }
                    // A lost call drops the connection; recovery starts over.
                    "lost" => {
                        if in_flight.take().is_some() {
                            gate = ArmedTerm::confirmed_in(None);
                            armed_at = None;
                        }
                    }
                    _ => {
                        lease.revoke();
                        revoked = true;
                    }
                }
                if gate.guards(lease.term(now)) {
                    opened += 1;
                    let at = armed_at.expect("an opening with the switch never armed");
                    assert!(
                        !revoked && at >= resumed && now - touched < ms(10_000),
                        "{history}: opened with the switch armed before the engine resumed"
                    );
                } else {
                    held += 1;
                }
            }
        }
        assert!(
            opened > 10_000 && held > 10_000,
            "opened {opened}, held {held}"
        );
    }
}
