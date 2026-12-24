//! The live gate of a USD-M session: what has to hold before it opens an order,
//! and the work that keeps it so while the session trades.
//!
//! [`Gate::keep`] runs beside the session for as long as it lives, through
//! reconnects and the close as well. It renews the dead-man switch for as long
//! as the engine's loop is alive, cancels the orders itself when a renewal is
//! long overdue, rereads the market's rules, and prices commissions paid in a
//! third asset. The session asks [`Gate::admit`] before each order; cancels are
//! never asked about, and an order that may only reduce the position is held
//! back by nothing but the order limit.
//!
//! The session has its own thread, which would keep the orders of an engine
//! that hangs alive forever. So the engine's loop touches a [`DcpLease`], and
//! while that has lapsed the switch is not renewed: the gate cancels the orders
//! as the countdown runs low, and Binance does when it runs out.

use super::BinanceLiveConfig;
use super::rest::{MarketRules, Rest};
use crate::binance::Category;
use crate::binance::dms_lease::{BookCheck, DmsLease, DmsLock, DmsState, DmsTiming};
use crate::binance::fee_gate::{FeeRates, FeeWatch};
use crate::binance::limiter::{BinanceLimiter, OrderClass};
use crate::bitget::DcpLease;
use crate::live_session::within;
use monte_core::{OrderType, TimeInForce};
use monte_execution::{RejectReason, SubmitOrderRequest};
use serde_json::Value;
use std::cell::{Cell, RefCell};
use std::collections::HashSet;
use std::path::PathBuf;
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::time::sleep;

/// How many times startup tries to arm the dead-man switch.
const ARM_ATTEMPTS: usize = 3;
/// How long one read of the rules or of a price may take.
const READ_TIMEOUT: Duration = Duration::from_secs(15);

/// What a USD-M session must satisfy to trade live, checked at startup and for
/// as long as it runs.
#[derive(Clone, Debug)]
pub struct BinanceLiveGate {
    /// The commission rates the strategy was priced with.
    pub fees: FeeRates,
    pub dms: DmsTiming,
    /// Where the lock on this account's market is kept. It must exist, and be
    /// the same for every process that may trade the account.
    pub lock_dir: PathBuf,
    /// Names the account in the lock: letters, digits, and `-`.
    pub lock_account: String,
    /// The account API that tells a portfolio-margin account from a classic
    /// one. `None` where there is none to ask, as on testnet.
    pub account_probe_url: Option<String>,
    /// How often `exchangeInfo` is read again.
    pub rules_refresh: Duration,
    /// Touched by the engine's loop. The dead-man switch is renewed only while
    /// this is valid, and stopped at the close only if this permits it.
    pub engine_lease: Arc<DcpLease>,
}

struct Rules {
    /// The version the session trades by.
    version: u64,
    /// Newer rules it has not taken over yet.
    waiting: Option<MarketRules>,
    fetch_problem: Option<String>,
    adopt_problem: Option<String>,
}

pub(super) struct Gate {
    rest: Rc<Rest>,
    lock: DmsLock,
    lease: RefCell<DmsLease>,
    limiter: Rc<RefCell<BinanceLimiter>>,
    fees: Rc<RefCell<FeeWatch>>,
    rules: RefCell<Rules>,
    rules_refresh: Duration,
    timing: DmsTiming,
    engine_lease: Arc<DcpLease>,
    /// Whether the engine's lease had lapsed at the last look.
    engine_silent: Cell<bool>,
    sweep_failed: Cell<bool>,
    last_order_sent: Cell<Option<Instant>>,
}

/// How the dead-man switch was left by one attempt to close.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Closed {
    /// Something may still be open.
    NotYet,
    /// Nothing is open, and the switch no longer runs.
    Stopped,
    /// Nothing is open. The engine's lease does not permit stopping the
    /// switch, so it runs out.
    RunsOut,
}

/// Claim the market and make the rate limiter, before anything is sent.
pub(super) fn claim(
    config: &BinanceLiveConfig,
) -> Result<Option<(DmsLock, Rc<RefCell<BinanceLimiter>>)>, String> {
    let Some(gate) = &config.live_gate else {
        return Ok(None);
    };
    if config.category != Category::Perp {
        return Err("the Binance live gate is for USD-M perps, not spot".to_owned());
    }
    let lock = DmsLock::acquire(&gate.lock_dir, &gate.lock_account, &config.symbol)?;
    // The limits are read with the market's rules.
    Ok(Some((lock, Rc::new(RefCell::new(BinanceLimiter::new(&[]))))))
}

/// Refuse an account the session cannot trade, or whose commissions are above
/// the configured ones, and read the market's rules. Changes nothing.
pub(super) async fn preflight(rest: &Rest, gate: &BinanceLiveGate) -> Result<MarketRules, String> {
    match &gate.account_probe_url {
        Some(url) => {
            if rest.is_portfolio_margin(url).await? {
                return Err(
                    "this is a Binance portfolio-margin account, which trades through /papi; \
                     only classic USD-M accounts are supported"
                        .to_owned(),
                );
            }
        }
        None => eprintln!("Binance: no account API to rule out a portfolio-margin account"),
    }
    let (maker_bps, taker_bps) = rest.commission_rate().await?;
    gate.fees.check(maker_bps, taker_bps)?;
    rest.fetch_rules().await
}

impl Gate {
    pub(super) fn new(
        config: &BinanceLiveGate,
        rest: Rc<Rest>,
        lock: DmsLock,
        limiter: Rc<RefCell<BinanceLimiter>>,
        rules: &MarketRules,
    ) -> Self {
        limiter.borrow_mut().set_rules(&rules.rate_limits);
        Self {
            rest,
            lock,
            lease: RefCell::new(DmsLease::new(config.dms)),
            limiter,
            fees: Rc::new(RefCell::new(FeeWatch::new(
                config.fees,
                &rules.definition.base,
                &rules.definition.quote,
            ))),
            rules: RefCell::new(Rules {
                version: rules.version,
                waiting: None,
                fetch_problem: None,
                adopt_problem: None,
            }),
            rules_refresh: config.rules_refresh,
            timing: config.dms,
            engine_lease: Arc::clone(&config.engine_lease),
            engine_silent: Cell::new(false),
            sweep_failed: Cell::new(false),
            last_order_sent: Cell::new(None),
        }
    }

    pub(super) fn fees(&self) -> Rc<RefCell<FeeWatch>> {
        Rc::clone(&self.fees)
    }

    pub(super) fn tick(&self) -> Duration {
        self.timing.tick()
    }

    /// Arm the dead-man switch for the first time. The book is empty by now.
    pub(super) async fn arm(&self) -> Result<(), String> {
        let mut failure = String::new();
        for attempt in 0..ARM_ATTEMPTS {
            if attempt > 0 {
                sleep(self.timing.retry()).await;
            }
            match self.count_down().await {
                Ok(()) => return Ok(()),
                Err(error) => failure = error,
            }
        }
        Err(format!("cannot arm the dead-man switch: {failure}"))
    }

    /// Send one countdown request and record how it went.
    async fn count_down(&self) -> Result<(), String> {
        // The term runs from here, before the request leaves.
        let begun = self.lease.borrow_mut().begin(Instant::now());
        let Some(request) = begun else {
            return Err(format!("not to be armed while {:?}", self.lease.borrow().state()));
        };
        let answer = within(
            self.timing.request_timeout(),
            "the dead-man switch",
            self.rest.countdown_cancel_all(self.timing.countdown_ms()),
        )
        .await;
        let mut lease = self.lease.borrow_mut();
        match answer {
            Ok(()) => {
                lease.confirm(request, Instant::now());
                Ok(())
            }
            Err(error) => {
                lease.fail(request, Instant::now());
                eprintln!("Binance: dead-man switch renewal failed: {error}");
                Err(error)
            }
        }
    }

    /// Everything the gate does while the session runs. Never returns.
    pub(super) async fn keep(&self) {
        tokio::join!(
            self.keep_renewing(),
            self.keep_sweeping(),
            self.keep_rules(),
            self.keep_pricing(),
        );
    }

    async fn keep_renewing(&self) {
        loop {
            sleep(self.tick()).await;
            if !self.lock.still_held() {
                self.revoke("the lock on this account's market is gone");
            }
            let now = Instant::now();
            let due = {
                let mut lease = self.lease.borrow_mut();
                lease.expire(now);
                lease.next_renewal(now).is_some_and(|at| at <= now)
            };
            if self.engine_alive(now) && due {
                // Recorded in the lease, which says when to try again.
                let _ = self.count_down().await;
            }
        }
    }

    /// Whether the engine's loop was heard from lately enough to renew the
    /// switch for it. Logs each change.
    fn engine_alive(&self, now: Instant) -> bool {
        let alive = self.engine_lease.is_valid(now);
        if self.engine_silent.replace(!alive) == alive {
            eprintln!(
                "Binance: dead-man switch {}",
                if alive {
                    "renewed again: the engine's loop is back"
                } else if self.engine_lease.is_revoked() {
                    "no longer renewed: the engine's lease was revoked"
                } else {
                    "no longer renewed: the engine's loop is silent"
                }
            );
        }
        alive
    }

    /// Cancel every order ourselves once the switch is about to run out.
    async fn keep_sweeping(&self) {
        loop {
            if !self.sweep_due() {
                self.sweep_failed.set(false);
                sleep(self.tick()).await;
                continue;
            }
            let swept = within(
                self.timing.retry(),
                "cancel-all",
                self.rest.cancel_all_open_orders(),
            )
            .await;
            if let Err(error) = &swept {
                eprintln!("Binance: cancel-all before the dead-man switch runs out: {error}");
            }
            self.sweep_failed.set(swept.is_err());
            sleep(self.timing.retry()).await;
        }
    }

    fn sweep_due(&self) -> bool {
        self.lease
            .borrow()
            .sweep_at()
            .is_some_and(|at| Instant::now() >= at)
    }

    /// Whether the orders have to go now and REST does not take them down.
    pub(super) fn needs_ws_sweep(&self) -> bool {
        self.sweep_failed.get() && self.sweep_due()
    }

    async fn keep_rules(&self) {
        let mut wait = self.rules_refresh;
        loop {
            sleep(wait).await;
            let read = within(READ_TIMEOUT, "exchangeInfo", self.rest.fetch_rules()).await;
            let mut rules = self.rules.borrow_mut();
            match read {
                Ok(read) => {
                    rules.fetch_problem = None;
                    if read.version == rules.version {
                        rules.waiting = None;
                        rules.adopt_problem = None;
                    } else {
                        rules.waiting = Some(read);
                    }
                    wait = self.rules_refresh;
                }
                Err(error) => {
                    note_problem(&mut rules.fetch_problem, error);
                    wait = self.rules_refresh / 12;
                }
            }
        }
    }

    /// Hand newer rules, if any, to `adopt`. Until it takes them over, nothing
    /// is opened.
    pub(super) fn take_over_rules(
        &self,
        adopt: impl FnOnce(&MarketRules) -> Result<(), String>,
    ) {
        let mut rules = self.rules.borrow_mut();
        let Some(waiting) = rules.waiting.take() else {
            return;
        };
        match adopt(&waiting) {
            Ok(()) => {
                self.limiter.borrow_mut().set_rules(&waiting.rate_limits);
                eprintln!(
                    "Binance: market rules changed from {:016x} to {:016x}: {:?}",
                    rules.version, waiting.version, waiting.definition
                );
                rules.version = waiting.version;
                rules.adopt_problem = None;
            }
            Err(error) => {
                note_problem(&mut rules.adopt_problem, error);
                rules.waiting = Some(waiting);
            }
        }
    }

    async fn keep_pricing(&self) {
        loop {
            sleep(self.tick()).await;
            let Some(fee) = self.fees.borrow().next_unpriced() else {
                continue;
            };
            let symbol = format!("{}{}", fee.asset, self.fees.borrow().quote());
            let price = within(
                READ_TIMEOUT,
                "a commission asset's price",
                self.rest.minute_close(&symbol, fee.time_ms),
            )
            .await;
            match price {
                Ok(price) => {
                    eprintln!(
                        "Binance: trade {} paid {} {} at {price} {symbol}",
                        fee.trade_id, fee.amount, fee.asset
                    );
                    self.fees.borrow_mut().priced(&fee, price);
                }
                Err(error) => {
                    eprintln!("Binance: trade {} commission: {error}", fee.trade_id);
                    self.fees.borrow_mut().price_failed(error);
                    sleep(self.rules_refresh / 12).await;
                }
            }
        }
    }

    /// Whether `submit` may go out now, or why not.
    pub(super) fn admit(&self, submit: &SubmitOrderRequest) -> Result<(), RejectReason> {
        let ioc =
            submit.order_type == OrderType::Ioc || submit.time_in_force == TimeInForce::Ioc;
        if !submit.reduce_only {
            let rules = self.rules.borrow();
            let now = Instant::now();
            let refused = (!self.engine_lease.is_valid(now))
                .then(|| "the engine's lease on the dead-man switch lapsed".to_owned())
                .or_else(|| self.lease.borrow().refuses_opening(now, ioc))
                .or_else(|| self.fees.borrow().refuses_opening())
                .or_else(|| {
                    rules
                        .fetch_problem
                        .as_ref()
                        .or(rules.adopt_problem.as_ref())
                        .map(|problem| format!("market rules: {problem}"))
                });
            if let Some(reason) = refused {
                return Err(RejectReason::NotSent(reason));
            }
        }
        self.limiter
            .borrow_mut()
            .admit(
                OrderClass::of(ioc, submit.reduce_only),
                submit.reduce_only,
                self.rest.adjusted_now_ms(),
            )
            .map_err(RejectReason::RateLimited)
    }

    pub(super) fn order_sent(&self) {
        self.last_order_sent.set(Some(Instant::now()));
        self.limiter
            .borrow_mut()
            .order_sent(self.rest.adjusted_now_ms());
    }

    pub(super) fn cancel_sent(&self) {
        self.limiter
            .borrow_mut()
            .cancel_sent(self.rest.adjusted_now_ms());
    }

    pub(super) fn observe_ws_reply(&self, reply: &Value) {
        self.limiter
            .borrow_mut()
            .observe_ws_reply(reply, self.rest.adjusted_now_ms());
    }

    /// Another instance may own this market: stop for good.
    pub(super) fn revoke(&self, because: &str) {
        let mut lease = self.lease.borrow_mut();
        if lease.revoked().is_none() {
            eprintln!("Binance: dead-man switch revoked: {because}");
            lease.revoke(because);
        }
    }

    pub(super) fn revoked(&self) -> Option<String> {
        self.lease.borrow().revoked().map(str::to_owned)
    }

    pub(super) fn expired(&self) -> bool {
        let mut lease = self.lease.borrow_mut();
        lease.expire(Instant::now());
        lease.state() == DmsState::Expired
    }

    /// The orders were cancelled, and orders, fills, and position read, since
    /// the switch ran out.
    pub(super) fn reconciled(&self) {
        self.lease.borrow_mut().reconciled();
    }

    /// Take down every order and stop the switch, but only once nothing is
    /// open and nothing we sent can still arrive, and only if the engine's
    /// lease permits it. Otherwise the switch is left to run out, which takes
    /// down what is left. The switch is renewed
    /// meanwhile by [`Self::keep`]. `cloids` are the orders of ours not known
    /// to have ended.
    pub(super) async fn close(&self, cloids: Vec<String>) {
        let deadline = Instant::now() + self.timing.close_limit();
        let mut unsettled = cloids;
        let outcome = loop {
            if let Some(because) = self.revoked() {
                self.cancel_own(&unsettled).await;
                break Err(format!("left to its new owner: {because}"));
            }
            match self.close_once(&mut unsettled).await {
                Ok(closed @ (Closed::Stopped | Closed::RunsOut)) => break Ok(closed),
                // Whether it stopped or runs out, there is nothing left to do.
                Err(error) if self.lease.borrow().state() == DmsState::Disarming => {
                    break Err(error);
                }
                Ok(Closed::NotYet) if Instant::now() < deadline => {}
                Err(error) if Instant::now() < deadline => {
                    eprintln!("Binance close (will retry): {error}");
                }
                Ok(Closed::NotYet) => {
                    break Err(format!("{} orders with unknown fate", unsettled.len()));
                }
                Err(error) => break Err(error),
            }
            sleep(self.timing.retry()).await;
        };
        self.lease.borrow_mut().let_run_out();
        match outcome {
            Ok(Closed::RunsOut) => {
                eprintln!("Binance: no order open; dead-man switch left to run out");
            }
            Ok(_) => eprintln!("Binance: no order open; dead-man switch stopped"),
            Err(reason) => eprintln!("Binance: dead-man switch not stopped: {reason}"),
        }
    }

    /// One attempt to close: whether the book is known to be empty, and what
    /// became of the switch.
    async fn close_once(&self, unsettled: &mut Vec<String>) -> Result<Closed, String> {
        self.rest.cancel_all_open_orders().await?;
        let mut ended = HashSet::new();
        for cloid in unsettled.iter() {
            let gone = match self.rest.query_order(cloid).await? {
                Some(order) => matches!(
                    order.status.as_str(),
                    "FILLED" | "CANCELED" | "EXPIRED" | "EXPIRED_IN_MATCH" | "REJECTED"
                ),
                // Not there yet, or never: past the time Binance still takes
                // it, never.
                None => self
                    .last_order_sent
                    .get()
                    .is_none_or(|at| at.elapsed() >= self.timing.late_arrival()),
            };
            if gone {
                ended.insert(cloid.clone());
            }
        }
        unsettled.retain(|cloid| !ended.contains(cloid));
        let book = BookCheck {
            open: self.rest.open_order_count().await?,
            unknown: unsettled.len(),
        };
        let stopping = {
            let mut lease = self.lease.borrow_mut();
            let clear = book.open == 0 && book.unknown == 0;
            if clear && !self.engine_lease.can_disarm() {
                return Ok(Closed::RunsOut);
            }
            let stopping = lease.begin_disarm(book, Instant::now());
            if !stopping && clear && lease.state() == DmsState::Expired {
                // Ran out, and nothing is left for it to take down.
                return Ok(Closed::Stopped);
            }
            stopping
        };
        if !stopping {
            return Ok(Closed::NotYet);
        }
        self.rest
            .countdown_cancel_all(0)
            .await
            .map_err(|error| format!("cannot stop the dead-man switch: {error}"))?;
        self.lease.borrow_mut().disarmed();
        Ok(Closed::Stopped)
    }

    /// Cancel our own orders one by one, leaving another instance's alone.
    async fn cancel_own(&self, cloids: &[String]) {
        for cloid in cloids {
            if let Err(error) = self.rest.cancel_order(cloid).await {
                eprintln!("Binance: cancel {cloid}: {error}");
            }
        }
    }
}

/// Record `problem`, and log it if it is a new one.
fn note_problem(slot: &mut Option<String>, problem: String) {
    if slot.as_ref() != Some(&problem) {
        eprintln!("Binance: no new risk: market rules: {problem}");
        *slot = Some(problem);
    }
}
