//! Pure, deterministic merger for Lighter's 50 ms batched `order_book` deltas
//! and per-nonce `ticker` BBO stream.
//!
//! Both streams share Lighter's matching-engine `nonce`. Because `ticker` fires
//! on every nonce update that touches the BBO while `order_book` batches every
//! ~50 ms, `ticker` typically leads `order_book` by ~35 ms (p50) to ~135 ms
//! (p99). This merger applies fresher `ticker` BBOs immediately onto the
//! published book and reconciles every touched level back to exact `order_book`
//! truth as soon as `order_book.nonce >= bbo.nonce`, guaranteeing zero
//! long-term drift.

use crate::bbo_overlay::{PriceKey, reconcile_side};
use crate::level_events::{Level, LevelChange};
use monte_core::Side;
use std::collections::{BTreeMap, HashMap};

/// Pure, deterministic state machine that merges Lighter's per-nonce `ticker`
/// BBO stream into its 50 ms batched `order_book` stream with zero drift.
#[derive(Default)]
pub(crate) struct LighterBookMerger {
    seeded: bool,
    full_bids: BTreeMap<PriceKey, f64>,
    full_asks: BTreeMap<PriceKey, f64>,
    merged_bids: BTreeMap<PriceKey, f64>,
    merged_asks: BTreeMap<PriceKey, f64>,
    /// Keys touched by `ticker` BBO updates (tagged with the BBO `nonce`) or
    /// skipped on behind-BBO full deltas (`i64::MIN`). Keeps reconciliation
    /// O(delta + dirty) and ensures zero drift once `order_book` catches up.
    dirty_bids: HashMap<PriceKey, i64>,
    dirty_asks: HashMap<PriceKey, i64>,
    last_book_nonce: Option<i64>,
    last_bbo_nonce: Option<i64>,
}

impl LighterBookMerger {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Reset all book state (e.g. on an `order_book` sequence gap).
    pub(crate) fn reset(&mut self) {
        self.seeded = false;
        self.full_bids.clear();
        self.full_asks.clear();
        self.merged_bids.clear();
        self.merged_asks.clear();
        self.dirty_bids.clear();
        self.dirty_asks.clear();
        self.last_book_nonce = None;
        self.last_bbo_nonce = None;
    }

    /// Seed the merger from a `subscribed/order_book` snapshot at `nonce`.
    pub(crate) fn apply_snapshot(&mut self, nonce: i64, bids: &[Level], asks: &[Level]) {
        self.full_bids.clear();
        self.full_asks.clear();
        for lvl in bids {
            if let Some(key) = PriceKey::from_f64(lvl.price)
                && lvl.size.is_finite()
                && lvl.size > 0.0
            {
                self.full_bids.insert(key, lvl.size);
            }
        }
        for lvl in asks {
            if let Some(key) = PriceKey::from_f64(lvl.price)
                && lvl.size.is_finite()
                && lvl.size > 0.0
            {
                self.full_asks.insert(key, lvl.size);
            }
        }
        self.merged_bids = self.full_bids.clone();
        self.merged_asks = self.full_asks.clone();
        self.dirty_bids.clear();
        self.dirty_asks.clear();
        self.seeded = true;
        self.last_book_nonce = Some(nonce);
        self.last_bbo_nonce = None;
    }

    /// Apply a contiguous `update/order_book` delta at `nonce`, returning only
    /// the net `LevelChange`s that differ from the current merged book.
    pub(crate) fn apply_book_delta(
        &mut self,
        nonce: i64,
        raw_changes: &[LevelChange],
    ) -> Vec<LevelChange> {
        if !self.seeded {
            return Vec::new();
        }
        self.last_book_nonce = Some(nonce);

        let mut touched_bids = Vec::new();
        let mut touched_asks = Vec::new();
        for change in raw_changes {
            let Some(key) = PriceKey::from_f64(change.price) else {
                continue;
            };
            if !change.size.is_finite() {
                continue;
            }
            let size = change.size.max(0.0);
            match change.side {
                Side::Buy => {
                    if size > 0.0 {
                        self.full_bids.insert(key, size);
                    } else {
                        self.full_bids.remove(&key);
                    }
                    touched_bids.push(key);
                }
                Side::Sell => {
                    if size > 0.0 {
                        self.full_asks.insert(key, size);
                    } else {
                        self.full_asks.remove(&key);
                    }
                    touched_asks.push(key);
                }
            }
        }

        let mut changes = Vec::new();
        let full_is_fresh = self
            .last_bbo_nonce
            .is_none_or(|bbo_nonce| nonce >= bbo_nonce);

        if full_is_fresh {
            reconcile_side(
                Side::Buy,
                &self.full_bids,
                &mut self.merged_bids,
                &mut self.dirty_bids,
                touched_bids,
                &mut changes,
            );
            reconcile_side(
                Side::Sell,
                &self.full_asks,
                &mut self.merged_asks,
                &mut self.dirty_asks,
                touched_asks,
                &mut changes,
            );
        } else {
            // A newer `ticker` BBO already updated top-of-book. Reconcile deeper
            // levels strictly behind the current BBO while never crossing the
            // opposite side, and keep top-of-book keys dirty for later reconciliation.
            let best_bid = self.merged_bids.keys().next_back().copied();
            let best_ask = self.merged_asks.keys().next().copied();

            touched_bids.extend(
                self.dirty_bids
                    .iter()
                    .filter(|&(key, &dirty_nonce)| {
                        dirty_nonce <= nonce
                            && best_bid.is_none_or(|bb| *key < bb)
                            && best_ask.is_none_or(|ba| *key < ba)
                    })
                    .map(|(&k, _)| k),
            );
            touched_bids.sort_unstable_by(|a, b| b.cmp(a));
            touched_bids.dedup();
            for key in touched_bids {
                if self
                    .dirty_bids
                    .get(&key)
                    .is_some_and(|&dirty_nonce| dirty_nonce > nonce)
                {
                    continue;
                }
                if best_bid.is_some_and(|bb| key >= bb) || best_ask.is_some_and(|ba| key >= ba) {
                    self.dirty_bids.entry(key).or_insert(i64::MIN);
                    continue;
                }
                self.dirty_bids.remove(&key);
                let target = self.full_bids.get(&key).copied().unwrap_or(0.0);
                let current = self.merged_bids.get(&key).copied().unwrap_or(0.0);
                if target != current {
                    if target > 0.0 {
                        self.merged_bids.insert(key, target);
                    } else {
                        self.merged_bids.remove(&key);
                    }
                    changes.push(LevelChange {
                        side: Side::Buy,
                        price: key.to_f64(),
                        size: target,
                    });
                }
            }

            touched_asks.extend(
                self.dirty_asks
                    .iter()
                    .filter(|&(key, &dirty_nonce)| {
                        dirty_nonce <= nonce
                            && best_ask.is_none_or(|ba| *key > ba)
                            && best_bid.is_none_or(|bb| *key > bb)
                    })
                    .map(|(&k, _)| k),
            );
            touched_asks.sort_unstable();
            touched_asks.dedup();
            for key in touched_asks {
                if self
                    .dirty_asks
                    .get(&key)
                    .is_some_and(|&dirty_nonce| dirty_nonce > nonce)
                {
                    continue;
                }
                if best_ask.is_some_and(|ba| key <= ba) || best_bid.is_some_and(|bb| key <= bb) {
                    self.dirty_asks.entry(key).or_insert(i64::MIN);
                    continue;
                }
                self.dirty_asks.remove(&key);
                let target = self.full_asks.get(&key).copied().unwrap_or(0.0);
                let current = self.merged_asks.get(&key).copied().unwrap_or(0.0);
                if target != current {
                    if target > 0.0 {
                        self.merged_asks.insert(key, target);
                    } else {
                        self.merged_asks.remove(&key);
                    }
                    changes.push(LevelChange {
                        side: Side::Sell,
                        price: key.to_f64(),
                        size: target,
                    });
                }
            }
        }

        changes
    }

    /// Apply a `ticker` BBO update at matching-engine `nonce`.
    /// Returns compact `LevelChange`s if the BBO is fresher than both the
    /// latest `order_book` and previous `ticker` nonces and changes the merged book.
    pub(crate) fn apply_bbo(
        &mut self,
        nonce: i64,
        best_bid: Option<Level>,
        best_ask: Option<Level>,
    ) -> Vec<LevelChange> {
        if !self.seeded {
            return Vec::new();
        }
        if self
            .last_book_nonce
            .is_some_and(|book_nonce| nonce <= book_nonce)
        {
            return Vec::new();
        }
        if self
            .last_bbo_nonce
            .is_some_and(|prev_nonce| nonce <= prev_nonce)
        {
            return Vec::new();
        }

        let bid = best_bid.and_then(|l| {
            let key = PriceKey::from_f64(l.price)?;
            (l.size.is_finite() && l.size > 0.0).then_some((key, l.size))
        });
        let ask = best_ask.and_then(|l| {
            let key = PriceKey::from_f64(l.price)?;
            (l.size.is_finite() && l.size > 0.0).then_some((key, l.size))
        });
        if bid.is_none() && ask.is_none() {
            return Vec::new();
        }
        // Never allow a crossed/locked BBO to corrupt the merged book.
        if let (Some((bp, _)), Some((ap, _))) = (bid, ask)
            && bp >= ap
        {
            return Vec::new();
        }

        self.last_bbo_nonce = Some(nonce);
        let mut changes = Vec::new();

        if let Some((bp, bq)) = bid {
            let stale_above: Vec<PriceKey> = self
                .merged_bids
                .range((std::ops::Bound::Excluded(bp), std::ops::Bound::Unbounded))
                .map(|(&k, _)| k)
                .collect();
            for key in stale_above {
                self.merged_bids.remove(&key);
                self.dirty_bids.insert(key, nonce);
                changes.push(LevelChange {
                    side: Side::Buy,
                    price: key.to_f64(),
                    size: 0.0,
                });
            }
            if self.merged_bids.get(&bp).copied() != Some(bq) {
                self.merged_bids.insert(bp, bq);
                self.dirty_bids.insert(bp, nonce);
                changes.push(LevelChange {
                    side: Side::Buy,
                    price: bp.to_f64(),
                    size: bq,
                });
            }
            if ask.is_none() {
                let crossed_asks: Vec<PriceKey> =
                    self.merged_asks.range(..=bp).map(|(&k, _)| k).collect();
                for key in crossed_asks {
                    self.merged_asks.remove(&key);
                    self.dirty_asks.insert(key, nonce);
                    changes.push(LevelChange {
                        side: Side::Sell,
                        price: key.to_f64(),
                        size: 0.0,
                    });
                }
            }
        }

        if let Some((ap, aq)) = ask {
            let stale_below: Vec<PriceKey> =
                self.merged_asks.range(..ap).map(|(&k, _)| k).collect();
            for key in stale_below {
                self.merged_asks.remove(&key);
                self.dirty_asks.insert(key, nonce);
                changes.push(LevelChange {
                    side: Side::Sell,
                    price: key.to_f64(),
                    size: 0.0,
                });
            }
            if self.merged_asks.get(&ap).copied() != Some(aq) {
                self.merged_asks.insert(ap, aq);
                self.dirty_asks.insert(ap, nonce);
                changes.push(LevelChange {
                    side: Side::Sell,
                    price: ap.to_f64(),
                    size: aq,
                });
            }
            if bid.is_none() {
                let crossed_bids: Vec<PriceKey> =
                    self.merged_bids.range(ap..).map(|(&k, _)| k).collect();
                for key in crossed_bids {
                    self.merged_bids.remove(&key);
                    self.dirty_bids.insert(key, nonce);
                    changes.push(LevelChange {
                        side: Side::Buy,
                        price: key.to_f64(),
                        size: 0.0,
                    });
                }
            }
        }

        changes
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lvl(price: f64, size: f64) -> Level {
        Level { price, size }
    }

    fn chg(side: Side, price: f64, size: f64) -> LevelChange {
        LevelChange { side, price, size }
    }

    #[test]
    fn bbo_leads_book_and_reconciles_with_zero_drift() {
        let mut m = LighterBookMerger::new();
        m.apply_snapshot(
            100,
            &[lvl(100.0, 2.0), lvl(99.0, 5.0)],
            &[lvl(101.0, 3.0), lvl(102.0, 4.0)],
        );

        // Ticker arrives at nonce 105 before order_book: best bid drops to 99.0 (size 4.0),
        // best ask improves to 100.5 (size 1.5).
        let bbo_changes = m.apply_bbo(105, Some(lvl(99.0, 4.0)), Some(lvl(100.5, 1.5)));
        assert_eq!(
            bbo_changes,
            vec![
                chg(Side::Buy, 100.0, 0.0),
                chg(Side::Buy, 99.0, 4.0),
                chg(Side::Sell, 100.5, 1.5),
            ]
        );

        // Stale or duplicate ticker is ignored.
        assert!(
            m.apply_bbo(105, Some(lvl(99.0, 9.0)), Some(lvl(100.5, 1.5)))
                .is_empty()
        );
        assert!(
            m.apply_bbo(100, Some(lvl(100.0, 2.0)), Some(lvl(101.0, 3.0)))
                .is_empty()
        );

        // Order book batch at nonce 105 confirms the exact same BBO changes plus a deep level.
        // Only the deep level is emitted; already-published BBO changes are deduplicated.
        let book_changes = m.apply_book_delta(
            105,
            &[
                chg(Side::Buy, 100.0, 0.0),
                chg(Side::Buy, 99.0, 4.0),
                chg(Side::Sell, 100.5, 1.5),
                chg(Side::Sell, 102.0, 6.0),
            ],
        );
        assert_eq!(book_changes, vec![chg(Side::Sell, 102.0, 6.0)]);
        assert_eq!(m.merged_bids, m.full_bids);
        assert_eq!(m.merged_asks, m.full_asks);
    }

    #[test]
    fn behind_bbo_book_delta_preserves_fresher_bbo_top_and_reconciles_later() {
        let mut m = LighterBookMerger::new();
        m.apply_snapshot(
            100,
            &[lvl(100.0, 2.0), lvl(99.0, 5.0), lvl(98.0, 7.0)],
            &[lvl(101.0, 3.0), lvl(102.0, 4.0)],
        );

        // Ticker at nonce 110 improves best bid to 100.25 and best ask to 100.75.
        let bbo = m.apply_bbo(110, Some(lvl(100.25, 1.0)), Some(lvl(100.75, 2.0)));
        assert_eq!(
            bbo,
            vec![chg(Side::Buy, 100.25, 1.0), chg(Side::Sell, 100.75, 2.0)]
        );

        // Older order_book delta at nonce 105 touches:
        // - dirty BBO prices (100.25 bid, 100.75 ask) -> skipped by dirty_nonce > nonce
        // - prices above best bid (100.50 bid) and below best ask (100.50 ask) -> skipped by
        //   key >= bb / key <= ba and marked dirty with i64::MIN
        // - deeper levels (100.00 / 98.00 bid, 102.00 ask) -> applied immediately.
        let delta105 = m.apply_book_delta(
            105,
            &[
                chg(Side::Buy, 100.50, 0.5),
                chg(Side::Buy, 100.25, 9.0),
                chg(Side::Buy, 100.0, 1.5),
                chg(Side::Buy, 98.0, 9.0),
                chg(Side::Sell, 100.50, 0.5),
                chg(Side::Sell, 100.75, 8.0),
                chg(Side::Sell, 102.0, 6.0),
            ],
        );
        assert_eq!(
            delta105,
            vec![
                chg(Side::Buy, 100.0, 1.5),
                chg(Side::Buy, 98.0, 9.0),
                chg(Side::Sell, 102.0, 6.0),
            ]
        );
        // Fresher BBO top is preserved and uncrossed.
        assert_eq!(
            m.merged_bids.get(&PriceKey::from_f64(100.25).unwrap()),
            Some(&1.0)
        );
        assert!(
            !m.merged_bids
                .contains_key(&PriceKey::from_f64(100.50).unwrap())
        );
        assert_eq!(
            m.merged_asks.get(&PriceKey::from_f64(100.75).unwrap()),
            Some(&2.0)
        );
        assert!(
            !m.merged_asks
                .contains_key(&PriceKey::from_f64(100.50).unwrap())
        );

        // Order book at nonce 112 (past BBO 110) clears the transient 100.50 levels
        // and updates 100.25 / 100.75: reconciles every dirty level so merged == full.
        let delta112 = m.apply_book_delta(
            112,
            &[
                chg(Side::Buy, 100.50, 0.0),
                chg(Side::Buy, 100.25, 0.0),
                chg(Side::Sell, 100.50, 0.0),
                chg(Side::Sell, 100.75, 3.0),
            ],
        );
        assert_eq!(
            delta112,
            vec![chg(Side::Buy, 100.25, 0.0), chg(Side::Sell, 100.75, 3.0)]
        );
        assert_eq!(m.merged_bids, m.full_bids);
        assert_eq!(m.merged_asks, m.full_asks);
    }

    #[test]
    fn single_sided_bbo_prunes_crossed_opposite_levels_and_reconciles() {
        let mut m = LighterBookMerger::new();
        m.apply_snapshot(
            100,
            &[lvl(100.0, 2.0), lvl(99.0, 5.0)],
            &[lvl(101.0, 3.0), lvl(102.0, 4.0)],
        );

        // Bid-only BBO at 101.5 crosses the resting 101.0 ask -> prunes 101.0 ask.
        let bbo1 = m.apply_bbo(101, Some(lvl(101.5, 1.0)), None);
        assert_eq!(
            bbo1,
            vec![chg(Side::Buy, 101.5, 1.0), chg(Side::Sell, 101.0, 0.0)]
        );
        assert!(
            !m.merged_asks
                .contains_key(&PriceKey::from_f64(101.0).unwrap())
        );

        // Ask-only BBO at 100.0 crosses resting 101.5 and 100.0 bids -> prunes both.
        let bbo2 = m.apply_bbo(102, None, Some(lvl(100.0, 2.0)));
        assert_eq!(
            bbo2,
            vec![
                chg(Side::Sell, 100.0, 2.0),
                chg(Side::Buy, 100.0, 0.0),
                chg(Side::Buy, 101.5, 0.0),
            ]
        );
        assert_eq!(
            m.merged_bids.keys().next_back().copied(),
            PriceKey::from_f64(99.0)
        );

        // Full delta at nonce 102 reconciles back to exact order_book truth.
        let _ = m.apply_book_delta(102, &[chg(Side::Sell, 102.0, 4.5)]);
        assert_eq!(m.merged_bids, m.full_bids);
        assert_eq!(m.merged_asks, m.full_asks);
    }

    #[test]
    fn ignores_unseeded_empty_crossed_and_post_reset_bbo() {
        let mut m = LighterBookMerger::new();
        assert!(
            m.apply_bbo(10, Some(lvl(100.0, 1.0)), Some(lvl(101.0, 1.0)))
                .is_empty()
        );

        m.apply_snapshot(10, &[lvl(100.0, 1.0)], &[lvl(101.0, 1.0)]);

        // Empty or zero-size BBO must not advance `last_bbo_nonce`.
        assert!(m.apply_bbo(20, None, None).is_empty());
        assert!(
            m.apply_bbo(21, Some(lvl(100.0, 0.0)), Some(lvl(101.0, 0.0)))
                .is_empty()
        );
        assert_eq!(m.last_bbo_nonce, None);

        // Crossed/locked BBO is rejected and does not advance `last_bbo_nonce`.
        assert!(
            m.apply_bbo(11, Some(lvl(101.0, 1.0)), Some(lvl(101.0, 1.0)))
                .is_empty()
        );
        assert!(
            m.apply_bbo(12, Some(lvl(102.0, 1.0)), Some(lvl(101.0, 1.0)))
                .is_empty()
        );
        assert_eq!(m.last_bbo_nonce, None);

        // After reset (e.g. sequence gap), BBO is ignored until re-seeded.
        m.reset();
        assert!(
            m.apply_bbo(13, Some(lvl(100.0, 2.0)), Some(lvl(101.0, 2.0)))
                .is_empty()
        );
    }
}
