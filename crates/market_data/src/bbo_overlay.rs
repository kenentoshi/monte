//! Reconcile a BBO overlay once the full book catches up. Each venue decides
//! freshness and how to handle partial updates while the full book is behind.
use crate::level_events::LevelChange;
use monte_core::Side;
use std::collections::{BTreeMap, HashMap};

/// Positive finite prices sort in the same order as their IEEE-754 bits.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct PriceKey(u64);

impl PriceKey {
    pub(crate) fn from_f64(price: f64) -> Option<Self> {
        (price.is_finite() && price > 0.0).then(|| Self(price.to_bits()))
    }

    pub(crate) fn to_f64(self) -> f64 {
        f64::from_bits(self.0)
    }
}

/// Emit each changed level once in best-first order, including removals.
pub(crate) fn reconcile_side<T>(
    side: Side,
    full: &BTreeMap<PriceKey, f64>,
    merged: &mut BTreeMap<PriceKey, f64>,
    dirty: &mut HashMap<PriceKey, T>,
    mut touched: Vec<PriceKey>,
    changes: &mut Vec<LevelChange>,
) {
    touched.extend(dirty.drain().map(|(key, _)| key));
    match side {
        Side::Buy => touched.sort_unstable_by(|a, b| b.cmp(a)),
        Side::Sell => touched.sort_unstable(),
    }
    touched.dedup();
    for key in touched {
        let size = full.get(&key).copied().unwrap_or(0.0);
        if size == merged.get(&key).copied().unwrap_or(0.0) {
            continue;
        }
        if size > 0.0 {
            merged.insert(key, size);
        } else {
            merged.remove(&key);
        }
        changes.push(LevelChange {
            side,
            price: key.to_f64(),
            size,
        });
    }
}
