//! The orders that ended last, for the updates that come after their end.
//!
//! The post reply and `userFills` can end an order before `orderUpdates` says
//! it opened, and `historicalOrders` lists it long after. Neither is news of
//! another order.

use super::{Cloid, HISTORY_LIMIT};
use std::collections::{HashMap, VecDeque};

/// The last [`HISTORY_LIMIT`] oids to leave the order state, as many as
/// `historicalOrders` returns, each with the wire cloid it had.
#[derive(Default)]
pub(super) struct RetiredOids {
    wires: HashMap<u64, Cloid>,
    /// Oldest first.
    order: VecDeque<u64>,
}

impl RetiredOids {
    pub(super) fn insert(&mut self, oid: u64, wire: Cloid) {
        if self.wires.insert(oid, wire).is_some() {
            return;
        }
        self.order.push_back(oid);
        if self.order.len() > HISTORY_LIMIT
            && let Some(oldest) = self.order.pop_front()
        {
            self.wires.remove(&oldest);
        }
    }

    /// Whether `oid` is an order that ended here. The venue may leave out its
    /// cloid, but one that disagrees makes it another order's.
    pub(super) fn contains(&self, oid: u64, wire: Option<Cloid>) -> bool {
        self.wires
            .get(&oid)
            .is_some_and(|&retired| wire.is_none_or(|wire| wire == retired))
    }

    /// Whether `oid` ended here under a cloid other than `wire`.
    pub(super) fn contradicts(&self, oid: u64, wire: Option<Cloid>) -> bool {
        self.wires
            .get(&oid)
            .is_some_and(|&retired| wire.is_some_and(|wire| wire != retired))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn memory_stays_bounded_and_a_repeat_takes_no_room() {
        let mut retired = RetiredOids::default();
        let last = 3 * HISTORY_LIMIT as u64;
        for oid in 1..=last {
            retired.insert(oid, 1);
            retired.insert(oid, 1);
            assert!(retired.order.len() <= HISTORY_LIMIT);
            assert_eq!(retired.order.len(), retired.wires.len());
        }
        let oldest = last - HISTORY_LIMIT as u64 + 1;
        assert!(retired.contains(oldest, None));
        assert!(!retired.contains(oldest - 1, None));
    }
}
