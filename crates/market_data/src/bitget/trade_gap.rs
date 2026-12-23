//! What a lost trade connection may have cost one market: the trades between
//! the last one recorded and the first one after it. Trades carry no sequence
//! number, so only the venue's trade history can say whether there were any.

use serde::Serialize;

/// The trades one market may be missing. Everything a backfill needs.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(super) struct TradeGap {
    /// When the connection was lost.
    pub(super) lost_at_ns: i64,
    /// When the trades were subscribed again.
    pub(super) restored_at_ns: i64,
    pub(super) reason: String,
    /// `None` if this run had recorded no trade.
    pub(super) last_trade_id: Option<String>,
    pub(super) first_trade_id: String,
}

/// Where one market's recorded trades end.
#[derive(Debug, Default)]
pub(super) struct TradeTail {
    /// Empty before the first trade. Reused, so noting a trade does not
    /// allocate.
    last_trade_id: String,
    interruption: Option<Interruption>,
}

/// A loss no trade has been recorded since.
#[derive(Debug)]
struct Interruption {
    lost_at_ns: i64,
    reason: String,
    /// `None` while the connection is down.
    restored_at_ns: Option<i64>,
}

impl TradeTail {
    pub(super) fn last_trade_id(&self) -> Option<&str> {
        (!self.last_trade_id.is_empty()).then_some(self.last_trade_id.as_str())
    }

    /// The connection was lost. Lost again before any trade, the gap still
    /// starts at the first loss.
    pub(super) fn lost(&mut self, at_ns: i64, reason: &str) {
        match &mut self.interruption {
            Some(interruption) => interruption.restored_at_ns = None,
            None => {
                self.interruption = Some(Interruption {
                    lost_at_ns: at_ns,
                    reason: reason.to_owned(),
                    restored_at_ns: None,
                });
            }
        }
    }

    /// The trades were subscribed again.
    pub(super) fn restored(&mut self, at_ns: i64) {
        if let Some(interruption) = &mut self.interruption {
            interruption.restored_at_ns = Some(at_ns);
        }
    }

    /// A trade was recorded: the gap it ends, if it is the first since a loss.
    pub(super) fn recorded(&mut self, trade_id: &str) -> Option<TradeGap> {
        let gap = self.interruption.take().map(|interruption| TradeGap {
            lost_at_ns: interruption.lost_at_ns,
            restored_at_ns: interruption
                .restored_at_ns
                .unwrap_or(interruption.lost_at_ns),
            reason: interruption.reason,
            last_trade_id: self.last_trade_id().map(str::to_owned),
            first_trade_id: trade_id.to_owned(),
        });
        self.last_trade_id.clear();
        self.last_trade_id.push_str(trade_id);
        gap
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_gap_runs_from_the_first_loss_to_the_next_trade() {
        let mut tail = TradeTail::default();
        assert_eq!(tail.recorded("7"), None);
        assert_eq!(tail.recorded("8"), None);
        tail.lost(100, "reset");
        tail.restored(200);
        tail.lost(300, "closed");
        tail.restored(400);
        let gap = TradeGap {
            lost_at_ns: 100,
            restored_at_ns: 400,
            reason: "reset".to_owned(),
            last_trade_id: Some("8".to_owned()),
            first_trade_id: "12".to_owned(),
        };
        assert_eq!(tail.recorded("12"), Some(gap));
        assert_eq!(tail.recorded("13"), None);
        assert_eq!(tail.last_trade_id(), Some("13"));
    }

    #[test]
    fn a_gap_before_any_trade_has_no_last_trade() {
        let mut tail = TradeTail::default();
        tail.lost(100, "reset");
        tail.restored(200);
        assert_eq!(tail.recorded("1").unwrap().last_trade_id, None);
    }
}
