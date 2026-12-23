//! What a lost trade connection, or a restart, may have cost one market: the
//! trades between the last one recorded and the first one after it. Trades
//! carry no sequence number, so only the venue's trade history can say whether
//! there were any: see [`super::trade_backfill`].

use crate::avro_files::live_segment_start_for;
use serde::{Deserialize, Serialize};

/// The trades one market may be missing. Everything a backfill needs.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct TradeGap {
    /// When the connection was lost, or the last run ended.
    pub(super) lost_at_ns: i64,
    /// When the trades were subscribed again.
    pub(super) restored_at_ns: i64,
    pub(super) reason: String,
    /// `None` if no trade had been recorded.
    pub(super) last_trade_id: Option<String>,
    /// The last trade's exchange time, or when recording began if there was
    /// no last trade.
    pub(super) since_ns: i64,
    pub(super) first_trade_id: String,
    /// The first trade's exchange time.
    pub(super) first_trade_ns: i64,
    /// Set for a gap between two runs, until the last trade is looked up in
    /// the segments the earlier one left.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) restart: Option<Restart>,
}

/// Where the last run's trades end, as far as its watermark tells. A run that
/// was killed loses the rows it had not written out yet, and one of an older
/// version records trades without moving the watermark, so the segments on
/// disk decide.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Restart {
    /// Whether every row up to the watermark had been written.
    pub(super) clean: bool,
    /// When the segment holding the last trade began: the segments before it
    /// were closed, so no row older than this was lost.
    pub(super) segment_start_ns: i64,
    /// When this run began. Segments begun earlier are earlier runs'.
    pub(super) run_start_ns: i64,
}

/// A loss no trade has been recorded since.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Interruption {
    lost_at_ns: i64,
    reason: String,
    /// `None` while the connection is down.
    restored_at_ns: Option<i64>,
}

/// Where one market's recorded trades end, as it is kept on disk for the next
/// run to go on from.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Watermark {
    /// `None` if no trade has been recorded.
    pub(super) trade_id: Option<String>,
    /// The trade's exchange time, or when recording began if there is none.
    pub(super) timestamp_ns: i64,
    /// See [`Restart::segment_start_ns`].
    pub(super) segment_start_ns: i64,
    pub(super) saved_at_ns: i64,
    /// See [`Restart::clean`].
    pub(super) clean: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) interruption: Option<Interruption>,
}

/// Where one market's recorded trades end.
#[derive(Debug)]
pub(super) struct TradeTail {
    /// Empty before the first trade. Reused, so noting a trade does not
    /// allocate.
    last_trade_id: String,
    /// The last trade's exchange time, or when recording began.
    since_ns: i64,
    /// When the last trade was received, or recording began.
    received_ns: i64,
    recording_start_ns: i64,
    segment_duration_ns: Option<i64>,
    interruption: Option<Interruption>,
    /// Set until this run records its first trade, if a run before it left a
    /// watermark.
    restart: Option<Restart>,
    /// Whether the watermark has moved since it was last taken.
    moved: bool,
}

impl TradeTail {
    /// The tail of a market recorded from `recording_start_ns`, going on from
    /// the `watermark` an earlier run left.
    pub(super) fn new(
        recording_start_ns: i64,
        segment_duration_ns: Option<i64>,
        watermark: Option<Watermark>,
    ) -> Self {
        let mut tail = Self {
            last_trade_id: String::new(),
            since_ns: recording_start_ns,
            received_ns: recording_start_ns,
            recording_start_ns,
            segment_duration_ns,
            interruption: None,
            restart: None,
            moved: true,
        };
        if let Some(watermark) = watermark {
            tail.last_trade_id = watermark.trade_id.unwrap_or_default();
            tail.since_ns = watermark.timestamp_ns;
            tail.interruption = Some(watermark.interruption.unwrap_or_else(|| Interruption {
                lost_at_ns: watermark.saved_at_ns,
                reason: "restart".to_owned(),
                restored_at_ns: None,
            }));
            tail.restart = Some(Restart {
                clean: watermark.clean,
                segment_start_ns: watermark.segment_start_ns,
                run_start_ns: recording_start_ns,
            });
            tail.moved = false;
        }
        tail
    }

    pub(super) fn last_trade_id(&self) -> Option<&str> {
        (!self.last_trade_id.is_empty()).then_some(self.last_trade_id.as_str())
    }

    /// The connection was lost. Lost again before any trade, the gap still
    /// starts at the first loss.
    pub(super) fn lost(&mut self, at_ns: i64, reason: &str) {
        self.moved = true;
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
    pub(super) fn recorded(
        &mut self,
        trade_id: &str,
        timestamp_ns: i64,
        received_ns: i64,
    ) -> Option<TradeGap> {
        let gap = self.interruption.take().map(|interruption| TradeGap {
            lost_at_ns: interruption.lost_at_ns,
            restored_at_ns: interruption
                .restored_at_ns
                .unwrap_or(interruption.lost_at_ns),
            reason: interruption.reason,
            last_trade_id: self.last_trade_id().map(str::to_owned),
            since_ns: self.since_ns,
            first_trade_id: trade_id.to_owned(),
            first_trade_ns: timestamp_ns,
            restart: self.restart.take(),
        });
        self.last_trade_id.clear();
        self.last_trade_id.push_str(trade_id);
        self.since_ns = timestamp_ns;
        self.received_ns = received_ns;
        self.moved = true;
        gap
    }

    /// The watermark to keep, if it has moved since the last one taken.
    pub(super) fn moved_watermark(&mut self, now_ns: i64) -> Option<Watermark> {
        std::mem::take(&mut self.moved).then(|| self.watermark(now_ns, false))
    }

    /// The watermark to keep. `clean` says that every row has been written.
    pub(super) fn watermark(&self, now_ns: i64, clean: bool) -> Watermark {
        // Until this run records a trade, the last one is an earlier run's.
        let (clean, segment_start_ns) = match &self.restart {
            Some(restart) => (restart.clean, restart.segment_start_ns),
            None => (
                clean,
                live_segment_start_for(
                    self.received_ns,
                    self.recording_start_ns,
                    self.segment_duration_ns,
                ),
            ),
        };
        Watermark {
            trade_id: self.last_trade_id().map(str::to_owned),
            timestamp_ns: self.since_ns,
            segment_start_ns,
            saved_at_ns: now_ns,
            clean,
            interruption: self.interruption.clone(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_gap_runs_from_the_first_loss_to_the_next_trade() {
        let mut tail = TradeTail::new(10, None, None);
        assert_eq!(tail.recorded("7", 20, 21), None);
        assert_eq!(tail.recorded("8", 30, 31), None);
        tail.lost(100, "reset");
        tail.restored(200);
        tail.lost(300, "closed");
        tail.restored(400);
        let gap = TradeGap {
            lost_at_ns: 100,
            restored_at_ns: 400,
            reason: "reset".to_owned(),
            last_trade_id: Some("8".to_owned()),
            since_ns: 30,
            first_trade_id: "12".to_owned(),
            first_trade_ns: 410,
            restart: None,
        };
        assert_eq!(tail.recorded("12", 410, 411), Some(gap));
        assert_eq!(tail.recorded("13", 420, 421), None);
        assert_eq!(tail.last_trade_id(), Some("13"));
    }

    #[test]
    fn a_gap_before_any_trade_starts_with_the_recording() {
        let mut tail = TradeTail::new(10, None, None);
        tail.lost(100, "reset");
        tail.restored(200);
        let gap = tail.recorded("1", 210, 211).unwrap();
        assert_eq!((gap.last_trade_id, gap.since_ns), (None, 10));
    }

    /// The next run goes on from the watermark: a loss it was still in keeps
    /// its time, and a run without a trade of its own passes on what it found.
    #[test]
    fn a_watermark_carries_the_tail_over_a_restart() {
        const MINUTE_NS: i64 = 60 * 1_000_000_000;
        let mut tail = TradeTail::new(5, Some(MINUTE_NS), None);
        tail.recorded("7", 3 * MINUTE_NS + 1, 3 * MINUTE_NS + 2);
        let first = tail.moved_watermark(3 * MINUTE_NS + 3).unwrap();
        assert_eq!(first.segment_start_ns, 3 * MINUTE_NS);
        assert!(!first.clean);
        assert_eq!(tail.moved_watermark(4 * MINUTE_NS), None);

        let start = 10 * MINUTE_NS;
        let idle = TradeTail::new(start, Some(MINUTE_NS), Some(first.clone()));
        let passed_on = idle.watermark(11 * MINUTE_NS, true);
        assert_eq!(passed_on.trade_id.as_deref(), Some("7"));
        assert!(!passed_on.clean, "what the first run lost is still lost");
        assert_eq!(passed_on.segment_start_ns, first.segment_start_ns);

        let start = 20 * MINUTE_NS;
        let mut tail = TradeTail::new(start, Some(MINUTE_NS), Some(passed_on));
        tail.restored(start + 1);
        let gap = tail.recorded("9", start + 2, start + 3).unwrap();
        assert_eq!(gap.reason, "restart");
        assert_eq!(gap.lost_at_ns, first.saved_at_ns);
        assert_eq!(gap.restored_at_ns, start + 1);
        assert_eq!(gap.last_trade_id.as_deref(), Some("7"));
        assert_eq!(gap.since_ns, 3 * MINUTE_NS + 1);
        let restart = gap.restart.unwrap();
        assert_eq!(restart.run_start_ns, start);
        assert!(tail.watermark(start + 4, true).clean);
    }
}
