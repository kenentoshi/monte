//! Hands book rows and public trades to a [`QueueTracker`] as they arrived,
//! before a `Feed` applies them: a `Feed` takes trades that lead the book off
//! its levels, and the tracker does so itself.

use crate::market_data::{
    BookSnapshot, LevelUpdate, MarketDataUpdate, MarketDataUpdatePayload, SnapshotUpdate,
};
use crate::{BookUpdate, FeedBookLevel, MultiLevelBookUpdate};
use monte_core::Side;
use monte_core::queue_position::{BookRowChange, QueueTracker, RowLevels};

/// A row that says nothing about any level, for a book this cannot read.
struct NoLevels;

impl RowLevels for NoLevels {
    fn qty_after(&self, _: Side, _: f64) -> Option<f64> {
        None
    }

    fn is_empty(&self) -> bool {
        true
    }
}

impl RowLevels for BookSnapshot {
    fn qty_after(&self, side: Side, px: f64) -> Option<f64> {
        let levels = match side {
            Side::Buy => &self.bids,
            Side::Sell => &self.asks,
        };
        levels
            .iter()
            .find(|level| level.price == px)
            .map(FeedBookLevel::quantity)
    }

    fn is_empty(&self) -> bool {
        self.bids.is_empty() && self.asks.is_empty()
    }
}

impl RowLevels for BookUpdate {
    fn qty_after(&self, side: Side, px: f64) -> Option<f64> {
        (self.side == side && self.price == px).then_some(self.qty_after)
    }

    fn is_empty(&self) -> bool {
        false
    }
}

impl RowLevels for MultiLevelBookUpdate {
    fn qty_after(&self, side: Side, px: f64) -> Option<f64> {
        self.updates
            .iter()
            .rev()
            .find_map(|update| update.qty_after(side, px))
    }

    fn is_empty(&self) -> bool {
        self.updates.is_empty()
    }
}

/// Applies `update` to the tracker of its instrument. An update that is
/// neither a book row nor a public trade does nothing.
pub fn track_queue(tracker: &mut QueueTracker, update: &MarketDataUpdate) {
    let content = update.header.book_content.as_deref();
    match &update.payload {
        MarketDataUpdatePayload::Snapshot(SnapshotUpdate::BookSnapshot(snapshot)) => {
            tracker.on_book_row(content, BookRowChange::Snapshot(snapshot));
        }
        MarketDataUpdatePayload::Level(LevelUpdate::BookUpdate(level)) => {
            tracker.on_book_row(content, BookRowChange::Delta(level));
        }
        MarketDataUpdatePayload::Level(LevelUpdate::MultiLevelBookUpdate(levels)) => {
            tracker.on_book_row(content, BookRowChange::Delta(levels));
        }
        MarketDataUpdatePayload::PublicTrade(trade) => {
            let trade = trade.trade_update();
            tracker.on_trade(
                trade.trade_id,
                trade.price,
                trade.size,
                trade.side,
                trade
                    .venue_timestamp_ns
                    .and_then(|ts_ns| i64::try_from(ts_ns / 1_000_000).ok()),
            );
        }
        _ if update.updates_book() => {
            tracker.on_book_row(None, BookRowChange::Delta(&NoLevels));
        }
        _ => {}
    }
}
