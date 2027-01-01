//! When the quantities in a book row are from.
//!
//! A venue book can be merged from several depths, each with its own frames.
//! A price that changes from one depth to another is published with the new
//! depth's quantity, which can be older than the frame that caused the row, so
//! the row's timestamp says nothing about when a quantity was true. A
//! [`BookContent`] says, for every price, which depth supplies it and the
//! venue time of that depth's last frame.

use crate::Side;
use serde::{Deserialize, Serialize};
use smallvec::SmallVec;

/// An [`OwnerBand::depth`] for prices no depth vouches for: their quantities are
/// from different frames, so [`BookContent::owner`] is `None` there.
pub const NO_OWNER: u8 = u8::MAX;

/// One synced depth, and the last frame applied to it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DepthStamp {
    pub depth_id: u16,
    pub seq: u64,
    /// The venue's time of the depth's last frame, in milliseconds, rounded
    /// down.
    pub content_ts_ms: i64,
}

/// The prices of one side that one depth supplies, from where the band before
/// it ends out to `limit_px_bits`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OwnerBand {
    /// Bit pattern of the outermost price in the band, which the band
    /// includes. Positive prices order as their bit patterns do, so bands are
    /// compared as integers: `0` and `u64::MAX` mean the band has no end, and
    /// `u64::MAX` is not a price.
    pub limit_px_bits: u64,
    /// Index into [`BookContent::depths`], or [`NO_OWNER`].
    pub depth: u8,
}

/// Which depth supplies each price of a book row, and how old it is.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BookContent {
    /// Every depth synced after the row.
    pub depths: SmallVec<[DepthStamp; 2]>,
    /// From the best price outward. No depth supplies a price past the last.
    pub bid_bands: SmallVec<[OwnerBand; 3]>,
    pub ask_bands: SmallVec<[OwnerBand; 3]>,
    /// The whole book, sent because a depth subscribed or resubscribed.
    pub is_full_snapshot: bool,
    /// The recorder's own periodic image of the book, stamped with its clock.
    pub is_synthetic_image: bool,
    /// The levels removed because a depth lost its place in its sequence.
    pub is_depth_invalidation: bool,
}

impl BookContent {
    /// The depth that supplies `px`, or `None` when no synced depth reaches
    /// it or its band is [`NO_OWNER`].
    pub fn owner(&self, side: Side, px: f64) -> Option<DepthStamp> {
        let bits = px.to_bits();
        let band = match side {
            Side::Buy => self
                .bid_bands
                .iter()
                .find(|band| bits >= band.limit_px_bits),
            Side::Sell => self
                .ask_bands
                .iter()
                .find(|band| bits <= band.limit_px_bits),
        }?;
        self.depths.get(usize::from(band.depth)).copied()
    }

    /// The oldest synced depth's content time. For monitoring only: a price
    /// is as old as its [`Self::owner`].
    pub fn min_synced_depth_ts_ms(&self) -> Option<i64> {
        self.depths.iter().map(|depth| depth.content_ts_ms).min()
    }

    /// The stamp of `depth_id`, if it is synced.
    pub fn depth(&self, depth_id: u16) -> Option<DepthStamp> {
        self.depths
            .iter()
            .find(|depth| depth.depth_id == depth_id)
            .copied()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use smallvec::smallvec;

    fn next_up(px: f64) -> f64 {
        f64::from_bits(px.to_bits() + 1)
    }

    fn next_down(px: f64) -> f64 {
        f64::from_bits(px.to_bits() - 1)
    }

    /// The outermost price of a band is in it, on both sides; one step
    /// further belongs to the next band, or to none.
    #[test]
    fn a_band_includes_its_outermost_price() {
        let content = BookContent {
            depths: smallvec![
                DepthStamp {
                    depth_id: 1,
                    seq: 9,
                    content_ts_ms: 1_000
                },
                DepthStamp {
                    depth_id: 50,
                    seq: 8,
                    content_ts_ms: 980
                },
            ],
            bid_bands: smallvec![
                OwnerBand {
                    limit_px_bits: 100.0_f64.to_bits(),
                    depth: 0
                },
                OwnerBand {
                    limit_px_bits: 95.0_f64.to_bits(),
                    depth: 1
                },
            ],
            ask_bands: smallvec![
                OwnerBand {
                    limit_px_bits: 101.0_f64.to_bits(),
                    depth: 0
                },
                OwnerBand {
                    limit_px_bits: 106.0_f64.to_bits(),
                    depth: 1
                },
            ],
            ..BookContent::default()
        };
        let depth = |side, px| content.owner(side, px).map(|stamp| stamp.depth_id);
        assert_eq!(depth(Side::Buy, 100.0), Some(1));
        assert_eq!(depth(Side::Buy, next_down(100.0)), Some(50));
        assert_eq!(depth(Side::Buy, 95.0), Some(50));
        assert_eq!(depth(Side::Buy, next_down(95.0)), None);
        assert_eq!(depth(Side::Sell, 101.0), Some(1));
        assert_eq!(depth(Side::Sell, next_up(101.0)), Some(50));
        assert_eq!(depth(Side::Sell, 106.0), Some(50));
        assert_eq!(depth(Side::Sell, next_up(106.0)), None);
        assert_eq!(content.min_synced_depth_ts_ms(), Some(980));
    }

    /// A [`NO_OWNER`] band hides its prices from the band outside it.
    #[test]
    fn a_band_without_an_owner_is_a_hole() {
        let band = |px: f64, depth| OwnerBand {
            limit_px_bits: px.to_bits(),
            depth,
        };
        let content = BookContent {
            depths: smallvec![
                DepthStamp {
                    depth_id: 1000,
                    seq: 8,
                    content_ts_ms: 980
                },
                DepthStamp {
                    depth_id: 1,
                    seq: 9,
                    content_ts_ms: 1_000
                },
            ],
            bid_bands: smallvec![band(100.0, 1), band(98.0, NO_OWNER), band(90.0, 0)],
            ask_bands: smallvec![band(101.0, 1), band(103.0, NO_OWNER), band(110.0, 0)],
            ..BookContent::default()
        };
        assert!(!content.bid_bands.spilled() && !content.ask_bands.spilled());
        let depth = |side, px| content.owner(side, px).map(|stamp| stamp.depth_id);
        assert_eq!(depth(Side::Buy, 100.0), Some(1));
        assert_eq!(depth(Side::Buy, 99.0), None);
        assert_eq!(depth(Side::Buy, 98.0), None);
        assert_eq!(depth(Side::Buy, next_down(98.0)), Some(1000));
        assert_eq!(depth(Side::Sell, 101.0), Some(1));
        assert_eq!(depth(Side::Sell, 103.0), None);
        assert_eq!(depth(Side::Sell, next_up(103.0)), Some(1000));
        assert_eq!(depth(Side::Sell, next_up(110.0)), None);
    }

    /// A depth holding fewer levels than it publishes covers its whole side.
    #[test]
    fn an_open_band_reaches_every_price() {
        let open = |limit_px_bits| {
            smallvec![OwnerBand {
                limit_px_bits,
                depth: 0
            }]
        };
        let content = BookContent {
            depths: smallvec![DepthStamp {
                depth_id: 50,
                seq: 1,
                content_ts_ms: 7
            }],
            bid_bands: open(0),
            ask_bands: open(u64::MAX),
            ..BookContent::default()
        };
        assert!(content.owner(Side::Buy, f64::MIN_POSITIVE).is_some());
        assert!(content.owner(Side::Sell, f64::MAX).is_some());
        assert_eq!(BookContent::default().owner(Side::Buy, 1.0), None);
    }
}
