//! Ondo has two archives. `ondo_recorder` writes every market of one process
//! under `ondo/events`, `ondo_all_recorder` the perpetuals it is given under
//! `ondo/perp/events`, each with its own schema and market definition.

use super::recorded_markets::market_dir_name;
use anyhow::Result;
use std::path::Path;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum OndoLayout {
    /// `ondo/perp/events`, from `crate::ondo`.
    Perps,
    /// `ondo/events`, from `crate::ondo_all`.
    AllMarkets,
}

/// The archive under `market_data_root` holding `instrument`: `Perps` if
/// neither does, so a missing recording is reported as any venue's is. One
/// held by both is an error: their books must not be mixed or picked between
/// silently.
pub(super) fn ondo_layout(market_data_root: &Path, instrument: &str) -> Result<OndoLayout> {
    let venue = market_data_root.join("ondo");
    if market_dir_name(&venue.join("events"), instrument)?.is_none() {
        return Ok(OndoLayout::Perps);
    }
    anyhow::ensure!(
        market_dir_name(&venue.join("perp/events"), instrument)?.is_none(),
        "{instrument} is recorded under both ondo/events and ondo/perp/events of {}; \
         replay one archive at a time",
        market_data_root.display()
    );
    Ok(OndoLayout::AllMarkets)
}
