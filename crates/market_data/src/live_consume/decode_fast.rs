//! How much room decoding an envelope's updates needs, counted ahead of it.
//!
//! A run of deltas decodes to one level batch, so the number of updates on the
//! wire says little about either list decoding fills. These counts size them.
//! They are only ever a capacity: nothing about what is decoded, or in which
//! order, may depend on them, and a debug build checks that they were right.
use super::wire::{FlatUpdate, WireUpdate};

/// How many updates `updates` decode to, or `None` when one of them has to be
/// parsed to know.
pub(super) fn output_len(updates: &[WireUpdate]) -> Option<usize> {
    let mut len = 0;
    let mut in_run = false;
    for update in updates {
        let is_delta = matches!(update, WireUpdate::Flat(FlatUpdate::BookDelta { .. }));
        match update {
            WireUpdate::Legacy(_) => return None,
            WireUpdate::Flat(FlatUpdate::BookDelta { .. }) => len += usize::from(!in_run),
            // They end a run and give nothing themselves.
            WireUpdate::Flat(FlatUpdate::Status | FlatUpdate::RowBoundary) => {}
            WireUpdate::Update(_)
            | WireUpdate::Flat(
                FlatUpdate::Trade { .. }
                | FlatUpdate::BookSnapshot { .. }
                | FlatUpdate::Scalar { .. },
            ) => len += 1,
        }
        in_run = is_delta;
    }
    Some(len)
}

/// How many deltas `updates` starts with.
pub(super) fn delta_run_len(updates: &[WireUpdate]) -> usize {
    updates
        .iter()
        .take_while(|update| matches!(update, WireUpdate::Flat(FlatUpdate::BookDelta { .. })))
        .count()
}

/// Checks, in a debug build, that a list holds as many entries as it was
/// given room for.
#[inline(always)]
pub(super) fn check_len(what: &str, len: usize, counted: usize) {
    debug_assert_eq!(len, counted, "{what} counted wrongly ahead of decoding");
}
