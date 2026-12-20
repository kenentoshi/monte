//! How often a side's last level alone shows that its depth cap drops nothing.
use crate::MIN_RETAINED_LEVELS;
use std::cell::Cell;

/// This thread's trims of sides long enough to lose a level.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DepthTrimCounts {
    pub eligible: u64,
    /// Those the last level answered, without a search.
    pub hits: u64,
}

thread_local! {
    static COUNTS: Cell<DepthTrimCounts> = const {
        Cell::new(DepthTrimCounts { eligible: 0, hits: 0 })
    };
}

pub(crate) fn note(levels: usize, hit: bool) {
    if levels <= MIN_RETAINED_LEVELS {
        return;
    }
    let _ = COUNTS.try_with(|cell| {
        let counts = cell.get();
        cell.set(DepthTrimCounts {
            eligible: counts.eligible + 1,
            hits: counts.hits + u64::from(hit),
        });
    });
}

/// This thread's counts so far.
pub fn depth_trim_counts() -> DepthTrimCounts {
    COUNTS.with(Cell::get)
}
