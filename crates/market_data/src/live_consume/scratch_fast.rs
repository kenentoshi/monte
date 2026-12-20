//! The buffer an envelope's updates are read into, kept from one envelope to
//! the next on the same thread.
//!
//! The slot only ever holds an empty `Vec`. [`take_wire_updates`] leaves it
//! without one, and [`give_back`] is the only place a buffer is cleared, so a
//! buffer lost on the way (an envelope that fails after its updates were read)
//! costs the next envelope one allocation and nothing else.
use super::wire::WireUpdate;
use std::cell::Cell;

/// The most updates a thread keeps room for between envelopes.
pub(super) const MAX_RETAINED_WIRE_UPDATES: usize = 4_096;

thread_local! {
    static WIRE_UPDATES: Cell<Vec<WireUpdate>> = const { Cell::new(Vec::new()) };
}

/// An empty buffer, the kept one if there is one. A thread that is already
/// dropping its locals gets a new one.
pub(super) fn take_wire_updates() -> Vec<WireUpdate> {
    let updates = WIRE_UPDATES.try_with(Cell::take).unwrap_or_default();
    debug_assert!(updates.is_empty(), "a kept buffer still holds updates");
    #[cfg(feature = "profiling")]
    counts::note(|counts| {
        counts.takes += 1;
        counts.takes_from_empty += u64::from(updates.capacity() == 0);
    });
    updates
}

/// Empties `updates` and keeps it for the next envelope, unless it is too
/// large to keep or one is kept already.
pub(super) fn give_back(mut updates: Vec<WireUpdate>) {
    updates.clear();
    if updates.capacity() > MAX_RETAINED_WIRE_UPDATES {
        #[cfg(feature = "profiling")]
        counts::note(|counts| counts.dropped_over_cap += 1);
        return;
    }
    let _ = WIRE_UPDATES.try_with(|slot| {
        let held = slot.take();
        let vacant = held.capacity() == 0;
        slot.set(if vacant { updates } else { held });
        #[cfg(feature = "profiling")]
        counts::note(|counts| match vacant {
            true => counts.kept += 1,
            false => counts.dropped_occupied += 1,
        });
    });
}

/// Keeps `updates` as they are, which only a broken [`give_back`] would.
#[cfg(test)]
pub(super) fn plant(updates: Vec<WireUpdate>) {
    WIRE_UPDATES.with(|slot| slot.set(updates));
}

/// Whether this thread can still reach its slot.
#[cfg(test)]
pub(super) fn reachable() -> bool {
    WIRE_UPDATES.try_with(|_| ()).is_ok()
}

/// The kept buffer's length and capacity.
#[cfg(test)]
pub(super) fn held() -> (usize, usize) {
    WIRE_UPDATES.with(|slot| {
        let updates = slot.take();
        let held = (updates.len(), updates.capacity());
        slot.set(updates);
        held
    })
}

#[cfg(feature = "profiling")]
pub(super) mod counts {
    use std::cell::Cell;

    /// What became of this thread's update buffers.
    #[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
    pub struct WireUpdateBufferCounts {
        /// Envelopes that asked for a buffer.
        pub takes: u64,
        /// Those that got one with no room yet.
        pub takes_from_empty: u64,
        /// Buffers kept for the next envelope.
        pub kept: u64,
        /// Buffers dropped because one was kept already.
        pub dropped_occupied: u64,
        /// Buffers dropped because they were too large to keep.
        pub dropped_over_cap: u64,
    }

    thread_local! {
        static COUNTS: Cell<WireUpdateBufferCounts> = const {
            Cell::new(WireUpdateBufferCounts {
                takes: 0,
                takes_from_empty: 0,
                kept: 0,
                dropped_occupied: 0,
                dropped_over_cap: 0,
            })
        };
    }

    pub(super) fn note(change: impl FnOnce(&mut WireUpdateBufferCounts)) {
        let _ = COUNTS.try_with(|cell| {
            let mut counts = cell.get();
            change(&mut counts);
            cell.set(counts);
        });
    }

    /// This thread's counts so far.
    pub fn wire_update_buffer_counts() -> WireUpdateBufferCounts {
        COUNTS.with(Cell::get)
    }
}
