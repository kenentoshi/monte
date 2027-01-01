//! The canonical instrument of an envelope's header, remembered per thread.
//!
//! A consumer reads the same few headers for as long as it runs, and spelling
//! one out takes several allocations and a lookup among every id the process
//! has made. The first [`MAX_KNOWN`] headers a thread sees are remembered and
//! never replaced, so a thread that reads more instruments than that pays a
//! few comparisons for the rest and nothing else.
use super::canonical_instrument;
use monte_core::InstrumentId;
use std::cell::RefCell;

/// How many headers a thread remembers.
pub(super) const MAX_KNOWN: usize = 8;

/// The longest header, exchange and instrument together, worth a place.
const MAX_KEY_BYTES: usize = 64;

struct Known {
    exchange: String,
    raw_instrument: String,
    canonical: String,
    id: InstrumentId,
}

thread_local! {
    static KNOWN: RefCell<Vec<Known>> = const { RefCell::new(Vec::new()) };
}

/// [`canonical_instrument`] and the id it names. Both depend on the header
/// alone, so what is remembered is what would be worked out again, down to the
/// allocation an interned id shares.
pub(super) fn canonical(exchange: &str, raw_instrument: &str) -> (String, InstrumentId) {
    let remembered = KNOWN.try_with(|known| {
        known
            .borrow()
            .iter()
            .find(|known| known.exchange == exchange && known.raw_instrument == raw_instrument)
            .map(|known| (known.canonical.clone(), known.id.clone()))
    });
    #[cfg(feature = "profiling")]
    counts::note(matches!(remembered, Ok(Some(_))));
    if let Ok(Some(remembered)) = remembered {
        return remembered;
    }
    let canonical = canonical_instrument(exchange, raw_instrument);
    let id = InstrumentId::from(canonical.as_str());
    if exchange.len() + raw_instrument.len() <= MAX_KEY_BYTES {
        let _ = KNOWN.try_with(|known| {
            let mut known = known.borrow_mut();
            if known.len() < MAX_KNOWN {
                known.push(Known {
                    exchange: exchange.to_owned(),
                    raw_instrument: raw_instrument.to_owned(),
                    canonical: canonical.clone(),
                    id: id.clone(),
                });
            }
        });
    }
    (canonical, id)
}

/// How many headers this thread remembers.
#[cfg(any(test, feature = "profiling"))]
pub(super) fn known() -> usize {
    KNOWN.with(|known| known.borrow().len())
}

#[cfg(feature = "profiling")]
pub(super) mod counts {
    use std::cell::Cell;

    /// How this thread's envelope headers were read.
    #[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
    pub struct InstrumentMemoCounts {
        /// Headers that were remembered.
        pub hits: u64,
        /// Headers that had to be spelled out.
        pub misses: u64,
        /// Headers remembered now, which is every one seen while there is
        /// still a place.
        pub known: usize,
    }

    thread_local! {
        static HITS_AND_MISSES: Cell<(u64, u64)> = const { Cell::new((0, 0)) };
    }

    pub(super) fn note(hit: bool) {
        let _ = HITS_AND_MISSES.try_with(|cell| {
            let (hits, misses) = cell.get();
            cell.set((hits + u64::from(hit), misses + u64::from(!hit)));
        });
    }

    /// This thread's counts so far.
    pub fn instrument_memo_counts() -> InstrumentMemoCounts {
        let (hits, misses) = HITS_AND_MISSES.with(Cell::get);
        InstrumentMemoCounts {
            hits,
            misses,
            known: super::known(),
        }
    }
}
