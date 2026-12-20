//! What reading an envelope's header allocates: one name when the header is
//! remembered, and exactly what spelling it out takes when it is not.
use monte_core::{InstrumentId, canonical_id};
use monte_market_data::live_consume::parse_market_data_envelope;
use monte_market_data::live_publish::envelope_instrument_id;
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::hint::black_box;

/// The system allocator, counting each thread's allocations.
struct Counts;

thread_local! {
    static ALLOCATIONS: Cell<usize> = const { Cell::new(0) };
}

fn note() {
    let _ = ALLOCATIONS.try_with(|count| count.set(count.get() + 1));
}

// SAFETY: every call goes to `System` unchanged.
unsafe impl GlobalAlloc for Counts {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        note();
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        note();
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        note();
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static ALLOCATOR: Counts = Counts;

fn allocations<T>(run: impl FnOnce() -> T) -> usize {
    let before = ALLOCATIONS.with(Cell::get);
    let made = black_box(run());
    let count = ALLOCATIONS.with(Cell::get) - before;
    drop(made);
    count
}

#[test]
fn a_remembered_header_allocates_its_name_and_any_other_no_more_than_before() {
    std::thread::spawn(|| {
        let symbol = |i: usize| format!("C{i:02}USDTP");
        let payload = |i: usize| {
            format!(
                r#"{{"exchange":"BINANCE","instrument":"{}","channel":"default","received_ts_ns":11,"updates":[]}}"#,
                symbol(i)
            )
        };
        let payloads: Vec<_> = (0..12).map(payload).collect();
        let parse = |i: usize| allocations(|| parse_market_data_envelope(payloads[i].as_bytes()).unwrap());
        // Every id is interned, and the table full, before anything is counted.
        for i in 0..12 {
            parse(i);
        }
        let spelled_out = |i: usize| {
            let symbol = symbol(i);
            allocations(|| {
                let id = envelope_instrument_id("BINANCE", &symbol);
                let name = canonical_id(&id).into_owned();
                let id = InstrumentId::from(name.as_str());
                (name, id)
            })
        };
        assert!(spelled_out(0) >= 3, "{}", spelled_out(0));
        for i in 0..12 {
            assert_eq!(spelled_out(i), spelled_out(0));
            let expected = parse(0) - 1 + if i < 8 { 1 } else { spelled_out(i) };
            assert_eq!(parse(i), expected, "header {i}");
        }
    })
    .join()
    .unwrap();
}
