//! Publishing to a ring that is already there allocates nothing, however the
//! envelope's updates and book content are handed over.
#![cfg(target_os = "linux")]
use monte_feed::{BookContent, DepthStamp, OwnerBand};
use monte_market_data::live_publish::{
    LiveBookLevel, LiveEnvelopeMeta, LiveMarketDataUpdate, LivePublishRow, LiveSide,
};
use monte_market_data::shm::{ShmPublisher, ShmPublisherConfig};
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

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

const SUBJECT: &str = "md.test.allocations.default";

/// Removes the namespace's directory when dropped.
struct Namespace(String);

impl Drop for Namespace {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(format!("/dev/shm/monte-md-{}", self.0));
    }
}

fn delta(price: f64) -> LiveMarketDataUpdate {
    LiveMarketDataUpdate::BookDelta {
        side: LiveSide::Buy,
        price,
        qty_before: None,
        qty_after: 1.0,
        level: None,
    }
}

/// Content that is too long to be held inline, so that cloning it allocates.
fn content() -> BookContent {
    let depth = DepthStamp {
        depth_id: 50,
        seq: 7,
        content_ts_ms: 1_792_676_100_123,
    };
    let band = OwnerBand {
        limit_px_bits: 0,
        depth: 0,
    };
    BookContent {
        depths: [depth; 3].into_iter().collect(),
        bid_bands: [band; 3].into_iter().collect(),
        ask_bands: [band; 3].into_iter().collect(),
        ..BookContent::default()
    }
}

#[test]
fn an_envelope_for_an_open_ring_allocates_nothing() {
    let namespace = Namespace(format!("allocations-{}", std::process::id()));
    let publisher = ShmPublisher::open(ShmPublisherConfig {
        ring_bytes: 1 << 20,
        ..ShmPublisherConfig::from_url(&format!("shm://{}", namespace.0)).unwrap()
    })
    .unwrap();
    let meta = LiveEnvelopeMeta::new("BINANCE", "BTCUSDTP", 1, "s", 5, 6).with_market_type("usdm");
    let snapshot = LiveMarketDataUpdate::BookSnapshot {
        bids: vec![LiveBookLevel::new(1.0, 2.0); 500],
        asks: vec![LiveBookLevel::new(1.5, 2.0); 500],
    };
    let row = |updates| LivePublishRow {
        updates,
        content: Some(content()),
    };
    let rows = [
        row(vec![delta(1.0), delta(2.0)]),
        row(vec![delta(3.0)]),
        row(vec![snapshot]),
    ];
    let allocations = |publish: &dyn Fn()| {
        // Makes the ring, and the writer's buffer long enough.
        publish();
        let before = ALLOCATIONS.get();
        publish();
        ALLOCATIONS.get() - before
    };
    let cloned = allocations(&|| drop(content()));
    assert!(cloned >= 3, "the counter works: {cloned}");
    for rows in [&rows[..], &rows[..2], &[]] {
        let count = allocations(&|| publisher.publish_rows(SUBJECT, &meta, rows).unwrap());
        assert_eq!(count, 0, "{} rows", rows.len());
    }
    for row in &rows {
        let publish = || {
            publisher
                .publish_updates(SUBJECT, &meta, &row.updates)
                .unwrap()
        };
        assert_eq!(allocations(&publish), 0);
    }
}
