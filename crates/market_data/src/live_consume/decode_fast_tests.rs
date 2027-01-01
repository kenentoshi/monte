//! Sizing the decoded lists ahead changes nothing they hold.
use super::row_times::RowTimes;
use super::scratch_fast_tests::random_update;
use super::wire::{FlatUpdate, WireUpdate};
use super::{
    book_update_from_value, canonical, decode_fast, decode_wire_update_list, flat_levels,
    flush_pending_book_updates, parse_normalized_update, update_type,
};
use anyhow::Result;
use monte_core::{InstrumentId, Timestamp};
use monte_engine::{BookSnapshot, MarketDataUpdate, SourceExchange};
use monte_feed::{BookUpdate, ScalarUpdate, TradeUpdate};
use rand::{Rng, SeedableRng, rngs::StdRng};
use serde_json::Value as JsonValue;
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

/// The system allocator, counting what each thread asks it to regrow.
struct CountsReallocs;

thread_local! {
    static REALLOCS: Cell<usize> = const { Cell::new(0) };
}

// SAFETY: every call goes to `System` unchanged.
unsafe impl GlobalAlloc for CountsReallocs {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let _ = REALLOCS.try_with(|count| count.set(count.get() + 1));
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static ALLOCATOR: CountsReallocs = CountsReallocs;

const D: &str = r#"{"price":1.5,"qty_after":2.0,"side":"buy","type":"BookDelta"}"#;
const T: &str =
    r#"{"price":9.0,"quantity":1.0,"side":"sell","trade_id":"core:9:0","type":"Trade"}"#;
const B: &str = r#"{"asks":[{"price":2.0,"quantity":1.0}],"bids":[{"price":1.0,"quantity":3.5}],"type":"BookSnapshot"}"#;
const V: &str = r#"{"key":"k","type":"Scalar","value":-1.5}"#;
const S: &str = r#"{"message":"bbo","type":"Status"}"#;
const R: &str = r#"{"type":"RowBoundary"}"#;
/// A delta only the field-by-field parser reads.
const L: &str = r#"{"price":"1.5","qty_after":2.0,"side":"buy","type":"BookDelta"}"#;

/// One it reads and refuses.
const M: &str = r#"{"price":1.0,"qty_after":2.0,"side":"middle","type":"BookDelta"}"#;

/// The decoder that grew both lists as it went.
fn decode_by_lists(
    updates: Vec<WireUpdate>,
    instrument: &InstrumentId,
    timestamp_ns: Timestamp,
    envelope_source_sequence: Option<u64>,
    venue_ts_ns: Option<Timestamp>,
) -> Result<Vec<MarketDataUpdate>> {
    let source = SourceExchange::from_instrument(instrument);
    let seq_gated = source.trades_lead_the_book_by_sequence();
    let onchain = source.is_onchain();
    let mut parsed_updates = Vec::with_capacity(updates.len());
    let mut pending_book_updates = Vec::new();
    for update in updates {
        let mut normalized = match update {
            WireUpdate::Update(update) => vec![*update],
            WireUpdate::Flat(FlatUpdate::BookDelta {
                side,
                price,
                qty_before,
                qty_after,
                level,
            }) => {
                let mut update = BookUpdate::new(
                    timestamp_ns,
                    side,
                    price,
                    qty_before.unwrap_or(0.0),
                    qty_after,
                );
                if let Some(level) = level {
                    update = update.with_level(level as usize);
                }
                pending_book_updates.push(update);
                continue;
            }
            WireUpdate::Flat(FlatUpdate::Trade {
                side,
                price,
                quantity,
                trade_id,
                parsed_trade_id,
                trade_ts_ns,
            }) => {
                let header_ts_ns = trade_ts_ns.map(|ts| ts as Timestamp);
                let header_ts_ns = header_ts_ns.filter(|ts| *ts != timestamp_ns);
                let mut u = MarketDataUpdate::trade_update(
                    instrument.clone(),
                    TradeUpdate::new(timestamp_ns, side, price, quantity)
                        .with_venue_time(header_ts_ns)
                        .with_trade_id(trade_id),
                );
                u.header.venue_timestamp_ns = header_ts_ns;
                if seq_gated {
                    u.header.source_sequence = parsed_trade_id
                        .as_ref()
                        .and_then(|id| crate::atlas::parse_trade_core_seq(id.as_str()))
                        .or(envelope_source_sequence);
                    u.header.venue_timestamp_ns = venue_ts_ns;
                }
                vec![u]
            }
            WireUpdate::Flat(FlatUpdate::BookSnapshot { bids, asks }) => {
                let mut u = MarketDataUpdate::book_snapshot(BookSnapshot::new(
                    timestamp_ns,
                    instrument.clone(),
                    flat_levels(bids),
                    flat_levels(asks),
                ));
                if seq_gated {
                    u.header.source_sequence = envelope_source_sequence;
                    u.header.venue_timestamp_ns = venue_ts_ns;
                }
                vec![u]
            }
            WireUpdate::Flat(FlatUpdate::Scalar { key, value }) => {
                vec![MarketDataUpdate::scalar_update(ScalarUpdate::new(
                    timestamp_ns,
                    instrument.clone(),
                    key,
                    value,
                ))]
            }
            WireUpdate::Flat(FlatUpdate::Status | FlatUpdate::RowBoundary) => Vec::new(),
            WireUpdate::Legacy(value) => {
                if update_type(&value)? == "bookdelta" {
                    pending_book_updates.push(book_update_from_value(&value, timestamp_ns)?);
                    continue;
                }
                let mut legacy = parse_normalized_update(
                    &value,
                    instrument.clone(),
                    timestamp_ns,
                    &mut RowTimes::default(),
                )?;
                if seq_gated {
                    let trade_seq = value
                        .get("trade_id")
                        .and_then(JsonValue::as_str)
                        .and_then(crate::atlas::parse_trade_core_seq);
                    for u in &mut legacy {
                        if u.header.source_sequence.is_none() {
                            u.header.source_sequence = trade_seq.or(envelope_source_sequence);
                        }
                        if u.header.venue_timestamp_ns.is_none() {
                            u.header.venue_timestamp_ns = venue_ts_ns;
                        }
                    }
                }
                legacy
            }
        };
        flush_pending_book_updates(
            &mut parsed_updates,
            &mut pending_book_updates,
            instrument.clone(),
            timestamp_ns,
            seq_gated.then_some((envelope_source_sequence, venue_ts_ns)),
            |_| None,
        );
        if onchain {
            // An on-chain recorder publishes whole updates stamped with block
            // time; move them onto the envelope's.
            for update in &mut normalized {
                update.set_timestamp(timestamp_ns);
            }
        }
        parsed_updates.extend(normalized);
    }
    flush_pending_book_updates(
        &mut parsed_updates,
        &mut pending_book_updates,
        instrument.clone(),
        timestamp_ns,
        seq_gated.then_some((envelope_source_sequence, venue_ts_ns)),
        |_| None,
    );
    Ok(parsed_updates)
}

fn read(json: &str) -> Vec<WireUpdate> {
    canonical::parse_updates(json.as_bytes(), false)
        .unwrap_or_else(|| serde_json::from_str(json).unwrap())
}

fn reallocs(run: impl FnOnce()) -> usize {
    let before = REALLOCS.with(Cell::get);
    run();
    REALLOCS.with(Cell::get) - before
}

/// How many updates `json` decodes to, after checking them against the
/// decoder that sized nothing.
#[track_caller]
fn decoded_the_same(json: &str, venue: &str) -> Option<usize> {
    let instrument = InstrumentId::from(format!("{venue}.BTCUSDTP"));
    let sized = decode_wire_update_list(
        read(json),
        &instrument,
        11,
        Some(12),
        Some(10),
        &mut RowTimes::default(),
    );
    let grown = decode_by_lists(read(json), &instrument, 11, Some(12), Some(10));
    assert_eq!(format!("{sized:?}"), format!("{grown:?}"), "{venue} {json}");
    sized.ok().map(|updates| updates.len())
}

const VENUES: [&str; 3] = ["BINANCE", "ATLAS", "KURU"];

#[test]
fn what_ends_a_run_of_deltas_is_counted_as_decoding_takes_it() {
    for (updates, len) in [
        (vec![], 0),
        (vec![D], 1),
        (vec![D, D, D], 1),
        (vec![D, S, D], 2),
        (vec![D, R, D], 2),
        (vec![D, T, D], 3),
        (vec![D, T], 2),
        (vec![D, D, B, V, D, D], 4),
        (vec![S, D], 1),
        (vec![R, R, D, D, R], 1),
        (vec![S, S], 0),
        (vec![D, S, R, S, D, D], 2),
        (vec![T, T, B, V], 4),
    ] {
        let json = format!("[{}]", updates.join(","));
        assert_eq!(decode_fast::output_len(&read(&json)), Some(len), "{json}");
        for venue in VENUES {
            assert_eq!(decoded_the_same(&json, venue), Some(len), "{venue} {json}");
        }
    }
    assert_eq!(
        decode_fast::delta_run_len(&read(&format!("[{D},{D},{S},{D}]"))),
        2
    );
    assert_eq!(decode_fast::delta_run_len(&read(&format!("[{R},{D}]"))), 0);
    assert_eq!(decode_fast::delta_run_len(&[]), 0);
}

/// One update that has to be parsed leaves the whole list uncounted, and the
/// run it goes on with whole.
#[test]
fn a_list_that_cannot_be_counted_decodes_the_same() {
    for (updates, len) in [
        (vec![L], 1),
        (vec![D, L, D], 1),
        (vec![L, D, S, L, D], 2),
        (vec![D, T, L, D, B], 4),
    ] {
        let json = format!("[{}]", updates.join(","));
        assert_eq!(decode_fast::output_len(&read(&json)), None, "{json}");
        for venue in VENUES {
            assert_eq!(decoded_the_same(&json, venue), Some(len), "{venue} {json}");
        }
    }
}

#[test]
fn random_lists_decode_as_they_did_before_they_were_sized() {
    let mut rng = StdRng::seed_from_u64(31);
    let (mut counted, mut refused) = (0, 0);
    for round in 0..6_000 {
        let venue = VENUES[round % VENUES.len()];
        let instrument = format!("{venue}.BTCUSDTP");
        let mut updates: Vec<_> = (0..rng.random_range(0..14))
            .map(|_| random_update(&mut rng, &instrument))
            .collect();
        if rng.random_range(0..8) == 0 {
            updates.insert(rng.random_range(0..=updates.len()), M.to_owned());
        }
        let json = format!("[{}]", updates.join(","));
        counted += usize::from(decode_fast::output_len(&read(&json)).is_some());
        refused += usize::from(decoded_the_same(&json, venue).is_none());
    }
    assert!(
        counted > 1_000 && refused > 50,
        "{counted} counted, {refused} refused"
    );
}

/// Neither list is ever regrown, whatever more than asked for an allocator or
/// a later standard library may give.
#[test]
fn a_counted_list_is_decoded_without_regrowing_anything() {
    let deltas = |count: usize| vec![D; count].join(",");
    let instrument = InstrumentId::from("BINANCE.BTCUSDTP");
    for json in [
        format!("[{}]", deltas(300)),
        format!(
            "[{},{T},{},{R},{},{B},{V},{S},{}]",
            deltas(40),
            deltas(9),
            deltas(70),
            deltas(5)
        ),
        format!("[{}]", vec![T; 60].join(",")),
        format!("[{}]", vec![format!("{},{R}", deltas(6)); 30].join(",")),
    ] {
        let decode = |updates| {
            let mut times = RowTimes::default();
            drop(
                decode_wire_update_list(updates, &instrument, 11, None, None, &mut times).unwrap(),
            );
        };
        decode(read(&json));
        let updates = read(&json);
        assert_eq!(reallocs(|| decode(updates)), 0, "{json}");
    }
    // What the count is of: the decoder before regrew the run.
    let updates = read(&format!("[{}]", deltas(300)));
    assert!(reallocs(|| drop(decode_by_lists(updates, &instrument, 11, None, None).unwrap())) > 0);
}
