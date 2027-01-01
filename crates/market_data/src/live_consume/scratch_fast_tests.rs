//! The kept update buffer changes nothing an envelope parses to, whichever
//! way the envelope before it ended.
use super::scratch_fast::{self, MAX_RETAINED_WIRE_UPDATES, give_back, held, take_wire_updates};
use super::wire::{FlatUpdate, WireUpdate};
use super::{
    canonical, decode_wire_updates, parse_venue_envelope, parse_venue_envelope_in_two_passes,
};
use crate::live_publish::{encode_live_updates, live_updates_from_market_data_updates};
use monte_core::{InstrumentId, Side};
use monte_engine::MarketDataUpdate;
use monte_feed::{BookUpdate, MultiLevelBookUpdate};
use rand::{Rng, SeedableRng, rngs::StdRng};

const DELTA: &str = r#"{"price":1.5,"qty_after":2.0,"side":"buy","type":"BookDelta"}"#;
/// A delta only the field-by-field parser reads.
const SPELLED: &str = r#"{"price":"1.5","qty_after":2.0,"side":"buy","type":"BookDelta"}"#;
/// One it reads and refuses.
const REFUSED: &str = r#"{"price":1.0,"qty_after":2.0,"side":"middle","type":"BookDelta"}"#;

/// Runs `test` on a thread that has kept no buffer yet.
fn on_a_new_thread(test: impl FnOnce() + Send + 'static) {
    if let Err(panic) = std::thread::spawn(test).join() {
        std::panic::resume_unwind(panic);
    }
}

fn envelope_of(exchange: &str, instrument: &str, updates: &str) -> String {
    format!(
        r#"{{"exchange":"{exchange}","instrument":"{instrument}","channel":"default","publisher_sequence":7,"event_ts_ns":10,"received_ts_ns":11,"source":{{"source_sequence":12}},"updates":[{updates}],"published_ts_ns":13}}"#
    )
}

fn envelope(updates: &str) -> String {
    envelope_of("BINANCE", "BTCUSDTP", updates)
}

#[track_caller]
fn assert_same_parse(payload: &str) {
    let kept = format!("{:?}", parse_venue_envelope(payload.as_bytes()));
    let fresh = format!(
        "{:?}",
        parse_venue_envelope_in_two_passes(payload.as_bytes())
    );
    assert_eq!(kept, fresh, "{payload}");
}

/// Leaves a buffer with room for `room` updates in the slot.
fn warm(room: usize) {
    give_back(Vec::with_capacity(room));
    assert_eq!(held(), (0, room));
}

fn flat_boundaries(count: usize) -> Vec<WireUpdate> {
    (0..count)
        .map(|_| WireUpdate::Flat(FlatUpdate::RowBoundary))
        .collect()
}

#[test]
fn an_empty_array_takes_no_buffer() {
    on_a_new_thread(|| {
        assert!(canonical::parse_updates(b"[]", false).unwrap().is_empty());
        assert_eq!(held(), (0, 0));
        warm(8);
        assert!(canonical::parse_updates(b"[]", false).unwrap().is_empty());
        assert!(
            parse_venue_envelope(envelope("").as_bytes())
                .unwrap()
                .unwrap()
                .packet
                .is_none()
        );
        assert_eq!(held(), (0, 8));
    });
}

#[test]
fn an_array_refused_partway_gives_its_buffer_back_empty() {
    on_a_new_thread(|| {
        for refused in [
            format!("[{DELTA},{SPELLED}]"),
            format!("[{DELTA}"),
            format!("[{DELTA};"),
        ] {
            warm(8);
            assert!(
                canonical::parse_updates(refused.as_bytes(), false).is_none(),
                "{refused}"
            );
            assert_eq!(held(), (0, 8), "{refused}");
            drop(take_wire_updates());
        }
    });
}

/// Every way an envelope ends between its updates being read and being
/// decoded drops the buffer, and the next envelope starts from an empty one.
#[test]
fn a_buffer_lost_after_the_array_leaves_an_empty_slot() {
    on_a_new_thread(|| {
        let lost = |payload: &str, read: &dyn Fn(&[u8])| {
            warm(8);
            read(payload.as_bytes());
            assert_eq!(held(), (0, 0), "{payload}");
            assert_same_parse(&envelope(DELTA));
            drop(take_wire_updates());
        };
        let whole = envelope(DELTA);
        // The header is refused after the array.
        lost(&whole[..whole.len() - 1], &|payload| {
            assert!(canonical::parse_envelope(payload).is_none());
        });
        // Bytes follow a standalone array.
        lost(&format!("[{DELTA}] "), &|payload| {
            assert!(canonical::parse_updates(payload, false).is_none());
        });
        // A heartbeat that carries updates.
        lost(
            &whole.replacen('{', r#"{"packet_type":"Heartbeat","#, 1),
            &|payload| assert!(parse_venue_envelope(payload).unwrap().is_none()),
        );
        // No instrument to decode them for.
        lost(
            &whole.replacen(r#""instrument":"BTCUSDTP","#, "", 1),
            &|payload| {
                assert!(parse_venue_envelope(payload).is_err());
            },
        );
    });
}

#[test]
fn an_envelope_without_updates_leaves_the_slot_alone() {
    on_a_new_thread(|| {
        warm(8);
        let none = r#"{"exchange":"BINANCE","instrument":"BTCUSDTP","received_ts_ns":11}"#;
        assert!(parse_venue_envelope(none.as_bytes()).is_err());
        assert_eq!(held(), (0, 8));
        // Asking whether serde should have parsed an envelope only looks.
        let parsed = serde_json::from_str(&envelope(DELTA)).unwrap();
        assert!(canonical::is_unexpected_fallback(&parsed));
        assert_eq!(held(), (0, 8));
    });
}

#[test]
fn a_decoded_array_gives_its_buffer_back_whether_or_not_it_decodes() {
    on_a_new_thread(|| {
        warm(8);
        assert!(parse_venue_envelope(envelope(DELTA).as_bytes()).is_ok());
        assert_eq!(held(), (0, 8), "decoded");
        // Serde's own buffer, found no room beside the kept one.
        let refused = envelope(&format!("{DELTA},{REFUSED},{DELTA}"));
        assert!(parse_venue_envelope(refused.as_bytes()).is_err());
        assert_eq!(held(), (0, 8), "refused");
        // And kept, emptied of what was left undecoded, when there is none.
        drop(take_wire_updates());
        assert!(parse_venue_envelope_in_two_passes(refused.as_bytes()).is_err());
        let (len, room) = held();
        assert!(len == 0 && room >= 3, "refused, adopted: {len} of {room}");
    });
}

#[test]
fn buffers_serde_made_are_kept_when_none_is_and_they_fit() {
    on_a_new_thread(|| {
        // A trailing space leaves the hand reader after the array, so its
        // buffer is lost, and once more where the fallback is reported.
        warm(8);
        assert!(parse_venue_envelope(format!("{} ", envelope(DELTA)).as_bytes()).is_ok());
        let (len, room) = held();
        assert!(len == 0 && room >= 1, "{len} of {room}");
        drop(take_wire_updates());

        let instrument = InstrumentId::from("BINANCE.BTCUSDTP");
        for (json, what) in [
            (format!("[{DELTA}]"), "by hand"),
            (format!("[ {DELTA}]"), "by serde"),
        ] {
            assert_eq!(
                decode_wire_updates(&json, &instrument, 11).unwrap().len(),
                1,
                "{what}"
            );
            let (len, room) = held();
            assert!(len == 0 && room >= 1, "{what}: {len} of {room}");
            drop(take_wire_updates());
        }
    });
}

#[test]
fn the_slot_keeps_one_empty_buffer_of_bounded_size() {
    on_a_new_thread(|| {
        give_back(flat_boundaries(5));
        let (len, room) = held();
        assert!(len == 0 && room >= 5, "{len} of {room}");
        give_back(Vec::with_capacity(64));
        assert_eq!(held(), (0, room), "a second buffer replaced the first");
        let taken = take_wire_updates();
        assert!(taken.is_empty() && taken.capacity() == room);
        assert_eq!(held(), (0, 0));
        give_back(Vec::with_capacity(MAX_RETAINED_WIRE_UPDATES + 1));
        assert_eq!(held(), (0, 0), "kept a buffer over the cap");
        give_back(Vec::with_capacity(MAX_RETAINED_WIRE_UPDATES));
        assert_eq!(held(), (0, MAX_RETAINED_WIRE_UPDATES));
        let size = std::mem::size_of::<WireUpdate>();
        println!(
            "size_of WireUpdate = {size}, kept at most {}",
            size * MAX_RETAINED_WIRE_UPDATES
        );
        assert!(
            size <= 64,
            "a thread may keep {} bytes",
            size * MAX_RETAINED_WIRE_UPDATES
        );
    });
}

#[cfg(debug_assertions)]
#[test]
#[should_panic(expected = "a kept buffer still holds updates")]
fn taking_a_buffer_that_was_not_emptied_is_caught() {
    on_a_new_thread(|| {
        scratch_fast::plant(flat_boundaries(1));
        take_wire_updates();
    });
}

/// A thread's locals are dropped in an order of the platform's choosing, so
/// one guard is made before the slot is first used and one after: whichever
/// way it goes, one of them finds the slot gone.
#[test]
fn a_thread_that_is_ending_still_takes_and_gives_back() {
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
    static RAN: AtomicUsize = AtomicUsize::new(0);
    static UNREACHABLE: AtomicUsize = AtomicUsize::new(0);
    struct AtExit;
    impl Drop for AtExit {
        fn drop(&mut self) {
            UNREACHABLE.fetch_add(usize::from(!scratch_fast::reachable()), SeqCst);
            let mut updates = take_wire_updates();
            assert!(updates.is_empty());
            updates.extend(flat_boundaries(3));
            give_back(updates);
            RAN.fetch_add(1, SeqCst);
        }
    }
    thread_local! {
        static BEFORE: AtExit = const { AtExit };
        static AFTER: AtExit = const { AtExit };
    }
    on_a_new_thread(|| {
        BEFORE.with(|_| ());
        warm(8);
        AFTER.with(|_| ());
    });
    assert_eq!(RAN.load(SeqCst), 2);
    assert!(
        UNREACHABLE.load(SeqCst) >= 1,
        "neither guard outlived the slot"
    );
}

/// An array refused after some of it was read must leave none of it for the
/// next envelope, though serde's buffer for the refused one finds the slot
/// taken.
#[test]
fn a_refused_array_leaves_nothing_for_the_next_envelope() {
    on_a_new_thread(|| {
        let trade = r#"{"price":9.0,"quantity":1.0,"side":"sell","trade_id":"9","type":"Trade"}"#;
        assert_same_parse(&envelope(DELTA));
        assert!(held().1 > 0);
        assert_same_parse(&envelope(&format!("{trade},{SPELLED}")));
        assert_same_parse(&envelope(DELTA));
        let parsed = parse_venue_envelope(envelope(DELTA).as_bytes())
            .unwrap()
            .unwrap();
        assert_eq!(parsed.packet.unwrap().updates().len(), 1);
    });
}

/// A whole `MarketDataUpdate`, as a publisher that sends those writes it.
fn whole_update(instrument: &str, timestamp: u64, price: f64) -> String {
    let update = MarketDataUpdate::multi_level_book_update(
        InstrumentId::from(instrument),
        MultiLevelBookUpdate::new(
            timestamp,
            vec![
                BookUpdate::new(timestamp, Side::Buy, price, 1.0, 2.0).with_level(0),
                BookUpdate::new(timestamp, Side::Sell, price + 1.0, 0.0, 3.0),
            ],
        ),
    );
    let written =
        encode_live_updates(&live_updates_from_market_data_updates(vec![update])).unwrap();
    written[1..written.len() - 1].to_owned()
}

pub(super) fn random_update(rng: &mut StdRng, instrument: &str) -> String {
    let price = f64::from(rng.random_range(1..200_000)) / 100.0;
    let quantity = f64::from(rng.random_range(0..5_000)) / 1000.0;
    let side = if rng.random_bool(0.5) { "buy" } else { "sell" };
    let levels = |rng: &mut StdRng| -> String {
        let one = |rng: &mut StdRng| match rng.random_bool(0.3) {
            true => format!(
                r#"{{"order_count":{},"price":{price},"quantity":{quantity}}}"#,
                rng.random_range(0..9)
            ),
            false => format!(r#"{{"price":{price},"quantity":{quantity}}}"#),
        };
        (0..rng.random_range(0..4))
            .map(|_| one(rng))
            .collect::<Vec<_>>()
            .join(",")
    };
    match rng.random_range(0..20) {
        0..=7 => format!(
            r#"{{"price":{price},"qty_after":{quantity},"side":"{side}","type":"BookDelta"}}"#
        ),
        8 => format!(
            r#"{{"price":{price},"quantity":{quantity},"side":"{side}","trade_id":"core:{}:0","type":"Trade"}}"#,
            rng.random_range(0..99)
        ),
        9 => format!(r#"{{"price":{price},"quantity":{quantity},"side":"{side}","type":"Trade"}}"#),
        10 | 11 => format!(
            r#"{{"asks":[{}],"bids":[{}],"type":"BookSnapshot"}}"#,
            levels(rng),
            levels(rng)
        ),
        12 => format!(
            r#"{{"key":"k{}","type":"Scalar","value":-{quantity}}}"#,
            rng.random_range(0..3)
        ),
        13 => r#"{"key":"k","type":"Scalar"}"#.to_owned(),
        14 => r#"{"message":"bbo","type":"Status"}"#.to_owned(),
        15 | 16 => r#"{"type":"RowBoundary"}"#.to_owned(),
        17 => format!(
            r#"{{"price":"{price}","qty_after":{quantity},"side":"{side}","type":"BookDelta"}}"#
        ),
        18 => format!(
            r#"{{"price":"{price}","quantity":{quantity},"side":"{side}","trade_id":"core:7:1","type":"Trade"}}"#
        ),
        _ => whole_update(instrument, 11, price),
    }
}

/// Envelopes of every kind of update, good and broken, from several venues
/// that list the same symbol, an on-chain and a sequence-gated one among them,
/// one after another on one thread.
#[test]
fn random_envelopes_parse_as_they_do_without_a_kept_buffer() {
    on_a_new_thread(|| {
        let mut rng = StdRng::seed_from_u64(29);
        let venues = ["BINANCE", "BYBIT", "ATLAS", "KURU", "HYPERLIQUID"];
        let (mut by_hand, mut refused, mut both_ways) = (0, 0, 0);
        for _ in 0..6_000 {
            let venue = venues[rng.random_range(0..venues.len())];
            let instrument = format!("{venue}.BTCUSDTP");
            let count = rng.random_range(0..12);
            let updates: Vec<_> = (0..count)
                .map(|_| random_update(&mut rng, &instrument))
                .collect();
            let mut payload = envelope_of(venue, "BTCUSDTP", &updates.join(","));
            match rng.random_range(0..12) {
                0 => payload.truncate(rng.random_range(0..payload.len())),
                1 => payload.push(' '),
                2 => payload = payload.replacen("\"side\":\"buy\"", "\"side\":\"middle\"", 1),
                _ => {}
            }
            by_hand += usize::from(canonical::parse_envelope(payload.as_bytes()).is_some());
            let parse = || format!("{:?}", parse_venue_envelope(payload.as_bytes()));
            let kept = parse();
            drop(take_wire_updates());
            let fresh = parse();
            assert_eq!(kept, fresh, "{payload}");
            refused += usize::from(fresh.starts_with("Err"));
            // Serde's path alone gives a sequence-gated venue's scalar the
            // envelope's sequence. The two differed so before a buffer was
            // kept, so there the parse above is the only one to hold it to.
            if !(venue == "ATLAS" && payload.contains(r#""type":"Scalar""#)) {
                assert_same_parse(&payload);
                both_ways += 1;
            }
        }
        assert!(both_ways > 5_000, "{both_ways} in two passes too");
        assert!(
            by_hand > 1_000 && refused > 500,
            "{by_hand} by hand, {refused} refused"
        );
    });
}

/// Only the first of a run of envelopes finds no buffer.
#[cfg(feature = "profiling")]
#[test]
fn a_run_of_envelopes_allocates_one_buffer() {
    on_a_new_thread(|| {
        let many = [DELTA; 40].join(",");
        assert_same_parse(&envelope(&many));
        let start = super::wire_update_buffer_counts();
        for _ in 0..500 {
            parse_venue_envelope(envelope(&many).as_bytes()).unwrap();
        }
        let end = super::wire_update_buffer_counts();
        assert_eq!(end.takes - start.takes, 500);
        assert_eq!(end.takes_from_empty, start.takes_from_empty);
        assert_eq!(end.kept - start.kept, 500);
        assert_eq!(
            (end.dropped_occupied, end.dropped_over_cap),
            (start.dropped_occupied, start.dropped_over_cap)
        );
    });
}
