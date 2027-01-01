//! A remembered header names what spelling it out again would.
use super::instrument_memo::{MAX_KNOWN, canonical, known};
use super::{canonical_instrument, parse_venue_envelope};
use monte_core::InstrumentId;

/// Runs `test` on a thread that remembers no header yet.
fn on_a_new_thread(test: impl FnOnce() + Send + 'static) {
    if let Err(panic) = std::thread::spawn(test).join() {
        std::panic::resume_unwind(panic);
    }
}

#[track_caller]
fn assert_spelled_out(exchange: &str, raw_instrument: &str) {
    let (name, id) = canonical(exchange, raw_instrument);
    assert_eq!(
        name,
        canonical_instrument(exchange, raw_instrument),
        "{exchange} {raw_instrument}"
    );
    let fresh = InstrumentId::from(name.as_str());
    assert_eq!(id, fresh, "{exchange} {raw_instrument}");
    assert!(
        std::ptr::eq(id.as_str(), fresh.as_str()),
        "{name} is on an allocation of its own"
    );
}

#[test]
fn more_headers_than_places_are_all_read_right_and_none_is_replaced() {
    on_a_new_thread(|| {
        let symbols: Vec<_> = (0..12).map(|i| format!("C{i}USDTP")).collect();
        for round in 0..3 {
            for (seen, symbol) in symbols.iter().enumerate() {
                assert_spelled_out("BINANCE", symbol);
                let expected = if round == 0 {
                    (seen + 1).min(MAX_KNOWN)
                } else {
                    MAX_KNOWN
                };
                assert_eq!(known(), expected, "round {round}, {symbol}");
            }
        }
    });
}

#[test]
fn headers_that_only_join_up_the_same_are_kept_apart() {
    on_a_new_thread(|| {
        for _ in 0..2 {
            for (exchange, raw_instrument, name) in [
                ("AB", "C", "AB.C"),
                ("A", "BC", "A.BC"),
                ("BINANCE", "BTCUSDT", "BINANCE.BTCUSDT"),
                ("BYBIT", "BTCUSDT", "BYBIT.BTCUSDT"),
                ("bybit", "btcusdt", "BYBIT.BTCUSDT"),
                ("KURU", "MONUSDC", "KURU1.MONUSDC"),
                ("OKX", "OKX.BTCUSDT", "OKX.BTCUSDT"),
                ("", "", "."),
            ] {
                assert_spelled_out(exchange, raw_instrument);
                assert_eq!(canonical(exchange, raw_instrument).0, name);
            }
        }
        assert_eq!(known(), 8);
    });
}

#[test]
fn a_long_header_takes_no_place() {
    on_a_new_thread(|| {
        let (fits, long) = ("X".repeat(57), "X".repeat(58));
        for _ in 0..2 {
            assert_spelled_out("BINANCE", &long);
            assert_eq!(known(), 0);
        }
        assert_spelled_out("BINANCE", &fits);
        assert_eq!(known(), 1);
    });
}

/// Envelopes from venues that list the same symbol, in turn: header, default
/// feed id and every update name the envelope's own instrument.
#[test]
fn envelopes_of_one_symbol_on_many_venues_keep_their_own_instruments() {
    on_a_new_thread(|| {
        let venues = [
            "BINANCE", "BYBIT", "KURU", "ATLAS", "OKX", "GATE", "BITGET", "COINBASE", "KRAKEN",
            "HTX",
        ];
        for round in 0..3 {
            for venue in venues {
                let payload = format!(
                    r#"{{"exchange":"{venue}","instrument":"BTCUSDTP","received_ts_ns":11,"updates":[{{"price":1.5,"qty_after":2.0,"side":"buy","type":"BookDelta"}},{{"price":1.5,"quantity":2.0,"side":"buy","type":"Trade"}}]}}"#
                );
                let parsed = parse_venue_envelope(payload.as_bytes()).unwrap().unwrap();
                let name = canonical_instrument(venue, "BTCUSDTP");
                assert_eq!(parsed.meta.instrument.as_str(), name, "round {round}");
                assert_eq!(
                    parsed.meta.feed_id,
                    format!("{name}.default"),
                    "round {round}"
                );
                assert_eq!(parsed.meta.exchange, venue, "round {round}");
                let updates = parsed.packet.unwrap().into_updates();
                assert_eq!(updates.len(), 2);
                assert!(
                    updates
                        .iter()
                        .all(|update| update.instrument().as_str() == name),
                    "round {round}"
                );
            }
        }
        assert_eq!(known(), MAX_KNOWN);
    });
}

/// One guard is made before the table is first used and one after, so one of
/// them runs with the table gone.
#[test]
fn a_thread_that_is_ending_still_reads_headers() {
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
    static RAN: AtomicUsize = AtomicUsize::new(0);
    struct AtExit;
    impl Drop for AtExit {
        fn drop(&mut self) {
            assert_spelled_out("BINANCE", "BTCUSDTP");
            assert_spelled_out("BYBIT", "ETHUSDTP");
            RAN.fetch_add(1, SeqCst);
        }
    }
    thread_local! {
        static BEFORE: AtExit = const { AtExit };
        static AFTER: AtExit = const { AtExit };
    }
    on_a_new_thread(|| {
        BEFORE.with(|_| ());
        assert_spelled_out("BINANCE", "BTCUSDTP");
        AFTER.with(|_| ());
    });
    assert_eq!(RAN.load(SeqCst), 2);
}

#[cfg(feature = "profiling")]
#[test]
fn headers_seen_before_count_as_hits() {
    on_a_new_thread(|| {
        for _ in 0..100 {
            for symbol in ["BTCUSDTP", "ETHUSDTP"] {
                canonical("BINANCE", symbol);
            }
        }
        let counts = super::instrument_memo_counts();
        assert_eq!((counts.hits, counts.misses, counts.known), (198, 2, 2));
    });
}
