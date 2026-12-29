//! Exercise the full-update wire format with packets from recorded Avro files.
//! Recorder tests separately check which updates each publisher actually emits.

use anyhow::{Context, Result};
use monte_core::InstrumentId;
use monte_engine::MarketDataUpdatePayload::{Level, Order, PublicTrade, Snapshot, TradeOrder};
use monte_market_data::live_consume::parse_market_data_envelope;
use monte_market_data::live_publish::{
    LiveEnvelopeMeta, encode_envelope_payload, live_updates_from_market_data_updates,
};
use monte_market_data::replay::{HistoricalMarketDataReader, HistoricalReplayRun};
use std::path::Path;

#[test]
fn recorded_packets_round_trip_through_the_live_envelope() -> Result<()> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/market_data");
    let coinbase = InstrumentId::from("COINBASE.MONUSD");
    let kuru = InstrumentId::from("KURU1.MONUSDC");
    let replay = HistoricalReplayRun::new(
        HistoricalMarketDataReader::new(Some(root))?,
        [coinbase.clone(), kuru.clone()],
        1_780_477_200_000_000_000,
        1_780_480_198_000_000_000,
    )?;

    let mut seen = std::collections::BTreeSet::new();
    for (i, packet) in replay.load_packets()?.into_iter().enumerate() {
        let instrument = &packet.updates()[0].header.instrument;
        let (exchange, symbol) = instrument.as_str().split_once('.').unwrap();
        let ts = packet.timestamp();
        let meta = LiveEnvelopeMeta::new(
            exchange,
            symbol,
            i as i64,
            "recorded-wire-test",
            ts as i64,
            ts as i64,
        );
        let updates = live_updates_from_market_data_updates(packet.updates().to_vec());
        let bytes = encode_envelope_payload(&meta, &updates, ts)
            .with_context(|| format!("encode packet {i} ({instrument}, {ts})"))?;
        let envelope = parse_market_data_envelope(&bytes)
            .with_context(|| format!("decode packet {i} ({instrument}, {ts})"))?
            .context("expected a data envelope")?;
        assert_eq!(&envelope.meta.instrument, instrument, "packet {i}");
        let decoded = envelope.packet.context("expected a nonempty packet")?;
        assert_eq!(
            decoded.updates().len(),
            packet.updates().len(),
            "packet {i} ({instrument}, {ts})"
        );
        for (j, (actual, expected)) in decoded.updates().iter().zip(packet.updates()).enumerate() {
            assert_eq!(
                actual, expected,
                "packet {i} ({instrument}, {ts}), update {j}"
            );
            let kind = match &expected.payload {
                Snapshot(_) => "snapshot",
                Level(_) => "level",
                PublicTrade(_) => "trade",
                Order(_) => "order",
                TradeOrder(_) => "trade/order",
                _ => continue,
            };
            seen.insert((expected.header.instrument.clone(), kind));
        }
    }

    // Guard against a missing archive or a narrower replay window silently
    // removing coverage of either instrument or its update shapes.
    for (instrument, kinds) in [
        (coinbase, ["snapshot", "level", "trade"]),
        (kuru, ["snapshot", "order", "trade/order"]),
    ] {
        for kind in kinds {
            assert!(
                seen.contains(&(instrument.clone(), kind)),
                "missing {instrument} {kind}"
            );
        }
    }
    Ok(())
}
