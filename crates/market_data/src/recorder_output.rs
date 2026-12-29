//! Operations shared by recorders with a live batch and an archive writer per market.
use crate::background_avro_writer::BackgroundAvroWriter;
use crate::live_publish::LiveBatcher;
use anyhow::Result;
use std::collections::HashMap;

type Output<'a> = (&'a mut LiveBatcher, &'a mut BackgroundAvroWriter);

/// Publish every market before any archive queue can block or fail.
pub(crate) fn flush_all<K, M>(
    markets: &mut HashMap<K, M>,
    output: impl Fn(&mut M) -> Output<'_>,
) -> Result<()> {
    for market in markets.values_mut() {
        output(market).0.flush();
    }
    for market in markets.values_mut() {
        output(market).1.release()?;
    }
    Ok(())
}

/// Release each market's archive rows immediately after publishing its batch.
pub(crate) fn flush_each<'a>(outputs: impl Iterator<Item = Output<'a>>) -> Result<()> {
    for (live, writer) in outputs {
        live.flush();
        writer.release()?;
    }
    Ok(())
}

pub(crate) fn close_expired<'a>(
    mut writers: impl Iterator<Item = &'a mut BackgroundAvroWriter>,
    now_ns: i64,
) -> Result<()> {
    writers.try_for_each(|writer| writer.close_expired(now_ns))
}

pub(crate) fn close<'a>(
    mut writers: impl Iterator<Item = &'a mut BackgroundAvroWriter>,
) -> Result<()> {
    writers.try_for_each(BackgroundAvroWriter::close)
}
