//! The rings where there are none: opening either side fails, so nothing past
//! that ever runs.
use super::{
    FrameFields, RingMeta, ShmConsumerConfig, ShmPublisherConfig, ShmRawFrame, ShmRead, ShmWakeMode,
};
use crate::live_publish::{LiveBookRow, LiveEnvelopeMeta, LiveMarketDataUpdate, LivePublishRow};
use anyhow::{Result, bail};
use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

pub(crate) type SharedWriter = Arc<ShmSubjectWriter>;

pub(crate) fn lock_writer(writer: &SharedWriter) -> &ShmSubjectWriter {
    writer
}

pub(crate) struct ShmSubjectWriter(Infallible);

impl ShmSubjectWriter {
    pub fn publish(
        &self,
        _market: Option<&Arc<RingMeta>>,
        _fields: &FrameFields,
        _updates: &[LiveMarketDataUpdate],
        _rows: &[LiveBookRow],
    ) -> Result<(), NoRing> {
        match self.0 {}
    }
}

#[derive(Debug)]
pub(crate) struct NoRing(Infallible);

impl NoRing {
    pub fn exit_code(&self) -> i32 {
        match self.0 {}
    }
}

impl std::fmt::Display for NoRing {
    fn fmt(&self, _: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.0 {}
    }
}

/// Publishes live envelopes to shared memory rings, on Linux only.
pub struct ShmPublisher(Infallible);

impl ShmPublisher {
    pub fn open(_config: ShmPublisherConfig) -> Result<Self> {
        bail!("shared memory market data needs Linux")
    }

    pub fn publish_rows(
        &self,
        _subject: &str,
        _meta: &LiveEnvelopeMeta,
        _rows: &[LivePublishRow],
    ) -> Result<()> {
        match self.0 {}
    }

    pub fn publish_updates(
        &self,
        _subject: &str,
        _meta: &LiveEnvelopeMeta,
        _updates: &[LiveMarketDataUpdate],
    ) -> Result<()> {
        match self.0 {}
    }

    pub(crate) fn writer(&self, _subject: &str) -> Result<SharedWriter, NoRing> {
        match self.0 {}
    }
}

/// Reads live envelopes from shared memory rings, on Linux only.
pub struct ShmConsumer(Infallible);

impl ShmConsumer {
    pub fn open(_config: ShmConsumerConfig, _subjects: &[String]) -> Result<Self> {
        bail!("shared memory market data needs Linux")
    }

    pub fn wake_mode(&self) -> ShmWakeMode {
        match self.0 {}
    }

    pub fn has_pending_data(&self) -> bool {
        match self.0 {}
    }

    pub fn frame(&self) -> Option<ShmRawFrame<'_>> {
        match self.0 {}
    }

    pub fn next_frame(
        &mut self,
        #[cfg(unix)] _live_wake_fd: Option<std::os::fd::RawFd>,
        _timeout: Option<Duration>,
        _shutdown: &AtomicBool,
    ) -> Result<ShmRead<'_>> {
        match self.0 {}
    }

    pub fn next_frame_simple(
        &mut self,
        _timeout: Option<Duration>,
        _shutdown: &AtomicBool,
    ) -> Result<ShmRead<'_>> {
        match self.0 {}
    }

    pub fn next_frame_or_woken(
        &mut self,
        #[cfg(unix)] _live_wake_fd: Option<std::os::fd::RawFd>,
        _is_woken: &dyn Fn() -> bool,
        _timeout: Option<Duration>,
        _shutdown: &AtomicBool,
    ) -> Result<ShmRead<'_>> {
        match self.0 {}
    }
}
