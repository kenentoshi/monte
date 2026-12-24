//! Live envelopes over shared memory, for a consumer on the recorder's own
//! machine: the envelopes NATS would carry, without its server, sockets, or
//! JSON.
//!
//! Each subject is one ring file under `/dev/shm/monte-md-<namespace>/`, with
//! one writer and any number of readers. The writer never waits for a reader:
//! one that falls a whole ring behind is told so ([`ShmRead::Overrun`]) and
//! goes on from the newest frame, having missed the rest. It must treat its
//! book as it would after a sequence gap.
//!
//! | module | holds |
//! |---|---|
//! | `protocol` | how a frame is committed and copied out, with no locks |
//! | `layout` | the ring file's control page, and a ring in memory |
//! | `codec` | how a frame encodes an envelope |
//! | `dir` | where ring files live and who may have made them |
//! | `publish` | the writer and when it replaces a ring |
//! | `consume` | the reader and when it moves to another ring |
//! | `wake_bridge` | sleeping until any of many rings has a frame |
//!
//! Only Linux has all of this. Elsewhere it compiles, and opening either side
//! fails.
#![cfg_attr(not(target_os = "linux"), allow(dead_code))]

mod codec;
#[cfg(target_os = "linux")]
mod consume;
#[cfg(target_os = "linux")]
mod dir;
#[cfg(target_os = "linux")]
mod futex;
mod layout;
#[cfg(test)]
pub(crate) mod parity;
mod protocol;
#[cfg(target_os = "linux")]
mod publish;
#[cfg(all(test, target_os = "linux"))]
mod tests;
#[cfg(not(target_os = "linux"))]
mod unsupported;
#[cfg(target_os = "linux")]
mod wake_bridge;

pub(crate) use codec::FrameFields;
#[cfg(target_os = "linux")]
pub use consume::ShmConsumer;
pub(crate) use layout::RingMeta;
#[cfg(target_os = "linux")]
pub use publish::ShmPublisher;
#[cfg(target_os = "linux")]
pub(crate) use publish::{NoRing, SharedWriter, lock_writer};
#[cfg(not(target_os = "linux"))]
pub(crate) use unsupported::{NoRing, SharedWriter, lock_writer};
#[cfg(not(target_os = "linux"))]
pub use unsupported::{ShmConsumer, ShmPublisher};

use crate::live_consume::ParsedEnvelope;
use anyhow::{Context, Result, bail, ensure};
use std::ffi::CString;
use std::time::{SystemTime, UNIX_EPOCH};

pub const DEFAULT_RING_BYTES: usize = 8 * 1024 * 1024;
/// The most subjects one [`ShmConsumer`] reads: the kernel waits on at most
/// 128 words at once, and one is the consumer's own.
pub const MAX_CONSUMER_RINGS: usize = 127;

const URL_PREFIX: &str = "shm://";
const MAX_SUBJECT_LEN: usize = 128;

/// Whether a market data URL names a shared memory namespace.
pub fn is_shm_url(url: &str) -> bool {
    url.trim().starts_with(URL_PREFIX)
}

/// The namespace in `shm://<namespace>`: 1 to 48 letters, digits, `-`, or `_`.
pub fn parse_shm_namespace(url: &str) -> Result<String> {
    let namespace = url
        .trim()
        .strip_prefix(URL_PREFIX)
        .with_context(|| format!("a shared memory URL starts with {URL_PREFIX}"))?;
    check_namespace(namespace)?;
    Ok(namespace.to_owned())
}

fn check_namespace(namespace: &str) -> Result<()> {
    ensure!(
        (1..=48).contains(&namespace.len())
            && namespace
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_')),
        "a shared memory namespace is 1 to 48 letters, digits, '-', or '_', not {namespace:?}"
    );
    Ok(())
}

/// Refuses a subject that cannot be part of a file name.
fn check_subject(subject: &str) -> Result<()> {
    ensure!(
        (1..=MAX_SUBJECT_LEN).contains(&subject.len())
            && subject
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-' | b'_'))
            && !subject.starts_with('.')
            && !subject.contains(".."),
        "{subject:?} cannot name a market data ring"
    );
    Ok(())
}

/// The names of the ring file and the lock file of a subject that
/// [`check_subject`] passed.
fn file_names(subject: &str) -> (CString, CString) {
    let subject = subject.to_ascii_lowercase();
    let name = |name: String| CString::new(name).expect("a checked subject holds no NUL byte");
    (
        name(format!("{subject}.ring")),
        name(format!(".{subject}.wlock")),
    )
}

fn now_unix_nanos() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos()
        .min(u128::from(u64::MAX)) as u64
}

/// Whether a writer wakes sleeping readers after each frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ShmWakeConfig {
    Futex,
    /// Saves the writer a system call per frame. Readers that do not busy-poll
    /// look for frames every 200 us instead.
    None,
}

/// How a consumer finds out about a new frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum ShmWakeMode {
    /// By looking all the time.
    BusyPoll,
    /// The writer wakes it.
    FutexWaitv,
    /// By looking every 200 us, since the kernel has no `futex_waitv`.
    TimedPoll200us,
    /// By looking every 200 us, since a writer wakes nobody.
    WriterNoWake200us,
}

#[derive(Clone, Debug)]
pub struct ShmPublisherConfig {
    pub namespace: String,
    /// The bytes of frames each ring holds: a power of two from 1 MiB to
    /// 256 MiB. The longest frame is half of it.
    pub ring_bytes: usize,
    pub wake: ShmWakeConfig,
}

impl ShmPublisherConfig {
    /// The defaults for the namespace in `url`.
    pub fn from_url(url: &str) -> Result<Self> {
        Ok(Self {
            namespace: parse_shm_namespace(url)?,
            ring_bytes: DEFAULT_RING_BYTES,
            wake: ShmWakeConfig::Futex,
        })
    }

    /// As a recorder's settings give them: `ring_bytes` a number, `wake`
    /// `futex` or `none`.
    pub(crate) fn from_settings(
        url: &str,
        ring_bytes: Option<&str>,
        wake: Option<&str>,
    ) -> Result<Self> {
        let mut config = Self::from_url(url)?;
        if let Some(ring_bytes) = ring_bytes {
            config.ring_bytes = ring_bytes
                .trim()
                .parse()
                .with_context(|| format!("invalid ring size {ring_bytes:?}"))?;
        }
        layout::check_ring_bytes(config.ring_bytes)?;
        config.wake = match wake.map(str::trim) {
            None | Some("futex") => ShmWakeConfig::Futex,
            Some("none") => ShmWakeConfig::None,
            Some(other) => bail!("invalid wake {other:?}: it is `futex` or `none`"),
        };
        Ok(config)
    }
}

#[derive(Clone, Debug)]
pub struct ShmConsumerConfig {
    pub namespace: String,
    /// Look for frames all the time and never sleep.
    pub busy_poll: bool,
    /// How long to look for a frame before sleeping, without `busy_poll`.
    pub hybrid_spin_us: u64,
}

impl ShmConsumerConfig {
    /// The consumer of the namespace in `url`, which spins for
    /// `MONTE_SHM_SPIN_US` microseconds, 0 if unset, before it sleeps.
    pub fn from_url(url: &str, busy_poll: bool) -> Result<Self> {
        let spin_us = std::env::var("MONTE_SHM_SPIN_US").ok();
        let hybrid_spin_us = match spin_us
            .as_deref()
            .map(str::trim)
            .filter(|us| !us.is_empty())
        {
            None => 0,
            Some(us) => us
                .parse()
                .with_context(|| format!("invalid MONTE_SHM_SPIN_US {us:?}"))?,
        };
        Ok(Self {
            namespace: parse_shm_namespace(url)?,
            busy_poll,
            hybrid_spin_us,
        })
    }
}

/// One envelope, copied whole out of its ring and not decoded yet.
pub struct ShmRawFrame<'a> {
    subject: &'a str,
    identity: &'a codec::RingIdentity,
    payload: &'a [u8],
}

impl ShmRawFrame<'_> {
    pub fn subject(&self) -> &str {
        self.subject
    }

    /// When the writer committed the envelope, or 0 if the payload is too
    /// short to say, in which case it does not decode either.
    pub fn published_ts_ns(&self) -> u64 {
        codec::published_ts_ns(self.payload).unwrap_or(0)
    }

    pub fn payload_len(&self) -> usize {
        self.payload.len()
    }

    /// The envelope, as `parse_market_data_envelope` gives it from NATS.
    pub fn decode(&self) -> Result<ParsedEnvelope> {
        codec::decode(self.payload, self.identity)
    }
}

/// What a consumer's wait ended with.
pub enum ShmRead<'a> {
    Frame(ShmRawFrame<'a>),
    /// Envelopes of `subject` are missing. The next one read is not the one
    /// after the last.
    Overrun {
        subject: String,
        instrument: Option<monte_core::InstrumentId>,
    },
    /// No frame came in time, or the caller's own descriptor became readable.
    Timeout,
    Shutdown,
}
