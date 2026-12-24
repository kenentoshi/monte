//! The layout of a ring file: one 4096-byte control page, then `data_cap`
//! bytes of frames.
//!
//! | bytes | contents | written |
//! |---|---|---|
//! | 0..64 | magic, version, capacity, epoch, writer, flags, CRC | before the file gets its name |
//! | 64..128 | the cursors and frame counters | on every publish |
//! | 128..192 | writer state, wake sequence, last publish time | on every publish |
//! | 192..4096 | [`RingMeta`]: the market the ring carries | before the file gets its name |
//!
//! Every number is little-endian. The CRC covers all that never changes: the
//! first 64 bytes, less the CRC itself, and the encoded [`RingMeta`].
use super::protocol::Ring;
use crate::live_publish::LiveEnvelopeMeta;
use anyhow::{Context, Result, bail, ensure};
use std::ptr::NonNull;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};

pub(super) const HEADER_BYTES: usize = 4096;
pub(super) const MIN_RING_BYTES: usize = 1 << 20;
pub(super) const MAX_RING_BYTES: usize = 256 << 20;
/// Set when the writer calls `FUTEX_WAKE` after each frame. Without it a
/// reader has to look for frames itself.
pub(super) const RING_FLAG_WAKE_FUTEX: u32 = 1;

pub(super) const WRITER_LIVE: u32 = 1;
/// The writer has put its last frame in this ring.
pub(super) const WRITER_CLOSED_CLEAN: u32 = 2;

const MAGIC: [u8; 8] = *b"MNTESHM1";
const VERSION: u32 = 1;
const META_AT: usize = 192;
const MARKET_NAME: &str = "a ring's market name";
const MAX_META_BYTES: usize = HEADER_BYTES - META_AT;

const VERSION_AT: usize = 8;
const HEADER_SIZE_AT: usize = 12;
const DATA_CAP_AT: usize = 16;
const EPOCH_AT: usize = 24;
const WRITER_PID_AT: usize = 32;
const WRITER_START_TICKS_AT: usize = 40;
const FLAGS_AT: usize = 48;
const META_LEN_AT: usize = 52;
const CRC_AT: usize = 56;

const WRITE_HEAD_AT: usize = 64;
const WRITE_TAIL_AT: usize = 72;
const DROPPED_FRAMES_AT: usize = 80;
const FRAMES_PUBLISHED_AT: usize = 88;
const WRITER_STATE_AT: usize = 128;
const WAKE_SEQ_AT: usize = 132;
const LAST_PUBLISH_AT: usize = 136;

pub(super) fn check_ring_bytes(ring_bytes: usize) -> Result<()> {
    ensure!(
        ring_bytes.is_power_of_two() && (MIN_RING_BYTES..=MAX_RING_BYTES).contains(&ring_bytes),
        "a ring's size must be a power of two from {MIN_RING_BYTES} to {MAX_RING_BYTES} bytes, \
         not {ring_bytes}"
    );
    Ok(())
}

/// The market and publisher session a ring carries, as the publisher's
/// envelopes name them. One ring carries one of each: a change of any starts
/// a new ring.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RingMeta {
    pub subject: String,
    pub exchange: String,
    pub instrument: String,
    pub channel: String,
    pub market_type: Option<String>,
    pub publisher_session_id: String,
}

impl RingMeta {
    pub fn new(subject: &str, envelope: &LiveEnvelopeMeta) -> Self {
        Self {
            subject: subject.to_owned(),
            exchange: envelope.exchange.clone(),
            instrument: envelope.instrument.clone(),
            channel: envelope.channel.clone(),
            market_type: envelope.market_type.clone(),
            publisher_session_id: envelope.publisher_session_id.clone(),
        }
    }

    /// Whether `envelope` belongs in the ring of this market and session.
    pub fn covers(&self, envelope: &LiveEnvelopeMeta) -> bool {
        self.exchange == envelope.exchange
            && self.instrument == envelope.instrument
            && self.channel == envelope.channel
            && self.market_type == envelope.market_type
            && self.publisher_session_id == envelope.publisher_session_id
    }

    fn encode(&self) -> Result<Vec<u8>> {
        let mut out = Vec::with_capacity(256);
        for text in [
            &self.subject,
            &self.exchange,
            &self.instrument,
            &self.channel,
        ] {
            put_text(&mut out, MARKET_NAME, text)?;
        }
        match &self.market_type {
            Some(market_type) => {
                out.push(1);
                put_text(&mut out, MARKET_NAME, market_type)?;
            }
            None => out.push(0),
        }
        put_text(&mut out, MARKET_NAME, &self.publisher_session_id)?;
        ensure!(
            out.len() <= MAX_META_BYTES,
            "a ring's market takes {} bytes, more than {MAX_META_BYTES}",
            out.len()
        );
        Ok(out)
    }

    fn decode(mut bytes: &[u8]) -> Result<Self> {
        let bytes = &mut bytes;
        let meta = Self {
            subject: take_text(bytes)?,
            exchange: take_text(bytes)?,
            instrument: take_text(bytes)?,
            channel: take_text(bytes)?,
            market_type: match take(bytes, 1)?[0] {
                0 => None,
                1 => Some(take_text(bytes)?),
                other => bail!("invalid market type marker {other}"),
            },
            publisher_session_id: take_text(bytes)?,
        };
        ensure!(bytes.is_empty(), "the ring's market has trailing bytes");
        Ok(meta)
    }
}

/// Puts the text called `name` in errors, after its length.
pub(super) fn put_text(out: &mut Vec<u8>, name: &str, text: &str) -> Result<()> {
    let len = u16::try_from(text.len()).with_context(|| format!("{name} is too long"))?;
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(text.as_bytes());
    Ok(())
}

fn take<'a>(bytes: &mut &'a [u8], len: usize) -> Result<&'a [u8]> {
    bytes
        .split_off(..len)
        .context("the ring's market is cut short")
}

fn take_text(bytes: &mut &[u8]) -> Result<String> {
    let len = take(bytes, 2)?;
    let len = u16::from_le_bytes([len[0], len[1]]);
    let text = take(bytes, usize::from(len))?;
    Ok(std::str::from_utf8(text)
        .context("the ring's market is not UTF-8")?
        .to_owned())
}

/// What a writer puts in a new ring's first cache line.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct RingHeader {
    pub data_cap: usize,
    /// Never 0, and different for every ring made.
    pub epoch: u64,
    pub writer_pid: u32,
    pub writer_start_ticks: u64,
    pub flags: u32,
}

fn crc(cl0: &[u8], meta: &[u8]) -> u32 {
    let mut crc = crc32fast::Hasher::new();
    crc.update(&cl0[..CRC_AT]);
    crc.update(&cl0[CRC_AT + 4..64]);
    crc.update(meta);
    crc.finalize()
}

fn encode_control_page(header: &RingHeader, meta: &RingMeta) -> Result<Vec<u8>> {
    let meta = meta.encode()?;
    let mut page = vec![0; META_AT];
    page[..8].copy_from_slice(&MAGIC);
    let mut put = |at: usize, bytes: &[u8]| page[at..at + bytes.len()].copy_from_slice(bytes);
    put(VERSION_AT, &VERSION.to_le_bytes());
    put(HEADER_SIZE_AT, &(HEADER_BYTES as u32).to_le_bytes());
    put(DATA_CAP_AT, &(header.data_cap as u64).to_le_bytes());
    put(EPOCH_AT, &header.epoch.to_le_bytes());
    put(WRITER_PID_AT, &header.writer_pid.to_le_bytes());
    put(
        WRITER_START_TICKS_AT,
        &header.writer_start_ticks.to_le_bytes(),
    );
    put(FLAGS_AT, &header.flags.to_le_bytes());
    put(META_LEN_AT, &(meta.len() as u32).to_le_bytes());
    let crc = crc(&page[..64], &meta);
    page[CRC_AT..CRC_AT + 4].copy_from_slice(&crc.to_le_bytes());
    page[WRITER_STATE_AT..WRITER_STATE_AT + 4].copy_from_slice(&WRITER_LIVE.to_le_bytes());
    page.extend_from_slice(&meta);
    Ok(page)
}

fn decode_control_page(page: &[u8], file_len: usize) -> Result<(RingHeader, RingMeta)> {
    let u32_at = |at: usize| u32::from_le_bytes(page[at..at + 4].try_into().expect("four bytes"));
    let u64_at = |at: usize| u64::from_le_bytes(page[at..at + 8].try_into().expect("eight bytes"));
    ensure!(page[..8] == MAGIC, "the file is not a market data ring");
    let version = u32_at(VERSION_AT);
    ensure!(
        version == VERSION,
        "the ring has layout version {version}, not {VERSION}"
    );
    ensure!(
        u32_at(HEADER_SIZE_AT) as usize == HEADER_BYTES,
        "the ring's control page is not {HEADER_BYTES} bytes"
    );
    let meta_len = u32_at(META_LEN_AT) as usize;
    ensure!(
        meta_len <= MAX_META_BYTES,
        "the ring's market does not fit its page"
    );
    let meta = &page[META_AT..META_AT + meta_len];
    ensure!(
        crc(&page[..64], meta) == u32_at(CRC_AT),
        "the ring's control page fails its checksum"
    );
    let data_cap = usize::try_from(u64_at(DATA_CAP_AT)).context("the ring is too large")?;
    check_ring_bytes(data_cap)?;
    ensure!(
        file_len == HEADER_BYTES + data_cap,
        "the ring file is {file_len} bytes, not {}",
        HEADER_BYTES + data_cap
    );
    let header = RingHeader {
        data_cap,
        epoch: u64_at(EPOCH_AT),
        writer_pid: u32_at(WRITER_PID_AT),
        writer_start_ticks: u64_at(WRITER_START_TICKS_AT),
        flags: u32_at(FLAGS_AT),
    };
    ensure!(header.epoch != 0, "the ring has no epoch");
    Ok((header, RingMeta::decode(meta)?))
}

/// The memory a ring lives in, given back when dropped.
pub(super) struct RingMemory {
    base: NonNull<u8>,
    len: usize,
    release: fn(NonNull<u8>, usize),
}

// SAFETY: the memory is owned by this value alone until it is dropped, and
// `MappedRing` reaches the parts that change only through atomics.
unsafe impl Send for RingMemory {}
unsafe impl Sync for RingMemory {}

impl RingMemory {
    /// Zeroed memory of this process, for a ring no other process sees.
    #[cfg(test)]
    pub fn heap(data_cap: usize) -> Self {
        fn layout(len: usize) -> std::alloc::Layout {
            std::alloc::Layout::from_size_align(len, HEADER_BYTES).expect("a valid layout")
        }
        let len = HEADER_BYTES + data_cap;
        // SAFETY: the layout is not empty.
        let base = NonNull::new(unsafe { std::alloc::alloc_zeroed(layout(len)) });
        Self {
            base: base.expect("out of memory"),
            len,
            // SAFETY: allocated above with the same layout, and freed once.
            release: |base, len| unsafe { std::alloc::dealloc(base.as_ptr(), layout(len)) },
        }
    }

    /// Maps the first `len` bytes of `fd` shared, writable if `writable`, with
    /// every page mapped now rather than on the first touch of each.
    #[cfg(target_os = "linux")]
    pub fn map(
        fd: std::os::fd::BorrowedFd<'_>,
        len: usize,
        writable: bool,
    ) -> std::io::Result<Self> {
        use std::os::fd::AsRawFd;
        let protection = libc::PROT_READ | if writable { libc::PROT_WRITE } else { 0 };
        // SAFETY: a new mapping, at an address the kernel chooses.
        let base = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                len,
                protection,
                libc::MAP_SHARED | libc::MAP_POPULATE,
                fd.as_raw_fd(),
                0,
            )
        };
        if base == libc::MAP_FAILED {
            return Err(std::io::Error::last_os_error());
        }
        Ok(Self {
            base: NonNull::new(base.cast()).expect("mmap never maps address 0"),
            len,
            // SAFETY: mapped above with this length, and unmapped once.
            release: |base, len| unsafe {
                libc::munmap(base.as_ptr().cast(), len);
            },
        })
    }
}

impl Drop for RingMemory {
    fn drop(&mut self) {
        (self.release)(self.base, self.len);
    }
}

/// A ring in memory: what its control page says, and its live parts.
pub(super) struct MappedRing {
    memory: RingMemory,
    pub header: RingHeader,
    pub meta: RingMeta,
}

impl MappedRing {
    /// Lays a new ring out over zeroed, writable memory.
    pub fn create(memory: RingMemory, header: RingHeader, meta: RingMeta) -> Result<Self> {
        check_ring_bytes(header.data_cap)?;
        ensure!(
            memory.len == HEADER_BYTES + header.data_cap,
            "a ring of {} bytes does not fit {} bytes of memory",
            header.data_cap,
            memory.len
        );
        let page = encode_control_page(&header, &meta)?;
        // SAFETY: `memory` is at least a control page long, writable, and not
        // yet shared with anyone.
        unsafe { std::ptr::copy_nonoverlapping(page.as_ptr(), memory.base.as_ptr(), page.len()) };
        Ok(Self {
            memory,
            header,
            meta,
        })
    }

    /// Reads the ring that `memory`, a whole ring file, holds.
    pub fn attach(memory: RingMemory) -> Result<Self> {
        ensure!(
            memory.len >= HEADER_BYTES + MIN_RING_BYTES,
            "the ring file is only {} bytes",
            memory.len
        );
        let mut page = vec![0; HEADER_BYTES];
        // SAFETY: the two ranges read are within the control page, and a
        // writer finishes them before the file gets the name it was opened by.
        unsafe {
            std::ptr::copy_nonoverlapping(memory.base.as_ptr(), page.as_mut_ptr(), 64);
            std::ptr::copy_nonoverlapping(
                memory.base.as_ptr().add(META_AT),
                page.as_mut_ptr().add(META_AT),
                MAX_META_BYTES,
            );
        }
        let (header, meta) = decode_control_page(&page, memory.len)?;
        Ok(Self {
            memory,
            header,
            meta,
        })
    }

    fn u64_at(&self, at: usize) -> &AtomicU64 {
        debug_assert!(at.is_multiple_of(8) && at + 8 <= HEADER_BYTES);
        // SAFETY: aligned, within the mapping, which lives as long as `self`,
        // and only ever accessed atomically. On x86-64 and aarch64 an atomic
        // load of 8 bytes is allowed on read-only memory; a reader never
        // stores.
        unsafe { AtomicU64::from_ptr(self.memory.base.as_ptr().add(at).cast()) }
    }

    fn u32_at(&self, at: usize) -> &AtomicU32 {
        debug_assert!(at.is_multiple_of(4) && at + 4 <= HEADER_BYTES);
        // SAFETY: as in `u64_at`.
        unsafe { AtomicU32::from_ptr(self.memory.base.as_ptr().add(at).cast()) }
    }

    pub fn ring(&self) -> Ring<'_> {
        // SAFETY: the data region is `data_cap` bytes after the control page,
        // which `create` and `attach` checked the mapping holds; the rest is
        // as in `u64_at`.
        let data = unsafe {
            std::slice::from_raw_parts(
                self.memory
                    .base
                    .as_ptr()
                    .add(HEADER_BYTES)
                    .cast::<AtomicU64>(),
                self.header.data_cap / 8,
            )
        };
        Ring {
            write_head: self.u64_at(WRITE_HEAD_AT),
            write_tail: self.u64_at(WRITE_TAIL_AT),
            data,
        }
    }

    pub fn write_tail(&self) -> u64 {
        self.u64_at(WRITE_TAIL_AT).load(Ordering::Acquire)
    }

    pub fn dropped_frames(&self) -> &AtomicU64 {
        self.u64_at(DROPPED_FRAMES_AT)
    }

    pub fn frames_published(&self) -> &AtomicU64 {
        self.u64_at(FRAMES_PUBLISHED_AT)
    }

    pub fn writer_state(&self) -> &AtomicU32 {
        self.u32_at(WRITER_STATE_AT)
    }

    pub fn is_closed(&self) -> bool {
        self.writer_state().load(Ordering::Acquire) == WRITER_CLOSED_CLEAN
    }

    pub fn wake_seq(&self) -> &AtomicU32 {
        self.u32_at(WAKE_SEQ_AT)
    }

    pub fn last_publish_ns(&self) -> &AtomicU64 {
        self.u64_at(LAST_PUBLISH_AT)
    }

    /// Whether the writer wakes a futex after each frame.
    pub fn wakes(&self) -> bool {
        self.header.flags & RING_FLAG_WAKE_FUTEX != 0
    }
}

#[cfg(test)]
mod tests {
    use super::super::protocol::{FrameKind, ReadStep};
    use super::*;

    const HEADER: RingHeader = RingHeader {
        data_cap: MIN_RING_BYTES,
        epoch: 0x0123_4567_89ab_cdef,
        writer_pid: 4321,
        writer_start_ticks: 98_765,
        flags: RING_FLAG_WAKE_FUTEX,
    };

    fn meta() -> RingMeta {
        RingMeta {
            subject: "md.binance.btcusdtp.default".to_owned(),
            exchange: "BINANCE".to_owned(),
            instrument: "BTCUSDTP".to_owned(),
            channel: "default".to_owned(),
            market_type: Some("usdm".to_owned()),
            publisher_session_id: "session-a".to_owned(),
        }
    }

    fn page() -> Vec<u8> {
        let mut page = encode_control_page(&HEADER, &meta()).unwrap();
        page.resize(HEADER_BYTES, 0);
        page
    }

    const FILE_BYTES: usize = HEADER_BYTES + MIN_RING_BYTES;

    #[test]
    fn a_ring_attaches_to_what_was_created() {
        let ring = MappedRing::create(RingMemory::heap(MIN_RING_BYTES), HEADER, meta()).unwrap();
        ring.ring().write(0, 0, FrameKind::Data, b"a payload");
        let ring = MappedRing::attach(ring.memory).unwrap();
        assert_eq!((ring.header, &ring.meta), (HEADER, &meta()));
        assert!(ring.wakes());
        assert!(!ring.is_closed());
        assert_eq!(ring.write_tail(), 64);
        let mut scratch = Vec::new();
        let step = ring.ring().read(0, Some(0), &mut scratch);
        assert!(
            matches!(step, ReadStep::Frame { payload_len: 9, .. }),
            "{step:?}"
        );
        assert_eq!(&scratch[..9], b"a payload");
        ring.writer_state()
            .store(WRITER_CLOSED_CLEAN, Ordering::Release);
        ring.wake_seq().fetch_add(1, Ordering::SeqCst);
        ring.last_publish_ns().store(5, Ordering::Relaxed);
        ring.frames_published().store(6, Ordering::Relaxed);
        ring.dropped_frames().store(7, Ordering::Relaxed);
        assert!(ring.is_closed());
        // None of the counters share a word.
        assert_eq!(ring.wake_seq().load(Ordering::SeqCst), 1);
        assert_eq!(ring.last_publish_ns().load(Ordering::Relaxed), 5);
        assert_eq!(ring.frames_published().load(Ordering::Relaxed), 6);
        assert_eq!(ring.write_tail(), 64);
    }

    #[test]
    fn changing_any_byte_that_never_changes_is_noticed() {
        let good = page();
        assert_eq!(
            decode_control_page(&good, FILE_BYTES).unwrap(),
            (HEADER, meta())
        );
        let meta_len = meta().encode().unwrap().len();
        for at in (0..64).chain(META_AT..META_AT + meta_len) {
            let mut bad = good.clone();
            bad[at] ^= 1;
            assert!(
                decode_control_page(&bad, FILE_BYTES).is_err(),
                "a change of byte {at} went unnoticed"
            );
        }
    }

    #[test]
    fn a_ring_of_another_layout_or_size_is_refused() {
        // Each with a checksum that is right.
        let refused = |at: usize, bytes: &[u8], file_len: usize| {
            let mut page = page();
            page[at..at + bytes.len()].copy_from_slice(bytes);
            let meta_len = meta().encode().unwrap().len();
            let crc = crc(&page[..64], &page[META_AT..META_AT + meta_len]);
            page[CRC_AT..CRC_AT + 4].copy_from_slice(&crc.to_le_bytes());
            decode_control_page(&page, file_len)
                .unwrap_err()
                .to_string()
        };
        assert!(refused(0, b"MNTESHM2", FILE_BYTES).contains("not a market data ring"));
        assert!(refused(VERSION_AT, &2_u32.to_le_bytes(), FILE_BYTES).contains("version 2"));
        assert!(refused(HEADER_SIZE_AT, &8192_u32.to_le_bytes(), FILE_BYTES).contains("4096"));
        assert!(refused(EPOCH_AT, &0_u64.to_le_bytes(), FILE_BYTES).contains("no epoch"));
        assert!(
            refused(
                DATA_CAP_AT,
                &(3_u64 << 20).to_le_bytes(),
                HEADER_BYTES + (3 << 20)
            )
            .contains("power of two")
        );
        assert!(refused(EPOCH_AT, &1_u64.to_le_bytes(), FILE_BYTES - 1).contains("bytes, not"));
        assert!(refused(META_LEN_AT, &4000_u32.to_le_bytes(), FILE_BYTES).contains("fit"));
    }

    #[test]
    fn a_market_that_does_not_fit_its_page_is_refused() {
        let mut long = meta();
        long.publisher_session_id = "s".repeat(MAX_META_BYTES);
        let created = MappedRing::create(RingMemory::heap(MIN_RING_BYTES), HEADER, long);
        assert!(created.is_err());
        let mut spot = meta();
        spot.market_type = None;
        assert_eq!(RingMeta::decode(&spot.encode().unwrap()).unwrap(), spot);
    }

    #[test]
    fn a_ring_covers_only_its_own_market_and_session() {
        let envelope = LiveEnvelopeMeta::new("BINANCE", "BTCUSDTP", 0, "session-a", 0, 0)
            .with_market_type("usdm");
        let meta = RingMeta::new("md.binance.btcusdtp.default", &envelope);
        assert!(meta.covers(&envelope));
        let changes: [fn(&mut LiveEnvelopeMeta); 5] = [
            |meta| meta.exchange.push('X'),
            |meta| meta.instrument.push('X'),
            |meta| meta.channel.push('X'),
            |meta| meta.market_type = None,
            |meta| meta.publisher_session_id.push('X'),
        ];
        for change in changes {
            let mut other = envelope.clone();
            change(&mut other);
            assert!(!meta.covers(&other));
        }
    }

    #[test]
    fn a_ring_size_is_a_power_of_two_in_range() {
        for ring_bytes in [1 << 20, 8 << 20, 256 << 20] {
            check_ring_bytes(ring_bytes).unwrap();
        }
        for ring_bytes in [0, 1 << 19, (1 << 20) + 1, 3 << 20, 512 << 20] {
            assert!(check_ring_bytes(ring_bytes).is_err(), "{ring_bytes}");
        }
    }
}
