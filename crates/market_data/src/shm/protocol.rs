//! The frame protocol of one ring: how its single writer commits a frame and
//! how a reader copies one out without a lock.
//!
//! Nothing here maps memory or makes a system call. The cursors and the data
//! words are plain references to atomics, so the same code runs over a shared
//! mapping, over a heap buffer under Miri, and, with the atomics swapped for
//! Loom's, under a model checker.
//!
//! A frame is a 16-byte header followed by its payload, padded to 64 bytes:
//!
//! - word 0: `frame_len: u32` (header included, padding not), `kind: u8`,
//!   `codec_ver: u8`, two reserved bytes;
//! - word 1: `frame_seq: u64`, one more than the frame before it, whatever
//!   the kinds of the two.
//!
//! The writer announces the bytes it is about to overwrite (`write_head`)
//! before it touches them and commits them (`write_tail`) after. A reader
//! copies a frame, then checks that `write_head` has not come around to it:
//! if it has, the copy may be torn and is dropped.
use std::sync::atomic::{AtomicU64, Ordering, fence};

pub(super) const FRAME_HEADER_BYTES: usize = 16;
pub(super) const FRAME_ALIGN: usize = 64;
pub(super) const CODEC_VERSION: u8 = 1;

/// What a frame carries. The discriminants are the wire values.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub(super) enum FrameKind {
    /// An encoded envelope.
    Data = 1,
    /// The unused end of the data region: the next frame starts at offset 0.
    Pad = 2,
    /// An envelope too long for the ring stood here.
    DroppedOversize = 3,
    /// An envelope that could not be encoded stood here.
    DroppedEncodeError = 4,
}

impl FrameKind {
    fn from_wire(kind: u8) -> Option<Self> {
        match kind {
            1 => Some(Self::Data),
            2 => Some(Self::Pad),
            3 => Some(Self::DroppedOversize),
            4 => Some(Self::DroppedEncodeError),
            _ => None,
        }
    }
}

pub(super) const fn align_up(len: usize) -> usize {
    (len + FRAME_ALIGN - 1) & !(FRAME_ALIGN - 1)
}

/// The longest frame, header included, a ring of `data_cap` bytes takes.
pub(super) const fn max_frame_bytes(data_cap: usize) -> usize {
    data_cap / 2
}

fn header_word(frame_len: usize, kind: FrameKind) -> u64 {
    frame_len as u64 | (kind as u64) << 32 | u64::from(CODEC_VERSION) << 40
}

/// One attempt to read the next frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ReadStep {
    /// Nothing is committed past the read position.
    Empty,
    /// A whole, untorn frame. Its payload is the first `payload_len` bytes of
    /// the scratch buffer.
    Frame {
        kind: FrameKind,
        frame_seq: u64,
        payload_len: usize,
        /// Where the next frame starts.
        next_pos: u64,
    },
    /// The writer has overwritten, or begun to overwrite, the frame.
    Overrun,
    /// The writer has not come around, yet the frame is not one it wrote.
    Corruption(&'static str),
}

/// The cursors and data words of one ring.
#[derive(Clone, Copy)]
pub(super) struct Ring<'a> {
    pub write_head: &'a AtomicU64,
    pub write_tail: &'a AtomicU64,
    /// `data_cap / 8` words; `data_cap` is a power of two.
    pub data: &'a [AtomicU64],
}

impl Ring<'_> {
    fn data_cap(&self) -> usize {
        self.data.len() * 8
    }

    fn offset(&self, pos: u64) -> usize {
        (pos & (self.data_cap() as u64 - 1)) as usize
    }

    /// Commits one frame at `tail` and returns the tail after it, and how
    /// many frames that took: two when the end of the region had to be padded
    /// first.
    ///
    /// The caller is the ring's only writer, `tail` is its `write_tail`, and
    /// the frame is no longer than [`max_frame_bytes`].
    pub fn write(&self, tail: u64, frame_seq: u64, kind: FrameKind, payload: &[u8]) -> (u64, u64) {
        let frame_len = FRAME_HEADER_BYTES + payload.len();
        debug_assert!(frame_len <= max_frame_bytes(self.data_cap()));
        let room = self.data_cap() - self.offset(tail);
        let (tail, padded) = if align_up(frame_len) > room {
            (self.commit(tail, frame_seq, FrameKind::Pad, room, &[]), 1)
        } else {
            (tail, 0)
        };
        let tail = self.commit(tail, frame_seq + padded, kind, frame_len, payload);
        (tail, padded + 1)
    }

    fn commit(
        &self,
        tail: u64,
        frame_seq: u64,
        kind: FrameKind,
        frame_len: usize,
        payload: &[u8],
    ) -> u64 {
        let next = tail + align_up(frame_len) as u64;
        // W1-W2: a reader that sees any word stored below also sees this head.
        self.write_head.store(next, Ordering::Relaxed);
        fence(Ordering::Release);
        // W3
        let first = self.offset(tail) / 8;
        self.data[first].store(header_word(frame_len, kind), Ordering::Relaxed);
        self.data[first + 1].store(frame_seq, Ordering::Relaxed);
        let words = &self.data[first + 2..first + 2 + payload.len().div_ceil(8)];
        let (whole, rest) = payload.as_chunks::<8>();
        for (word, bytes) in words.iter().zip(whole) {
            word.store(u64::from_le_bytes(*bytes), Ordering::Relaxed);
        }
        if !rest.is_empty() {
            let mut last = [0; 8];
            last[..rest.len()].copy_from_slice(rest);
            words[whole.len()].store(u64::from_le_bytes(last), Ordering::Relaxed);
        }
        // W4
        self.write_tail.store(next, Ordering::Release);
        next
    }

    /// Copies the frame at `read_pos` into `scratch`, which only ever grows.
    /// `expected_seq` is the sequence the frame must have, once one is known.
    pub fn read(
        &self,
        read_pos: u64,
        expected_seq: Option<u64>,
        scratch: &mut Vec<u8>,
    ) -> ReadStep {
        self.read_with(read_pos, expected_seq, scratch, || {})
    }

    /// [`Self::read`], calling `before_check` between the copy and the check
    /// that it was not overwritten, where a test laps the reader.
    pub fn read_with(
        &self,
        read_pos: u64,
        expected_seq: Option<u64>,
        scratch: &mut Vec<u8>,
        before_check: impl FnOnce(),
    ) -> ReadStep {
        let data_cap = self.data_cap();
        // R1
        let tail = self.write_tail.load(Ordering::Acquire);
        if tail == read_pos {
            return ReadStep::Empty;
        }
        // R2
        if self.lapped(read_pos, self.write_head.load(Ordering::Acquire)) {
            return ReadStep::Overrun;
        }
        // R3a
        let offset = self.offset(read_pos);
        let first = offset / 8;
        let header = self.data[first].load(Ordering::Relaxed);
        let frame_seq = self.data[first + 1].load(Ordering::Relaxed);
        let frame_len = (header & 0xffff_ffff) as usize;
        let kind = match checked_kind(header, frame_len, offset, data_cap) {
            Ok(kind) => kind,
            Err(reason) => {
                // A header the writer is overwriting looks like anything.
                before_check();
                return self.overrun_or(read_pos, ReadStep::Corruption(reason));
            }
        };
        // R3b
        let payload_len = if kind == FrameKind::Pad {
            0
        } else {
            frame_len - FRAME_HEADER_BYTES
        };
        let words = payload_len.div_ceil(8);
        if scratch.len() < words * 8 {
            scratch.resize(words * 8, 0);
        }
        let (copy, _) = scratch.as_chunks_mut::<8>();
        for (bytes, word) in copy
            .iter_mut()
            .zip(&self.data[first + 2..first + 2 + words])
        {
            *bytes = word.load(Ordering::Relaxed).to_le_bytes();
        }
        before_check();
        // R4-R5
        let next_pos = read_pos + align_up(frame_len) as u64;
        let step = if next_pos > tail {
            ReadStep::Corruption("a frame runs past the committed tail")
        } else if expected_seq.is_some_and(|expected| expected != frame_seq) {
            // R6
            ReadStep::Corruption("the frame sequence is broken")
        } else {
            ReadStep::Frame {
                kind,
                frame_seq,
                payload_len,
                next_pos,
            }
        };
        self.overrun_or(read_pos, step)
    }

    /// `step`, unless the writer has come around to `read_pos` by now, in
    /// which case nothing read since can be trusted.
    fn overrun_or(&self, read_pos: u64, step: ReadStep) -> ReadStep {
        fence(Ordering::Acquire);
        if self.lapped(read_pos, self.write_head.load(Ordering::Relaxed)) {
            ReadStep::Overrun
        } else {
            step
        }
    }

    fn lapped(&self, read_pos: u64, write_head: u64) -> bool {
        write_head.saturating_sub(read_pos) > self.data_cap() as u64
    }
}

fn checked_kind(
    header: u64,
    frame_len: usize,
    offset: usize,
    data_cap: usize,
) -> Result<FrameKind, &'static str> {
    let kind = FrameKind::from_wire((header >> 32) as u8).ok_or("unknown frame kind")?;
    if frame_len < FRAME_HEADER_BYTES || frame_len > data_cap - offset {
        return Err("a frame length is out of range");
    }
    if kind == FrameKind::Pad {
        if offset + align_up(frame_len) != data_cap {
            return Err("a pad frame does not reach the end of the ring");
        }
        return Ok(kind);
    }
    if (header >> 40) as u8 != CODEC_VERSION {
        return Err("unknown codec version");
    }
    if frame_len > max_frame_bytes(data_cap) || offset + align_up(frame_len) > data_cap {
        return Err("a frame length is out of range");
    }
    Ok(kind)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A ring in this process's own memory.
    struct TestRing {
        write_head: AtomicU64,
        write_tail: AtomicU64,
        data: Vec<AtomicU64>,
    }

    impl TestRing {
        fn new(data_cap: usize) -> Self {
            Self {
                write_head: AtomicU64::new(0),
                write_tail: AtomicU64::new(0),
                data: (0..data_cap / 8).map(|_| AtomicU64::new(0)).collect(),
            }
        }

        fn ring(&self) -> Ring<'_> {
            Ring {
                write_head: &self.write_head,
                write_tail: &self.write_tail,
                data: &self.data,
            }
        }

        fn set(&self, pos: usize, word: u64) {
            self.data[pos / 8].store(word, Ordering::Relaxed);
        }

        /// A ring that holds one committed 8-byte frame, whose header word is
        /// then replaced.
        fn with_header(header: u64) -> Self {
            let ring = Self::new(1024);
            ring.ring().write(0, 0, FrameKind::Data, &[7; 8]);
            ring.set(0, header);
            ring
        }
    }

    fn read(ring: &TestRing, pos: u64, expected: Option<u64>) -> (ReadStep, Vec<u8>) {
        let mut scratch = Vec::new();
        let step = ring.ring().read(pos, expected, &mut scratch);
        if let ReadStep::Frame { payload_len, .. } = step {
            scratch.truncate(payload_len);
        }
        (step, scratch)
    }

    fn payload(seq: u64, len: usize) -> Vec<u8> {
        (0..len).map(|at| (seq as usize * 31 + at) as u8).collect()
    }

    #[test]
    fn payloads_of_every_length_come_back_around_the_end_of_the_ring() {
        let ring = TestRing::new(1024);
        let (mut tail, mut seq, mut read_pos, mut pads) = (0, 0, 0, 0);
        let mut expected = None;
        let mut scratch = Vec::new();
        for len in (0..=200).chain((0..=200).rev()) {
            let sent = payload(seq, len);
            let (next, frames) = ring.ring().write(tail, seq, FrameKind::Data, &sent);
            assert_eq!(next % FRAME_ALIGN as u64, 0);
            tail = next;
            seq += frames;
            loop {
                match ring.ring().read(read_pos, expected, &mut scratch) {
                    ReadStep::Frame {
                        kind,
                        frame_seq,
                        payload_len,
                        next_pos,
                    } => {
                        read_pos = next_pos;
                        expected = Some(frame_seq + 1);
                        if kind == FrameKind::Pad {
                            pads += 1;
                            continue;
                        }
                        assert_eq!(kind, FrameKind::Data);
                        assert_eq!(&scratch[..payload_len], sent);
                        break;
                    }
                    other => panic!("{other:?} for a payload of {len} bytes"),
                }
            }
            assert_eq!(read_pos, tail);
            assert_eq!(expected, Some(seq));
        }
        assert!(pads > 10, "only {pads} pads");
        assert_eq!(read(&ring, read_pos, expected).0, ReadStep::Empty);
    }

    #[test]
    fn a_frame_can_be_read_until_the_writer_is_a_whole_ring_ahead() {
        let ring = TestRing::new(256);
        let mut tail = 0;
        for seq in 0..4 {
            tail = ring
                .ring()
                .write(tail, seq, FrameKind::Data, &[seq as u8; 8])
                .0;
        }
        // Exactly a ring behind: the oldest frame is whole.
        let (step, bytes) = read(&ring, 0, Some(0));
        assert!(
            matches!(step, ReadStep::Frame { frame_seq: 0, .. }),
            "{step:?}"
        );
        assert_eq!(bytes, [0; 8]);
        ring.ring().write(tail, 4, FrameKind::Data, &[4; 8]);
        assert_eq!(read(&ring, 0, Some(0)).0, ReadStep::Overrun);
        assert!(matches!(
            read(&ring, 64, Some(1)).0,
            ReadStep::Frame { frame_seq: 1, .. }
        ));
    }

    #[test]
    fn a_frame_overwritten_while_it_is_copied_is_an_overrun() {
        let ring = TestRing::new(256);
        let mut tail = 0;
        for seq in 0..4 {
            tail = ring.ring().write(tail, seq, FrameKind::Data, &[1; 8]).0;
        }
        let lap = || {
            ring.ring().write(tail, 4, FrameKind::Data, &[2; 8]);
        };
        let step = ring.ring().read_with(0, Some(0), &mut Vec::new(), lap);
        assert_eq!(step, ReadStep::Overrun);
    }

    #[test]
    fn a_head_that_moved_before_the_words_did_is_already_an_overrun() {
        let ring = TestRing::new(256);
        let mut tail = 0;
        for seq in 0..4 {
            tail = ring.ring().write(tail, seq, FrameKind::Data, &[1; 8]).0;
        }
        // The writer has announced a frame and not stored any of it.
        let announce = || ring.write_head.store(tail + 64, Ordering::Release);
        let step = ring.ring().read_with(0, Some(0), &mut Vec::new(), announce);
        assert_eq!(step, ReadStep::Overrun);
    }

    #[test]
    fn a_header_torn_by_the_writer_is_an_overrun_and_not_corruption() {
        let ring = TestRing::with_header(u64::MAX);
        let lap = || ring.write_head.store(1024 + 64, Ordering::Release);
        let step = ring.ring().read_with(0, Some(0), &mut Vec::new(), lap);
        assert_eq!(step, ReadStep::Overrun);
        assert!(matches!(
            TestRing::with_header(u64::MAX)
                .ring()
                .read(0, Some(0), &mut Vec::new()),
            ReadStep::Corruption(_)
        ));
    }

    #[test]
    fn a_frame_the_writer_never_wrote_is_corruption() {
        let word = |len: u64, kind: u64, version: u64| len | kind << 32 | version << 40;
        for (header, reason) in [
            (word(24, 9, 1), "unknown frame kind"),
            (word(24, 0, 1), "unknown frame kind"),
            (word(15, 1, 1), "a frame length is out of range"),
            (word(1025, 1, 1), "a frame length is out of range"),
            (word(513, 1, 1), "a frame length is out of range"),
            (word(24, 1, 2), "unknown codec version"),
            (
                word(64, 2, 1),
                "a pad frame does not reach the end of the ring",
            ),
            (word(128, 1, 1), "a frame runs past the committed tail"),
        ] {
            let ring = TestRing::with_header(header);
            assert_eq!(read(&ring, 0, Some(0)).0, ReadStep::Corruption(reason));
        }
        let ring = TestRing::with_header(word(24, 1, 1));
        assert!(matches!(read(&ring, 0, Some(0)).0, ReadStep::Frame { .. }));
        assert_eq!(
            read(&ring, 0, Some(1)).0,
            ReadStep::Corruption("the frame sequence is broken")
        );
    }

    /// Payloads a reader can check on their own: a length, then bytes that
    /// all follow from the sequence.
    #[test]
    fn a_reader_beside_a_writer_never_sees_a_torn_frame() {
        let frames: u64 = if cfg!(miri) { 200 } else { 100_000 };
        let ring = TestRing::new(4096);
        let done = std::sync::atomic::AtomicBool::new(false);
        std::thread::scope(|scope| {
            scope.spawn(|| {
                let (mut tail, mut seq) = (0, 0);
                for sent in 0..frames {
                    let len = 8 + (sent as usize * 37) % 400;
                    let mut bytes = payload(sent, len);
                    bytes[..8].copy_from_slice(&sent.to_le_bytes());
                    let (next, used) = ring.ring().write(tail, seq, FrameKind::Data, &bytes);
                    (tail, seq) = (next, seq + used);
                    if sent % 64 == 0 {
                        std::thread::yield_now();
                    }
                }
                done.store(true, Ordering::Release);
            });
            let (mut read_pos, mut expected, mut last) = (0, None, None);
            let (mut whole, mut overruns) = (0_u64, 0_u64);
            let mut scratch = Vec::new();
            loop {
                let finished = done.load(Ordering::Acquire);
                match ring.ring().read(read_pos, expected, &mut scratch) {
                    ReadStep::Empty if finished => break,
                    ReadStep::Empty => std::thread::yield_now(),
                    ReadStep::Overrun => {
                        overruns += 1;
                        read_pos = ring.write_tail.load(Ordering::Acquire);
                        expected = None;
                    }
                    ReadStep::Corruption(reason) => panic!("{reason} at {read_pos}"),
                    ReadStep::Frame {
                        kind,
                        frame_seq,
                        payload_len,
                        next_pos,
                    } => {
                        read_pos = next_pos;
                        expected = Some(frame_seq + 1);
                        if kind == FrameKind::Pad {
                            continue;
                        }
                        let sent = u64::from_le_bytes(scratch[..8].try_into().unwrap());
                        assert!(last.is_none_or(|last| sent > last), "{sent} after {last:?}");
                        last = Some(sent);
                        assert_eq!(payload_len, 8 + (sent as usize * 37) % 400);
                        assert_eq!(scratch[8..payload_len], payload(sent, payload_len)[8..]);
                        whole += 1;
                    }
                }
            }
            println!("{frames} frames written, {whole} read whole, {overruns} overruns");
            assert!(whole > 0);
        });
    }
}
