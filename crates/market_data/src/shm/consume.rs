//! The reading side: every subject's ring, and how a reader moves from one
//! ring of a subject to the next.
//!
//! A writer that restarts, changes session, or loses its file makes a new
//! ring under the same name. The reader finds it by looking the name up: once
//! every [`PROBE_INTERVAL`] for each subject, whatever the other subjects are
//! doing, and once more as soon as a ring says it is closed. It then reads the
//! old ring to its end and goes on in the new one, from its first frame if
//! that is fresh and otherwise from its newest, reporting the gap.
use super::codec::{self, RingIdentity};
use super::dir::{FileId, NamespaceDir, SHM_ROOT, start_ticks, stat_at};
use super::futex::{self, WaitWord};
use super::layout::{MappedRing, RingMemory};
use super::protocol::{FrameKind, ReadStep, max_frame_bytes};
use super::wake_bridge::WakeBridge;
use super::{
    MAX_CONSUMER_RINGS, ShmConsumerConfig, ShmRawFrame, ShmRead, ShmWakeMode, check_subject,
    now_unix_nanos,
};
use anyhow::{Context, Result, bail, ensure};
use std::ffi::CString;
use std::io;
use std::os::fd::{AsFd, RawFd};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

/// How often each subject's name is looked up, and the longest sleep.
const PROBE_INTERVAL: Duration = Duration::from_millis(50);
/// The longest sleep when nothing will end it for a new frame.
const UNWOKEN_SLEEP: Duration = Duration::from_micros(200);
/// How many times a spinning reader looks at the rings between looks at the
/// clock.
const SPINS_PER_CLOCK: u32 = 1024;
/// How many frames in a row a reader that finds them waiting takes between
/// looks at the clock: few, since it may do much with each, and looks no name
/// up meanwhile.
const FRAMES_PER_CLOCK: u32 = 8;
/// A new ring is read from its start only if its first frame is this recent.
const FRESH_NS: u64 = 2_000_000_000;
/// How often a subject logs that something is wrong with its ring.
const LOG_INTERVAL: Duration = Duration::from_secs(5);

/// A ring being read.
struct Reading {
    ring: Arc<MappedRing>,
    id: FileId,
    identity: RingIdentity,
    read_pos: u64,
    expected_seq: Option<u64>,
    /// What the first envelope's sequence must be, when the ring before this
    /// one was of the same session.
    must_start_at: Option<u64>,
    last_sequence: Option<u64>,
    /// Whether the name was looked up when the ring was found closed. That is
    /// done once: a closed ring that keeps its name must not keep the reader
    /// awake.
    probed_closed: bool,
}

impl Reading {
    fn has_data(&self) -> bool {
        self.ring.write_tail() != self.read_pos
    }

    /// Goes on from the newest frame, past ones that are lost.
    fn skip_to_tail(&mut self) {
        self.read_pos = self.ring.write_tail();
        self.expected_seq = None;
    }
}

/// The ring that has taken the name of the one being read.
struct Successor {
    ring: Arc<MappedRing>,
    id: FileId,
    /// Where the old ring ended when this one was found. Its writer had
    /// stopped writing there before it gave this one the name.
    drain_to: u64,
}

struct Subject {
    subject: String,
    ring_name: CString,
    ring_path: CString,
    reading: Option<Reading>,
    successor: Option<Successor>,
    next_probe_at: Instant,
    /// A file that is not a ring this reader can read. The parts of a ring
    /// that say so never change, so it is not opened again.
    rejected: Option<FileId>,
    /// Whether any ring was read before, so that a new one is a change.
    attached: bool,
    /// The last envelope read, by session and sequence, once its ring is let
    /// go.
    last: Option<(String, u64)>,
    logged_at: Option<Instant>,
    /// When a silent writer was last looked for, and the tail then.
    writer_checked: (Instant, u64),
    #[cfg(test)]
    probes: u64,
}

impl Subject {
    fn has_data(&self) -> bool {
        self.successor.is_some() || self.reading.as_ref().is_some_and(Reading::has_data)
    }

    fn log(&mut self, now: Instant, message: std::fmt::Arguments<'_>) {
        if self
            .logged_at
            .is_none_or(|at| now.duration_since(at) >= LOG_INTERVAL)
        {
            self.logged_at = Some(now);
            eprintln!("ERROR: market data ring {}: {message}", self.subject);
        }
    }

    /// Looks the subject's name up. Returns whether there is a ring to move
    /// to, or none to stay in. One system call unless there is a new file.
    fn probe(&mut self, dir: &mut NamespaceDir, now: Instant) -> bool {
        self.next_probe_at = now + PROBE_INTERVAL;
        #[cfg(test)]
        {
            self.probes += 1;
        }
        // From the root, so a replaced directory shows as a new file too.
        let found = match stat_at(dir.root(), &self.ring_path) {
            Ok(found) => found,
            Err(error) => {
                self.log(now, format_args!("cannot look it up: {error}"));
                return false;
            }
        };
        let reading = self.reading.as_ref().map(|reading| reading.id);
        let newest = self.successor.as_ref().map(|next| next.id).or(reading);
        let Some(id) = found else {
            return self.lost_name(now);
        };
        if Some(id) == newest {
            self.check_writer(now);
            return false;
        }
        if self.rejected == Some(id) {
            return false;
        }
        match self.open_ring(dir) {
            Ok(Some((ring, id))) => {
                self.successor = Some(Successor {
                    drain_to: self
                        .reading
                        .as_ref()
                        .map_or(0, |reading| reading.ring.write_tail()),
                    ring: Arc::new(ring),
                    id,
                });
                self.rejected = None;
                true
            }
            Ok(None) => false,
            Err(error) => {
                // Out of memory or descriptors passes; a bad ring stays bad.
                if !error.chain().any(|cause| cause.is::<io::Error>()) {
                    self.rejected = Some(id);
                }
                self.log(now, format_args!("waiting for another writer: {error:#}"));
                false
            }
        }
    }

    /// The name leads nowhere. A live ring is still read: its writer will
    /// notice and make another. A closed one is let go once it is read out.
    fn lost_name(&mut self, now: Instant) -> bool {
        let Some(reading) = &self.reading else {
            return false;
        };
        if !reading.ring.is_closed() {
            self.log(now, format_args!("its file is gone; still reading it"));
            return false;
        }
        if self.has_data() {
            return false;
        }
        self.let_go();
        true
    }

    fn let_go(&mut self) {
        if let Some(reading) = self.reading.take()
            && let Some(sequence) = reading.last_sequence
        {
            self.last = Some((reading.ring.meta.publisher_session_id.clone(), sequence));
        }
    }

    /// Logs if the writer of a silent ring has died without closing it.
    fn check_writer(&mut self, now: Instant) {
        let (checked_at, checked_tail) = self.writer_checked;
        if now.duration_since(checked_at) < LOG_INTERVAL {
            return;
        }
        let Some(reading) = &self.reading else {
            return;
        };
        let tail = reading.ring.write_tail();
        self.writer_checked = (now, tail);
        if tail != checked_tail || reading.ring.is_closed() {
            return;
        }
        let header = reading.ring.header;
        if start_ticks(header.writer_pid) != Some(header.writer_start_ticks) {
            self.log(
                now,
                format_args!("its writer, process {}, is gone", header.writer_pid),
            );
        }
    }

    /// Opens the ring that has the subject's name now, or `None` if it has
    /// just been removed.
    fn open_ring(&self, dir: &mut NamespaceDir) -> Result<Option<(MappedRing, FileId)>> {
        dir.refresh()?;
        let Some((fd, id, len)) = dir.open_ring(&self.ring_name)? else {
            return Ok(None);
        };
        let memory = RingMemory::map(fd.as_fd(), len, false).context("cannot map the ring")?;
        let ring = MappedRing::attach(memory)?;
        ensure!(
            ring.meta.subject.eq_ignore_ascii_case(&self.subject),
            "the ring is for {:?}",
            ring.meta.subject
        );
        Ok(Some((ring, id)))
    }

    /// Moves to the successor. Returns whether envelopes are missing between
    /// the last one read and the next.
    fn move_on(&mut self, successor: Successor, scratch: &mut Vec<u8>) -> bool {
        self.let_go();
        let Successor { ring, id, .. } = successor;
        let longest = max_frame_bytes(ring.header.data_cap);
        if scratch.len() < longest {
            scratch.resize(longest, 0);
        }
        let fresh = is_fresh(&ring, scratch);
        let missing = self.attached && !fresh;
        self.attached = true;
        let must_start_at = self
            .last
            .as_ref()
            .filter(|(session, _)| fresh && *session == ring.meta.publisher_session_id)
            .map(|(_, sequence)| sequence + 1);
        let mut reading = Reading {
            identity: RingIdentity::new(&ring.meta),
            ring,
            id,
            read_pos: 0,
            expected_seq: None,
            must_start_at,
            last_sequence: None,
            probed_closed: false,
        };
        if !fresh {
            reading.skip_to_tail();
        }
        eprintln!(
            "market data ring {}: reading epoch {:016x} from {}",
            self.subject,
            reading.ring.header.epoch,
            if fresh {
                "its start"
            } else {
                "its newest frame"
            }
        );
        self.reading = Some(reading);
        missing
    }

    /// Reads the next envelope into `scratch`, for the consumer to give as
    /// one of its subject `index`.
    fn read(&mut self, index: usize, scratch: &mut Vec<u8>) -> Result<Option<Woken>> {
        let overrun = Ok(Some(Woken::Overrun { subject: index }));
        loop {
            if let Some(successor) = self.successor.take_if(|successor| {
                self.reading
                    .as_ref()
                    .is_none_or(|reading| reading.read_pos >= successor.drain_to)
            }) {
                if self.move_on(successor, scratch) {
                    return overrun;
                }
                continue;
            }
            let Some(reading) = &mut self.reading else {
                return Ok(None);
            };
            match reading
                .ring
                .ring()
                .read(reading.read_pos, reading.expected_seq, scratch)
            {
                ReadStep::Empty => return Ok(None),
                ReadStep::Overrun => {
                    reading.skip_to_tail();
                    return overrun;
                }
                ReadStep::Corruption(reason) => {
                    bail!(
                        "market data ring {} is corrupt at {}: {reason}",
                        self.subject,
                        reading.read_pos
                    )
                }
                ReadStep::Frame {
                    kind,
                    frame_seq,
                    payload_len,
                    next_pos,
                } => {
                    let sequence = match kind {
                        FrameKind::Pad => None,
                        FrameKind::Data => codec::publisher_sequence(&scratch[..payload_len]),
                        FrameKind::DroppedOversize | FrameKind::DroppedEncodeError => {
                            reading.skip_to_tail();
                            return overrun;
                        }
                    };
                    if let Some(sequence) = sequence
                        && let Some(first) = reading.must_start_at.take()
                        && sequence != first
                    {
                        // The frame stays, to be read after the gap is told.
                        return overrun;
                    }
                    reading.read_pos = next_pos;
                    reading.expected_seq = Some(frame_seq + 1);
                    if kind == FrameKind::Data {
                        reading.last_sequence = sequence.or(reading.last_sequence);
                        return Ok(Some(Woken::Frame {
                            subject: index,
                            len: payload_len,
                        }));
                    }
                }
            }
        }
    }
}

/// Whether a ring can be read from its start: nothing of it is overwritten,
/// and its first frame, if it has one, is an envelope published just now.
fn is_fresh(ring: &MappedRing, scratch: &mut Vec<u8>) -> bool {
    match ring.ring().read(0, None, scratch) {
        ReadStep::Empty => true,
        ReadStep::Frame {
            kind: FrameKind::Data,
            payload_len,
            ..
        } => codec::published_ts_ns(&scratch[..payload_len])
            .is_some_and(|published| now_unix_nanos().abs_diff(published) <= FRESH_NS),
        _ => false,
    }
}

/// Why a consumer stopped waiting.
enum Woken {
    Frame { subject: usize, len: usize },
    Overrun { subject: usize },
    Timeout,
    Shutdown,
}

/// Reads the live envelopes of some subjects from their rings.
///
/// A subject whose writer has not started, or whose ring this reader cannot
/// read, gives nothing until a ring it can read appears.
pub struct ShmConsumer {
    /// Before the rings, so its thread has ended when they are unmapped.
    bridge: Option<WakeBridge>,
    dir: NamespaceDir,
    subjects: Vec<Subject>,
    /// The subject to read first, so a busy one does not starve the rest.
    first: usize,
    /// No later than any subject's `next_probe_at`.
    next_probe_at: Instant,
    /// Room for the longest frame of any ring, so reading never allocates.
    scratch: Vec<u8>,
    /// The subject and length of the frame in `scratch`, if the last wait
    /// ended with one.
    held: Option<(usize, usize)>,
    /// The wake sequences noted before a sleep, by subject.
    seen: Vec<u32>,
    /// What the reader itself sleeps on. Made anew for each sleep.
    wait_words: Vec<WaitWord>,
    /// Frames taken since the last look at the clock.
    unclocked: u32,
    busy_poll: bool,
    spin: Duration,
    /// Whether some ring's writer wakes nobody.
    unwoken: bool,
    #[cfg(test)]
    pub(super) sleeps: u64,
    /// Runs after the last look for frames before a sleep.
    #[cfg(test)]
    pub(super) before_sleep: Option<Box<dyn FnMut()>>,
}

impl ShmConsumer {
    pub fn open(config: ShmConsumerConfig, subjects: &[String]) -> Result<Self> {
        Self::open_in(Path::new(SHM_ROOT), config, subjects, futex::can_wait_any())
    }

    pub(super) fn open_in(
        root: &Path,
        config: ShmConsumerConfig,
        subjects: &[String],
        can_wait_any: bool,
    ) -> Result<Self> {
        ensure!(!subjects.is_empty(), "no market data subjects to read");
        ensure!(
            subjects.len() <= MAX_CONSUMER_RINGS,
            "{} market data subjects are more than the {MAX_CONSUMER_RINGS} one consumer reads",
            subjects.len()
        );
        let dir = NamespaceDir::open(root, &config.namespace)?;
        let now = Instant::now();
        let subjects = subjects
            .iter()
            .map(|subject| {
                check_subject(subject)?;
                let (ring_name, _) = super::file_names(subject);
                Ok(Subject {
                    subject: subject.clone(),
                    ring_path: dir.path_from_root(&ring_name),
                    ring_name,
                    reading: None,
                    successor: None,
                    next_probe_at: now,
                    rejected: None,
                    attached: false,
                    last: None,
                    logged_at: None,
                    writer_checked: (now, 0),
                    #[cfg(test)]
                    probes: 0,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let bridge = if config.busy_poll || !can_wait_any {
            None
        } else {
            Some(WakeBridge::start()?)
        };
        let mut consumer = Self {
            bridge,
            dir,
            seen: Vec::with_capacity(subjects.len()),
            wait_words: Vec::with_capacity(subjects.len()),
            unclocked: 0,
            subjects,
            first: 0,
            next_probe_at: now,
            scratch: Vec::new(),
            held: None,
            busy_poll: config.busy_poll,
            spin: Duration::from_micros(config.hybrid_spin_us),
            unwoken: false,
            #[cfg(test)]
            sleeps: 0,
            #[cfg(test)]
            before_sleep: None,
        };
        consumer.probe_due(now);
        // Move to the rings already there, so a loop sees how it is woken
        // before its first read. A first ring is never a gap.
        for subject in &mut consumer.subjects {
            if let Some(successor) = subject.successor.take() {
                subject.move_on(successor, &mut consumer.scratch);
            }
        }
        consumer.note_unwoken();
        eprintln!(
            "market data rings: reading {} subjects in namespace {} ({:?}){}",
            consumer.subjects.len(),
            config.namespace,
            consumer.wake_mode(),
            match consumer.wake_mode() {
                ShmWakeMode::BusyPoll | ShmWakeMode::FutexWaitv => "",
                _ => "; a frame can wait 200 us to be read",
            }
        );
        Ok(consumer)
    }

    /// How the consumer finds out about a new frame. Changes as writers come
    /// and go.
    pub fn wake_mode(&self) -> ShmWakeMode {
        if self.busy_poll {
            ShmWakeMode::BusyPoll
        } else if self.bridge.as_ref().is_none_or(WakeBridge::failed) {
            ShmWakeMode::TimedPoll200us
        } else if self.unwoken {
            ShmWakeMode::WriterNoWake200us
        } else {
            ShmWakeMode::FutexWaitv
        }
    }

    /// Whether the next read would return at once. Makes no system call.
    pub fn has_pending_data(&self) -> bool {
        self.subjects.iter().any(Subject::has_data)
    }

    /// Waits up to `timeout`, or for good, for the next frame of any subject.
    /// Also stops, with [`ShmRead::Timeout`], once `live_wake_fd` is readable,
    /// and with [`ShmRead::Shutdown`] within 50 ms of `shutdown` being set.
    ///
    /// An error is a ring whose frames cannot be trusted, and is final.
    pub fn next_frame(
        &mut self,
        live_wake_fd: Option<RawFd>,
        timeout: Option<Duration>,
        shutdown: &AtomicBool,
    ) -> Result<ShmRead<'_>> {
        let woken = self.wait(live_wake_fd, None, timeout, shutdown)?;
        Ok(self.read_of(woken))
    }

    /// [`Self::next_frame`] with nothing else to wait for.
    pub fn next_frame_simple(
        &mut self,
        timeout: Option<Duration>,
        shutdown: &AtomicBool,
    ) -> Result<ShmRead<'_>> {
        self.next_frame(None, timeout, shutdown)
    }

    /// [`Self::next_frame`] for a caller that can tell without a system call,
    /// by `is_woken`, that `live_wake_fd` is readable. A busy-polling consumer
    /// then never asks the kernel.
    pub fn next_frame_or_woken(
        &mut self,
        live_wake_fd: Option<RawFd>,
        is_woken: &dyn Fn() -> bool,
        timeout: Option<Duration>,
        shutdown: &AtomicBool,
    ) -> Result<ShmRead<'_>> {
        let woken = self.wait(live_wake_fd, Some(is_woken), timeout, shutdown)?;
        Ok(self.read_of(woken))
    }

    /// The frame the last wait ended with, until the next wait. For a caller
    /// that cannot keep hold of the [`ShmRead`] it came in.
    pub fn frame(&self) -> Option<ShmRawFrame<'_>> {
        let (subject, len) = self.held?;
        let subject = &self.subjects[subject];
        Some(ShmRawFrame {
            subject: &subject.subject,
            identity: &subject.reading.as_ref()?.identity,
            payload: &self.scratch[..len],
        })
    }

    fn read_of(&mut self, woken: Woken) -> ShmRead<'_> {
        self.held = match woken {
            Woken::Frame { subject, len } => Some((subject, len)),
            _ => None,
        };
        match woken {
            Woken::Frame { .. } => ShmRead::Frame(self.frame().expect("its ring is still read")),
            Woken::Overrun { subject } => {
                let subject = &self.subjects[subject];
                let reading = subject.reading.as_ref();
                ShmRead::Overrun {
                    subject: subject.subject.clone(),
                    instrument: reading.map(|reading| reading.identity.instrument.clone()),
                }
            }
            Woken::Timeout => ShmRead::Timeout,
            Woken::Shutdown => ShmRead::Shutdown,
        }
    }

    fn wait(
        &mut self,
        live_wake_fd: Option<RawFd>,
        is_woken: Option<&dyn Fn() -> bool>,
        timeout: Option<Duration>,
        shutdown: &AtomicBool,
    ) -> Result<Woken> {
        self.held = None;
        if self.unclocked < FRAMES_PER_CLOCK
            && !shutdown.load(Ordering::Acquire)
            && let Some(read) = self.read_any()?
        {
            self.unclocked += 1;
            return Ok(read);
        }
        self.unclocked = 0;
        let start = Instant::now();
        let deadline = timeout.and_then(|timeout| start.checked_add(timeout));
        self.probe_due(start);
        let mut spin_until = (!self.spin.is_zero()).then(|| start + self.spin);
        let mut looks = 0_u32;
        let mut woken = false;
        loop {
            if shutdown.load(Ordering::Acquire) {
                return Ok(Woken::Shutdown);
            }
            if let Some(read) = self.read_any()? {
                return Ok(read);
            }
            if woken || is_woken.is_some_and(|is_woken| is_woken()) {
                return Ok(Woken::Timeout);
            }
            let spinning = self.busy_poll || spin_until.is_some();
            looks = looks.wrapping_add(1);
            if spinning && looks != 1 && !looks.is_multiple_of(SPINS_PER_CLOCK) {
                std::hint::spin_loop();
                continue;
            }
            let now = if looks == 1 { start } else { Instant::now() };
            if deadline.is_some_and(|deadline| now >= deadline) {
                return Ok(Woken::Timeout);
            }
            self.probe_due(now);
            if !spinning {
                woken = self.sleep(live_wake_fd, deadline, now)?;
                continue;
            }
            self.probe_closed(now);
            if let (None, Some(fd)) = (is_woken, live_wake_fd) {
                woken = is_readable(fd)?;
            }
            spin_until = spin_until.filter(|until| now < *until);
        }
    }

    /// Reads the next frame there is, of the subjects in turn.
    fn read_any(&mut self) -> Result<Option<Woken>> {
        let count = self.subjects.len();
        for index in (self.first..count).chain(0..self.first) {
            let subject = &mut self.subjects[index];
            if !subject.has_data() {
                continue;
            }
            let moving = subject.successor.is_some();
            let read = subject.read(index, &mut self.scratch);
            if moving {
                self.rings_changed();
            }
            if let Some(read) = read? {
                self.first = (index + 1) % count;
                return Ok(Some(read));
            }
        }
        Ok(None)
    }

    /// Looks up the names that are due, whatever else is going on.
    fn probe_due(&mut self, now: Instant) {
        if now < self.next_probe_at {
            return;
        }
        let mut changed = false;
        for subject in &mut self.subjects {
            if now >= subject.next_probe_at {
                changed |= subject.probe(&mut self.dir, now);
            }
        }
        self.schedule_probe();
        if changed {
            self.rings_changed();
        }
    }

    /// Looks up the name of each ring just found closed and read out. Returns
    /// whether that changed anything.
    fn probe_closed(&mut self, now: Instant) -> bool {
        let mut changed = false;
        for subject in &mut self.subjects {
            if let Some(reading) = &mut subject.reading
                && !reading.probed_closed
                && reading.ring.is_closed()
                && !reading.has_data()
            {
                reading.probed_closed = true;
                changed |= subject.probe(&mut self.dir, now);
            }
        }
        if changed {
            self.schedule_probe();
            self.rings_changed();
        }
        changed
    }

    fn schedule_probe(&mut self) {
        let next = self.subjects.iter().map(|subject| subject.next_probe_at);
        self.next_probe_at = next.min().expect("there is at least one subject");
    }

    /// Has the bridge thread let go of rings no longer read, and works out
    /// again whether every writer wakes.
    fn rings_changed(&mut self) {
        if let Some(bridge) = &self.bridge {
            bridge.release_rings();
        }
        self.note_unwoken();
    }

    fn note_unwoken(&mut self) {
        let mut rings = self.subjects.iter().filter_map(|s| s.reading.as_ref());
        let unwoken = rings.any(|reading| !reading.ring.wakes());
        if unwoken == self.unwoken {
            return;
        }
        self.unwoken = unwoken;
        if self.busy_poll {
            return;
        }
        if unwoken {
            eprintln!(
                "WARN: market data rings: a writer wakes nobody (MARKET_DATA_SHM_WAKE=none); \
                 looking for frames every 200 us"
            );
        } else {
            eprintln!("INFO: market data rings: every writer wakes its readers again");
        }
    }

    /// Sleeps until a frame may have come, `live_wake_fd` is readable, a probe
    /// is due, or `deadline`. Returns whether `live_wake_fd` is readable.
    fn sleep(
        &mut self,
        live_wake_fd: Option<RawFd>,
        deadline: Option<Instant>,
        now: Instant,
    ) -> Result<bool> {
        // Before the last look for frames: a frame that comes after the look
        // has changed the sequence by the time anything waits on it.
        self.seen.clear();
        self.seen.extend(self.subjects.iter().map(|subject| {
            subject
                .reading
                .as_ref()
                .map_or(0, |reading| reading.ring.wake_seq().load(Ordering::SeqCst))
        }));
        if self.has_pending_data() || self.probe_closed(now) {
            return Ok(false);
        }
        #[cfg(test)]
        {
            self.sleeps += 1;
            if let Some(hook) = &mut self.before_sleep {
                hook();
            }
        }
        let mut timeout = self
            .next_probe_at
            .saturating_duration_since(now)
            .min(PROBE_INTERVAL);
        if let Some(deadline) = deadline {
            timeout = timeout.min(deadline.saturating_duration_since(now));
        }
        let live = futex::poll_in(live_wake_fd.unwrap_or(-1));
        let no_rings = self.subjects.iter().all(|s| s.reading.is_none());
        let bridge = self
            .bridge
            .as_ref()
            .filter(|bridge| !no_rings && !self.unwoken && !bridge.failed());
        let Some(bridge) = bridge else {
            // The bridge's descriptor is left out: nobody would empty it, and
            // it would end every sleep at once.
            if !no_rings {
                timeout = timeout.min(UNWOKEN_SLEEP);
            }
            let mut fds = [live];
            futex::poll(&mut fds, timeout).context("cannot wait for market data")?;
            return Ok(fds[0].revents != 0);
        };
        let subjects = self.subjects.iter().zip(&self.seen);
        let rings = subjects.filter_map(|(subject, seen)| {
            let reading = subject.reading.as_ref()?;
            Some((&reading.ring, *seen))
        });
        if live_wake_fd.is_none() {
            let words = rings.map(|(ring, seen)| WaitWord::shared(ring.wake_seq(), seen));
            self.wait_words.clear();
            self.wait_words.extend(words);
            bridge.wait_here(&self.wait_words, timeout);
            return Ok(false);
        }
        bridge.arm(rings);
        let mut fds = [futex::poll_in(bridge.wake_fd()), live];
        let slept = futex::poll(&mut fds, timeout);
        bridge.disarm();
        slept.context("cannot wait for market data")?;
        Ok(fds[1].revents != 0)
    }

    /// How often a subject's name was looked up.
    #[cfg(test)]
    pub(super) fn probes(&self, subject: usize) -> u64 {
        self.subjects[subject].probes
    }

    #[cfg(test)]
    pub(super) fn bridge(&self) -> &WakeBridge {
        self.bridge.as_ref().expect("the consumer has a bridge")
    }

    /// Whether the subject has a ring at all.
    #[cfg(test)]
    pub(super) fn is_attached(&self, subject: usize) -> bool {
        self.subjects[subject].reading.is_some()
    }
}

fn is_readable(fd: RawFd) -> Result<bool> {
    let mut fds = [futex::poll_in(fd)];
    futex::poll(&mut fds, Duration::ZERO).context("cannot check for a wake")?;
    Ok(fds[0].revents != 0)
}
