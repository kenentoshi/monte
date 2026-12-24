//! The writing side: one ring per subject, replaced whenever its market or
//! publisher session changes or somebody removes its file.
use super::codec::{self, ContentRow, FrameFields};
use super::dir::{FileId, NamespaceDir, SHM_ROOT, start_ticks, stat_at};
use super::futex;
use super::layout::{
    HEADER_BYTES, MappedRing, RING_FLAG_WAKE_FUTEX, RingHeader, RingMemory, RingMeta,
    WRITER_CLOSED_CLEAN, check_ring_bytes,
};
use super::protocol::{FRAME_HEADER_BYTES, FrameKind, max_frame_bytes};
use super::{ShmPublisherConfig, ShmWakeConfig, check_subject, now_unix_nanos};
use crate::live_publish::{
    LiveEnvelopeFields, LiveEnvelopeMeta, LiveMarketDataUpdate, LivePublishRow,
};
use anyhow::{Context, Result, anyhow};
use monte_core::InstrumentId;
use std::collections::{HashMap, VecDeque};
use std::ffi::{CStr, CString};
use std::fmt;
use std::iter;
use std::os::fd::OwnedFd;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock};
use std::time::{Duration, Instant};

/// How often a writer checks that its files are still where readers look.
const CHECK_INTERVAL: Duration = Duration::from_secs(1);
const CHECK_FRAMES: u32 = 4096;
/// How long a subject whose ring could not be made goes without one.
const RETRY_INTERVAL: Duration = Duration::from_secs(5);
/// A ring may change market or session this often. More means two publishers
/// take turns on one subject, and each turn allocates a ring.
const MAX_ROTATIONS: usize = 5;
const ROTATION_WINDOW: Duration = Duration::from_secs(10);

/// Why a subject has no ring to write to.
#[derive(Clone, Debug)]
pub(crate) struct NoRing {
    /// Whether restarting cannot help: another process writes the subject, or
    /// this one misuses it.
    misconfigured: bool,
    reason: Arc<str>,
}

impl NoRing {
    fn misconfigured(reason: String) -> Self {
        Self {
            misconfigured: true,
            reason: reason.into(),
        }
    }

    /// The status a recorder that publishes nowhere else exits with: 78
    /// (`EX_CONFIG`) for a service manager not to restart it, 1 to have it try
    /// again.
    pub fn exit_code(&self) -> i32 {
        if self.misconfigured { 78 } else { 1 }
    }
}

impl fmt::Display for NoRing {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.reason)
    }
}

impl std::error::Error for NoRing {}

impl From<anyhow::Error> for NoRing {
    fn from(error: anyhow::Error) -> Self {
        Self {
            misconfigured: false,
            reason: format!("{error:#}").into(),
        }
    }
}

struct Shared {
    dir: Mutex<NamespaceDir>,
    ring_bytes: usize,
    wake: ShmWakeConfig,
    /// How often any subject was left without a ring.
    open_errors: AtomicU64,
    #[cfg(test)]
    fail_allocation: std::sync::atomic::AtomicBool,
}

impl Shared {
    fn dir(&self) -> MutexGuard<'_, NamespaceDir> {
        self.dir.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

pub(crate) type SharedWriter = Arc<Mutex<ShmSubjectWriter>>;

/// Publishes live envelopes to shared memory rings, one per subject, that any
/// number of processes of the same user read.
///
/// A subject has one writer at a time, on this machine; a second fails to open
/// it. Dropping the publisher closes and removes its rings.
pub struct ShmPublisher {
    shared: Arc<Shared>,
    writers: RwLock<HashMap<String, SharedWriter>>,
}

impl ShmPublisher {
    /// Opens the namespace's directory. A subject's ring is made when it is
    /// first published to.
    pub fn open(config: ShmPublisherConfig) -> Result<Self> {
        Self::open_in(Path::new(SHM_ROOT), config)
    }

    pub(super) fn open_in(root: &Path, config: ShmPublisherConfig) -> Result<Self> {
        check_ring_bytes(config.ring_bytes)?;
        let dir = NamespaceDir::open(root, &config.namespace)?;
        if let Err(error) = dir.remove_stale_tmp_files() {
            eprintln!("market data rings: cannot remove old temporary files: {error:#}");
        }
        Ok(Self {
            shared: Arc::new(Shared {
                dir: Mutex::new(dir),
                ring_bytes: config.ring_bytes,
                wake: config.wake,
                open_errors: AtomicU64::new(0),
                #[cfg(test)]
                fail_allocation: std::sync::atomic::AtomicBool::new(false),
            }),
            writers: RwLock::new(HashMap::new()),
        })
    }

    /// Publishes one envelope of whole archive rows, kept apart the way
    /// `LiveBatcher` keeps them: two rows' book deltas stay two level batches,
    /// and each row's content goes with its updates.
    pub fn publish_rows(
        &self,
        subject: &str,
        meta: &LiveEnvelopeMeta,
        rows: &[LivePublishRow],
    ) -> Result<()> {
        const BOUNDARY: &LiveMarketDataUpdate = &LiveMarketDataUpdate::RowBoundary;
        let updates = separated(rows)
            .flat_map(|(apart, row)| apart.then_some(BOUNDARY).into_iter().chain(&row.updates));
        let mut to = 0;
        let contents = separated(rows).filter_map(move |(apart, row)| {
            let from = to + usize::from(apart);
            to = from + row.updates.len();
            let content = row.content.as_ref()?;
            Some(ContentRow { from, to, content })
        });
        self.publish(subject, meta, updates, contents)
    }

    /// Publishes one envelope.
    pub fn publish_updates(
        &self,
        subject: &str,
        meta: &LiveEnvelopeMeta,
        updates: &[LiveMarketDataUpdate],
    ) -> Result<()> {
        self.publish(subject, meta, updates, iter::empty::<ContentRow<'_>>())
    }

    fn publish<'a>(
        &self,
        subject: &str,
        meta: &LiveEnvelopeMeta,
        updates: impl IntoIterator<Item = &'a LiveMarketDataUpdate>,
        rows: impl IntoIterator<Item: Into<ContentRow<'a>>>,
    ) -> Result<()> {
        let fields = LiveEnvelopeFields::from(meta).frame_fields();
        let writer = self.writer(subject)?;
        let mut writer = lock_writer(&writer);
        let open = writer.open.as_ref();
        let market = match open.is_some_and(|open| open.market.covers(meta)) {
            true => None,
            false => Some(Arc::new(RingMeta::new(subject, meta))),
        };
        writer.publish(market.as_ref(), &fields, updates, rows)?;
        Ok(())
    }

    /// The writer of `subject`, for a caller that publishes to it often to
    /// keep.
    pub(crate) fn writer(&self, subject: &str) -> Result<SharedWriter, NoRing> {
        let writers = self.writers.read().unwrap_or_else(PoisonError::into_inner);
        if let Some(writer) = writers.get(subject) {
            return Ok(Arc::clone(writer));
        }
        drop(writers);
        check_subject(subject).map_err(|error| NoRing::misconfigured(format!("{error:#}")))?;
        let mut writers = self.writers.write().unwrap_or_else(PoisonError::into_inner);
        if let Some(writer) = writers.get(subject) {
            return Ok(Arc::clone(writer));
        }
        let writer = ShmSubjectWriter::new(Arc::clone(&self.shared), subject)?;
        let writer = Arc::new(Mutex::new(writer));
        writers.insert(subject.to_owned(), Arc::clone(&writer));
        Ok(writer)
    }

    #[cfg(test)]
    pub(super) fn open_errors(&self) -> u64 {
        self.shared.open_errors.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(super) fn fail_allocation(&self, fail: bool) {
        self.shared.fail_allocation.store(fail, Ordering::SeqCst);
    }
}

pub(crate) fn lock_writer(writer: &SharedWriter) -> MutexGuard<'_, ShmSubjectWriter> {
    writer.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The rows that have updates, each with whether a boundary goes before it:
/// between two rows' book deltas, which would else be one level batch.
fn separated(rows: &[LivePublishRow]) -> impl Iterator<Item = (bool, &LivePublishRow)> {
    let is_delta = |update| matches!(update, Some(&LiveMarketDataUpdate::BookDelta { .. }));
    let mut after_delta = false;
    let rows = rows.iter().filter(|row| !row.updates.is_empty());
    rows.map(move |row| {
        let apart = after_delta && is_delta(row.updates.first());
        after_delta = is_delta(row.updates.last());
        (apart, row)
    })
}

/// A ring being written.
struct OpenRing {
    ring: MappedRing,
    id: FileId,
    market: Arc<RingMeta>,
    instrument: InstrumentId,
    tail: u64,
    next_frame_seq: u64,
    next_check_at: Instant,
    frames_until_check: u32,
}

/// Why a subject is without a ring, and until when.
struct Failure {
    error: NoRing,
    /// `None` for good.
    retry_at: Option<Instant>,
}

/// The one writer of a subject's rings.
pub(crate) struct ShmSubjectWriter {
    shared: Arc<Shared>,
    subject: String,
    ring_name: CString,
    ring_path: CString,
    lock_name: CString,
    lock_path: CString,
    /// Held while this writer is the subject's only one.
    lock: Option<(OwnedFd, FileId)>,
    open: Option<OpenRing>,
    failure: Option<Failure>,
    /// When the ring last changed market or session.
    rotations: VecDeque<Instant>,
    payload: Vec<u8>,
    drops: u64,
    /// Runs once a new ring has its name and before the old one is closed.
    #[cfg(test)]
    pub(super) before_close: Option<Box<dyn FnMut() + Send>>,
}

impl ShmSubjectWriter {
    fn new(shared: Arc<Shared>, subject: &str) -> Result<Self> {
        let (ring_name, lock_name) = super::file_names(subject);
        let dir = shared.dir();
        let (ring_path, lock_path) = (
            dir.path_from_root(&ring_name),
            dir.path_from_root(&lock_name),
        );
        drop(dir);
        Ok(Self {
            shared,
            subject: subject.to_owned(),
            ring_name,
            ring_path,
            lock_name,
            lock_path,
            lock: None,
            open: None,
            failure: None,
            rotations: VecDeque::with_capacity(MAX_ROTATIONS),
            payload: Vec::with_capacity(4096),
            drops: 0,
            #[cfg(test)]
            before_close: None,
        })
    }

    /// Publishes one envelope of `market`, or of the open ring's if `None`. An
    /// envelope that cannot be encoded or is too long leaves a frame that says
    /// one is missing, so readers know.
    pub fn publish<'a>(
        &mut self,
        market: Option<&Arc<RingMeta>>,
        fields: &FrameFields,
        updates: impl IntoIterator<Item = &'a LiveMarketDataUpdate>,
        rows: impl IntoIterator<Item: Into<ContentRow<'a>>>,
    ) -> Result<(), NoRing> {
        self.ready(market, Instant::now())?;
        let open = self.open.as_mut().expect("`ready` opened a ring");
        let longest = max_frame_bytes(open.ring.header.data_cap) - FRAME_HEADER_BYTES;
        let encoded = codec::encode(&mut self.payload, &open.instrument, fields, updates, rows);
        let len = self.payload.len();
        let (kind, dropped) = match encoded {
            Ok(()) if len <= longest => (FrameKind::Data, None),
            Ok(()) => (
                FrameKind::DroppedOversize,
                Some(anyhow!("it takes {len} bytes, more than {longest}")),
            ),
            Err(error) => (FrameKind::DroppedEncodeError, Some(error)),
        };
        let published_ts_ns = now_unix_nanos();
        if let Some(error) = dropped {
            self.payload.clear();
            open.ring.dropped_frames().fetch_add(1, Ordering::Relaxed);
            self.drops += 1;
            if self.drops.is_power_of_two() {
                eprintln!(
                    "market data ring {}: dropped envelope {} ({} so far): {error:#}",
                    self.subject, fields.publisher_sequence, self.drops
                );
            }
        } else {
            codec::stamp_published(&mut self.payload, published_ts_ns);
        }
        let (tail, frames) =
            open.ring
                .ring()
                .write(open.tail, open.next_frame_seq, kind, &self.payload);
        open.tail = tail;
        open.next_frame_seq += frames;
        open.frames_until_check = open.frames_until_check.saturating_sub(1);
        open.ring
            .frames_published()
            .store(open.next_frame_seq, Ordering::Relaxed);
        open.ring
            .last_publish_ns()
            .store(published_ts_ns, Ordering::Relaxed);
        wake_readers(&open.ring);
        Ok(())
    }

    /// Makes sure the open ring is `market`'s and is where readers find it.
    fn ready(&mut self, market: Option<&Arc<RingMeta>>, now: Instant) -> Result<(), NoRing> {
        if let Some(open) = &mut self.open {
            let mut in_place = true;
            if now >= open.next_check_at || open.frames_until_check == 0 {
                open.next_check_at = now + CHECK_INTERVAL;
                open.frames_until_check = CHECK_FRAMES;
                let dir = self.shared.dir();
                let is_at = |path: &CStr, id: Option<FileId>| {
                    id.is_some() && stat_at(dir.root(), path).ok().flatten() == id
                };
                in_place = is_at(&self.ring_path, Some(open.id))
                    && is_at(&self.lock_path, self.lock.as_ref().map(|(_, id)| *id));
            }
            let same_market = market
                .is_none_or(|market| Arc::ptr_eq(&open.market, market) || open.market == *market);
            if in_place && same_market {
                return Ok(());
            }
            if !in_place {
                eprintln!(
                    "CRITICAL: market data ring {}: its file, lock, or directory was removed or \
                     replaced; making a new one",
                    self.subject
                );
            }
            if !same_market {
                self.note_rotation(now)?;
            }
        } else if let Some(failure) = &self.failure
            && failure.retry_at.is_none_or(|at| now < at)
        {
            return Err(failure.error.clone());
        }
        let market = market.or(self.open.as_ref().map(|open| &open.market));
        let market = Arc::clone(market.expect("only an open ring's market goes unsaid"));
        match self.make_ring(market, now) {
            Ok(open) => {
                self.failure = None;
                #[cfg(test)]
                if let Some(hook) = self.before_close.as_mut().filter(|_| self.open.is_some()) {
                    hook();
                }
                // Readers find the new ring the moment the old one's end wakes
                // them, since it already has the name.
                self.close();
                self.open = Some(open);
                Ok(())
            }
            Err(error) => Err(self.fail(error, Some(now + RETRY_INTERVAL))),
        }
    }

    fn note_rotation(&mut self, now: Instant) -> Result<(), NoRing> {
        while let Some(&at) = self.rotations.front()
            && now.duration_since(at) >= ROTATION_WINDOW
        {
            self.rotations.pop_front();
        }
        if self.rotations.len() < MAX_ROTATIONS {
            self.rotations.push_back(now);
            return Ok(());
        }
        let error = NoRing::misconfigured(format!(
            "its market or session changed more than {MAX_ROTATIONS} times in {} s: several \
             publishers share the subject; not publishing it until the process restarts",
            ROTATION_WINDOW.as_secs()
        ));
        Err(self.fail(error, None))
    }

    /// Leaves the subject without a ring until `retry_at`. The ring it had is
    /// closed: it may not get another frame under a market that has changed.
    fn fail(&mut self, error: NoRing, retry_at: Option<Instant>) -> NoRing {
        self.close();
        let errors = self.shared.open_errors.fetch_add(1, Ordering::Relaxed) + 1;
        let severity = if retry_at.is_none() {
            "CRITICAL"
        } else {
            "ERROR"
        };
        eprintln!(
            "{severity}: market data ring {}: {error} (failure {errors})",
            self.subject
        );
        self.failure = Some(Failure {
            error: error.clone(),
            retry_at,
        });
        error
    }

    fn make_ring(&mut self, market: Arc<RingMeta>, now: Instant) -> Result<OpenRing, NoRing> {
        let mut dir = self.shared.dir();
        dir.refresh()?;
        let lock_file = dir.stat(&self.lock_name).map_err(anyhow::Error::from)?;
        if self.lock.as_ref().map(|(_, id)| *id) != lock_file || lock_file.is_none() {
            self.lock = None;
            self.lock = dir.lock(&self.lock_name).context("cannot lock the ring")?;
            if self.lock.is_none() {
                return Err(NoRing::misconfigured(
                    "another process is publishing the subject".to_owned(),
                ));
            }
        }
        #[cfg(test)]
        if self.shared.fail_allocation.load(Ordering::SeqCst) {
            return Err(
                anyhow::Error::from(std::io::Error::from_raw_os_error(libc::ENOSPC)).into(),
            );
        }
        let data_cap = self.shared.ring_bytes;
        let len = HEADER_BYTES + data_cap;
        let tmp = dir.create_tmp(&self.ring_name, len)?;
        let memory = RingMemory::map(tmp.fd(), len, true).context("cannot map a new ring")?;
        let pid = std::process::id();
        let header = RingHeader {
            data_cap,
            epoch: (now_unix_nanos() ^ rand::random::<u64>()) | 1,
            writer_pid: pid,
            writer_start_ticks: start_ticks(pid).unwrap_or(0),
            flags: match self.shared.wake {
                ShmWakeConfig::Futex => RING_FLAG_WAKE_FUTEX,
                ShmWakeConfig::None => 0,
            },
        };
        let ring = MappedRing::create(memory, header, RingMeta::clone(&market))?;
        let id = tmp.rename(&self.ring_name)?;
        Ok(OpenRing {
            ring,
            id,
            instrument: codec::ring_instrument(&market),
            market,
            tail: 0,
            next_frame_seq: 0,
            next_check_at: now + CHECK_INTERVAL,
            frames_until_check: CHECK_FRAMES,
        })
    }

    /// Tells readers the open ring, if any, has had its last frame, and
    /// removes its file if that still has the subject's name. Without the lock
    /// the name is another writer's to give.
    fn close(&mut self) {
        let Some(open) = self.open.take() else {
            return;
        };
        open.ring
            .writer_state()
            .store(WRITER_CLOSED_CLEAN, Ordering::Release);
        wake_readers(&open.ring);
        if self.lock.is_none() {
            return;
        }
        let dir = self.shared.dir();
        if matches!(dir.stat(&self.ring_name), Ok(Some(id)) if id == open.id) {
            let _ = dir.unlink(&self.ring_name);
        }
    }
}

impl Drop for ShmSubjectWriter {
    fn drop(&mut self) {
        self.close();
    }
}

/// Ends every reader's wait on `ring`. A reader that notes the wake sequence
/// before it looks for frames either sees what was just stored or finds the
/// sequence changed.
fn wake_readers(ring: &MappedRing) {
    ring.wake_seq().fetch_add(1, Ordering::SeqCst);
    if ring.wakes() {
        futex::wake_shared(ring.wake_seq());
    }
}
