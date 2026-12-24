//! Tests of a writer and a reader over real ring files in `/dev/shm`, each in
//! a namespace of its own.
use super::codec::ENVELOPE_HEADER_BYTES;
use super::dir::SHM_ROOT;
use super::layout::HEADER_BYTES;
use super::publish::NoRing;
use super::{
    ShmConsumer, ShmConsumerConfig, ShmPublisher, ShmPublisherConfig, ShmRead, ShmWakeConfig,
    ShmWakeMode, lock_writer, now_unix_nanos, parity,
};
use crate::live_consume::{ParsedEnvelope, parse_market_data_envelope};
use crate::live_publish::{
    BestEffortNatsPublisher, LiveBatcher, LiveBookLevel, LiveEnvelopeFields, LiveEnvelopeHeader,
    LiveEnvelopeMeta, LiveMarketDataUpdate, LivePublishRow, LiveSide,
};
use crate::test_env;
use anyhow::Result;
use monte_feed::BookContent;
use std::cell::Cell;
use std::io::{BufRead, BufReader};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::fs::{FileExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, RwLockReadGuard};
use std::time::{Duration, Instant};

const RING_BYTES: usize = 1 << 20;
const A: &str = "md.test.a.default";
const B: &str = "md.test.b.default";
const MS: Duration = Duration::from_millis(1);

/// These tests time each other's wakes, so they run one at a time.
static SERIAL: Mutex<()> = Mutex::new(());

/// A namespace no other test uses, removed when dropped.
struct Namespace {
    name: String,
    /// Reopening a ring's lock needs that no other test is forking.
    _locks: Option<RwLockReadGuard<'static, ()>>,
    _serial: MutexGuard<'static, ()>,
}

impl Namespace {
    fn new() -> Self {
        let mut namespace = Self::with_children();
        namespace._locks = Some(test_env::checking_locks());
        namespace
    }

    /// For a test that starts processes, which must not hold back its own.
    fn with_children() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let _serial = SERIAL.lock().unwrap_or_else(PoisonError::into_inner);
        let next = NEXT.fetch_add(1, Ordering::Relaxed);
        Self {
            name: format!("test-{}-{next}", std::process::id()),
            _locks: None,
            _serial,
        }
    }

    fn dir(&self) -> PathBuf {
        namespace_dir(&self.name)
    }

    fn ring(&self, subject: &str) -> PathBuf {
        self.dir().join(format!("{subject}.ring"))
    }

    fn lock(&self, subject: &str) -> PathBuf {
        self.dir().join(format!(".{subject}.wlock"))
    }

    fn publisher(&self) -> ShmPublisher {
        self.publisher_that_wakes(ShmWakeConfig::Futex)
    }

    fn publisher_that_wakes(&self, wake: ShmWakeConfig) -> ShmPublisher {
        publisher(&self.name, wake)
    }

    fn try_consumer(&self, busy_poll: bool, subjects: &[&str]) -> Result<Reader> {
        let config = ShmConsumerConfig {
            namespace: self.name.clone(),
            busy_poll,
            hybrid_spin_us: 0,
        };
        Reader::open(config, subjects, true)
    }

    fn consumer(&self, busy_poll: bool, subjects: &[&str]) -> Reader {
        self.try_consumer(busy_poll, subjects).unwrap()
    }
}

impl Drop for Namespace {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(self.dir());
    }
}

fn namespace_dir(name: &str) -> PathBuf {
    Path::new(SHM_ROOT).join(format!("monte-md-{name}"))
}

fn publisher(namespace: &str, wake: ShmWakeConfig) -> ShmPublisher {
    ShmPublisher::open(ShmPublisherConfig {
        namespace: namespace.to_owned(),
        ring_bytes: RING_BYTES,
        wake,
    })
    .unwrap()
}

fn meta(session: &str, sequence: u64) -> LiveEnvelopeMeta {
    let now = now_unix_nanos() as i64;
    LiveEnvelopeMeta::new("BINANCE", "BTCUSDTP", sequence as i64, session, now, now)
}

fn delta(price: f64) -> LiveMarketDataUpdate {
    LiveMarketDataUpdate::BookDelta {
        side: LiveSide::Buy,
        price,
        qty_before: None,
        qty_after: 1.0,
        level: None,
    }
}

/// Publishes an envelope whose price is its sequence, so a torn one shows.
fn send(publisher: &ShmPublisher, subject: &str, session: &str, sequence: u64) -> Result<()> {
    publisher.publish_updates(subject, &meta(session, sequence), &[delta(sequence as f64)])
}

fn exit_code(error: &anyhow::Error) -> i32 {
    let error = error.downcast_ref::<NoRing>().expect("not a `NoRing`");
    error.exit_code()
}

#[derive(Clone, Debug, PartialEq)]
struct Envelope {
    subject: String,
    session: String,
    sequence: u64,
    published: u64,
    /// How long after it was published it was read.
    lag: Duration,
}

#[derive(Clone, Debug, PartialEq)]
enum Got {
    Envelope(Envelope),
    Overrun,
    Timeout,
}

impl Got {
    fn envelope(self) -> Envelope {
        match self {
            Got::Envelope(envelope) => envelope,
            other => panic!("{other:?} and not an envelope"),
        }
    }
}

struct Reader {
    consumer: ShmConsumer,
    stop: AtomicBool,
    /// A descriptor of the caller's own to wait for too, which has the bridge
    /// thread wait on the rings instead of the reader itself.
    live: Option<OwnedFd>,
}

impl Reader {
    fn open(config: ShmConsumerConfig, subjects: &[&str], can_wait_any: bool) -> Result<Self> {
        let subjects: Vec<_> = subjects.iter().map(|name| (*name).to_owned()).collect();
        Ok(Self {
            consumer: ShmConsumer::open_in(Path::new(SHM_ROOT), config, &subjects, can_wait_any)?,
            stop: AtomicBool::new(false),
            live: None,
        })
    }

    fn try_next(&mut self, timeout: Duration) -> Result<Got> {
        let live = self.live.as_ref().map(AsRawFd::as_raw_fd);
        let read = self.consumer.next_frame(live, Some(timeout), &self.stop)?;
        let now = now_unix_nanos();
        Ok(match read {
            ShmRead::Frame(frame) => {
                let envelope = frame.decode()?;
                let sequence = envelope.meta.publisher_sequence.unwrap();
                let packet = envelope.packet.expect("a packet");
                let level = &packet.updates()[0].as_multi_level_book_update().unwrap();
                assert_eq!(level.updates[0].price, sequence as f64, "a torn frame");
                Got::Envelope(Envelope {
                    subject: frame.subject().to_owned(),
                    session: envelope.meta.publisher_session_id.unwrap(),
                    sequence,
                    published: frame.published_ts_ns(),
                    lag: Duration::from_nanos(now.saturating_sub(frame.published_ts_ns())),
                })
            }
            ShmRead::Overrun {
                subject,
                instrument,
            } => {
                assert!(subject.starts_with("md.test."));
                assert_eq!(instrument.unwrap().as_str(), "BINANCE.BTCUSDTP");
                Got::Overrun
            }
            ShmRead::Timeout => Got::Timeout,
            ShmRead::Shutdown => panic!("nothing stopped it"),
        })
    }

    fn next(&mut self, timeout: Duration) -> Got {
        self.try_next(timeout).unwrap()
    }

    /// Expects the envelope `sequence` of `session` next.
    fn expect(&mut self, session: &str, sequence: u64) -> Envelope {
        let envelope = self.next(1000 * MS).envelope();
        assert_eq!(
            (envelope.session.as_str(), envelope.sequence),
            (session, sequence)
        );
        envelope
    }
}

/// A descriptor that is readable once written to.
fn eventfd() -> OwnedFd {
    // SAFETY: returns a new descriptor or -1.
    let fd = unsafe { libc::eventfd(0, libc::EFD_CLOEXEC | libc::EFD_NONBLOCK) };
    assert_ne!(fd, -1);
    // SAFETY: just made, and owned by nobody else.
    unsafe { OwnedFd::from_raw_fd(fd) }
}

/// Prints and returns the median of `lags`.
fn median(what: &str, mut lags: Vec<Duration>) -> Duration {
    lags.sort();
    let at = |q: f64| lags[((lags.len() - 1) as f64 * q) as usize];
    println!(
        "{what}: {} frames, P50 {:?}, P99 {:?}, Max {:?}",
        lags.len(),
        at(0.5),
        at(0.99),
        at(1.0)
    );
    at(0.5)
}

const ROUNDS: u64 = 200;

/// Publishes a frame right after the reader's last look for frames before
/// each sleep: the moment a wake is easiest to lose. Returns how long each
/// took to be read.
fn frames_sent_before_sleeping(
    reader: &mut Reader,
    publisher: &Arc<ShmPublisher>,
) -> Vec<Duration> {
    let publisher = Arc::clone(publisher);
    let wanted = Rc::new(Cell::new(None));
    let hook = Rc::clone(&wanted);
    reader.consumer.before_sleep = Some(Box::new(move || {
        if let Some(sequence) = hook.take() {
            send(&publisher, A, "s", sequence).unwrap();
        }
    }));
    let lags = (1..=ROUNDS)
        .map(|sequence| {
            wanted.set(Some(sequence));
            reader.expect("s", sequence).lag
        })
        .collect();
    reader.consumer.before_sleep = None;
    lags
}

/// Publishes frames 2 ms apart, so that each finds the reader asleep: only a
/// wake, or the reader's own next look, gets it read. Returns how long each
/// took.
fn frames_sent_while_asleep(reader: &mut Reader, publisher: &ShmPublisher) -> Vec<Duration> {
    let sequences = ROUNDS + 1..=2 * ROUNDS;
    std::thread::scope(|scope| {
        let to_send = sequences.clone();
        scope.spawn(move || {
            for sequence in to_send {
                std::thread::sleep(2 * MS);
                send(publisher, A, "s", sequence).unwrap();
            }
        });
        sequences
            .map(|sequence| reader.expect("s", sequence).lag)
            .collect()
    })
}

/// Reads frames sent just before the reader sleeps and while it does, each
/// within a millisecond. A lost wake would wait for the next look at the
/// names: 25 ms on average.
fn reads_at_once(reader: &mut Reader, publisher: ShmPublisher, what: &str) {
    let publisher = Arc::new(publisher);
    let lags = frames_sent_before_sleeping(reader, &publisher);
    assert!(median(&format!("{what}, sent before a sleep"), lags) < MS);
    let lags = frames_sent_while_asleep(reader, &publisher);
    assert!(median(&format!("{what}, sent during one"), lags) < MS);
}

#[test]
fn a_frame_between_the_last_look_and_the_sleep_wakes_the_reader() {
    for (live, what) in [
        (None, "woken itself"),
        (Some(eventfd()), "woken by the bridge"),
    ] {
        let namespace = Namespace::new();
        let publisher = namespace.publisher();
        send(&publisher, A, "s", 0).unwrap();
        let mut reader = namespace.consumer(false, &[A]);
        reader.live = live;
        reader.expect("s", 0);
        assert_eq!(reader.consumer.wake_mode(), ShmWakeMode::FutexWaitv);
        reads_at_once(&mut reader, publisher, what);
    }
}

/// The kernel has no `futex_waitv`, or stops waiting: the reader looks for
/// frames itself, without spinning.
#[test]
fn a_reader_the_kernel_cannot_wake_looks_every_200_us() {
    for (from_the_start, live) in [
        (true, None),
        (false, None),
        (true, Some(eventfd())),
        (false, Some(eventfd())),
    ] {
        let namespace = Namespace::new();
        let publisher = namespace.publisher();
        send(&publisher, A, "s", 0).unwrap();
        let config = ShmConsumerConfig {
            namespace: namespace.name.clone(),
            busy_poll: false,
            hybrid_spin_us: 0,
        };
        let mut reader = Reader::open(config, &[A], !from_the_start).unwrap();
        reader.live = live;
        reader.expect("s", 0);
        if !from_the_start {
            assert_eq!(reader.consumer.wake_mode(), ShmWakeMode::FutexWaitv);
            reader.consumer.bridge().fail_waits(libc::ENOSYS);
            reader.next(100 * MS);
        }
        assert_eq!(reader.consumer.wake_mode(), ShmWakeMode::TimedPoll200us);
        idles_and_reads(&mut reader, publisher, "without futex_waitv");
    }
}

fn idles_and_reads(reader: &mut Reader, publisher: ShmPublisher, what: &str) {
    let slept = reader.consumer.sleeps;
    assert_eq!(reader.next(1000 * MS), Got::Timeout);
    let slept = reader.consumer.sleeps - slept;
    println!("{what}: {slept} sleeps in an idle second");
    assert!((1..=6000).contains(&slept));
    reads_at_once(reader, publisher, what);
}

#[test]
fn a_writer_that_wakes_nobody_is_read_every_200_us_until_it_wakes_again() {
    let namespace = Namespace::new();
    let publisher = namespace.publisher_that_wakes(ShmWakeConfig::None);
    send(&publisher, A, "s", 0).unwrap();
    let mut reader = namespace.consumer(false, &[A]);
    assert_eq!(reader.consumer.wake_mode(), ShmWakeMode::WriterNoWake200us);
    reader.expect("s", 0);
    idles_and_reads(&mut reader, publisher, "a writer that wakes nobody");
    let publisher = namespace.publisher();
    send(&publisher, A, "t", 0).unwrap();
    reader.expect("t", 0);
    assert_eq!(reader.consumer.wake_mode(), ShmWakeMode::FutexWaitv);
}

#[test]
fn an_idle_reader_the_writer_wakes_sleeps_the_whole_time() {
    for live in [None, Some(eventfd())] {
        let namespace = Namespace::new();
        let publisher = namespace.publisher();
        send(&publisher, A, "s", 0).unwrap();
        let mut reader = namespace.consumer(false, &[A]);
        reader.live = live;
        reader.expect("s", 0);
        let (slept, probed) = (reader.consumer.sleeps, reader.consumer.probes(0));
        assert_eq!(reader.next(1000 * MS), Got::Timeout);
        let slept = reader.consumer.sleeps - slept;
        let probed = reader.consumer.probes(0) - probed;
        println!("an idle second: {slept} sleeps, {probed} lookups");
        assert!(slept <= 45 && probed <= 23);
    }
}

/// A closed ring that keeps its name, as when its writer is killed while
/// closing it, is looked up at the usual pace and no more.
#[test]
fn a_closed_ring_that_keeps_its_name_does_not_keep_the_reader_awake() {
    for busy_poll in [false, true] {
        let namespace = Namespace::new();
        let publisher = namespace.publisher();
        send(&publisher, A, "s", 0).unwrap();
        let mut reader = namespace.consumer(busy_poll, &[A]);
        reader.expect("s", 0);
        let kept = namespace.dir().join("kept");
        std::fs::hard_link(namespace.ring(A), &kept).unwrap();
        drop(publisher);
        std::fs::rename(&kept, namespace.ring(A)).unwrap();
        let (slept, probed) = (reader.consumer.sleeps, reader.consumer.probes(0));
        assert_eq!(reader.next(1000 * MS), Got::Timeout);
        let slept = reader.consumer.sleeps - slept;
        let probed = reader.consumer.probes(0) - probed;
        println!("busy_poll {busy_poll}: {probed} lookups and {slept} sleeps in a second");
        assert!((10..=23).contains(&probed), "{probed}");
        assert!(slept <= 45, "{slept}");
        assert!(reader.consumer.is_attached(0));

        let publisher = namespace.publisher();
        send(&publisher, A, "t", 0).unwrap();
        reader.expect("t", 0);
    }
}

#[test]
fn one_reader_waits_on_127_rings_and_no_more() {
    let namespace = Namespace::new();
    let subjects: Vec<_> = (0..128).map(|i| format!("md.test.{i}.default")).collect();
    let names: Vec<_> = subjects.iter().map(String::as_str).collect();
    let error = namespace.try_consumer(false, &names).err().unwrap();
    assert!(error.to_string().contains("128"), "{error}");

    let publisher = namespace.publisher();
    let names = &names[..127];
    for name in names {
        send(&publisher, name, "s", 0).unwrap();
    }
    let mut reader = namespace.consumer(false, names);
    for _ in names {
        assert_eq!(reader.next(1000 * MS).envelope().sequence, 0);
    }
    let (first, last) = (names[0], names[126]);
    let wanted = Rc::new(Cell::new(None));
    let hook = Rc::clone(&wanted);
    let (at_first, at_last) = (first.to_owned(), last.to_owned());
    reader.consumer.before_sleep = Some(Box::new(move || {
        if let Some(sequence) = hook.take() {
            let subject = if sequence % 2 == 0 {
                &at_first
            } else {
                &at_last
            };
            send(&publisher, subject, "s", sequence).unwrap();
        }
    }));
    for (live, sequences) in [(None, 1..=100), (Some(eventfd()), 101..=200)] {
        reader.live = live;
        let lags = sequences.map(|sequence| {
            wanted.set(Some(sequence));
            reader.next(1000 * MS).envelope().lag
        });
        let lags = lags.collect();
        assert_eq!(reader.consumer.wake_mode(), ShmWakeMode::FutexWaitv);
        assert!(median("the first and last of 127 rings", lags) < 5 * MS);
    }
}

/// How the writer of ring A gives way to the next.
#[derive(Clone, Copy, Debug)]
enum TakeOver {
    Restart,
    Killed,
    /// Its session changes, and 20 ms pass between the new ring taking the
    /// name and the old one closing.
    SlowRotation,
    /// It is killed in those 20 ms.
    KilledRotating,
    FilesRemoved,
    DirectoryRemoved,
}

/// How a reader waits: whether it busy-polls, and whether it sleeps through
/// the bridge.
const WAITS: [(bool, bool); 3] = [(false, false), (false, true), (true, false)];

/// Ring B's writer sends more than 1,000 frames a second, so the reader never
/// sleeps for long. Ring A's must still be found.
fn a_new_ring_is_found_beside_a_busy_one(how: TakeOver, busy_poll: bool, bridged: bool) {
    let namespace = Namespace::with_children();
    let stop = AtomicBool::new(false);
    std::thread::scope(|scope| {
        let neighbor = scope.spawn(|| {
            let publisher = namespace.publisher();
            let (start, mut sent) = (Instant::now(), 0);
            while !stop.load(Ordering::Relaxed) {
                // By the clock, however late the thread gets to run.
                while sent < start.elapsed().as_micros() as u64 / 500 {
                    send(&publisher, B, "b", sent).unwrap();
                    sent += 1;
                }
                std::thread::sleep(Duration::from_micros(300));
            }
            (sent, start.elapsed())
        });
        let writer = scope.spawn(|| {
            let last = write_and_give_way(&namespace, how);
            std::thread::sleep(100 * MS);
            stop.store(true, Ordering::Relaxed);
            last
        });

        let mut reader = namespace.consumer(busy_poll, &[A, B]);
        reader.live = bridged.then(eventfd);
        let mut seen: Vec<Envelope> = Vec::new();
        let mut from_b = 0;
        while !writer.is_finished() {
            match reader.next(100 * MS) {
                Got::Envelope(envelope) if envelope.subject == A => seen.push(envelope),
                Got::Envelope(_) => from_b += 1,
                Got::Overrun => panic!("{how:?}: a frame was missed"),
                Got::Timeout => {}
            }
        }
        let (session, last) = writer.join().unwrap();
        let (sent, elapsed) = neighbor.join().unwrap();
        let rate = sent as f64 / elapsed.as_secs_f64();
        assert!(rate >= 1000.0, "only {rate} frames/s beside it");

        // Each session's frames came from its first, in order, and the last
        // session's to its end.
        for pair in seen.windows(2) {
            if pair[0].session == pair[1].session {
                assert_eq!(pair[1].sequence, pair[0].sequence + 1);
            } else {
                assert_eq!(pair[1].sequence, 0, "{how:?}");
            }
        }
        let end = seen.last().unwrap();
        assert_eq!(
            (end.session.as_str(), end.sequence),
            (session, last),
            "{how:?}"
        );
        let worst = seen.iter().max_by_key(|envelope| envelope.lag).unwrap();
        println!(
            "{how:?}, busy_poll {busy_poll}, bridged {bridged}: {} frames of A and {from_b} of B \
             at {rate:.0}/s, longest wait {:?} at {} {}",
            seen.len(),
            worst.lag,
            worst.session,
            worst.sequence
        );
        assert!(worst.lag <= 200 * MS, "{how:?}: {worst:?}");
    });
}

/// Publishes to ring A, gives way as `how` says, and publishes for a while
/// after. Returns the last session and its last sequence.
fn write_and_give_way(namespace: &Namespace, how: TakeOver) -> (&'static str, u64) {
    let send_for = |publisher: &ShmPublisher, session: &str, sequences: std::ops::Range<u64>| {
        for sequence in sequences {
            send(publisher, A, session, sequence).unwrap();
            std::thread::sleep(MS);
        }
    };
    let after = match how {
        TakeOver::Restart => {
            let publisher = namespace.publisher();
            send_for(&publisher, "first", 0..200);
            drop(publisher);
            std::thread::sleep(20 * MS);
            namespace.publisher()
        }
        TakeOver::Killed | TakeOver::KilledRotating => {
            let role = match how {
                TakeOver::Killed => "publish",
                _ => "hang while rotating",
            };
            let mut child = ChildWriter::start(&namespace.name, role, "first");
            if matches!(how, TakeOver::Killed) {
                std::thread::sleep(200 * MS);
            } else {
                child.wait_for("rotating");
                std::thread::sleep(20 * MS);
            }
            child.kill();
            namespace.publisher()
        }
        TakeOver::SlowRotation => {
            let publisher = namespace.publisher();
            send_for(&publisher, "first", 0..200);
            let writer = publisher.writer(A).unwrap();
            lock_writer(&writer).before_close = Some(Box::new(|| std::thread::sleep(20 * MS)));
            publisher
        }
        TakeOver::FilesRemoved | TakeOver::DirectoryRemoved => {
            let publisher = namespace.publisher();
            send_for(&publisher, "first", 0..200);
            if matches!(how, TakeOver::FilesRemoved) {
                std::fs::remove_file(namespace.ring(A)).unwrap();
                std::fs::remove_file(namespace.lock(A)).unwrap();
            } else {
                std::fs::remove_dir_all(namespace.dir()).unwrap();
            }
            assert!(!namespace.ring(A).exists());
            send_for(&publisher, "first", 200..1500);
            assert!(namespace.ring(A).exists() && namespace.lock(A).exists());
            return ("first", 1499);
        }
    };
    send_for(&after, "second", 0..300);
    ("second", 299)
}

#[test]
fn a_restarted_writer_is_found_beside_a_busy_ring() {
    for (busy_poll, bridged) in WAITS {
        a_new_ring_is_found_beside_a_busy_one(TakeOver::Restart, busy_poll, bridged);
    }
}

#[test]
fn a_killed_writers_successor_is_found_beside_a_busy_ring() {
    for (busy_poll, bridged) in WAITS {
        a_new_ring_is_found_beside_a_busy_one(TakeOver::Killed, busy_poll, bridged);
    }
}

#[test]
fn a_slow_rotation_is_followed_beside_a_busy_ring() {
    for (busy_poll, bridged) in WAITS {
        a_new_ring_is_found_beside_a_busy_one(TakeOver::SlowRotation, busy_poll, bridged);
    }
}

#[test]
fn a_writer_killed_while_rotating_is_followed_beside_a_busy_ring() {
    for (busy_poll, bridged) in WAITS {
        a_new_ring_is_found_beside_a_busy_one(TakeOver::KilledRotating, busy_poll, bridged);
    }
}

#[test]
fn a_writer_whose_files_are_removed_makes_new_ones_and_loses_nothing() {
    for (busy_poll, bridged) in WAITS {
        a_new_ring_is_found_beside_a_busy_one(TakeOver::FilesRemoved, busy_poll, bridged);
    }
}

#[test]
fn a_writer_whose_directory_is_removed_makes_it_again_and_loses_nothing() {
    for (busy_poll, bridged) in WAITS {
        a_new_ring_is_found_beside_a_busy_one(TakeOver::DirectoryRemoved, busy_poll, bridged);
    }
}

/// Neither a reader that comes late to a silent ring nor one that is late to
/// follow a writer to a new ring is given old frames.
#[test]
fn a_late_reader_gets_no_old_frames() {
    let namespace = Namespace::new();
    let publisher = namespace.publisher();
    send(&publisher, A, "old", 0).unwrap();
    let mut follower = namespace.consumer(false, &[A]);
    follower.expect("old", 0);
    for sequence in 0..100 {
        send(&publisher, A, "new", sequence).unwrap();
    }
    std::thread::sleep(5000 * MS);
    let mut newcomer = namespace.consumer(false, &[A]);
    // The follower knows it missed something; the newcomer had nothing to
    // miss.
    assert_eq!(follower.next(100 * MS), Got::Overrun);
    assert_eq!(follower.next(100 * MS), Got::Timeout);
    assert_eq!(newcomer.next(100 * MS), Got::Timeout);
    send(&publisher, A, "new", 100).unwrap();
    for reader in [&mut follower, &mut newcomer] {
        assert!(reader.expect("new", 100).lag < 2000 * MS);
    }
}

#[test]
fn a_reader_a_whole_ring_behind_goes_on_from_the_newest_frame() {
    for busy_poll in [false, true] {
        let namespace = Namespace::new();
        let publisher = namespace.publisher();
        send(&publisher, A, "s", 0).unwrap();
        let mut reader = namespace.consumer(busy_poll, &[A]);
        reader.expect("s", 0);
        for sequence in 1..20_000 {
            send(&publisher, A, "s", sequence).unwrap();
        }
        assert_eq!(reader.next(100 * MS), Got::Overrun);
        assert_eq!(reader.next(10 * MS), Got::Timeout);
        send(&publisher, A, "s", 20_000).unwrap();
        reader.expect("s", 20_000);
    }
}

/// A publisher is shared between a recorder's threads: their frames take
/// turns whole, each thread's in the order it sent them.
#[test]
fn two_threads_publish_one_subject_while_it_is_read() {
    const EACH: u64 = 100_000;
    let namespace = Namespace::new();
    let publisher = namespace.publisher();
    send(&publisher, A, "s", 0).unwrap();
    let mut reader = namespace.consumer(false, &[A]);
    reader.expect("s", 0);
    let (mut read, mut overruns) = (1, 0);
    std::thread::scope(|scope| {
        let writers = [1, 2].map(|thread| {
            let publisher = &publisher;
            scope.spawn(move || {
                for at in 0..EACH {
                    send(publisher, A, "s", thread * EACH + at).unwrap();
                }
            })
        });
        let mut last = [None; 2];
        loop {
            let written = writers.iter().all(|writer| writer.is_finished());
            match reader.next(20 * MS) {
                Got::Envelope(envelope) => {
                    let last = &mut last[(envelope.sequence / EACH - 1) as usize];
                    assert!(*last < Some(envelope.sequence), "out of order");
                    *last = Some(envelope.sequence);
                    read += 1;
                }
                Got::Overrun => overruns += 1,
                Got::Timeout if written => break,
                Got::Timeout => {}
            }
        }
    });
    println!("two writers of {EACH} frames each: {read} read whole, {overruns} overruns");
    assert!(overruns > 0 || read == 2 * EACH + 1);
    // The ring is whole and the reader still in step with it.
    send(&publisher, A, "s", 3 * EACH).unwrap();
    reader.expect("s", 3 * EACH);
}

#[test]
fn a_gap_between_two_rings_of_one_session_is_an_overrun() {
    let namespace = Namespace::new();
    let publisher = namespace.publisher();
    send(&publisher, A, "s", 0).unwrap();
    let mut reader = namespace.consumer(false, &[A]);
    reader.expect("s", 0);
    drop(publisher);
    let publisher = namespace.publisher();
    send(&publisher, A, "s", 1).unwrap();
    reader.expect("s", 1);
    drop(publisher);
    let publisher = namespace.publisher();
    send(&publisher, A, "s", 5).unwrap();
    assert_eq!(reader.next(1000 * MS), Got::Overrun);
    reader.expect("s", 5);
}

#[test]
fn a_new_session_in_one_process_starts_again_from_zero() {
    let namespace = Namespace::new();
    let publisher = namespace.publisher();
    send(&publisher, A, "a", 1000).unwrap();
    let mut reader = namespace.consumer(false, &[A]);
    reader.expect("a", 1000);
    send(&publisher, A, "a", 1001).unwrap();
    send(&publisher, A, "b", 0).unwrap();
    // The old ring is read to its end first.
    reader.expect("a", 1001);
    reader.expect("b", 0);
    assert_eq!(reader.next(100 * MS), Got::Timeout);
}

#[test]
fn an_envelope_that_cannot_be_sent_is_told_as_missing() {
    let namespace = Namespace::new();
    let publisher = namespace.publisher();
    send(&publisher, A, "s", 0).unwrap();
    let mut reader = namespace.consumer(false, &[A]);
    reader.expect("s", 0);
    let too_long = LiveMarketDataUpdate::BookSnapshot {
        bids: vec![LiveBookLevel::new(1.0, 1.0); 100_000],
        asks: vec![],
    };
    for (sequence, bad) in [(1, too_long), (3, delta(f64::NAN))] {
        publisher
            .publish_updates(A, &meta("s", sequence), &[bad])
            .unwrap();
        assert_eq!(reader.next(1000 * MS), Got::Overrun);
        send(&publisher, A, "s", sequence + 1).unwrap();
        reader.expect("s", sequence + 1);
    }
}

#[test]
fn a_frame_no_writer_wrote_is_fatal() {
    let namespace = Namespace::new();
    let publisher = namespace.publisher();
    send(&publisher, A, "s", 0).unwrap();
    let mut reader = namespace.consumer(false, &[A]);
    let file = std::fs::File::options()
        .write(true)
        .open(namespace.ring(A))
        .unwrap();
    // The frame's kind.
    file.write_all_at(&[9], HEADER_BYTES as u64 + 4).unwrap();
    let error = reader.try_next(100 * MS).unwrap_err();
    assert!(error.to_string().contains("corrupt"), "{error:#}");
}

#[test]
fn a_ring_whose_market_was_changed_is_left_until_a_good_one_comes() {
    let namespace = Namespace::new();
    let publisher = namespace.publisher();
    send(&publisher, A, "s", 0).unwrap();
    let file = std::fs::File::options()
        .write(true)
        .open(namespace.ring(A))
        .unwrap();
    // A letter of the subject, in the ring's market.
    file.write_all_at(b"X", 200).unwrap();
    let mut reader = namespace.consumer(false, &[A]);
    assert_eq!(reader.next(200 * MS), Got::Timeout);
    assert!(!reader.consumer.is_attached(0));
    drop(publisher);
    let publisher = namespace.publisher();
    send(&publisher, A, "t", 0).unwrap();
    reader.expect("t", 0);
}

#[test]
fn a_subject_has_one_writer() {
    let namespace = Namespace::new();
    let first = namespace.publisher();
    send(&first, A, "first", 0).unwrap();
    let second = namespace.publisher();
    let error = send(&second, A, "second", 0).unwrap_err();
    assert_eq!(exit_code(&error), 78);
    send(&second, B, "second", 0).unwrap();
    send(&first, A, "first", 1).unwrap();
}

/// With only its lock file removed, a writer locks the subject again within a
/// second, before anyone else publishes it, and its reader misses nothing.
#[test]
fn a_writer_whose_lock_is_removed_takes_it_again() {
    let namespace = Namespace::new();
    let first = namespace.publisher();
    send(&first, A, "first", 0).unwrap();
    let mut reader = namespace.consumer(false, &[A]);
    reader.expect("first", 0);
    std::fs::remove_file(namespace.lock(A)).unwrap();
    std::thread::sleep(1100 * MS);
    send(&first, A, "first", 1).unwrap();
    let second = namespace.publisher();
    let error = send(&second, A, "second", 0).unwrap_err();
    assert_eq!(exit_code(&error), 78);
    send(&first, A, "first", 2).unwrap();
    reader.expect("first", 1);
    reader.expect("first", 2);
}

/// With only its lock file removed, a second writer can take a ring over. The
/// first notices within a second, and until then what it writes is not read.
#[test]
fn a_writer_whose_lock_was_taken_over_stops() {
    let namespace = Namespace::new();
    let first = namespace.publisher();
    send(&first, A, "first", 0).unwrap();
    let mut reader = namespace.consumer(false, &[A]);
    reader.expect("first", 0);
    std::fs::remove_file(namespace.lock(A)).unwrap();
    let second = namespace.publisher();
    let start = Instant::now();
    let mut error = None;
    for sequence in 0.. {
        send(&second, A, "second", sequence).unwrap();
        if error.is_none() {
            error = send(&first, A, "first", sequence + 1).err();
        }
        if start.elapsed() > 1500 * MS {
            break;
        }
        std::thread::sleep(MS);
    }
    assert_eq!(exit_code(&error.expect("the first writer goes on")), 78);
    let mut sessions = Vec::new();
    loop {
        match reader.next(100 * MS) {
            Got::Envelope(envelope) => sessions.push(envelope.session),
            Got::Overrun => panic!("nothing is missing"),
            Got::Timeout => break,
        }
    }
    let of_first = sessions
        .iter()
        .take_while(|session| *session == "first")
        .count();
    assert!(sessions.len() > of_first + 100);
    assert!(
        sessions[of_first..]
            .iter()
            .all(|session| session == "second"),
        "the two writers' frames are mixed"
    );
}

#[test]
fn a_subject_that_changes_session_again_and_again_is_given_up() {
    let namespace = Namespace::new();
    let publisher = namespace.publisher();
    for change in 0..=5 {
        send(&publisher, A, &format!("s{change}"), 0).unwrap();
    }
    let error = send(&publisher, A, "s6", 0).unwrap_err();
    assert_eq!(exit_code(&error), 78);
    // For good, whatever the session.
    assert!(send(&publisher, A, "s5", 1).is_err());
    assert_eq!(publisher.open_errors(), 1);
    assert!(!namespace.ring(A).exists());
    send(&publisher, B, "s", 0).unwrap();
}

#[test]
fn a_ring_there_is_no_room_for_is_tried_again_in_5_s() {
    let namespace = Namespace::new();
    let publisher = namespace.publisher();
    publisher.fail_allocation(true);
    let start = Instant::now();
    let error = send(&publisher, A, "s", 0).unwrap_err();
    assert_eq!(exit_code(&error), 1);
    publisher.fail_allocation(false);
    let mut refused = 0;
    let mut sequence = 1;
    while send(&publisher, A, "s", sequence).is_err() {
        refused += 1;
        sequence += 1;
        assert_eq!(publisher.open_errors(), 1);
        std::thread::sleep(10 * MS);
        assert!(start.elapsed() < 10_000 * MS);
    }
    assert!(refused > 10 && start.elapsed() >= 5000 * MS);
}

/// A publisher that also has NATS goes on without the ring.
#[test]
fn nats_carries_a_subject_that_has_no_ring() {
    let namespace = Namespace::new();
    let holder = namespace.publisher();
    let header = LiveEnvelopeHeader::for_market("BINANCE", "BTCUSDTP", None, "s");
    let subject = LiveBatcher::new(BestEffortNatsPublisher::disabled(), header.clone())
        .subject()
        .to_owned();
    send(&holder, &subject, "holder", 0).unwrap();
    let (url, payloads) = test_env::capturing_nats();
    let shm_url = format!("shm://{}", namespace.name);
    let env = [
        ("MARKET_DATA_NATS_URL", Some(url.as_str())),
        ("MARKET_DATA_SHM_URL", Some(shm_url.as_str())),
        ("MARKET_DATA_SHM_RING_BYTES", Some("1048576")),
        ("MARKET_DATA_SHM_WAKE", None),
    ];
    let publisher = {
        let _env = test_env::env_guard(&env);
        BestEffortNatsPublisher::from_env("test")
    };
    let deadline = Instant::now() + 5000 * MS;
    let mut sequence = 0;
    while payloads.lock().unwrap().is_empty() {
        assert!(Instant::now() < deadline, "NATS got nothing");
        let fields = LiveEnvelopeFields::new(sequence, 1, 2);
        publisher.publish(&header, fields, &[delta(1.0)]);
        sequence += 1;
        std::thread::sleep(10 * MS);
    }
}

#[test]
fn a_waiting_reader_stops_and_joins_its_thread() {
    for busy_poll in [false, true] {
        let namespace = Namespace::new();
        let publisher = namespace.publisher();
        send(&publisher, A, "s", 0).unwrap();
        let mut reader = namespace.consumer(busy_poll, &[A]);
        reader.expect("s", 0);
        let stopped = Arc::new(AtomicBool::new(false));
        let stop = Arc::clone(&stopped);
        let stopper = std::thread::spawn(move || {
            std::thread::sleep(200 * MS);
            stop.store(true, Ordering::Release);
            Instant::now()
        });
        let read = reader.consumer.next_frame_simple(None, &stopped).unwrap();
        assert!(matches!(read, ShmRead::Shutdown));
        drop(reader);
        let took = stopper.join().unwrap().elapsed();
        println!("busy_poll {busy_poll}: stopped in {took:?}");
        assert!(took < 1000 * MS);
    }
}

#[test]
fn the_callers_own_descriptor_ends_the_wait() {
    for busy_poll in [false, true] {
        let namespace = Namespace::new();
        // Without a ring, and with one.
        for publisher in [None, Some(namespace.publisher())] {
            if let Some(publisher) = &publisher {
                send(publisher, A, "s", 0).unwrap();
            }
            let mut reader = namespace.consumer(busy_poll, &[A]);
            if publisher.is_some() {
                reader.expect("s", 0);
            }
            let event = eventfd();
            let woken = AtomicBool::new(false);
            std::thread::scope(|scope| {
                let waker = scope.spawn(|| {
                    std::thread::sleep(100 * MS);
                    woken.store(true, Ordering::Release);
                    let one = 1_u64;
                    // SAFETY: writes 8 live bytes.
                    unsafe { libc::write(event.as_raw_fd(), (&raw const one).cast(), 8) };
                    Instant::now()
                });
                let start = Instant::now();
                let fd = Some(event.as_raw_fd());
                let read = reader.consumer.next_frame(fd, None, &reader.stop).unwrap();
                assert!(matches!(read, ShmRead::Timeout));
                assert!(start.elapsed() >= 90 * MS);
                assert!(waker.join().unwrap().elapsed() < 40 * MS);
            });
            let is_woken = || woken.load(Ordering::Acquire);
            let read = reader
                .consumer
                .next_frame_or_woken(None, &is_woken, None, &reader.stop)
                .unwrap();
            assert!(matches!(read, ShmRead::Timeout));
            // A frame that is already there comes first.
            if let Some(publisher) = &publisher {
                send(publisher, A, "s", 1).unwrap();
                let fd = Some(event.as_raw_fd());
                let read = reader.consumer.next_frame(fd, None, &reader.stop).unwrap();
                assert!(matches!(read, ShmRead::Frame(_)));
                assert!(reader.consumer.frame().is_some());
            }
        }
    }
}

#[test]
fn a_reader_can_spin_before_it_sleeps() {
    let namespace = Namespace::new();
    let publisher = namespace.publisher();
    send(&publisher, A, "s", 0).unwrap();
    let config = ShmConsumerConfig {
        namespace: namespace.name.clone(),
        busy_poll: false,
        hybrid_spin_us: 50_000,
    };
    let mut reader = Reader::open(config, &[A], true).unwrap();
    reader.expect("s", 0);
    assert_eq!(reader.next(30 * MS), Got::Timeout);
    assert_eq!(reader.consumer.sleeps, 0);
    assert_eq!(reader.next(200 * MS), Got::Timeout);
    assert!((1..=20).contains(&reader.consumer.sleeps));
    send(&publisher, A, "s", 1).unwrap();
    reader.expect("s", 1);
}

#[test]
fn nothing_another_user_could_have_made_is_opened() {
    let namespace = Namespace::new();
    let open = || {
        let config = ShmPublisherConfig {
            ring_bytes: RING_BYTES,
            ..ShmPublisherConfig::from_url(&format!("shm://{}", namespace.name)).unwrap()
        };
        ShmPublisher::open(config)
    };
    let refused = |why: &str| {
        for error in [
            open().err().unwrap(),
            namespace.try_consumer(false, &[A]).err().unwrap(),
        ] {
            println!("{error:#}");
            assert!(format!("{error:#}").contains(why), "{error:#}");
        }
    };
    let dir = namespace.dir();
    std::os::unix::fs::symlink(std::env::temp_dir(), &dir).unwrap();
    refused("cannot open the directory");
    std::fs::remove_file(&dir).unwrap();
    std::fs::create_dir(&dir).unwrap();
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o777)).unwrap();
    refused("may be written by other users");
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o750)).unwrap();
    let publisher = open().unwrap();
    let mode = |path: &Path| std::fs::metadata(path).unwrap().permissions().mode();

    // A ring file others may write, or a link to one, is never read.
    send(&publisher, A, "s", 0).unwrap();
    assert_eq!(mode(&namespace.ring(A)) & 0o022, 0);
    std::fs::set_permissions(namespace.ring(A), std::fs::Permissions::from_mode(0o666)).unwrap();
    let mut reader = namespace.consumer(false, &[A, B]);
    assert_eq!(reader.next(120 * MS), Got::Timeout);
    std::fs::set_permissions(namespace.ring(A), std::fs::Permissions::from_mode(0o640)).unwrap();
    std::os::unix::fs::symlink(namespace.ring(A), namespace.ring(B)).unwrap();
    assert_eq!(reader.next(120 * MS), Got::Timeout);
    assert!(!reader.consumer.is_attached(0) && !reader.consumer.is_attached(1));

    // Nor is anything opened outside a tmpfs that is root's.
    let config = ShmPublisherConfig::from_url("shm://x").unwrap();
    let error = ShmPublisher::open_in(Path::new("/proc"), config)
        .err()
        .unwrap();
    assert!(error.to_string().contains("is not a tmpfs"), "{error:#}");
    let config = ShmPublisherConfig::from_url("shm://x").unwrap();
    let error = ShmPublisher::open_in(&dir, config).err().unwrap();
    assert!(error.to_string().contains("is not root's"), "{error:#}");

    for subject in [
        "",
        "../x",
        "a/b",
        ".hidden",
        "a..b",
        "a b",
        &"x".repeat(129),
    ] {
        assert_eq!(
            exit_code(&send(&publisher, subject, "s", 0).unwrap_err()),
            78
        );
        assert!(
            namespace.try_consumer(false, &[subject]).is_err(),
            "{subject:?}"
        );
    }
    assert!(namespace.try_consumer(false, &[]).is_err());
}

#[test]
fn a_shared_memory_url_names_a_namespace() {
    assert!(super::is_shm_url(" shm://default"));
    for url in ["SHM://default", "nats://localhost", "", "default"] {
        assert!(!super::is_shm_url(url), "{url:?}");
        assert!(super::parse_shm_namespace(url).is_err(), "{url:?}");
    }
    assert_eq!(
        super::parse_shm_namespace("shm://a-B_9\n").unwrap(),
        "a-B_9"
    );
    for namespace in ["", "a/b", "..", "a.b", "é", &"x".repeat(49)] {
        assert!(super::parse_shm_namespace(&format!("shm://{namespace}")).is_err());
    }
    let settings = |bytes, wake| ShmPublisherConfig::from_settings("shm://a", bytes, wake);
    let config = settings(None, None).unwrap();
    assert_eq!(config.ring_bytes, super::DEFAULT_RING_BYTES);
    assert_eq!(config.wake, ShmWakeConfig::Futex);
    let config = settings(Some("2097152"), Some("none")).unwrap();
    assert_eq!(
        (config.ring_bytes, config.wake),
        (2 << 20, ShmWakeConfig::None)
    );
    for bytes in ["0", "1048575", "3145728", "536870912", "8M"] {
        assert!(settings(Some(bytes), None).is_err(), "{bytes}");
    }
    assert!(settings(None, Some("yes")).is_err());
}

/// The updates of each kind of row, and what two rows with content become.
fn rows() -> Vec<LivePublishRow> {
    let content = |is_full_snapshot| BookContent {
        is_full_snapshot,
        ..BookContent::default()
    };
    let row = |updates, content| LivePublishRow { updates, content };
    vec![
        row(vec![delta(1.0), delta(2.0)], Some(content(false))),
        row(vec![delta(3.0)], None),
        row(vec![], Some(content(true))),
        row(vec![delta(4.0)], Some(content(false))),
        row(
            vec![LiveMarketDataUpdate::BookSnapshot {
                bids: vec![LiveBookLevel::new(0.1 + 0.2, 1.0 / 3.0)],
                asks: vec![LiveBookLevel::new(1.1, 7.0).with_order_count(Some(4))],
            }],
            Some(content(true)),
        ),
        row(vec![delta(5.0)], None),
    ]
}

fn next_envelope(reader: &mut Reader) -> ParsedEnvelope {
    let timeout = Some(1000 * MS);
    match reader
        .consumer
        .next_frame_simple(timeout, &reader.stop)
        .unwrap()
    {
        ShmRead::Frame(frame) => frame.decode().unwrap(),
        _ => panic!("no frame"),
    }
}

/// `publish_rows` keeps rows apart as a recorder's batcher does, and both
/// give what the same envelope gives over NATS.
#[test]
fn rows_read_from_a_ring_are_those_the_batcher_sends_to_nats() {
    let namespace = Namespace::new();
    let publisher = Arc::new(namespace.publisher());
    let header = LiveEnvelopeHeader::for_market("BINANCE", "BTCUSDTP", Some("usdm"), "s");
    let mut batcher = LiveBatcher::new(
        BestEffortNatsPublisher::to_shm(Arc::clone(&publisher)),
        header,
    );
    batcher.take_sent();
    let subject = batcher.subject().to_owned();
    let mut reader = namespace.consumer(false, &[&subject, A]);
    let received = now_unix_nanos() as i64;
    for row in rows() {
        batcher.add_row(received - 5, received, Some(3), row.updates, row.content);
    }
    batcher.flush();
    let batched = next_envelope(&mut reader);
    // The two counts, then the rows and updates.
    let after_header = |reader: &Reader| {
        reader.consumer.frame().unwrap().payload[ENVELOPE_HEADER_BYTES - 6..].to_vec()
    };
    let batched_bytes = after_header(&reader);
    let sent = batcher.take_sent().pop().unwrap();
    let over_nats = parse_market_data_envelope(&sent).unwrap().unwrap();
    parity::assert_same(&batched, &over_nats);

    let meta = LiveEnvelopeMeta::new("BINANCE", "BTCUSDTP", 0, "s", received - 5, received)
        .with_market_type("usdm")
        .with_source_sequence(Some(3));
    publisher.publish_rows(A, &meta, &rows()).unwrap();
    let in_rows = next_envelope(&mut reader);
    assert_eq!(in_rows.packet, batched.packet);
    assert_eq!(after_header(&reader), batched_bytes);
    assert_eq!(in_rows.packet.unwrap().updates().len(), 5);
}

/// A writer in a process of its own, for a test to kill.
struct ChildWriter {
    child: Child,
    lines: std::io::Lines<BufReader<std::process::ChildStdout>>,
}

impl ChildWriter {
    fn start(namespace: &str, role: &str, session: &str) -> Self {
        let mut command = Command::new(std::env::current_exe().unwrap());
        command
            .args([
                "--exact",
                "shm::tests::a_writer_to_kill",
                "--ignored",
                "--nocapture",
            ])
            .env(
                "MONTE_TEST_SHM_WRITER",
                format!("{namespace},{role},{session}"),
            )
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        let spawning = test_env::spawning();
        let mut child = command.spawn().unwrap();
        drop(spawning);
        let lines = BufReader::new(child.stdout.take().unwrap()).lines();
        Self { child, lines }
    }

    fn wait_for(&mut self, line: &str) {
        self.lines
            .find(|read| read.as_ref().unwrap() == line)
            .expect(line)
            .unwrap();
    }

    fn kill(mut self) {
        self.child.kill().unwrap();
        self.child.wait().unwrap();
    }
}

impl Drop for ChildWriter {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[test]
#[ignore = "the writer other tests start and kill"]
fn a_writer_to_kill() {
    let Ok(role) = std::env::var("MONTE_TEST_SHM_WRITER") else {
        return;
    };
    let mut role = role.split(',');
    let mut next = || role.next().unwrap();
    let (namespace, role, session) = (next(), next(), next());
    let publisher = publisher(namespace, ShmWakeConfig::Futex);
    if role == "hang while rotating" {
        for sequence in 0..200 {
            send(&publisher, A, session, sequence).unwrap();
            std::thread::sleep(MS);
        }
        let writer = publisher.writer(A).unwrap();
        lock_writer(&writer).before_close = Some(Box::new(|| {
            println!("\nrotating");
            loop {
                std::thread::park();
            }
        }));
        send(&publisher, A, "never sent", 0).unwrap();
    }
    for sequence in 0.. {
        send(&publisher, A, session, sequence).unwrap();
        std::thread::sleep(MS);
    }
}

/// Descriptors and mappings this process has in a namespace.
fn held(namespace: &str) -> (usize, usize) {
    let fds = std::fs::read_dir("/proc/self/fd").unwrap().filter(|entry| {
        let path = entry.as_ref().unwrap().path();
        std::fs::read_link(path).is_ok_and(|to| to.to_string_lossy().contains(namespace))
    });
    let maps = std::fs::read_to_string("/proc/self/maps").unwrap();
    let maps = maps.lines().filter(|line| line.contains(namespace));
    (fds.count(), maps.count())
}

/// A blocked reader follows writer after writer killed at any point, with
/// nothing left behind.
#[test]
fn a_reader_outlives_any_number_of_killed_writers() {
    let namespace = Namespace::with_children();
    let kills = std::env::var("MONTE_TEST_SHM_KILLS").map_or(50, |kills| kills.parse().unwrap());
    let mut reader = namespace.consumer(false, &[A]);
    let mut worst = Duration::ZERO;
    let mut after_first = None;
    for kill in 0..kills {
        let session = kill.to_string();
        let child = ChildWriter::start(&namespace.name, "publish", &session);
        let first = loop {
            match reader.next(20_000 * MS) {
                Got::Envelope(envelope) if envelope.session == session => break envelope,
                Got::Envelope(_) => {}
                other => panic!("{other:?} from writer {kill}"),
            }
        };
        assert_eq!(first.sequence, 0);
        worst = worst.max(first.lag);
        // Kill it a different way into a frame or a sleep each time.
        let until = Instant::now() + Duration::from_micros(kill * 37 % 1500);
        while Instant::now() < until {
            reader.next(Duration::from_micros(100));
        }
        child.kill();
        let held = held(&namespace.name);
        assert_eq!(*after_first.get_or_insert(held), held, "after {kill} kills");
    }
    println!(
        "{kills} writers killed; holding {:?} descriptors and mappings; the longest wait for \
         the first frame of a new ring was {worst:?}",
        after_first.unwrap()
    );
    assert!(worst <= 200 * MS);
}

/// Without NATS, a recorder that cannot have its ring exits, and says by its
/// status whether to start it again.
#[test]
fn a_recorder_with_only_a_ring_exits_without_one() {
    let namespace = Namespace::with_children();
    let run = |shm_url: &str| {
        let mut command = Command::new(std::env::current_exe().unwrap());
        command
            .args([
                "--exact",
                "shm::tests::a_recorder_to_run",
                "--ignored",
                "--nocapture",
            ])
            .env("MONTE_TEST_SHM_RECORDER", "1")
            .env("MARKET_DATA_SHM_URL", shm_url)
            .env("MARKET_DATA_SHM_RING_BYTES", "1048576")
            .env_remove("MARKET_DATA_NATS_URL")
            .env_remove("NATS_URL")
            .env_remove("NATS_ADDR");
        let spawning = test_env::spawning();
        let child = command
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        drop(spawning);
        let output = child.wait_with_output().unwrap();
        println!("{}", String::from_utf8_lossy(&output.stderr));
        output.status.code()
    };
    let url = format!("shm://{}", namespace.name);
    assert_eq!(run(&url), Some(0));
    let holder = namespace.publisher();
    send(&holder, recorder_batcher().subject(), "holder", 0).unwrap();
    assert_eq!(run(&url), Some(78));
    assert_eq!(run("shm://not/a/namespace"), Some(78));
}

fn recorder_batcher() -> LiveBatcher {
    let publisher = BestEffortNatsPublisher::from_env("test");
    LiveBatcher::new(
        publisher,
        LiveEnvelopeHeader::for_market("BINANCE", "BTCUSDTP", None, "s"),
    )
}

#[test]
#[ignore = "the recorder another test runs"]
fn a_recorder_to_run() {
    if std::env::var_os("MONTE_TEST_SHM_RECORDER").is_none() {
        return;
    }
    let mut batcher = recorder_batcher();
    for received in 1..10 {
        batcher.add(received, received, None, vec![delta(1.0)]);
    }
    batcher.flush();
}
