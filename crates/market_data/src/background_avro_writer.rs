use anyhow::{Context, Result, anyhow};
use apache_avro::types::Value;
use std::{
    sync::{
        Arc, OnceLock,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};

const BACKGROUND_WRITER_QUEUE_CAPACITY: usize = 65_536;
/// Least time between two warnings that one writer is behind.
const BACKLOG_REPORT_INTERVAL: Duration = Duration::from_secs(10);

type WriterReply<T> = std::result::Result<T, String>;

pub(crate) trait BackgroundAvroWriterBackend: Send + 'static {
    fn append(&mut self, timestamp_ns: i64, value: Value) -> Result<()>;
    fn close(&mut self) -> Result<()>;
    fn close_expired(&mut self, now_ns: i64) -> Result<()>;
    /// Hand the rows appended so far to the operating system.
    fn flush(&mut self) -> Result<()> {
        Ok(())
    }
}

/// A handle to a writer thread. The backend type only matters at spawn, so
/// the handle itself is not generic over it.
///
/// The thread that owns the handle reads the venue and publishes the live
/// stream, so nothing it calls while recording waits on the writer: appends
/// and rotation are queued, and the writer runs them in order. A failure is
/// kept in the queue, and the next append or rotation returns it. Only
/// `close` and drop, at the end of a run, wait for the writer, and a caller
/// that waits for a [`FlushReceipt`].
///
/// The one exception is a full queue, which holds up the queueing thread until
/// the writer takes a command: a row waits rather than being dropped.
/// [`Backlog`] warns before it comes to that, and when it does.
pub(crate) struct BackgroundAvroWriter {
    queue: WriterQueue,
    handle: Option<thread::JoinHandle<()>>,
    /// Rows held back until [`Self::release`]: queued after the live stream
    /// publishes them, so waking the writer never comes first.
    held: Vec<WriterCommand>,
    backlog: Backlog,
}

/// How far behind its queue the writer is, and what that has cost so far.
struct Backlog {
    /// Which writer it is, such as a market.
    subject: String,
    capacity: usize,
    /// Commands queued and not yet taken by the writer thread.
    queued: Arc<AtomicUsize>,
    max_queued: usize,
    /// Commands queued with the queue at [`Self::high_water`] or above.
    high_water_sends: u64,
    /// Commands that found the queue full, and how long they waited in all.
    blocked_sends: u64,
    blocked_for: Duration,
    /// Whether a warning is out that no `cleared` has followed.
    warned: bool,
    last_report: Option<Instant>,
    reports: u64,
}

impl Backlog {
    fn new(subject: String, capacity: usize) -> Self {
        Self {
            subject,
            capacity,
            queued: Arc::new(AtomicUsize::new(0)),
            max_queued: 0,
            high_water_sends: 0,
            blocked_sends: 0,
            blocked_for: Duration::ZERO,
            warned: false,
            last_report: None,
            reports: 0,
        }
    }

    fn high_water(&self) -> usize {
        self.capacity - self.capacity / 4
    }

    /// Queue `command`, waiting only if the queue is full. False once the
    /// writer thread is gone.
    fn send(&mut self, sender: &mpsc::SyncSender<WriterCommand>, command: WriterCommand) -> bool {
        let queued = self.queued.fetch_add(1, Ordering::Relaxed) + 1;
        self.max_queued = self.max_queued.max(queued.min(self.capacity));
        if queued >= self.high_water() {
            self.high_water_sends += 1;
        }
        match sender.try_send(command) {
            Ok(()) => {
                if queued >= self.high_water() {
                    self.warn("high_water", queued);
                } else if self.warned && queued <= self.capacity / 4 {
                    self.warned = false;
                    self.report("cleared", queued);
                }
                true
            }
            Err(mpsc::TrySendError::Full(command)) => {
                self.blocked_sends += 1;
                self.warn("blocked", queued);
                let started = Instant::now();
                let sent = sender.send(command).is_ok();
                self.blocked_for += started.elapsed();
                sent
            }
            Err(mpsc::TrySendError::Disconnected(_)) => false,
        }
    }

    /// Report `state`, unless a report went out too recently.
    fn warn(&mut self, state: &str, queued: usize) {
        let recent = |at: Instant| at.elapsed() < BACKLOG_REPORT_INTERVAL;
        if !self.last_report.is_some_and(recent) {
            self.warned = true;
            self.last_report = Some(Instant::now());
            self.report(state, queued);
        }
    }

    fn report(&mut self, state: &str, queued: usize) {
        self.reports += 1;
        let line = serde_json::json!({
            "event": "avro_writer_backpressure",
            "state": state,
            "writer": self.subject,
            "queued": queued.min(self.capacity),
            "capacity": self.capacity,
            "max_queued": self.max_queued,
            "high_water_sends": self.high_water_sends,
            "blocked_sends": self.blocked_sends,
            "blocked_ms": self.blocked_for.as_millis() as u64,
        });
        eprintln!("{line}");
    }
}

#[derive(Clone)]
pub(crate) struct WriterQueue {
    sender: mpsc::SyncSender<WriterCommand>,
    label: &'static str,
    failure: Arc<OnceLock<String>>,
    /// The writer's [`Backlog::queued`], which it takes one off per command.
    queued: Arc<AtomicUsize>,
}

impl WriterQueue {
    /// The writer's failure, if it has had one.
    fn check(&self) -> Result<()> {
        match self.failure.get() {
            Some(error) => Err(anyhow!("{} failed: {error}", self.label)),
            None => Ok(()),
        }
    }

    pub(crate) fn close_expired(&self, now_ns: i64) -> Result<()> {
        self.check()?;
        self.queued.fetch_add(1, Ordering::Relaxed);
        self.sender
            .send(WriterCommand::CloseExpired { now_ns })
            .with_context(|| format!("failed to queue rotation for {}", self.label))
    }
}

/// A row the writer thread builds itself, so the thread that queues it does
/// not pay for the `Value` tree.
type BuildRow = Box<dyn FnOnce() -> Value + Send + Sync>;

enum WriterCommand {
    Append {
        timestamp_ns: i64,
        value: Value,
    },
    AppendBuilt {
        timestamp_ns: i64,
        build: BuildRow,
    },
    Close {
        reply: mpsc::Sender<WriterReply<()>>,
    },
    CloseExpired {
        now_ns: i64,
    },
    Flush {
        reply: mpsc::Sender<WriterReply<()>>,
    },
    Shutdown {
        reply: mpsc::Sender<WriterReply<()>>,
    },
}

/// A queued flush, which [`Self::wait`] waits for. Dropping it leaves the
/// flush queued.
#[must_use = "a flush is only queued until its receipt is waited for"]
pub(crate) struct FlushReceipt {
    label: &'static str,
    response: mpsc::Receiver<WriterReply<()>>,
}

impl FlushReceipt {
    /// Wait until the operating system has every row appended before the
    /// flush, or return why it does not.
    pub(crate) fn wait(self) -> Result<()> {
        self.response
            .recv()
            .with_context(|| format!("{} ended before it flushed", self.label))?
            .map_err(|error| anyhow!("{} failed to flush: {error}", self.label))
    }
}

impl BackgroundAvroWriter {
    pub(crate) fn spawn<W: BackgroundAvroWriterBackend>(
        label: &'static str,
        thread_name: impl Into<String>,
        writer: W,
    ) -> Result<Self> {
        Self::spawn_with_capacity(label, thread_name, writer, BACKGROUND_WRITER_QUEUE_CAPACITY)
    }

    fn spawn_with_capacity<W: BackgroundAvroWriterBackend>(
        label: &'static str,
        thread_name: impl Into<String>,
        writer: W,
        capacity: usize,
    ) -> Result<Self> {
        let thread_name = thread_name.into();
        let (sender, receiver) = mpsc::sync_channel(capacity);
        let backlog = Backlog::new(thread_name.clone(), capacity);
        let queued = Arc::clone(&backlog.queued);
        let failure = Arc::new(OnceLock::new());
        let reported = Arc::clone(&failure);
        let handle = thread::Builder::new()
            .name(thread_name)
            .spawn(move || {
                // Compression waits; the thread feeding it publishes.
                crate::feed_thread::leave_feed_cpu();
                crate::thread_priority::lower_current_thread_priority(label);
                background_writer_loop(writer, receiver, &queued, &reported)
            })
            .with_context(|| format!("failed to spawn {label}"))?;
        Ok(Self {
            queue: WriterQueue {
                sender,
                label,
                failure,
                queued: Arc::clone(&backlog.queued),
            },
            handle: Some(handle),
            held: Vec::new(),
            backlog,
        })
    }

    /// Name what it writes in backlog warnings, in place of its thread.
    pub(crate) fn describe(mut self, subject: String) -> Self {
        self.backlog.subject = subject;
        self
    }

    fn enqueue(&mut self, command: WriterCommand, what: &str) -> Result<()> {
        if self.backlog.send(&self.queue.sender, command) {
            Ok(())
        } else {
            Err(anyhow!(
                "failed to queue {what} for {}: its thread ended",
                self.queue.label
            ))
        }
    }

    /// While disconnected the recorder has released all held rows. Keep a
    /// queue handle for rotation while the connection attempt borrows the app.
    pub(crate) fn rotation_queue(&self) -> WriterQueue {
        debug_assert!(self.held.is_empty());
        self.queue.clone()
    }

    #[cfg(test)]
    pub(crate) fn append(&mut self, timestamp_ns: i64, value: Value) -> Result<()> {
        self.queue.check()?;
        let command = WriterCommand::Append {
            timestamp_ns,
            value,
        };
        self.enqueue(command, "append")
    }

    /// Hold a row for [`Self::release`].
    pub(crate) fn hold(&mut self, timestamp_ns: i64, value: Value) {
        self.held.push(WriterCommand::Append {
            timestamp_ns,
            value,
        });
    }

    /// Hold a row for [`Self::release`], to be built on the writer thread
    /// from what `build` returns: a large row's `Value` tree costs as much as
    /// everything a recorder does before publishing.
    ///
    /// A recorder gathering one socket read's events into a live envelope
    /// holds their rows: queueing one wakes the writer thread, which would
    /// otherwise delay the envelope by that wakeup.
    pub(crate) fn hold_with(
        &mut self,
        timestamp_ns: i64,
        build: impl FnOnce() -> Value + Send + Sync + 'static,
    ) {
        self.held.push(WriterCommand::AppendBuilt {
            timestamp_ns,
            build: Box::new(build),
        });
    }

    /// Queue the held rows, in the order they were held.
    pub(crate) fn release(&mut self) -> Result<()> {
        if self.held.is_empty() {
            return Ok(());
        }
        self.queue.check()?;
        for command in self.held.drain(..) {
            if !self.backlog.send(&self.queue.sender, command) {
                return Err(anyhow!("failed to queue append for {}", self.queue.label));
            }
        }
        Ok(())
    }

    /// Drop the held rows, for a test that reads only what is published.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn discard_held(&mut self) {
        self.held.clear();
    }

    pub(crate) fn close(&mut self) -> Result<()> {
        self.release()?;
        self.request(|reply| WriterCommand::Close { reply })
    }

    /// Queue rotation of any segment that has ended by `now_ns`. It does
    /// not wait: finalizing compresses the segment's last block.
    pub(crate) fn close_expired(&mut self, now_ns: i64) -> Result<()> {
        // A held row belongs before any rotation queued after it.
        self.release()?;
        self.queue.check()?;
        self.enqueue(WriterCommand::CloseExpired { now_ns }, "rotation")
    }

    /// Queue a flush of the rows appended so far, so they survive this process
    /// being killed. Like rotation, it does not wait; its receipt can, so a
    /// caller with many writers queues every flush before waiting for any. It
    /// ends the Avro block early, so it is for rare rows that must not be
    /// lost, not for every row.
    pub(crate) fn flush(&mut self) -> Result<FlushReceipt> {
        self.release()?;
        self.queue.check()?;
        let (reply, response) = mpsc::channel();
        self.enqueue(WriterCommand::Flush { reply }, "a flush")?;
        Ok(FlushReceipt {
            label: self.queue.label,
            response,
        })
    }

    fn request<T>(
        &mut self,
        build_command: impl FnOnce(mpsc::Sender<WriterReply<T>>) -> WriterCommand,
    ) -> Result<T> {
        let (reply, response) = mpsc::channel();
        self.enqueue(build_command(reply), "a command")?;
        response
            .recv()
            .with_context(|| format!("{} dropped command response", self.queue.label))?
            .map_err(|error| anyhow!(error))
    }
}

impl Drop for BackgroundAvroWriter {
    fn drop(&mut self) {
        let _ = self.release();
        let (reply, response) = mpsc::channel();
        if self
            .enqueue(WriterCommand::Shutdown { reply }, "shutdown")
            .is_ok()
        {
            let _ = response.recv();
        }
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

fn background_writer_loop<W: BackgroundAvroWriterBackend>(
    mut writer: W,
    receiver: mpsc::Receiver<WriterCommand>,
    queued: &AtomicUsize,
    failure: &OnceLock<String>,
) {
    let mut error: Option<String> = None;
    for command in receiver {
        queued.fetch_sub(1, Ordering::Relaxed);
        match command {
            WriterCommand::Append {
                timestamp_ns,
                value,
            } => {
                if error.is_none()
                    && let Err(err) = writer.append(timestamp_ns, value)
                {
                    error = Some(format!("{err:#}"));
                }
            }
            WriterCommand::AppendBuilt {
                timestamp_ns,
                build,
            } => {
                if error.is_none()
                    && let Err(err) = writer.append(timestamp_ns, build())
                {
                    error = Some(format!("{err:#}"));
                }
            }
            WriterCommand::CloseExpired { now_ns } => {
                let _ = run_writer_command(&mut writer, &mut error, |writer| {
                    writer.close_expired(now_ns)
                });
            }
            WriterCommand::Flush { reply } => {
                let _ = reply.send(run_writer_command(&mut writer, &mut error, |writer| {
                    writer.flush()
                }));
            }
            WriterCommand::Close { reply } => {
                let _ = reply.send(run_writer_command(&mut writer, &mut error, |writer| {
                    writer.close()
                }));
            }
            WriterCommand::Shutdown { reply } => {
                let result = run_writer_command(&mut writer, &mut error, |writer| writer.close());
                let _ = reply.send(result);
                break;
            }
        }
        // The recording thread no longer waits on a reply to learn of a
        // failure; it reads this at its next append or rotation.
        if let Some(error) = &error {
            let _ = failure.set(error.clone());
        }
    }
    if error.is_none() {
        let _ = writer.close();
    }
}

fn run_writer_command<W: BackgroundAvroWriterBackend, T>(
    writer: &mut W,
    error: &mut Option<String>,
    command: impl FnOnce(&mut W) -> Result<T>,
) -> WriterReply<T> {
    if let Some(error) = error.clone() {
        return Err(error);
    }
    match command(writer) {
        Ok(value) => Ok(value),
        Err(err) => {
            let message = format!("{err:#}");
            *error = Some(message.clone());
            Err(message)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    /// A backend that takes `rotate_for` to rotate and fails rotation from
    /// `fail_from_rotation` on, recording what it was asked to do.
    struct Backend {
        log: Arc<Mutex<Vec<String>>>,
        rotate_for: Duration,
        fail_from_rotation: usize,
        rotations: usize,
    }

    impl BackgroundAvroWriterBackend for Backend {
        fn append(&mut self, timestamp_ns: i64, _value: Value) -> Result<()> {
            self.log
                .lock()
                .unwrap()
                .push(format!("append {timestamp_ns}"));
            Ok(())
        }
        fn close(&mut self) -> Result<()> {
            self.log.lock().unwrap().push("close".to_string());
            Ok(())
        }
        fn close_expired(&mut self, now_ns: i64) -> Result<()> {
            thread::sleep(self.rotate_for);
            self.rotations += 1;
            if self.rotations >= self.fail_from_rotation {
                return Err(anyhow!("disk full"));
            }
            self.log.lock().unwrap().push(format!("rotate {now_ns}"));
            Ok(())
        }
    }

    fn spawn(
        rotate_for: Duration,
        fail_from_rotation: usize,
    ) -> (BackgroundAvroWriter, Arc<Mutex<Vec<String>>>) {
        let log = Arc::new(Mutex::new(Vec::new()));
        let backend = Backend {
            log: Arc::clone(&log),
            rotate_for,
            fail_from_rotation,
            rotations: 0,
        };
        (
            BackgroundAvroWriter::spawn("test-writer", "test-writer", backend).unwrap(),
            log,
        )
    }

    /// No websocket frames arrive to surface the writer failure. The timer
    /// must run while a handshake is pending, without restarting that attempt.
    #[tokio::test]
    async fn a_stalled_reconnect_keeps_rotating_and_reports_writer_failures() {
        use crate::recorder_websocket::{RECONNECT_LIMIT_ENV, Session, record_connections};
        use tokio_tungstenite::tungstenite::Error as WsError;

        let _env = crate::test_env::env_guard(&[(RECONNECT_LIMIT_ENV, Some("3"))]);
        let (writer, _) = spawn(Duration::ZERO, 1);
        let steps = (
            async |attempts: &mut usize| -> Result<()> {
                *attempts += 1;
                if *attempts > 1 {
                    std::future::pending::<()>().await;
                }
                Ok(())
            },
            async |_: &mut usize, (), _: &mut (), _: Session<'_>| {
                Err(WsError::ConnectionClosed.into())
            },
            |_: &mut usize| Ok(vec![writer.rotation_queue()]),
        );
        let mut attempts = 0;
        let run = record_connections(Some(Duration::from_secs(5)), &mut attempts, (), steps);
        let error = run.await.unwrap_err();
        assert!(error.to_string().contains("disk full"), "{error:#}");
        assert_eq!(attempts, 2);
    }

    /// Rotation is queued, not waited for, and runs in order with appends.
    #[test]
    fn rotation_does_not_wait_for_the_writer() {
        let (mut writer, log) = spawn(Duration::from_millis(300), usize::MAX);
        writer.append(1, Value::Null).unwrap();
        let started = Instant::now();
        writer.close_expired(2).unwrap();
        writer.close_expired(3).unwrap();
        assert!(
            started.elapsed() < Duration::from_millis(100),
            "rotation waited for the writer"
        );
        writer.append(4, Value::Null).unwrap();
        writer.close().unwrap();
        assert_eq!(
            *log.lock().unwrap(),
            ["append 1", "rotate 2", "rotate 3", "append 4", "close"]
        );
    }

    /// Held rows are queued on release, in order, and always before a
    /// rotation queued after them.
    #[test]
    fn held_rows_go_out_on_release_and_before_rotation() {
        let (mut writer, log) = spawn(Duration::ZERO, usize::MAX);
        writer.hold(1, Value::Null);
        writer.hold_with(2, || Value::Null);
        thread::sleep(Duration::from_millis(50));
        assert!(log.lock().unwrap().is_empty(), "held, not queued");
        writer.release().unwrap();
        writer.hold(3, Value::Null);
        writer.close_expired(4).unwrap();
        writer.close().unwrap();
        assert_eq!(
            *log.lock().unwrap(),
            ["append 1", "append 2", "append 3", "rotate 4", "close"]
        );
    }

    /// A rotation that fails is reported at the next append or rotation.
    #[test]
    fn a_failed_rotation_is_reported_on_the_next_call() {
        let (mut writer, _log) = spawn(Duration::ZERO, 1);
        writer.close_expired(1).unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        let error = loop {
            match writer.append(2, Value::Null) {
                Err(error) => break error,
                Ok(()) if Instant::now() < deadline => thread::sleep(Duration::from_millis(5)),
                Ok(()) => panic!("the failed rotation was never reported"),
            }
        };
        assert!(format!("{error:#}").contains("disk full"), "{error:#}");
        assert!(writer.close_expired(3).is_err());
        assert!(writer.close().is_err());
    }

    /// A flush is queued, not waited for, until its receipt is; and a receipt
    /// says so when a row before the flush was lost.
    #[test]
    fn a_flush_receipt_waits_for_the_rows_before_it() {
        let (release, stalled) = mpsc::channel::<()>();
        let rows = Arc::new(Mutex::new(Vec::new()));
        let backend = Gated {
            stalled,
            rows: Arc::clone(&rows),
        };
        let mut writer =
            BackgroundAvroWriter::spawn("test-writer", "test-writer", backend).unwrap();
        // Dropped before the writer, whose thread a failed assertion would
        // otherwise join while it is stuck.
        let release = release;
        writer.hold(1, Value::Null);
        let receipt = writer.flush().unwrap();
        assert!(
            receipt
                .response
                .recv_timeout(Duration::from_millis(50))
                .is_err(),
            "answered before the row was written"
        );
        drop(release);
        receipt.wait().unwrap();
        assert_eq!(*rows.lock().unwrap(), [1]);

        let (mut writer, _log) = spawn(Duration::from_millis(50), 1);
        writer.close_expired(1).unwrap();
        let error = writer.flush().unwrap().wait().unwrap_err();
        assert!(format!("{error:#}").contains("disk full"), "{error:#}");
    }

    /// A backend whose appends wait until `stalled` has no sender.
    struct Gated {
        stalled: mpsc::Receiver<()>,
        rows: Arc<Mutex<Vec<i64>>>,
    }

    impl BackgroundAvroWriterBackend for Gated {
        fn append(&mut self, timestamp_ns: i64, _value: Value) -> Result<()> {
            let _ = self.stalled.recv();
            self.rows.lock().unwrap().push(timestamp_ns);
            Ok(())
        }
        fn close(&mut self) -> Result<()> {
            Ok(())
        }
        fn close_expired(&mut self, _now_ns: i64) -> Result<()> {
            Ok(())
        }
    }

    /// A writer that falls behind is reported once its queue is nearly full
    /// and counted from then on, holds up the queueing thread once it is full,
    /// and loses no row.
    #[test]
    fn slow_writer_reports_backpressure() {
        let (disk_stalled, stalled) = mpsc::channel::<()>();
        let rows = Arc::new(Mutex::new(Vec::new()));
        let backend = Gated {
            stalled,
            rows: Arc::clone(&rows),
        };
        let mut writer =
            BackgroundAvroWriter::spawn_with_capacity("test-writer", "test-writer", backend, 8)
                .unwrap()
                .describe("BTCUSDT".to_owned());
        // Dropped before the writer, whose thread a failed assertion would
        // otherwise join while it is stuck.
        let disk_stalled = disk_stalled;
        let queued = Arc::clone(&writer.backlog.queued);
        let wait_until_taken = || {
            while queued.load(Ordering::Relaxed) > 0 {
                thread::sleep(Duration::from_millis(1));
            }
        };
        writer.append(0, Value::Null).unwrap();
        // The writer thread takes the first row, and is stuck on it.
        wait_until_taken();
        for row in 1..=5 {
            writer.append(row, Value::Null).unwrap();
        }
        assert_eq!(writer.backlog.reports, 0, "5 of 8 queued is no backlog");
        for row in 6..=8 {
            writer.append(row, Value::Null).unwrap();
        }
        assert_eq!(writer.backlog.high_water_sends, 3);
        assert_eq!(writer.backlog.reports, 1, "one warning, not one a row");
        assert_eq!(writer.backlog.blocked_sends, 0);

        // The queue is full: the next row waits for the disk.
        thread::scope(|scope| {
            scope.spawn(move || {
                thread::sleep(Duration::from_millis(100));
                drop(disk_stalled);
            });
            writer.append(9, Value::Null).unwrap();
        });
        assert_eq!(writer.backlog.blocked_sends, 1);
        assert!(writer.backlog.blocked_for >= Duration::from_millis(50));
        assert_eq!(writer.backlog.max_queued, 8);
        assert_eq!(writer.backlog.reports, 1, "limited to one in an interval");

        // Catching up is reported; and once the interval has passed, so is a
        // new backlog.
        wait_until_taken();
        writer.close().unwrap();
        assert_eq!(writer.backlog.reports, 2, "cleared");
        writer.append(10, Value::Null).unwrap();
        assert_eq!(writer.backlog.reports, 2);
        writer.backlog.last_report = Instant::now().checked_sub(BACKLOG_REPORT_INTERVAL);
        writer.backlog.warn("high_water", 6);
        assert_eq!(writer.backlog.reports, 3);
        writer.close().unwrap();
        assert_eq!(*rows.lock().unwrap(), (0..=10).collect::<Vec<_>>());
    }
}
