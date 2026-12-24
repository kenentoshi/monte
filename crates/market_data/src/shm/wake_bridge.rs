//! Lets the thread that reads the rings sleep on them and on a file
//! descriptor at once.
//!
//! A writer wakes a futex in its ring, which `ppoll` cannot wait on. So a
//! bridge thread waits on every ring's futex with `futex_waitv` and passes a
//! wake on through an `eventfd`. To sleep, the reader:
//!
//! 1. notes every ring's wake sequence;
//! 2. looks for frames once more;
//! 3. arms the bridge with the sequences it noted, and polls the `eventfd`.
//!
//! A frame that comes after step 1 has changed a sequence, so the bridge's
//! wait ends at once: no wake is lost. The bridge must therefore wait on the
//! sequences it was given and never read them itself.
//!
//! Every arming has a generation. A bridge that finds another when it goes to
//! pass a wake on was too slow, and passes nothing: a wake meant for an
//! earlier sleep never ends a later one.
//!
//! A reader with no file descriptor to wait for needs no bridge: it waits on
//! the futexes itself, for the sequences it noted in step 1.
use super::futex::{self, WaitWord};
use super::layout::MappedRing;
use anyhow::{Context, Result};
use std::io;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::thread::JoinHandle;
use std::time::Duration;

/// A ring, and the wake sequence it had when last looked at.
type Waited = (Arc<MappedRing>, u32);

#[derive(Default)]
struct Command {
    generation: u64,
    armed: bool,
    shutdown: bool,
    wait_set: Vec<Waited>,
}

struct Control {
    /// Bumped, and woken, to make the bridge read `command` again. Always the
    /// last word it waits on.
    kicks: AtomicU32,
    wake_fd: OwnedFd,
    /// Set for good once the kernel would not wait: the reader must look for
    /// frames itself.
    failed: AtomicBool,
    command: Mutex<Command>,
    /// Makes the next wait fail with this `errno`.
    #[cfg(test)]
    fail_wait: std::sync::atomic::AtomicI32,
}

impl Control {
    fn lock(&self) -> MutexGuard<'_, Command> {
        self.command.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn kick(&self) {
        self.kicks.fetch_add(1, Ordering::Release);
        futex::wake_private(&self.kicks);
    }

    fn drain(&self) {
        let mut count = 0_u64;
        // SAFETY: reads 8 bytes, all an eventfd ever gives, into a live u64.
        // One read empties it; an empty one fails with `EAGAIN`.
        unsafe { libc::read(self.wake_fd.as_raw_fd(), (&raw mut count).cast(), 8) };
    }

    fn signal(&self) {
        let one = 1_u64;
        // SAFETY: writes 8 live bytes. It fails only if 2^64 - 2 wakes are
        // already waiting, and then the reader is awake.
        unsafe { libc::write(self.wake_fd.as_raw_fd(), (&raw const one).cast(), 8) };
    }

    fn wait(&self, words: &[WaitWord], timeout: Option<Duration>) -> io::Result<usize> {
        #[cfg(test)]
        match self.fail_wait.load(Ordering::SeqCst) {
            0 => {}
            errno => return Err(io::Error::from_raw_os_error(errno)),
        }
        match timeout {
            None => futex::wait_any(words),
            Some(timeout) => futex::wait_any_timeout(words, timeout),
        }
    }

    fn fail(&self, error: &io::Error) {
        eprintln!(
            "market data rings: cannot wait for a wake ({error}); looking for frames every \
             200 us instead"
        );
        self.failed.store(true, Ordering::Release);
    }

    fn run(&self) {
        let mut rings: Vec<Waited> = Vec::with_capacity(futex::MAX_WAIT_WORDS);
        let mut words = Vec::with_capacity(futex::MAX_WAIT_WORDS);
        loop {
            rings.clear();
            let command = self.lock();
            let kicks = self.kicks.load(Ordering::Acquire);
            if command.shutdown {
                return;
            }
            if !command.armed || command.wait_set.is_empty() {
                drop(command);
                futex::wait_private(&self.kicks, kicks);
                continue;
            }
            let generation = command.generation;
            rings.extend_from_slice(&command.wait_set);
            drop(command);

            words.clear();
            words.extend(
                rings
                    .iter()
                    .map(|(ring, seen)| WaitWord::shared(ring.wake_seq(), *seen)),
            );
            words.push(WaitWord::private(&self.kicks, kicks));
            let woken = match self.wait(&words, None) {
                Ok(index) => index < rings.len(),
                Err(error) => match error.raw_os_error() {
                    Some(libc::EAGAIN) => self.kicks.load(Ordering::Acquire) == kicks,
                    Some(libc::EINTR) => false,
                    _ => {
                        self.fail(&error);
                        self.signal();
                        return;
                    }
                },
            };
            if woken {
                let mut command = self.lock();
                if command.generation == generation && command.armed && !command.shutdown {
                    command.armed = false;
                    self.signal();
                }
            }
        }
    }
}

/// The bridge thread, stopped and joined when dropped.
pub(super) struct WakeBridge {
    control: Arc<Control>,
    thread: Option<JoinHandle<()>>,
}

impl WakeBridge {
    /// Starts the thread. It inherits the caller's CPUs, so a loop that pins
    /// itself must do so after this.
    pub fn start() -> Result<Self> {
        // SAFETY: returns a new descriptor or -1.
        let fd = unsafe { libc::eventfd(0, libc::EFD_CLOEXEC | libc::EFD_NONBLOCK) };
        if fd == -1 {
            return Err(io::Error::last_os_error()).context("cannot make an eventfd");
        }
        let control = Arc::new(Control {
            kicks: AtomicU32::new(0),
            // SAFETY: just made, and owned by nobody else.
            wake_fd: unsafe { OwnedFd::from_raw_fd(fd) },
            failed: AtomicBool::new(false),
            command: Mutex::new(Command {
                wait_set: Vec::with_capacity(futex::MAX_WAIT_WORDS),
                ..Command::default()
            }),
            #[cfg(test)]
            fail_wait: std::sync::atomic::AtomicI32::new(0),
        });
        let bridge = Arc::clone(&control);
        let thread = std::thread::Builder::new()
            .name("shm-wake".to_owned())
            .spawn(move || bridge.run())
            .context("cannot start the market data wake thread")?;
        Ok(Self {
            control,
            thread: Some(thread),
        })
    }

    pub fn failed(&self) -> bool {
        self.control.failed.load(Ordering::Acquire)
    }

    pub fn wake_fd(&self) -> RawFd {
        self.control.wake_fd.as_raw_fd()
    }

    /// Makes [`Self::wake_fd`] readable once any ring's wake sequence is not
    /// the one given with it.
    pub fn arm<'a>(&self, rings: impl Iterator<Item = (&'a Arc<MappedRing>, u32)>) {
        let mut command = self.control.lock();
        self.control.drain();
        command.generation += 1;
        command.armed = true;
        command.wait_set.clear();
        command
            .wait_set
            .extend(rings.map(|(ring, seen)| (Arc::clone(ring), seen)));
        self.control.kicks.fetch_add(1, Ordering::Release);
        drop(command);
        futex::wake_private(&self.control.kicks);
    }

    /// Ends what [`Self::arm`] began, whatever ended the reader's sleep.
    pub fn disarm(&self) {
        let mut command = self.control.lock();
        self.control.drain();
        command.armed = false;
        command.wait_set.clear();
    }

    /// Sleeps in the calling thread, for up to `timeout`, until one of `words`
    /// is woken or no longer holds what it should.
    pub fn wait_here(&self, words: &[WaitWord], timeout: Duration) {
        if let Err(error) = self.control.wait(words, Some(timeout))
            && !matches!(
                error.raw_os_error(),
                Some(libc::EAGAIN | libc::EINTR | libc::ETIMEDOUT)
            )
        {
            self.control.fail(&error);
        }
    }

    /// Makes the bridge let go of the rings it last waited on.
    pub fn release_rings(&self) {
        self.control.kick();
    }

    #[cfg(test)]
    pub fn fail_waits(&self, errno: i32) {
        self.control.fail_wait.store(errno, Ordering::SeqCst);
        self.control.kick();
    }
}

impl Drop for WakeBridge {
    fn drop(&mut self) {
        self.control.lock().shutdown = true;
        self.control.kick();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}
