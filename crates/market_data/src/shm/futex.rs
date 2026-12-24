//! The two Linux futex calls the rings need, and `ppoll`.
//!
//! `libc` has no wrapper for either futex call, so these are raw system
//! calls. A ring's wake word is shared between processes; the bridge thread's
//! own control word is private to this one.
use std::io;
use std::ptr;
use std::sync::atomic::AtomicU32;
use std::time::Duration;

/// `FUTEX_WAITV_MAX`: the most words one call waits on.
pub(super) const MAX_WAIT_WORDS: usize = 128;

const FUTEX_32: u32 = 2;
const FUTEX_PRIVATE: u32 = libc::FUTEX_PRIVATE_FLAG as u32;

/// The kernel's `struct futex_waitv`.
#[repr(C)]
pub(super) struct WaitWord {
    expected: u64,
    address: u64,
    flags: u32,
    reserved: u32,
}

impl WaitWord {
    /// Waits for a word in shared memory to be other than `expected`.
    pub fn shared(word: &AtomicU32, expected: u32) -> Self {
        Self::new(word, expected, FUTEX_32)
    }

    /// Waits for a word of this process to be other than `expected`.
    pub fn private(word: &AtomicU32, expected: u32) -> Self {
        Self::new(word, expected, FUTEX_32 | FUTEX_PRIVATE)
    }

    fn new(word: &AtomicU32, expected: u32, flags: u32) -> Self {
        Self {
            expected: u64::from(expected),
            address: word.as_ptr() as u64,
            flags,
            reserved: 0,
        }
    }
}

/// Sleeps until one of `words` is woken and returns which. Fails at once with
/// `EAGAIN` if one no longer holds what it should.
///
/// The words must stay mapped until this returns.
pub(super) fn wait_any(words: &[WaitWord]) -> io::Result<usize> {
    wait_any_until(words, ptr::null())
}

/// [`wait_any`] for up to `timeout`, then failing with `ETIMEDOUT`.
pub(super) fn wait_any_timeout(words: &[WaitWord], timeout: Duration) -> io::Result<usize> {
    let mut until = timespec(Duration::ZERO);
    // SAFETY: the kernel fills `until`, a live timespec. It has this clock.
    unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &raw mut until) };
    let now = Duration::new(until.tv_sec as u64, until.tv_nsec as u32);
    until = timespec(now.saturating_add(timeout));
    wait_any_until(words, &raw const until)
}

/// Waits until `until` on the monotonic clock, or for good if it is null.
fn wait_any_until(words: &[WaitWord], until: *const libc::timespec) -> io::Result<usize> {
    // SAFETY: `words` is a live array of the kernel's struct; the kernel only
    // reads it, the words it points at, and `until`, and reports a bad address
    // as an error.
    let result = unsafe {
        libc::syscall(
            libc::SYS_futex_waitv,
            words.as_ptr(),
            words.len() as libc::c_uint,
            0 as libc::c_uint,
            until,
            libc::CLOCK_MONOTONIC,
        )
    };
    usize::try_from(result).map_err(|_| io::Error::last_os_error())
}

fn timespec(span: Duration) -> libc::timespec {
    libc::timespec {
        tv_sec: span.as_secs().min(i64::MAX as u64) as libc::time_t,
        tv_nsec: span.subsec_nanos() as libc::c_long,
    }
}

/// Whether the kernel has `futex_waitv` (Linux 5.16).
pub(super) fn can_wait_any() -> bool {
    let word = AtomicU32::new(1);
    // The word already differs, so a kernel that has the call says `EAGAIN`.
    !matches!(
        wait_any(&[WaitWord::private(&word, 0)]),
        Err(error) if error.raw_os_error() == Some(libc::ENOSYS)
    )
}

fn futex(word: &AtomicU32, operation: libc::c_int, value: u32) {
    // SAFETY: `word` is live for the call, and no timeout is passed. Waiting
    // can only end early and waking cannot fail, so the result says nothing.
    unsafe {
        libc::syscall(
            libc::SYS_futex,
            word.as_ptr(),
            operation,
            value,
            ptr::null::<libc::timespec>(),
        )
    };
}

/// Wakes everyone, in any process, waiting on a word in shared memory.
pub(super) fn wake_shared(word: &AtomicU32) {
    futex(word, libc::FUTEX_WAKE, i32::MAX as u32);
}

/// Wakes the one thread of this process waiting on `word`.
pub(super) fn wake_private(word: &AtomicU32) {
    futex(word, libc::FUTEX_WAKE | libc::FUTEX_PRIVATE_FLAG, 1);
}

/// Sleeps while `word` holds `expected`; may return early.
pub(super) fn wait_private(word: &AtomicU32, expected: u32) {
    futex(word, libc::FUTEX_WAIT | libc::FUTEX_PRIVATE_FLAG, expected);
}

/// Waits up to `timeout`, at nanosecond resolution, for one of `fds`. A signal
/// ends the wait like the timeout does.
pub(super) fn poll(fds: &mut [libc::pollfd], timeout: Duration) -> io::Result<()> {
    let timeout = timespec(timeout);
    // SAFETY: `fds` is a live slice of pollfd for the call, and `timeout` a
    // live timespec; no signal mask is passed.
    let ready = unsafe {
        libc::ppoll(
            fds.as_mut_ptr(),
            fds.len() as libc::nfds_t,
            &raw const timeout,
            ptr::null(),
        )
    };
    if ready >= 0 {
        return Ok(());
    }
    let error = io::Error::last_os_error();
    if error.kind() == io::ErrorKind::Interrupted {
        // The kernel leaves `revents` as they were.
        for fd in fds {
            fd.revents = 0;
        }
        return Ok(());
    }
    Err(error)
}

pub(super) fn poll_in(fd: std::os::fd::RawFd) -> libc::pollfd {
    libc::pollfd {
        fd,
        events: libc::POLLIN,
        revents: 0,
    }
}
