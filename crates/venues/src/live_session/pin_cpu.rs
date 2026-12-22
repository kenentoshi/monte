//! Pinning an order-entry worker thread to a CPU of its own.
//!
//! `MONTE_OE_PIN_CPU=N` keeps the thread on CPU `N`, so the scheduler cannot
//! move it off a warm core. Its runtime's blocking pool, which resolves
//! hostnames, moves off `N` as each of its threads starts; keeping the rest of
//! the host off the core is the deployment's part. Unset, nothing is pinned,
//! and only Linux can pin.

#[cfg(target_os = "linux")]
use std::sync::OnceLock;

const PIN_CPU_ENV: &str = "MONTE_OE_PIN_CPU";

/// Pin the calling order-entry thread to the CPU [`PIN_CPU_ENV`] names, if it
/// names one. One that cannot be used is an error, so that a venue refuses to
/// start on a setting that does nothing.
pub(crate) fn pin_order_entry_thread() -> Result<(), String> {
    let value = std::env::var(PIN_CPU_ENV).ok();
    let Some(cpu) = parse(value.as_deref())? else {
        return Ok(());
    };
    if cfg!(not(target_os = "linux")) {
        eprintln!("{PIN_CPU_ENV}={cpu} ignored: only Linux can pin a thread");
        return Ok(());
    }
    pin_current_thread(cpu).map_err(|error| format!("{PIN_CPU_ENV}={cpu}: {error}"))?;
    let thread = std::thread::current();
    eprintln!("{} pinned to cpu {cpu}", thread.name().unwrap_or("thread"));
    Ok(())
}

fn parse(value: Option<&str>) -> Result<Option<usize>, String> {
    let value = value.map(str::trim).filter(|value| !value.is_empty());
    value
        .map(|value| value.parse())
        .transpose()
        .map_err(|error| format!("invalid {PIN_CPU_ENV} {value:?}: {error}"))
}

/// Every CPU the process may use except the pinned one, once one is.
#[cfg(target_os = "linux")]
static OFF_PINNED_CPU: OnceLock<libc::cpu_set_t> = OnceLock::new();

/// Move the calling thread off the pinned CPU, if there is one. A thread
/// inherits its creator's affinity, so each one a pinned thread starts calls
/// this first.
pub(crate) fn leave_pinned_cpu() {
    #[cfg(target_os = "linux")]
    if let Some(others) = OFF_PINNED_CPU.get()
        && let Err(error) = set_affinity(others)
    {
        eprintln!("could not move a thread off the pinned cpu: {error}");
    }
}

#[cfg(target_os = "linux")]
fn pin_current_thread(cpu: usize) -> Result<(), String> {
    if cpu >= libc::CPU_SETSIZE as usize {
        return Err("no such cpu".to_owned());
    }
    // SAFETY: plain bit sets, zeroed, which the calls below fill or read;
    // `cpu` is in range for them, and pid 0 is the calling thread.
    let (only, others) = unsafe {
        let mut allowed: libc::cpu_set_t = std::mem::zeroed();
        if libc::sched_getaffinity(0, std::mem::size_of_val(&allowed), &mut allowed) != 0 {
            return Err(std::io::Error::last_os_error().to_string());
        }
        if !libc::CPU_ISSET(cpu, &allowed) {
            return Err("not a cpu this process may run on".to_owned());
        }
        let mut only: libc::cpu_set_t = std::mem::zeroed();
        libc::CPU_SET(cpu, &mut only);
        libc::CPU_CLR(cpu, &mut allowed);
        (only, (libc::CPU_COUNT(&allowed) > 0).then_some(allowed))
    };
    set_affinity(&only).map_err(|error| error.to_string())?;
    // With no other CPU to go to, the other threads stay. A second venue's
    // thread pins to the same CPU and leaves the same others.
    if let Some(others) = others {
        let _ = OFF_PINNED_CPU.set(others);
    }
    Ok(())
}

#[cfg(not(target_os = "linux"))]
fn pin_current_thread(_cpu: usize) -> Result<(), String> {
    Ok(())
}

#[cfg(target_os = "linux")]
fn set_affinity(set: &libc::cpu_set_t) -> std::io::Result<()> {
    // SAFETY: `set` is an initialized `cpu_set_t`, and pid 0 is the calling
    // thread.
    match unsafe { libc::sched_setaffinity(0, std::mem::size_of_val(set), set) } {
        0 => Ok(()),
        _ => Err(std::io::Error::last_os_error()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_setting_is_a_cpu_or_nothing() {
        for unset in [None, Some(""), Some("  ")] {
            assert_eq!(parse(unset), Ok(None));
        }
        assert_eq!(parse(Some(" 3 ")), Ok(Some(3)));
        for wrong in ["-1", "two", "1,2"] {
            let error = parse(Some(wrong)).unwrap_err();
            assert!(error.contains(PIN_CPU_ENV) && error.contains(wrong));
        }
    }

    /// The pinned thread runs on its CPU alone, and its runtime's blocking
    /// threads anywhere else.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_pinned_thread_keeps_its_cpu_to_itself() {
        use crate::live_session::spawn_session_with;
        use crate::worker::WorkerCommand;
        use std::time::Duration;

        fn affinity() -> Vec<usize> {
            // SAFETY: as in `pin_current_thread`.
            unsafe {
                let mut set: libc::cpu_set_t = std::mem::zeroed();
                libc::sched_getaffinity(0, std::mem::size_of_val(&set), &mut set);
                let cpus = 0..libc::CPU_SETSIZE as usize;
                cpus.filter(|cpu| libc::CPU_ISSET(*cpu, &set)).collect()
            }
        }

        let allowed = affinity();
        let Some((&cpu, others)) = allowed.split_last().filter(|(_, rest)| !rest.is_empty()) else {
            return;
        };
        let (commands, _received) = tokio::sync::mpsc::channel::<WorkerCommand>(1);
        let limit = Duration::from_secs(5);
        let started = spawn_session_with("test", "test-oe", commands, limit, move |runtime, _| {
            let unusable = pin_current_thread(libc::CPU_SETSIZE as usize);
            pin_current_thread(cpu)?;
            let blocking = runtime.block_on(runtime.spawn_blocking(affinity));
            Ok(((unusable, affinity(), blocking.unwrap()), async {}))
        });
        let (_venue, (unusable, pinned, blocking)) = started.unwrap();
        assert!(unusable.is_err());
        assert_eq!(pinned, [cpu]);
        assert_eq!(blocking, others);
        assert_eq!(affinity(), allowed, "the thread that started it");
    }
}
