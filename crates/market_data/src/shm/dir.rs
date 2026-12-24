//! The directory a namespace's rings live in, and the checks that nobody else
//! could have put a file there.
//!
//! Rings are shared between processes of one user, so every directory and
//! file opened must be that user's, writable by nobody else, on the machine's
//! own `/dev/shm`, and reached without following a symbolic link.
use anyhow::{Context, Result, anyhow, bail, ensure};
use std::ffi::{CStr, CString};
use std::io;
use std::mem::MaybeUninit;
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, FromRawFd, OwnedFd};
use std::path::Path;
use std::time::Duration;

pub(super) const SHM_ROOT: &str = "/dev/shm";
const DIR_PREFIX: &str = "monte-md-";
const TMP_INFIX: &str = ".ring.tmp.";
/// A new ring's temporary file is this old only if its writer died making it.
const STALE_TMP_AGE: Duration = Duration::from_secs(60);
/// The inode of the machine's first PID namespace (`PROC_PID_INIT_INO`).
const INITIAL_PID_NAMESPACE: &str = "pid:[4026531836]";

/// Which file a name leads to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct FileId {
    dev: u64,
    ino: u64,
}

impl FileId {
    fn of(stat: &libc::stat) -> Self {
        Self {
            dev: stat.st_dev,
            ino: stat.st_ino,
        }
    }
}

fn check(result: libc::c_int) -> io::Result<libc::c_int> {
    if result == -1 {
        Err(io::Error::last_os_error())
    } else {
        Ok(result)
    }
}

fn owned(result: libc::c_int) -> io::Result<OwnedFd> {
    // SAFETY: a descriptor just returned by the kernel, owned by nobody else.
    check(result).map(|fd| unsafe { OwnedFd::from_raw_fd(fd) })
}

fn c_name(name: impl Into<Vec<u8>>) -> Result<CString> {
    CString::new(name).context("a file name holds a NUL byte")
}

fn fstat(fd: BorrowedFd<'_>) -> io::Result<libc::stat> {
    let mut stat = MaybeUninit::uninit();
    // SAFETY: the kernel fills `stat` when the call succeeds.
    unsafe {
        check(libc::fstat(fd.as_raw_fd(), stat.as_mut_ptr()))?;
        Ok(stat.assume_init())
    }
}

/// The file `path` names under `dir`, not following a link, or `None` if
/// there is none.
pub(super) fn stat_at(dir: BorrowedFd<'_>, path: &CStr) -> io::Result<Option<FileId>> {
    let mut stat = MaybeUninit::uninit();
    // SAFETY: `path` ends in NUL, and the kernel fills `stat` on success.
    let result = unsafe {
        check(libc::fstatat(
            dir.as_raw_fd(),
            path.as_ptr(),
            stat.as_mut_ptr(),
            libc::AT_SYMLINK_NOFOLLOW,
        ))
        .map(|_| FileId::of(&stat.assume_init()))
    };
    match result {
        Ok(id) => Ok(Some(id)),
        Err(error) if error.raw_os_error() == Some(libc::ENOENT) => Ok(None),
        Err(error) => Err(error),
    }
}

fn open_at(dir: BorrowedFd<'_>, name: &CStr, flags: libc::c_int) -> io::Result<OwnedFd> {
    let flags = flags | libc::O_CLOEXEC | libc::O_NOFOLLOW;
    // SAFETY: `name` ends in NUL.
    owned(unsafe { libc::openat(dir.as_raw_fd(), name.as_ptr(), flags, 0o640 as libc::c_uint) })
}

/// Refuses anything another user owns or may write.
fn check_owner(stat: &libc::stat, what: &str) -> Result<()> {
    // SAFETY: always succeeds.
    let euid = unsafe { libc::geteuid() };
    ensure!(
        stat.st_uid == euid,
        "{what} belongs to user {}, not to user {euid}",
        stat.st_uid
    );
    ensure!(
        stat.st_mode & 0o022 == 0,
        "{what} may be written by other users (mode {:o})",
        stat.st_mode & 0o7777
    );
    Ok(())
}

/// A namespace's open directory.
pub(super) struct NamespaceDir {
    root: OwnedFd,
    root_dev: u64,
    name: CString,
    dir: OwnedFd,
    id: FileId,
}

impl NamespaceDir {
    /// Opens `<root>/monte-md-<namespace>`, making it if there is none.
    pub fn open(root: &Path, namespace: &str) -> Result<Self> {
        super::check_namespace(namespace)?;
        let path = c_name(root.as_os_str().as_encoded_bytes())?;
        let flags = libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC | libc::O_NOFOLLOW;
        // SAFETY: `path` ends in NUL.
        let root_fd = owned(unsafe { libc::open(path.as_ptr(), flags) })
            .with_context(|| format!("cannot open {}", root.display()))?;
        let root_stat = check_root(root_fd.as_fd(), root)?;
        let name = c_name(format!("{DIR_PREFIX}{namespace}"))?;
        let (dir, id) = open_namespace(root_fd.as_fd(), root_stat.st_dev, &name)?;
        Ok(Self {
            root: root_fd,
            root_dev: root_stat.st_dev,
            name,
            dir,
            id,
        })
    }

    pub fn root(&self) -> BorrowedFd<'_> {
        self.root.as_fd()
    }

    /// `file`'s path under [`Self::root`]. Looking one up says in a single
    /// call whether the file or the directory it is in was replaced.
    pub fn path_from_root(&self, file: &CStr) -> CString {
        let mut path = self.name.as_bytes().to_vec();
        path.push(b'/');
        path.extend_from_slice(file.to_bytes());
        c_name(path).expect("neither part holds a NUL byte")
    }

    /// Opens the directory again if it was removed or replaced since.
    pub fn refresh(&mut self) -> Result<()> {
        if stat_at(self.root.as_fd(), &self.name)? != Some(self.id) {
            (self.dir, self.id) = open_namespace(self.root.as_fd(), self.root_dev, &self.name)?;
        }
        Ok(())
    }

    pub fn stat(&self, name: &CStr) -> io::Result<Option<FileId>> {
        stat_at(self.dir.as_fd(), name)
    }

    /// Checks that an open file is one this user made here. Returns its
    /// length too.
    fn check_file(&self, fd: BorrowedFd<'_>) -> Result<(FileId, usize)> {
        let stat = fstat(fd)?;
        ensure!(
            stat.st_mode & libc::S_IFMT == libc::S_IFREG,
            "the file is not a regular file"
        );
        ensure!(
            stat.st_dev == self.root_dev,
            "the file is on another file system"
        );
        check_owner(&stat, "the file")?;
        Ok((FileId::of(&stat), usize::try_from(stat.st_size)?))
    }

    /// Opens a ring file to read, or gives `None` if there is none.
    pub fn open_ring(&self, name: &CStr) -> Result<Option<(OwnedFd, FileId, usize)>> {
        let fd = match open_at(self.dir.as_fd(), name, libc::O_RDONLY | libc::O_NONBLOCK) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            opened => opened?,
        };
        let (id, len) = self.check_file(fd.as_fd())?;
        Ok(Some((fd, id, len)))
    }

    /// Takes the exclusive lock at `name`, held until the file is closed, or
    /// `None` if another writer holds it.
    pub fn lock(&self, name: &CStr) -> Result<Option<(OwnedFd, FileId)>> {
        // The file can be removed between opening and locking it, which would
        // leave a lock nobody else sees.
        for _ in 0..5 {
            let flags = libc::O_RDWR | libc::O_CREAT | libc::O_NONBLOCK;
            let fd = open_at(self.dir.as_fd(), name, flags)?;
            let (id, _) = self.check_file(fd.as_fd())?;
            // SAFETY: a call on a descriptor this function owns.
            match check(unsafe { libc::flock(fd.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) }) {
                Ok(_) if self.stat(name)? == Some(id) => return Ok(Some((fd, id))),
                Ok(_) => continue,
                Err(error) if error.raw_os_error() == Some(libc::EWOULDBLOCK) => return Ok(None),
                Err(error) => return Err(error.into()),
            }
        }
        bail!("the lock file keeps being replaced")
    }

    /// Makes a new file for `len` bytes, every page of them allocated: a page
    /// that could not be allocated later would kill the process that touched
    /// it.
    pub fn create_tmp(&self, ring_name: &CStr, len: usize) -> Result<TmpFile<'_>> {
        let stem = ring_name.to_str().context("a ring name is not UTF-8")?;
        let stem = stem.strip_suffix(".ring").unwrap_or(stem);
        let name = c_name(format!(
            "{stem}{TMP_INFIX}{}.{:016x}",
            std::process::id(),
            rand::random::<u64>()
        ))?;
        let flags = libc::O_RDWR | libc::O_CREAT | libc::O_EXCL;
        let fd = open_at(self.dir.as_fd(), &name, flags).context("cannot make a ring file")?;
        let tmp = TmpFile {
            dir: self,
            name: Some(name),
            fd,
        };
        // SAFETY: a call on a descriptor this function owns.
        let error = unsafe { libc::posix_fallocate(tmp.fd.as_raw_fd(), 0, len as libc::off_t) };
        if error != 0 {
            let error = io::Error::from_raw_os_error(error);
            return Err(anyhow!(error).context(format!("cannot allocate a ring of {len} bytes")));
        }
        Ok(tmp)
    }

    pub fn unlink(&self, name: &CStr) -> io::Result<()> {
        // SAFETY: `name` ends in NUL.
        check(unsafe { libc::unlinkat(self.dir.as_raw_fd(), name.as_ptr(), 0) }).map(|_| ())
    }

    /// Removes the temporary files of writers that died making a ring.
    pub fn remove_stale_tmp_files(&self) -> Result<()> {
        for entry in std::fs::read_dir(format!("/proc/self/fd/{}", self.dir.as_raw_fd()))? {
            let entry = entry?;
            let name = entry.file_name();
            let Some(pid) = name.to_str().and_then(tmp_writer_pid) else {
                continue;
            };
            let old = entry
                .metadata()
                .and_then(|metadata| metadata.modified())
                .is_ok_and(|at| at.elapsed().is_ok_and(|age| age > STALE_TMP_AGE));
            if old && !process_exists(pid) {
                self.unlink(&c_name(name.as_encoded_bytes())?)?;
            }
        }
        Ok(())
    }
}

/// The process that made a temporary ring file, from the file's name.
fn tmp_writer_pid(name: &str) -> Option<i32> {
    let (_, writer) = name.split_once(TMP_INFIX)?;
    writer.split_once('.')?.0.parse().ok()
}

fn process_exists(pid: i32) -> bool {
    // SAFETY: signal 0 only asks whether the process is there.
    let result = check(unsafe { libc::kill(pid, 0) });
    !matches!(result, Err(error) if error.raw_os_error() == Some(libc::ESRCH))
}

/// A file being filled in before it gets its real name. Dropped without
/// [`Self::rename`], it is removed.
pub(super) struct TmpFile<'a> {
    dir: &'a NamespaceDir,
    name: Option<CString>,
    fd: OwnedFd,
}

impl TmpFile<'_> {
    pub fn fd(&self) -> BorrowedFd<'_> {
        self.fd.as_fd()
    }

    /// Puts the file in the place of whatever is at `name`.
    pub fn rename(mut self, name: &CStr) -> Result<FileId> {
        let id = FileId::of(&fstat(self.fd.as_fd())?);
        let tmp = self.name.as_ref().expect("renamed once");
        let dir = self.dir.dir.as_raw_fd();
        // SAFETY: both names end in NUL.
        check(unsafe { libc::renameat(dir, tmp.as_ptr(), dir, name.as_ptr()) })
            .context("cannot put a new ring in place")?;
        self.name = None;
        Ok(id)
    }
}

impl Drop for TmpFile<'_> {
    fn drop(&mut self) {
        if let Some(name) = &self.name {
            let _ = self.dir.unlink(name);
        }
    }
}

fn open_namespace(root: BorrowedFd<'_>, root_dev: u64, name: &CStr) -> Result<(OwnedFd, FileId)> {
    let shown = name.to_string_lossy();
    // SAFETY: `name` ends in NUL.
    if let Err(error) = check(unsafe { libc::mkdirat(root.as_raw_fd(), name.as_ptr(), 0o750) })
        && error.raw_os_error() != Some(libc::EEXIST)
    {
        return Err(error).with_context(|| format!("cannot make the directory {shown}"));
    }
    let dir = open_at(root, name, libc::O_RDONLY | libc::O_DIRECTORY)
        .with_context(|| format!("cannot open the directory {shown}"))?;
    let stat = fstat(dir.as_fd())?;
    ensure!(
        stat.st_dev == root_dev,
        "the directory {shown} is on another file system"
    );
    check_owner(&stat, &format!("the directory {shown}"))?;
    Ok((dir, FileId::of(&stat)))
}

fn check_root(root: BorrowedFd<'_>, path: &Path) -> Result<libc::stat> {
    let shown = path.display();
    let mut fs = MaybeUninit::<libc::statfs>::uninit();
    // SAFETY: the kernel fills `fs` when the call succeeds.
    let fs = unsafe {
        check(libc::fstatfs(root.as_raw_fd(), fs.as_mut_ptr()))?;
        fs.assume_init()
    };
    ensure!(fs.f_type == libc::TMPFS_MAGIC, "{shown} is not a tmpfs");
    let stat = fstat(root)?;
    ensure!(
        stat.st_uid == 0 && stat.st_mode & libc::S_ISVTX != 0,
        "{shown} is not root's with the sticky bit set"
    );
    if path == Path::new(SHM_ROOT) {
        check_machine_mount(&stat)?;
    }
    Ok(stat)
}

/// Checks that this process sees the machine's own `/dev/shm`, not a private
/// one no other service sees.
fn check_machine_mount(stat: &libc::stat) -> Result<()> {
    let mount = |process: &str| {
        let path = format!("/proc/{process}/mountinfo");
        let text = std::fs::read_to_string(&path).with_context(|| format!("cannot read {path}"))?;
        shm_mount(&text).with_context(|| format!("{path} lists no mount at {SHM_ROOT}"))
    };
    let ours = mount("self")?;
    let device = format!("{}:{}", libc::major(stat.st_dev), libc::minor(stat.st_dev));
    ensure!(
        ours.0 == device,
        "{SHM_ROOT} is device {device}, but the mount table says {}",
        ours.0
    );
    let namespace =
        std::fs::read_link("/proc/self/ns/pid").context("cannot read /proc/self/ns/pid")?;
    if namespace != Path::new(INITIAL_PID_NAMESPACE) {
        eprintln!(
            "market data rings: running in a container, so {SHM_ROOT} is not checked against \
             the machine's own"
        );
        return Ok(());
    }
    let machine = mount("1")?;
    ensure!(
        ours == machine,
        "{SHM_ROOT} ({} {}) is not the machine's own ({} {})",
        ours.0,
        ours.1,
        machine.0,
        machine.1
    );
    Ok(())
}

/// The device and root of the mount seen at `/dev/shm`, the last if several
/// are stacked there.
fn shm_mount(mountinfo: &str) -> Option<(String, String)> {
    mountinfo
        .lines()
        .filter_map(|line| {
            let mut fields = line.split(' ').skip(2);
            let (device, root, at) = (fields.next()?, fields.next()?, fields.next()?);
            (at == SHM_ROOT).then(|| (device.to_owned(), root.to_owned()))
        })
        .next_back()
}

/// When a process started, in clock ticks since boot, which with its ID says
/// which process it is. `None` if there is no such process.
pub(super) fn start_ticks(pid: u32) -> Option<u64> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    // The second field, the command's name, may hold spaces and parentheses.
    let (_, fields) = stat.rsplit_once(')')?;
    fields.split_whitespace().nth(19)?.parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_last_mount_at_dev_shm_is_the_one_seen() {
        let mountinfo = "\
22 28 0:21 / /proc rw,nosuid shared:14 - proc proc rw
30 25 0:26 / /dev/shm rw,nosuid,nodev shared:4 - tmpfs tmpfs rw,inode64
99 30 0:77 /private /dev/shm rw shared:9 - tmpfs tmpfs rw
";
        assert_eq!(
            shm_mount(mountinfo),
            Some(("0:77".to_owned(), "/private".to_owned()))
        );
        assert_eq!(shm_mount("22 28 0:21 / /proc rw - proc proc rw"), None);
    }

    #[test]
    fn a_tmp_file_name_says_who_made_it() {
        assert_eq!(tmp_writer_pid("md.a.b.default.ring.tmp.41.00ff"), Some(41));
        assert_eq!(tmp_writer_pid("md.a.b.default.ring"), None);
    }

    #[test]
    fn what_another_user_owns_or_may_write_is_refused() {
        let file = std::fs::File::open("/proc/self/stat").unwrap();
        let mut stat = fstat(file.as_fd()).unwrap();
        // SAFETY: always succeeds.
        stat.st_uid = unsafe { libc::geteuid() };
        for (mode, refused) in [(0o640, false), (0o755, false), (0o660, true), (0o602, true)] {
            stat.st_mode = mode;
            assert_eq!(check_owner(&stat, "it").is_err(), refused, "{mode:o}");
        }
        stat.st_mode = 0o600;
        stat.st_uid += 1;
        assert!(check_owner(&stat, "it").is_err());
    }

    #[test]
    fn this_process_started_at_some_tick() {
        assert!(start_ticks(std::process::id()).is_some_and(|ticks| ticks > 0));
        assert_eq!(start_ticks(u32::MAX), None);
    }
}
