//! Server-side files for `COPY FROM '<path>'` / `COPY TO '<path>'`.
//!
//! This module is the *only* place that touches the operator-supplied
//! copy directory. The directory is resolved (symlinks included) once at
//! startup and kept as a directory descriptor; every statement path is
//! then resolved with `openat(2)` one component at a time, with
//! `O_NOFOLLOW` on every component and the final file opened exactly
//! once. The descriptor returned by that open is what callers read /
//! write — there is no "check the path, then open it again" window.
//!
//! Security properties enforced here:
//!   * only paths that resolve inside the copy directory (absolute paths
//!     are resolved from `/`, relative ones from the copy directory);
//!   * `..` is walked component by component and may never ascend above
//!     the copy directory on a relative path;
//!   * symlinks are never followed (`O_NOFOLLOW` on every open);
//!   * only regular files are accepted (fifo / device / directory /
//!     socket are refused by `fstat` on the opened descriptor);
//!   * NUL bytes, control characters, non-UTF-8 and over-long paths are
//!     refused before any filesystem call;
//!   * `COPY TO` writes a 0600 temporary file in the same directory and
//!     publishes it with an atomic rename; it never replaces an existing
//!     file unless the statement says `WITH (OVERWRITE)`.
//!
//! Linux is the only target; the non-unix half of this module refuses
//! every operation so the engine still compiles elsewhere.

use std::ffi::{CString, OsString};
use std::io;
#[cfg(unix)]
use std::os::fd::{AsRawFd, FromRawFd, IntoRawFd, OwnedFd};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

/// Maximum accepted statement path length (POSIX `PATH_MAX`) and maximum
/// length of one path component (`NAME_MAX`).
const MAX_PATH_BYTES: usize = 4096;
const MAX_COMPONENT_BYTES: usize = 255;
/// Buffer used to stream a COPY FROM file (no per-row reads).
pub(crate) const READ_BUF: usize = 256 * 1024;

/// Error carrying a PostgreSQL SQLSTATE and a client-visible message.
#[derive(Debug)]
pub(crate) struct FileError {
    pub code: &'static str,
    pub message: String,
}

impl FileError {
    fn new(code: &'static str, message: impl Into<String>) -> Self {
        FileError {
            code,
            message: message.into(),
        }
    }
}

fn io_err(code: &'static str, what: &str, e: io::Error) -> FileError {
    FileError::new(code, format!("{what}: {e}"))
}

/// The resolved operator directory. Created once, at server startup.
pub(crate) struct CopyDir {
    /// Canonical absolute path (diagnostics only — never re-opened).
    root: PathBuf,
    /// Directory descriptor held open for the lifetime of the server.
    #[cfg(unix)]
    dir_fd: std::os::fd::OwnedFd,
    /// Hard size ceiling for a single COPY file.
    max_bytes: u64,
}

impl std::fmt::Debug for CopyDir {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CopyDir")
            .field("root", &self.root)
            .field("max_bytes", &self.max_bytes)
            .finish()
    }
}

impl CopyDir {
    /// Resolve and validate `--copy-dir` at startup. `data_root` is the
    /// engine's on-disk root (`None` for `:memory:`). The copy directory
    /// must neither contain nor be inside the data directory, and must
    /// not be the data directory itself.
    pub(crate) fn resolve(
        dir: &Path,
        data_root: Option<&Path>,
        max_bytes: u64,
    ) -> Result<Self, String> {
        let root =
            std::fs::canonicalize(dir).map_err(|e| format!("--copy-dir {}: {e}", dir.display()))?;
        if !root.is_absolute() {
            return Err("--copy-dir must resolve to an absolute path".to_string());
        }
        if !root.is_dir() {
            return Err(format!("--copy-dir {} is not a directory", root.display()));
        }
        if let Some(data) = data_root {
            let data = std::fs::canonicalize(data)
                .map_err(|e| format!("cannot resolve data directory {}: {e}", data.display()))?;
            if root == data {
                return Err(format!(
                    "--copy-dir {} must not be the data directory",
                    root.display()
                ));
            }
            if root.starts_with(&data) {
                return Err(format!(
                    "--copy-dir {} must not be inside the data directory {}",
                    root.display(),
                    data.display()
                ));
            }
            if data.starts_with(&root) {
                return Err(format!(
                    "--copy-dir {} must not contain the data directory {}",
                    root.display(),
                    data.display()
                ));
            }
        }
        #[cfg(unix)]
        {
            let c = CString::new(root.as_os_str().as_encoded_bytes())
                .map_err(|_| "--copy-dir contains a NUL byte".to_string())?;
            // O_NOFOLLOW: the canonical path has no symlinks; re-checking
            // here closes the window where the operator's original path
            // is swapped between canonicalize and this open.
            let fd = unsafe {
                libc::open(
                    c.as_ptr(),
                    libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
                )
            };
            if fd < 0 {
                return Err(format!(
                    "--copy-dir {}: {}",
                    root.display(),
                    io::Error::last_os_error()
                ));
            }
            let dir_fd = unsafe { OwnedFd::from_raw_fd(fd) };
            // Verify the descriptor is still the directory we resolved.
            if !same_file(&dir_fd, &root) {
                return Err("--copy-dir changed while starting the server".to_string());
            }
            // F4: best-effort cleanup of temp files left behind by a
            // process killed mid COPY TO. Only entries whose name matches
            // this feature's exact temp-name pattern and that are regular
            // files are removed; nothing else is touched and symlinks are
            // never followed.
            sweep_stale_temps(&dir_fd);
            Ok(CopyDir {
                root,
                dir_fd,
                max_bytes,
            })
        }
        #[cfg(not(unix))]
        {
            let _ = max_bytes;
            Err("--copy-dir is only supported on Linux".to_string())
        }
    }

    /// Refuse a statement before any filesystem work when the operator
    /// did not enable server-side files. The message says how to enable.
    pub(crate) fn disabled_error() -> FileError {
        FileError::new(
            "42501",
            "server-side COPY files are disabled; restart the server with --copy-dir <dir> to enable them",
        )
    }

    /// Open a file for `COPY FROM`, returning its descriptor and size.
    #[cfg(unix)]
    pub(crate) fn open_read(&self, user_path: &str) -> Result<ReadFile, FileError> {
        let resolved = self.resolve_components(user_path)?;
        let name = cstring(&resolved.name)?;
        let fd = unsafe {
            libc::openat(
                resolved.parent_fd.as_raw_fd(),
                name.as_ptr(),
                libc::O_RDONLY | libc::O_NOFOLLOW | libc::O_CLOEXEC | libc::O_NONBLOCK,
                0,
            )
        };
        if fd < 0 {
            let e = io::Error::last_os_error();
            if e.raw_os_error() == Some(libc::ELOOP) {
                return Err(FileError::new(
                    "42501",
                    "COPY FROM refuses symlinks in the file path",
                ));
            }
            return Err(io_err("58000", "cannot open COPY FROM file", e));
        }
        let owned = unsafe { std::os::fd::OwnedFd::from_raw_fd(fd) };
        let st = fstat_fd(&owned).map_err(|e| io_err("58000", "cannot stat COPY FROM file", e))?;
        if st.st_mode & libc::S_IFMT != libc::S_IFREG {
            return Err(FileError::new(
                "42501",
                "COPY FROM requires a regular file (fifos, devices and directories are refused)",
            ));
        }
        // F3: confinement is by pathname only. A hardlink placed in the
        // copy-dir points at an inode whose content may live outside it
        // (the data dir, another user's drop box, ...), so refuse any
        // multi-linked file. Legit import files are single-linked.
        if st.st_nlink > 1 {
            return Err(FileError::new(
                "42501",
                "COPY FROM refuses a multi-linked file (hardlink); the copy directory must be on a filesystem the operator controls",
            ));
        }
        if st.st_size < 0 || (st.st_size as u64) > self.max_bytes {
            return Err(FileError::new(
                "54000",
                format!(
                    "COPY FROM file is larger than the --copy-file-max-bytes limit ({} bytes)",
                    self.max_bytes
                ),
            ));
        }
        Ok(ReadFile {
            file: unsafe { std::fs::File::from_raw_fd(owned.into_raw_fd()) },
            size: st.st_size as u64,
        })
    }

    /// Prepare a `COPY TO` file: a 0600 temporary file in the same
    /// directory. The target is published atomically by `commit`.
    #[cfg(unix)]
    pub(crate) fn prepare_write(
        &self,
        user_path: &str,
        overwrite: bool,
    ) -> Result<PendingWrite, FileError> {
        let resolved = self.resolve_components(user_path)?;
        let target = cstring(&resolved.name)?;
        // Reject an existing target up front so a normal COPY TO cannot
        // even write the temp bytes when the target is already there.
        if !overwrite {
            let mut st = std::mem::MaybeUninit::<libc::stat>::uninit();
            let r = unsafe {
                libc::fstatat(
                    resolved.parent_fd.as_raw_fd(),
                    target.as_ptr(),
                    st.as_mut_ptr(),
                    libc::AT_SYMLINK_NOFOLLOW,
                )
            };
            if r == 0 {
                return Err(FileError::new(
                    "42501",
                    format!(
                        "COPY TO target {} already exists; specify WITH (OVERWRITE) to replace it",
                        resolved.canonical.display()
                    ),
                ));
            }
            let e = io::Error::last_os_error();
            if e.raw_os_error() != Some(libc::ENOENT) {
                return Err(io_err("58000", "cannot inspect COPY TO target", e));
            }
        }
        let counter = NEXT_TEMP.fetch_add(1, Ordering::Relaxed);
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        for attempt in 0..8u32 {
            let temp = OsString::from(format!(
                ".esuyo-copy-{}-{}-{}-{attempt:03x}",
                std::process::id(),
                counter,
                nanos
            ));
            let temp_c = cstring(&temp)?;
            let fd = unsafe {
                libc::openat(
                    resolved.parent_fd.as_raw_fd(),
                    temp_c.as_ptr(),
                    libc::O_WRONLY
                        | libc::O_CREAT
                        | libc::O_EXCL
                        | libc::O_NOFOLLOW
                        | libc::O_CLOEXEC
                        | libc::O_NONBLOCK,
                    0o600,
                )
            };
            if fd < 0 {
                let e = io::Error::last_os_error();
                if e.raw_os_error() == Some(libc::EEXIST) {
                    continue;
                }
                return Err(io_err("58000", "cannot create COPY TO temporary file", e));
            }
            let owned = unsafe { std::os::fd::OwnedFd::from_raw_fd(fd) };
            let file = unsafe { std::fs::File::from_raw_fd(owned.into_raw_fd()) };
            return Ok(PendingWrite {
                dir_fd: resolved.parent_fd,
                temp_name: temp,
                target_name: resolved.name,
                target_path: resolved.canonical,
                file: Some(io::BufWriter::with_capacity(READ_BUF, file)),
                written: 0,
                max_bytes: self.max_bytes,
                overwrite,
                committed: false,
            });
        }
        Err(FileError::new(
            "58000",
            "cannot allocate a temporary name for COPY TO",
        ))
    }

    /// Walk a statement path from the root descriptor, one component at
    /// a time, refusing symlinks and `..` escapes. Returns the parent
    /// directory descriptor plus the final component (never opened here).
    #[cfg(unix)]
    fn resolve_components(&self, user_path: &str) -> Result<Resolved, FileError> {
        validate_user_path(user_path)?;
        let p = Path::new(user_path);
        let absolute = p.is_absolute();
        let mut dir_fd = if absolute {
            let c = cstring(&OsString::from("/"))?;
            let fd = unsafe {
                libc::open(
                    c.as_ptr(),
                    libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
                )
            };
            if fd < 0 {
                return Err(io_err("58000", "cannot open /", io::Error::last_os_error()));
            }
            unsafe { OwnedFd::from_raw_fd(fd) }
        } else {
            dup_fd(self.dir_fd.as_raw_fd())?
        };
        let mut stack: Vec<OsString> = if absolute {
            Vec::new()
        } else {
            self.root
                .components()
                .filter_map(|c| match c {
                    Component::Normal(n) => Some(n.to_os_string()),
                    _ => None,
                })
                .collect()
        };
        let base_depth = stack.len();
        let comps: Vec<Component<'_>> = p.components().collect();
        let mut final_name: Option<OsString> = None;
        for (idx, comp) in comps.iter().enumerate() {
            let is_last = idx + 1 == comps.len();
            match comp {
                Component::RootDir => {}
                Component::CurDir => {}
                Component::ParentDir => {
                    if !absolute && stack.len() <= base_depth {
                        return Err(FileError::new(
                            "42501",
                            "COPY file path escapes the configured --copy-dir",
                        ));
                    }
                    let c = cstring(&OsString::from(".."))?;
                    let fd = unsafe {
                        libc::openat(
                            dir_fd.as_raw_fd(),
                            c.as_ptr(),
                            libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
                            0,
                        )
                    };
                    if fd < 0 {
                        return Err(io_err(
                            "58000",
                            "cannot resolve COPY file path",
                            io::Error::last_os_error(),
                        ));
                    }
                    dir_fd = unsafe { OwnedFd::from_raw_fd(fd) };
                    stack.pop();
                }
                Component::Normal(name) => {
                    if name.as_encoded_bytes().len() > MAX_COMPONENT_BYTES {
                        return Err(FileError::new(
                            "22P02",
                            "COPY file path component is too long",
                        ));
                    }
                    if is_last {
                        final_name = Some(name.to_os_string());
                        stack.push(name.to_os_string());
                        break;
                    }
                    let c = cstring(&name.to_os_string())?;
                    let fd = unsafe {
                        libc::openat(
                            dir_fd.as_raw_fd(),
                            c.as_ptr(),
                            libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
                            0,
                        )
                    };
                    if fd < 0 {
                        let e = io::Error::last_os_error();
                        // O_DIRECTORY|O_NOFOLLOW yields ELOOP for a
                        // symlink opened as the final component, but
                        // ENOTDIR when a symlinked directory appears as
                        // an intermediate component. Confirm with a
                        // no-follow stat so both spellings refuse alike
                        // with the symlink SQLSTATE (42501).
                        if e.raw_os_error() == Some(libc::ELOOP)
                            || (e.raw_os_error() == Some(libc::ENOTDIR)
                                && is_symlink_at(dir_fd.as_raw_fd(), &c))
                        {
                            return Err(FileError::new(
                                "42501",
                                "COPY file path refuses symlinks (a path component is a symlink)",
                            ));
                        }
                        return Err(io_err("58000", "cannot resolve COPY file path", e));
                    }
                    dir_fd = unsafe { OwnedFd::from_raw_fd(fd) };
                    stack.push(name.to_os_string());
                }
                Component::Prefix(_) => {
                    return Err(FileError::new("22P02", "invalid COPY file path"));
                }
            }
        }
        let name = match final_name {
            Some(n) => n,
            None => return Err(FileError::new("22P02", "COPY file path must name a file")),
        };
        let mut canonical = PathBuf::from("/");
        for part in &stack {
            canonical.push(part);
        }
        if !within_root(&canonical, &self.root) {
            return Err(FileError::new(
                "42501",
                format!(
                    "COPY file path resolves outside the configured --copy-dir ({})",
                    self.root.display()
                ),
            ));
        }
        Ok(Resolved {
            parent_fd: dir_fd,
            name,
            canonical,
        })
    }

    #[cfg(not(unix))]
    pub(crate) fn open_read(&self, _user_path: &str) -> Result<ReadFile, FileError> {
        Err(FileError::new(
            "0A000",
            "server-side COPY files are only supported on Linux",
        ))
    }

    #[cfg(not(unix))]
    pub(crate) fn prepare_write(
        &self,
        _user_path: &str,
        _overwrite: bool,
    ) -> Result<PendingWrite, FileError> {
        Err(FileError::new(
            "0A000",
            "server-side COPY files are only supported on Linux",
        ))
    }
}

#[cfg(unix)]
static NEXT_TEMP: AtomicU64 = AtomicU64::new(0);

#[cfg(unix)]
struct Resolved {
    /// Descriptor of the directory holding the final component.
    parent_fd: std::os::fd::OwnedFd,
    name: OsString,
    canonical: PathBuf,
}

/// A `COPY FROM` file: an ordinary descriptor plus its fstat size. The
/// pg layer streams it with a large buffered reader into the same
/// incremental parser used by `COPY FROM STDIN`.
pub(crate) struct ReadFile {
    pub(crate) file: std::fs::File,
    pub(crate) size: u64,
}

/// A `COPY TO` temporary file, published atomically on `commit`.
pub(crate) struct PendingWrite {
    #[cfg(unix)]
    dir_fd: std::os::fd::OwnedFd,
    #[cfg(unix)]
    temp_name: OsString,
    #[cfg(unix)]
    target_name: OsString,
    target_path: PathBuf,
    file: Option<io::BufWriter<std::fs::File>>,
    written: u64,
    max_bytes: u64,
    overwrite: bool,
    committed: bool,
}

impl io::Write for PendingWrite {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let n = self
            .file
            .as_mut()
            .expect("temp file still open")
            .write(buf)?;
        self.written += n as u64;
        if self.written > self.max_bytes {
            return Err(io::Error::other(format!(
                "COPY TO output exceeds the --copy-file-max-bytes limit ({} bytes)",
                self.max_bytes
            )));
        }
        Ok(n)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.file.as_mut().expect("temp file still open").flush()
    }
}

impl PendingWrite {
    /// Flush, fsync, close, then atomically publish. On any failure the
    /// temporary file is unlinked and the target is left untouched.
    #[cfg(unix)]
    pub(crate) fn commit(&mut self) -> Result<u64, FileError> {
        if let Some(bw) = self.file.take() {
            let f = bw.into_inner().map_err(|e| {
                io_err(
                    "58000",
                    "cannot flush COPY TO temporary file",
                    e.into_error(),
                )
            })?;
            f.sync_all()
                .map_err(|e| io_err("58000", "cannot sync COPY TO temporary file", e))?;
            drop(f);
        }
        let temp = cstring(&self.temp_name)?;
        let target = cstring(&self.target_name)?;
        let dir = self.dir_fd.as_raw_fd();
        let rename_err = if self.overwrite {
            // Atomic replacement, explicitly requested by the statement.
            let r = unsafe { libc::renameat(dir, temp.as_ptr(), dir, target.as_ptr()) };
            if r == 0 {
                Ok(())
            } else {
                Err(io::Error::last_os_error())
            }
        } else {
            // RENAME_NOREPLACE is an atomic "create, never replace".
            let r = unsafe {
                libc::renameat2(
                    dir,
                    temp.as_ptr(),
                    dir,
                    target.as_ptr(),
                    libc::RENAME_NOREPLACE,
                )
            };
            if r == 0 {
                Ok(())
            } else {
                let e = io::Error::last_os_error();
                match e.raw_os_error() {
                    // Older kernels: linkat fails with EEXIST instead of
                    // silently replacing, then we remove the temp name.
                    Some(libc::ENOSYS) | Some(libc::EINVAL) => {
                        let l =
                            unsafe { libc::linkat(dir, temp.as_ptr(), dir, target.as_ptr(), 0) };
                        if l == 0 {
                            unsafe { libc::unlinkat(dir, temp.as_ptr(), 0) };
                            Ok(())
                        } else {
                            Err(io::Error::last_os_error())
                        }
                    }
                    _ => Err(e),
                }
            }
        };
        match rename_err {
            Ok(()) => {
                self.committed = true;
                // Persist the directory entry as well as the file data.
                unsafe { libc::fsync(self.dir_fd.as_raw_fd()) };
                Ok(self.written)
            }
            Err(e) => {
                self.abort_temp();
                Err(FileError::new(
                    "58000",
                    format!(
                        "cannot publish COPY TO file {}: {e}",
                        self.target_path.display()
                    ),
                ))
            }
        }
    }

    fn abort_temp(&self) {
        #[cfg(unix)]
        {
            if let Ok(c) = cstring(&self.temp_name) {
                unsafe {
                    libc::unlinkat(self.dir_fd.as_raw_fd(), c.as_ptr(), 0);
                }
            }
        }
    }

    #[cfg(not(unix))]
    pub(crate) fn commit(&mut self) -> Result<u64, FileError> {
        Err(FileError::new(
            "0A000",
            "server-side COPY files are only supported on Linux",
        ))
    }
}

impl Drop for PendingWrite {
    fn drop(&mut self) {
        if !self.committed {
            self.abort_temp();
        }
    }
}

// ---------------------------------------------------------------------------
// helpers (unix)
// ---------------------------------------------------------------------------

#[cfg(unix)]
fn cstring(name: &OsString) -> Result<CString, FileError> {
    CString::new(name.as_encoded_bytes())
        .map_err(|_| FileError::new("22P02", "NUL byte in COPY file path"))
}

#[cfg(unix)]
fn dup_fd(fd: i32) -> Result<std::os::fd::OwnedFd, FileError> {
    let n = unsafe { libc::dup(fd) };
    if n < 0 {
        return Err(io_err(
            "58000",
            "cannot dup copy directory",
            io::Error::last_os_error(),
        ));
    }
    Ok(unsafe { std::os::fd::OwnedFd::from_raw_fd(n) })
}

#[cfg(unix)]
fn fstat_fd(fd: &std::os::fd::OwnedFd) -> io::Result<libc::stat> {
    let mut st = std::mem::MaybeUninit::<libc::stat>::uninit();
    let r = unsafe { libc::fstat(fd.as_raw_fd(), st.as_mut_ptr()) };
    if r < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(unsafe { st.assume_init() })
    }
}

#[cfg(unix)]
fn same_file(fd: &std::os::fd::OwnedFd, path: &Path) -> bool {
    match (fstat_fd(fd), std::fs::metadata(path)) {
        (Ok(a), Ok(b)) => {
            use std::os::unix::fs::MetadataExt;
            a.st_dev == b.dev() && a.st_ino == b.ino()
        }
        _ => false,
    }
}

/// True when `name` is a symlink in `dir_fd`, checked without following it.
#[cfg(unix)]
fn is_symlink_at(dir_fd: i32, name: &std::ffi::CStr) -> bool {
    let mut st = std::mem::MaybeUninit::<libc::stat>::uninit();
    let r = unsafe {
        libc::fstatat(
            dir_fd,
            name.as_ptr(),
            st.as_mut_ptr(),
            libc::AT_SYMLINK_NOFOLLOW,
        )
    };
    r == 0 && unsafe { st.assume_init() }.st_mode & libc::S_IFMT == libc::S_IFLNK
}

/// The exact name pattern of this feature's COPY TO temp files:
/// `.esuyo-copy-<pid>-<counter>-<nanos>-<attempt:03x>`, where the first
/// three fields are non-empty decimal numbers and the last is exactly
/// three lowercase hex digits. Anything else is never swept.
#[cfg(unix)]
fn is_stale_temp_name(name: &[u8]) -> bool {
    const PREFIX: &[u8] = b".esuyo-copy-";
    let Some(rest) = name.strip_prefix(PREFIX) else {
        return false;
    };
    let fields: Vec<&[u8]> = rest.split(|b| *b == b'-').collect();
    if fields.len() != 4 {
        return false;
    }
    let decimal = |f: &[u8]| !f.is_empty() && f.iter().all(u8::is_ascii_digit);
    decimal(fields[0])
        && decimal(fields[1])
        && decimal(fields[2])
        && fields[3].len() == 3
        && fields[3]
            .iter()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(b))
}

/// Best-effort startup sweep of leftover COPY TO temp files. Everything is
/// done through the pinned directory descriptor: a duplicate is handed to
/// `fdopendir` so the server's own handle survives. Only exact-pattern
/// regular files are unlinked; a symlink with a matching name is never
/// followed (checked with `AT_SYMLINK_NOFOLLOW`) and is left alone, and
/// `unlinkat` removes only the entry in this directory.
#[cfg(unix)]
fn sweep_stale_temps(dir_fd: &std::os::fd::OwnedFd) {
    let owned = match dup_fd(dir_fd.as_raw_fd()) {
        Ok(f) => f,
        Err(_) => return,
    };
    let raw = owned.into_raw_fd();
    let d = unsafe { libc::fdopendir(raw) };
    if d.is_null() {
        unsafe { libc::close(raw) };
        return;
    }
    loop {
        let ent = unsafe { libc::readdir(d) };
        if ent.is_null() {
            break;
        }
        let name = unsafe { std::ffi::CStr::from_ptr((*ent).d_name.as_ptr()) };
        if !is_stale_temp_name(name.to_bytes()) {
            continue;
        }
        let mut st = std::mem::MaybeUninit::<libc::stat>::uninit();
        let r = unsafe {
            libc::fstatat(
                dir_fd.as_raw_fd(),
                name.as_ptr(),
                st.as_mut_ptr(),
                libc::AT_SYMLINK_NOFOLLOW,
            )
        };
        if r != 0 || unsafe { st.assume_init() }.st_mode & libc::S_IFMT != libc::S_IFREG {
            continue;
        }
        unsafe {
            libc::unlinkat(dir_fd.as_raw_fd(), name.as_ptr(), 0);
        }
    }
    unsafe {
        libc::closedir(d);
    }
}

fn within_root(path: &Path, root: &Path) -> bool {
    path == root || path.starts_with(root)
}

/// Reject NUL bytes, control characters, non-UTF-8 and absurd lengths
/// before making any filesystem call. `user_path` is a Rust `&str`, so it
/// is already valid UTF-8; we still reject byte patterns that could be
/// used to smuggle a path past an operator's expectations.
fn validate_user_path(s: &str) -> Result<(), FileError> {
    if s.is_empty() {
        return Err(FileError::new("22P02", "empty COPY file path"));
    }
    if s.len() > MAX_PATH_BYTES {
        return Err(FileError::new("22P02", "COPY file path is too long"));
    }
    if s.as_bytes().contains(&0) {
        return Err(FileError::new("22P02", "NUL byte in COPY file path"));
    }
    if s.as_bytes().iter().any(|b| *b < 0x20 || *b == 0x7f) {
        return Err(FileError::new(
            "22P02",
            "control character in COPY file path",
        ));
    }
    Ok(())
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[test]
    fn rejects_bad_paths_before_io() {
        for p in ["", "a\0b", "a\nb", &"x".repeat(MAX_PATH_BYTES + 1)] {
            assert!(validate_user_path(p).is_err(), "accepted {p:?}");
        }
        assert!(validate_user_path("sub/x.csv").is_ok());
        assert!(validate_user_path("/abs/x.csv").is_ok());
    }

    #[test]
    fn containment_is_prefix_on_components() {
        let root = PathBuf::from("/srv/copy");
        assert!(within_root(Path::new("/srv/copy/a.csv"), &root));
        assert!(within_root(Path::new("/srv/copy"), &root));
        assert!(!within_root(Path::new("/srv/copy2/a.csv"), &root));
        assert!(!within_root(Path::new("/srv/other/a.csv"), &root));
    }

    #[test]
    fn stale_temp_pattern_matches_only_this_features_names() {
        // Exact names produced by prepare_write (all four fields).
        for ok in [
            ".esuyo-copy-123-4-1797326749389607252-000",
            ".esuyo-copy-1-0-0-00a",
            ".esuyo-copy-99999-18446744073709551615-42-0ff",
        ] {
            assert!(is_stale_temp_name(ok.as_bytes()), "rejected {ok:?}");
        }
        // Anything else must never be swept: wrong prefix, missing or
        // extra fields, non-decimal ids, wrong attempt width / case,
        // ordinary data files, and names that merely start similarly.
        for bad in [
            "data.csv",
            ".esuyo-copy-123-4-179-000.bak",
            ".esuyo-copy-123-4-179-00",
            ".esuyo-copy-123-4-179-0000",
            ".esuyo-copy-123-4-179-ABC",
            ".esuyo-copy-123-4-179-00g",
            ".esuyo-copy-abc-4-179-000",
            ".esuyo-copy-123--179-000",
            ".esuyo-copy-123-4--000",
            ".esuyo-copy-123-4-179",
            ".esuyo-copy-123-4-179-extra-000",
            ".esuyo-copy-1-2-3-000 ",
            ".esuyo-temp-123-4-179-000",
            "esuyo-copy-123-4-179-000",
        ] {
            assert!(!is_stale_temp_name(bad.as_bytes()), "accepted {bad:?}");
        }
    }
}
