#[cfg(feature = "host")]
use std::env;
#[cfg(feature = "host")]
use std::ffi::OsStr;
#[cfg(feature = "host")]
use std::fs;
#[cfg(feature = "host")]
use std::io;
#[cfg(feature = "host")]
use std::io::ErrorKind;
#[cfg(feature = "host")]
use std::path;

#[cfg(feature = "host")]
use rustix::process::geteuid;

#[cfg(all(unix, feature = "host"))]
use crate::base_verdict::{
    BaseVerdict, CLIENT_FORBIDDEN_MODE, Caller, DAEMON_FORBIDDEN_MODE, Inode, base_verdict,
};
#[cfg(all(unix, feature = "host"))]
use crate::runtime_base_check::RuntimeBaseCheck;
/// The per-mesh folder name — the first 16 characters of the mesh
/// identifier. The stem of every per-mesh file (socket / log / state), so it
/// lives here rather than in any one module. See [`mesh_runtime_dir`].
///
/// An id is URL-safe Base64, so the stem is ASCII letters, digits, `-` and `_`,
/// and needs no escaping before it lands in a path. It starts with `A`, so it
/// reads as no flag.
///
/// # Examples
///
/// The same mesh id always gives the same prefix.
///
/// ```
/// use habilis_network_util::mesh_prefix;
///
/// assert_eq!(mesh_prefix("abc"), mesh_prefix("abc"));
/// ```
#[must_use]
pub fn mesh_prefix(mesh_id: &str) -> String {
    mesh_id.chars().take(16).collect()
}

/// Environment variable name that overrides [`runtime_base`] for `product`.
///
/// Maps `product` to uppercase ASCII snake case with a `_RUNTIME_DIR` suffix
/// (for example, `"agent-gossip"` -> `"AGENT_GOSSIP_RUNTIME_DIR"`).
///
/// # Examples
///
/// The product name maps to an uppercase snake-case environment variable name.
///
/// ```
/// use habilis_network_util::runtime_base_env_var;
///
/// assert_eq!(runtime_base_env_var("agent-gossip"), "AGENT_GOSSIP_RUNTIME_DIR");
/// ```
#[must_use]
#[cfg(feature = "host")]
pub fn runtime_base_env_var(product: &str) -> String {
    let prefix: String = product
        .chars()
        .map(|character| {
            if character.is_ascii_alphanumeric() {
                character.to_ascii_uppercase()
            } else {
                '_'
            }
        })
        .collect();
    format!("{prefix}_RUNTIME_DIR")
}

/// Resolve the runtime base for `product`, honouring an explicit absolute
/// override directory when supplied and falling back to `/tmp/<product>-<uid>`.
#[must_use]
#[cfg(feature = "host")]
pub(crate) fn runtime_base_with(product: &str, override_dir: Option<&OsStr>) -> path::PathBuf {
    if let Some(raw) = override_dir
        && !raw.is_empty()
    {
        let candidate = path::Path::new(raw);
        if candidate.is_absolute() {
            return lexical(candidate);
        }
    }
    path::PathBuf::from(format!("/tmp/{product}-{}", current_uid()))
}

/// `path` without a trailing separator or a `.` part, and without resolving any
/// link. The OS follows a link that a path ends in `/` or `/.`, so `lstat` of
/// `link/` describes the folder it points to and a check would take that for
/// the base itself. Built from the components, the path names the link.
#[cfg(feature = "host")]
fn lexical(path: &path::Path) -> path::PathBuf {
    path.components().collect()
}

/// The refusal of a base with a `..` part, which can cross a link and which is
/// not normalised away.
#[cfg(feature = "host")]
fn climbs(base: &path::Path) -> io::Error {
    io::Error::new(
        ErrorKind::InvalidInput,
        format!(
            "runtime dir {} has a `..` part: write the path without it",
            base.display()
        ),
    )
}

/// Whether `base` has a `..` part.
#[cfg(feature = "host")]
fn has_parent_part(base: &path::Path) -> bool {
    base.components()
        .any(|part| part == path::Component::ParentDir)
}

/// The per-user runtime base for `product` — every per-mesh folder lives under
/// it. Consumers call this **once** and pass the resulting base down; nothing
/// below re-derives it.
///
/// A single world-traversable base would let any *other* local user enumerate
/// meshes and read the (world-readable) per-member log files. Scoping the base
/// to the user's id — and creating it `0700` (see [`ensure_runtime_base`]) —
/// closes that cross-user exposure.
///
/// `product` is the consumer's name, supplied rather than assumed: the engine
/// is embedded by more than one binary and must not claim a path under any
/// single one's name. It is a **parameter, not a registered global**, precisely
/// because of the determinism requirement below — a global set on some entry
/// paths and missed on others would relocate the base for exactly the callers
/// that must agree, and do it silently.
///
/// By default the path is a **fixed function of the uid alone**
/// (`/tmp/<product>-<uid>`), not of `$XDG_RUNTIME_DIR` (which varies across
/// interactive shells, cron, and `sudo`). Operators or isolated installs may
/// override it explicitly by setting [`runtime_base_env_var`] (for example
/// `AGENT_GOSSIP_RUNTIME_DIR`) to an absolute path; empty or relative values
/// are ignored so the returned base is always absolute.
///
/// # Examples
///
/// The runtime base for a product is an absolute path.
///
/// ```
/// use habilis_network_util::runtime_base;
///
/// assert!(runtime_base("chat").is_absolute());
/// ```
#[must_use]
#[cfg(feature = "host")]
pub fn runtime_base(product: &str) -> path::PathBuf {
    let override_dir = env::var_os(runtime_base_env_var(product));
    runtime_base_with(product, override_dir.as_deref())
}

/// This process's effective user id — the id a newly created file/dir is
/// *owned by*, so the id [`ensure_runtime_base`] must validate against (a
/// `getuid`/`geteuid` split under a setuid wrapper would otherwise reject a
/// base we just created ourselves).
#[cfg(feature = "host")]
fn current_uid() -> u32 {
    geteuid().as_raw()
}

/// Ensure `base` (from [`runtime_base`]) exists as a private (`0700`) directory
/// this user owns, tightening or rejecting a hostile pre-created one. Idempotent and
/// **run on every call, never cached** — a cached success would let a base
/// deleted mid-run (the OS `/tmp` reaper) silently reappear at `0755`.
///
/// Every writer that creates a file under the base must call this (directly, or
/// via [`ensure_mesh_runtime_dir`] / [`ensure_parent_private`]) **and honour
/// its error** first: skipping it lets an attacker who pre-creates the base as a
/// symlink redirect a `0600` state file (which carries the mesh id + an app bearer
/// token) into an attacker-readable location. Callers whose target may be a
/// `--state-file` / `--log-dir` override (outside the base) should go through
/// [`ensure_parent_private`], which gates on [`is_under_runtime_base`].
///
/// # Errors
/// The base exists but is a symlink, is not a directory, or is owned by another
/// user (a squatting attempt — a clear message so the operator can remove it);
/// or the create / chmod syscalls fail. Fails *closed*: a failure here must
/// abort the write, never fall through to an unvalidated directory.
///
/// # Examples
///
/// It creates the directory on disk, so the doc test compiles it but does not run it.
///
/// ```no_run
/// use std::path::Path;
/// use habilis_network_util::ensure_runtime_base;
///
/// # fn demo(base: &Path) -> std::io::Result<()> {
/// ensure_runtime_base(base)?;
/// # Ok(())
/// # }
/// ```
#[cfg(feature = "host")]
pub fn ensure_runtime_base(base: &path::Path) -> io::Result<()> {
    use std::os::unix::fs::{DirBuilderExt as _, MetadataExt as _, PermissionsExt as _};

    // Every check below looks at the link itself, so a trailing `/` or `/.` is dropped.
    if has_parent_part(base) {
        return Err(climbs(base));
    }
    let base = lexical(base);
    let base = base.as_path();
    // Deliberately *not* cached: a long-running daemon writes on every heartbeat,
    // and the OS `/tmp` reaper (systemd-tmpfiles, macOS periodic) can delete the
    // base mid-run. Re-creating + re-validating every call — a handful of cheap
    // syscalls — is what keeps a reaped base from silently reappearing at the
    // umask default `0755` on the next write. Idempotent and concurrency-safe:
    // racing creates collapse to `AlreadyExists`, the checks are read-only.
    match fs::DirBuilder::new()
        .mode(0o700)
        .recursive(true)
        .create(base)
    {
        Ok(()) => {}
        Err(error) if error.kind() == ErrorKind::AlreadyExists => {}
        Err(error) => return Err(error),
    }
    // `symlink_metadata` does not follow a link, so a base swapped for a symlink
    // into a world-readable dir is rejected rather than trusted.
    let meta = fs::symlink_metadata(base)?;
    let mode = meta.permissions().mode();
    let inode = Inode {
        is_dir: meta.file_type().is_dir(),
        owner: meta.uid(),
        mode,
    };
    let daemon = Caller {
        uid: current_uid(),
        forbidden: DAEMON_FORBIDDEN_MODE,
    };
    match base_verdict(inode, daemon) {
        BaseVerdict::NotADirectory => Err(not_a_directory(base)),
        // A local user squatted our predictable /tmp path. We refuse to write
        // secrets into a dir we do not own; the operator must clear it.
        BaseVerdict::Squatted => Err(squatted(base)),
        BaseVerdict::BadMode => fs::set_permissions(base, fs::Permissions::from_mode(0o700)),
        BaseVerdict::Private => Ok(()),
    }
}

/// The refusal of a base that is not a directory, a link included. One text for
/// [`ensure_runtime_base`] and [`check_runtime_base`].
#[cfg(all(unix, feature = "host"))]
fn not_a_directory(base: &path::Path) -> io::Error {
    io::Error::new(
        ErrorKind::AlreadyExists,
        format!(
            "runtime dir {} is not a directory — remove it",
            base.display()
        ),
    )
}

/// The refusal of a base that another user owns. One text for
/// [`ensure_runtime_base`] and [`check_runtime_base`].
#[cfg(all(unix, feature = "host"))]
fn squatted(base: &path::Path) -> io::Error {
    io::Error::new(
        ErrorKind::PermissionDenied,
        format!(
            "runtime dir {} is owned by another user (squatted): point the runtime dir elsewhere with the program's runtime-dir variable (<PRODUCT>_RUNTIME_DIR, for example AGENT_GOSSIP_RUNTIME_DIR)",
            base.display()
        ),
    )
}

/// Check the base of a client before it reads or connects to anything under it.
///
/// The base is `/tmp/<product>-<uid>`, a path that another user can create
/// first. A client that does not check it can read a record, or reach an
/// endpoint, that the other user put there. It accepts the base when this user
/// owns a directory that no other user can write to, and refuses a link, a
/// file, a directory of another user, and a directory that group or other
/// users can write to.
///
/// The check only reads. A client must not repair a base: [`ensure_runtime_base`]
/// is the daemon's call, and it tightens a base to `0700`. The mode rule differs
/// for that reason. The daemon owns the base and tightens any group or other bit,
/// while a client only has to know that nobody else can plant a file in it, so
/// it accepts the `0755` that `create_dir_all` makes and refuses a write bit.
///
/// The result is a snapshot. It narrows the window between the check and the
/// use of a path under the base; it does not close it.
///
/// # Errors
/// The base could not be read for a reason other than its absence. A base that
/// is refused is not an error: it is [`RuntimeBaseCheck::Refused`].
///
/// # Examples
///
/// It reads the base on disk, so the doc test compiles it but does not run it.
///
/// ```no_run
/// use std::path::Path;
/// use habilis_network_util::{RuntimeBaseCheck, check_runtime_base};
///
/// # fn demo(base: &Path) -> std::io::Result<()> {
/// let private = matches!(check_runtime_base(base)?, RuntimeBaseCheck::Private);
/// # let _ = private;
/// # Ok(())
/// # }
/// ```
#[cfg(all(unix, feature = "host"))]
pub fn check_runtime_base(base: &path::Path) -> io::Result<RuntimeBaseCheck> {
    check_runtime_base_owned_by(base, current_uid())
}

/// [`check_runtime_base`] with the owner as a parameter, so that a test can
/// prove the owner check without a second account.
#[cfg(all(unix, feature = "host"))]
fn check_runtime_base_owned_by(base: &path::Path, uid: u32) -> io::Result<RuntimeBaseCheck> {
    use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _};

    // The OS follows a link written as `link/` or `link/.`, so the path is made
    // lexical first, and a `..` part, which can cross a link, is refused.
    if has_parent_part(base) {
        return Ok(RuntimeBaseCheck::Refused(climbs(base)));
    }
    let base = lexical(base);
    let base = base.as_path();
    // `symlink_metadata` does not follow a link, as in `ensure_runtime_base`.
    let meta = match fs::symlink_metadata(base) {
        Ok(meta) => meta,
        Err(error) if error.kind() == ErrorKind::NotFound => {
            return Ok(RuntimeBaseCheck::Absent);
        }
        Err(error) => return Err(error),
    };
    let mode = meta.permissions().mode();
    let inode = Inode {
        is_dir: meta.file_type().is_dir(),
        owner: meta.uid(),
        mode,
    };
    let client = Caller {
        uid,
        forbidden: CLIENT_FORBIDDEN_MODE,
    };
    let verdict = base_verdict(inode, client);
    Ok(match verdict {
        BaseVerdict::NotADirectory => RuntimeBaseCheck::Refused(not_a_directory(base)),
        BaseVerdict::Squatted => RuntimeBaseCheck::Refused(squatted(base)),
        BaseVerdict::BadMode => RuntimeBaseCheck::Refused(io::Error::new(
            ErrorKind::PermissionDenied,
            format!(
                "runtime dir {} can be written by other users (mode {:o}) — run `chmod go-w`, or remove it",
                base.display(),
                mode & 0o777
            ),
        )),
        BaseVerdict::Private => RuntimeBaseCheck::Private,
    })
}

/// Whether `path` is inside `base`. A `--state-file` / `--log-dir` override can
/// point outside the base and must not be gated on its validation.
///
/// # Examples
///
/// A path inside the runtime base is under it.
///
/// ```
/// use habilis_network_util::{is_under_runtime_base, mesh_runtime_dir, runtime_base};
///
/// let base = runtime_base("chat");
/// assert!(is_under_runtime_base(&base, &mesh_runtime_dir(&base, "abc")));
/// ```
#[must_use]
#[cfg(feature = "host")]
pub fn is_under_runtime_base(base: &path::Path, path: &path::Path) -> bool {
    path.starts_with(base)
}

/// The flags of an open that follows no link at the last part of its path: a link that took the path of a file of
/// the run makes the open fail, and the file that the link points to is not opened.
///
/// ```no_run
/// use std::fs::OpenOptions;
/// use std::os::unix::fs::OpenOptionsExt as _;
///
/// use habilis_network_util::no_link_flags;
///
/// # fn demo() -> std::io::Result<()> {
/// let log = OpenOptions::new().append(true).custom_flags(no_link_flags()).open("node.log")?;
/// # Ok(())
/// # }
/// ```
#[cfg(all(unix, feature = "host"))]
#[must_use]
pub fn no_link_flags() -> i32 {
    use rustix::fs::OFlags;
    i32::try_from(OFlags::NOFOLLOW.bits()).unwrap_or(0)
}

/// Opens `path` with `options` as a regular file: the open follows no link at the last part of the path
/// ([`no_link_flags`]) and does not wait. A FIFO with no reader fails the open, in place of a wait for a reader, and
/// any file that is not a regular file (a FIFO with a reader, a device, a socket) is refused. The file then waits
/// on a write again, as a regular file does.
///
/// ```no_run
/// use std::fs::OpenOptions;
///
/// use habilis_network_util::open_regular_file;
///
/// # fn demo() -> std::io::Result<()> {
/// let log = open_regular_file(OpenOptions::new().create(true).append(true), "node.log".as_ref())?;
/// # Ok(())
/// # }
/// ```
///
/// # Errors
/// The open fails, or `path` names a file that is not a regular file.
#[cfg(all(unix, feature = "host"))]
pub fn open_regular_file(options: &mut fs::OpenOptions, path: &path::Path) -> io::Result<fs::File> {
    use rustix::fs::{self as unix_fs, OFlags};
    use std::os::unix::fs::OpenOptionsExt as _;

    let flags = i32::try_from((OFlags::NOFOLLOW | OFlags::NONBLOCK).bits()).unwrap_or(0);
    let file = options.custom_flags(flags).open(path)?;
    if !file.metadata()?.is_file() {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            "the path names a file that is not a regular file",
        ));
    }
    let open_flags: OFlags = unix_fs::fcntl_getfl(&file)?;
    unix_fs::fcntl_setfl(&file, open_flags - OFlags::NONBLOCK)?;
    Ok(file)
}

/// Prepare the parent directory of a file about to be written at `path`, with
/// the fail-closed base policy in one place: when `path` is under `base`,
/// validate the private base first (aborting on a squat/symlink) so
/// `create_dir_all` never follows an attacker's redirect; when it is an override
/// outside the base, just create the parent. The single home for the "gate on
/// `is_under_runtime_base`, then ensure, then `create_dir_all`" sequence — the
/// token-bearing state file and the log sink both route through here so the
/// policy cannot drift between copies.
///
/// # Errors
/// [`ensure_runtime_base`] rejected the base, or the parent create failed.
/// `base` is `None` for a consumer that configured no runtime base at all —
/// there is then no protected directory to validate, only a parent to create.
///
/// # Examples
///
/// It creates directories on disk, so the doc test compiles it but does not run it.
///
/// ```no_run
/// use std::path::Path;
/// use habilis_network_util::ensure_parent_private;
///
/// # fn demo(base: &Path, path: &Path) -> std::io::Result<()> {
/// ensure_parent_private(Some(base), path)?;
/// # Ok(())
/// # }
/// ```
#[cfg(feature = "host")]
pub fn ensure_parent_private(base: Option<&path::Path>, path: &path::Path) -> io::Result<()> {
    use std::os::unix::fs::DirBuilderExt as _;
    if let Some(base) = base
        && is_under_runtime_base(base, path)
    {
        ensure_runtime_base(base)?;
    }
    if let Some(parent) = path.parent() {
        // Mode 0700 (not plain `create_dir_all`, which is 0755): closes the
        // narrow window where the reaper deletes the base between the ensure
        // above and this create, and keeps the per-mesh subdir private too.
        fs::DirBuilder::new()
            .mode(0o700)
            .recursive(true)
            .create(parent)?;
    }
    Ok(())
}

/// A mesh's runtime folder — `<base>/<mesh-prefix>/`. All of one mesh's
/// per-member files (`<nick>.tracing.log`, `<nick>.ipc.sock`,
/// `<nick>.state.json`) live here, so the socket, log, and state-file path
/// builders all derive from it. Pure — a path only; use
/// [`ensure_mesh_runtime_dir`] when about to *create* files under it.
///
/// # Examples
///
/// A mesh directory lies inside the runtime base.
///
/// ```
/// use habilis_network_util::{mesh_runtime_dir, runtime_base};
///
/// let base = runtime_base("chat");
/// assert!(mesh_runtime_dir(&base, "abc").starts_with(&base));
/// ```
#[must_use]
#[cfg(feature = "host")]
pub fn mesh_runtime_dir(base: &path::Path, mesh_id: &str) -> path::PathBuf {
    base.join(mesh_prefix(mesh_id))
}

/// The bytes of `sun_path` on this target, the closing NUL included: 104 on macOS, 108 on Linux.
/// A socket path can use at most one byte less.
#[cfg(all(unix, feature = "host"))]
pub const SOCKET_PATH_CAPACITY: usize =
    size_of::<libc::sockaddr_un>() - std::mem::offset_of!(libc::sockaddr_un, sun_path);

/// Validate the private base (fail closed on a squat/symlink), then create the
/// per-mesh subdir. The choke point for writers whose target is *always* under
/// the base — the socket bind, the blob spool, the `.recv` dir. (The state file
/// and log sink can take a `--state-file` / `--log-dir` override outside the
/// base, so they route through [`ensure_parent_private`] instead.)
///
/// # Errors
/// [`ensure_runtime_base`] rejected the base, or the subdir create failed.
///
/// # Examples
///
/// It creates the mesh directory on disk, so the doc test compiles it but does not run it.
///
/// ```no_run
/// use std::path::Path;
/// use habilis_network_util::ensure_mesh_runtime_dir;
///
/// # fn demo(base: &Path) -> std::io::Result<()> {
/// ensure_mesh_runtime_dir(base, "abc")?;
/// # Ok(())
/// # }
/// ```
#[cfg(feature = "host")]
pub fn ensure_mesh_runtime_dir(base: &path::Path, mesh_id: &str) -> io::Result<path::PathBuf> {
    use std::os::unix::fs::DirBuilderExt as _;
    ensure_runtime_base(base)?;
    let dir = mesh_runtime_dir(base, mesh_id);
    // 0700, and closes the reaper race (see `ensure_parent_private`).
    fs::DirBuilder::new()
        .mode(0o700)
        .recursive(true)
        .create(&dir)?;
    Ok(dir)
}

#[cfg(all(test, unix, feature = "host"))]
mod tests {
    use std::os::unix::fs as unix_fs;
    use std::os::unix::fs::PermissionsExt as _;
    use std::path::{Path, PathBuf};
    use std::{env, fs, io, process};

    use super::{
        RuntimeBaseCheck, check_runtime_base, check_runtime_base_owned_by, current_uid,
        ensure_runtime_base, open_regular_file, runtime_base_with,
    };

    // A regular file that the open took without a wait waits on a write again, as any regular file does.
    #[test]
    fn a_regular_file_opened_without_a_wait_waits_on_a_write_again() {
        use rustix::fs::{self as rustix_fs, OFlags};

        let root = TempRoot::new("regular-open");
        let path = root.0.join("node.log");
        let file = open_regular_file(fs::OpenOptions::new().create(true).write(true), &path)
            .expect("a regular file opens");
        let flags: OFlags = rustix_fs::fcntl_getfl(&file).expect("the flags of the file");
        assert!(
            !flags.contains(OFlags::NONBLOCK),
            "the open left O_NONBLOCK on the regular file: {flags:?}"
        );
    }

    /// A test folder under the temp dir, removed also when an assertion fails.
    struct TempRoot(PathBuf);

    impl TempRoot {
        fn new(tag: &str) -> Self {
            let root = env::temp_dir().join(format!("hn-base-check-{}-{tag}", process::id()));
            // A pid can come back, so a folder that an earlier run left goes first.
            let _ = fs::remove_dir_all(&root);
            fs::create_dir_all(&root).expect("create the test folder");
            Self(root)
        }
    }

    impl Drop for TempRoot {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    /// A folder at `path` with exactly `mode`, set and not left to the umask.
    fn folder_with_mode(path: &Path, mode: u32) {
        fs::create_dir(path).expect("make the folder");
        fs::set_permissions(path, fs::Permissions::from_mode(mode)).expect("set the mode");
    }

    /// The mode of `path`, without the file type bits.
    fn mode_of(path: &Path) -> u32 {
        fs::symlink_metadata(path)
            .expect("read the mode")
            .permissions()
            .mode()
            & 0o777
    }

    /// The kind of the refusal, or a panic that names what was found.
    fn refused(found: io::Result<RuntimeBaseCheck>) -> io::ErrorKind {
        match found.expect("the check reads the base") {
            RuntimeBaseCheck::Refused(error) => error.kind(),
            found @ (RuntimeBaseCheck::Private | RuntimeBaseCheck::Absent) => {
                panic!("expected a refusal, got {found:?}")
            }
        }
    }

    #[test]
    fn a_private_base_of_its_owner_is_private() {
        let _guard = ::habilis_network_test_tracing::init();
        let root = TempRoot::new("private");
        let base = root.0.join("base");
        folder_with_mode(&base, 0o700);
        assert!(
            matches!(check_runtime_base(&base), Ok(RuntimeBaseCheck::Private)),
            "a 0700 base of this user is private"
        );
    }

    #[test]
    fn a_base_that_only_others_can_read_is_private() {
        let _guard = ::habilis_network_test_tracing::init();
        let root = TempRoot::new("readable");
        let base = root.0.join("base");
        folder_with_mode(&base, 0o755);
        assert!(
            matches!(check_runtime_base(&base), Ok(RuntimeBaseCheck::Private)),
            "a 0755 base of this user is private: nobody else can write to it"
        );
        assert_eq!(mode_of(&base), 0o755, "the check changes no mode");
    }

    #[test]
    fn an_absent_base_is_absent_and_stays_absent() {
        let _guard = ::habilis_network_test_tracing::init();
        let root = TempRoot::new("absent");
        let base = root.0.join("base");
        assert!(
            matches!(check_runtime_base(&base), Ok(RuntimeBaseCheck::Absent)),
            "a base that does not exist is absent"
        );
        assert!(!base.exists(), "the check creates nothing");
    }

    #[test]
    fn a_link_and_a_file_are_refused() {
        let _guard = ::habilis_network_test_tracing::init();
        let root = TempRoot::new("link");
        let target = root.0.join("target");
        folder_with_mode(&target, 0o700);
        let link = root.0.join("link");
        unix_fs::symlink(&target, &link).expect("make the link");
        let file = root.0.join("file");
        fs::write(&file, b"").expect("make the file");
        assert_eq!(
            refused(check_runtime_base(&link)),
            io::ErrorKind::AlreadyExists,
            "a link to a private folder is refused"
        );
        assert_eq!(
            refused(check_runtime_base(&file)),
            io::ErrorKind::AlreadyExists,
            "a regular file is refused"
        );
    }

    #[test]
    fn a_base_that_group_or_others_can_write_is_refused() {
        let _guard = ::habilis_network_test_tracing::init();
        let root = TempRoot::new("writable");
        for (name, mode) in [("group", 0o775), ("others", 0o757), ("all", 0o777)] {
            let base = root.0.join(name);
            folder_with_mode(&base, mode);
            assert_eq!(
                refused(check_runtime_base(&base)),
                io::ErrorKind::PermissionDenied,
                "a base with mode {mode:o} is refused"
            );
            assert_eq!(mode_of(&base), mode, "the check changes no mode");
        }
    }

    #[test]
    fn a_base_of_another_owner_is_refused() {
        let _guard = ::habilis_network_test_tracing::init();
        let root = TempRoot::new("owner");
        let base = root.0.join("base");
        folder_with_mode(&base, 0o700);
        let uid = current_uid();
        assert!(
            matches!(
                check_runtime_base_owned_by(&base, uid),
                Ok(RuntimeBaseCheck::Private)
            ),
            "a private base of its owner is accepted"
        );
        assert_eq!(
            refused(check_runtime_base_owned_by(&base, uid.wrapping_add(1))),
            io::ErrorKind::PermissionDenied,
            "a base of another owner is refused"
        );
    }

    #[test]
    fn a_system_folder_of_root_is_refused_for_a_user() {
        let _guard = ::habilis_network_test_tracing::init();
        if current_uid() == 0 {
            return;
        }
        assert_eq!(
            refused(check_runtime_base(Path::new("/usr"))),
            io::ErrorKind::PermissionDenied,
            "/usr belongs to root, so it is refused for a user"
        );
    }

    /// `path` with a trailing separator, which the OS resolves through a link.
    fn with_trailing_slash(path: &Path) -> PathBuf {
        PathBuf::from(format!("{}/", path.display()))
    }

    /// A link and a real folder, both of this user at `0755`, in a new test folder.
    fn link_and_real(tag: &str) -> (TempRoot, PathBuf, PathBuf) {
        let root = TempRoot::new(tag);
        let real = root.0.join("real");
        folder_with_mode(&real, 0o755);
        let link = root.0.join("link");
        unix_fs::symlink(&real, &link).expect("make the link");
        (root, link, real)
    }

    #[test]
    fn a_link_is_refused_also_with_a_trailing_slash_or_dot() {
        let _guard = ::habilis_network_test_tracing::init();
        let (_root, link, _real) = link_and_real("link-forms");
        for (form, base) in [
            ("link", link.clone()),
            ("link/", with_trailing_slash(&link)),
            ("link/.", link.join(".")),
        ] {
            assert_eq!(
                refused(check_runtime_base(&base)),
                io::ErrorKind::AlreadyExists,
                "a link written as {form} is refused"
            );
        }
    }

    #[test]
    fn a_real_folder_is_private_also_with_a_trailing_slash_or_dot() {
        let _guard = ::habilis_network_test_tracing::init();
        let (_root, _link, real) = link_and_real("real-forms");
        for (form, base) in [
            ("real", real.clone()),
            ("real/", with_trailing_slash(&real)),
            ("real/.", real.join(".")),
        ] {
            assert!(
                matches!(check_runtime_base(&base), Ok(RuntimeBaseCheck::Private)),
                "a folder written as {form} is private"
            );
        }
    }

    #[test]
    fn the_daemon_refuses_a_link_with_a_trailing_slash_or_dot_and_leaves_its_target() {
        let _guard = ::habilis_network_test_tracing::init();
        let (_root, link, real) = link_and_real("ensure-forms");
        for (form, base) in [
            ("link/", with_trailing_slash(&link)),
            ("link/.", link.join(".")),
        ] {
            assert!(
                ensure_runtime_base(&base).is_err(),
                "a link written as {form} is refused"
            );
            assert_eq!(mode_of(&real), 0o755, "{form}: the target keeps its mode");
        }
    }

    #[test]
    fn a_base_with_a_parent_part_is_refused_by_both_checks() {
        let _guard = ::habilis_network_test_tracing::init();
        let (_root, link, real) = link_and_real("parent-part");
        let climbing = link.join("..").join("real");
        assert_eq!(
            refused(check_runtime_base(&climbing)),
            io::ErrorKind::InvalidInput,
            "a base with .. is refused by the client check"
        );
        assert_eq!(
            ensure_runtime_base(&climbing)
                .expect_err("a base with .. is refused by the daemon")
                .kind(),
            io::ErrorKind::InvalidInput,
            "the daemon names the same reason"
        );
        assert_eq!(mode_of(&real), 0o755, "the refusal changes no mode");
    }

    #[test]
    fn an_override_loses_its_trailing_separator() {
        let _guard = ::habilis_network_test_tracing::init();
        for (given, expected) in [
            ("/run/hn/link/", "/run/hn/link"),
            ("/run/hn/link/.", "/run/hn/link"),
            ("/run/hn/link", "/run/hn/link"),
        ] {
            assert_eq!(
                runtime_base_with("chat", Some(given.as_ref())).as_os_str(),
                expected,
                "{given} is kept as {expected}"
            );
        }
    }
}
