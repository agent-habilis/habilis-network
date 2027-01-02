//! The registry of the daemons of a runtime base: one lock file for each mesh and nickname, in the folder
//! `<runtime base>/locks`. A daemon takes the lock of its file for its whole run and writes a
//! [`DaemonRecord`] into it. The files stay when the daemons end, so the registry holds one small file
//! for each mesh and nickname that was used, until the runtime base goes.
//!
//! A reader lists the files with [`registry`] and reads a record with [`read_record`], which take no
//! lock; [`DaemonRecord::state`] says from the pid and the start whether the daemon runs. The lock has one
//! mode, exclusive, and two holders: the daemon that runs, for its whole run, and a caller that waits for the
//! end of a daemon with [`wait_daemon_lock`] and drops the [`FreeGuard`] at once. No function here creates or
//! removes a file. [`registry`] checks the runtime base first, so a folder that another user made or can write
//! to is not read.

mod daemon_record;
mod daemon_state;
mod free_guard;

use std::fs::{self, File, OpenOptions};
use std::path::{Path, PathBuf};
use std::time::Duration;
use std::{io, thread};

pub use daemon_record::DaemonRecord;
pub use daemon_state::DaemonState;
pub use free_guard::FreeGuard;

use crate::protocol::{MeshId, Nickname};
use crate::util;
use habilis_network_util::{RuntimeBaseCheck, check_runtime_base};

/// The folder of the lock files, under the runtime base.
const LOCKS_FOLDER: &str = "locks";
/// The most that is read of a lock file: a record is under 1 kB, and a wrong file is not read into memory.
const RECORD_LIMIT: u64 = 64 * 1024;

/// The lock file of the daemon of `nickname` on `mesh`: `<runtime base>/locks/<mesh stem>-<nickname stem>.lock`.
/// A stem is the [`FileStem`](util::FileStem) of the mesh id or of the nickname.
///
/// # Examples
///
/// The lock file is in the locks folder of the runtime base.
///
/// ```
/// use std::path::Path;
/// use habilis_network::protocol::{MeshId, Nickname};
/// use habilis_network::runtime::daemon_lock_path;
///
/// # fn demo(mesh: &MeshId, nickname: &Nickname) {
/// let path = daemon_lock_path(Path::new("/tmp/base"), mesh, nickname);
/// assert!(path.starts_with("/tmp/base/locks"));
/// # }
/// ```
#[must_use]
pub fn daemon_lock_path(base: &Path, mesh: &MeshId, nickname: &Nickname) -> PathBuf {
    let folder = util::FileStem::of_mesh(mesh.as_str());
    let member = util::FileStem::of_nickname(nickname.as_str());
    base.join(LOCKS_FOLDER)
        .join(format!("{folder}-{member}.lock"))
}

/// The lock files of the runtime base: the regular files of `<runtime base>/locks`, in no fixed order. A link or a
/// folder is not listed, and a base with no locks folder has no lock files. The listing reads the folder as the
/// caller goes on, and an entry that cannot be read is an error item.
///
/// The base is checked first with [`check_runtime_base`]: a base that is absent has no lock files, and a
/// base that is a link, is not a folder, belongs to another user, or can be written to by group or others is
/// refused, because another user could have planted the lock files in it. The `locks` folder itself is not checked:
/// inside a private base only the user can make it.
///
/// # Errors
/// The base is refused ([`io::ErrorKind::PermissionDenied`], or [`io::ErrorKind::AlreadyExists`] for a link or a
/// file), or the locks folder cannot be opened.
pub fn registry(base: &Path) -> io::Result<impl Iterator<Item = io::Result<PathBuf>>> {
    let entries = match check_runtime_base(base).map_err(|error| refuse(base, error))? {
        RuntimeBaseCheck::Private => match fs::read_dir(base.join(LOCKS_FOLDER)) {
            Ok(entries) => Some(entries),
            Err(error) if error.kind() == io::ErrorKind::NotFound => None,
            Err(error) => return Err(error),
        },
        RuntimeBaseCheck::Absent => None,
        RuntimeBaseCheck::Refused(error) => return Err(refuse(base, error)),
        // The enum is `non_exhaustive`: a result this code does not know is refused, not trusted.
        _ => {
            return Err(refuse(
                base,
                io::Error::other("the runtime base check gave an unknown result"),
            ));
        }
    };
    Ok(entries.into_iter().flatten().filter_map(lock_file_of))
}

/// Log that the base is not trusted, so that a refused base never fails silently, and hand the error back. The
/// refusal of the check and a failure of the check itself are told the same way.
fn refuse(base: &Path, error: io::Error) -> io::Error {
    tracing::warn!(
        target: "habilis_network::lifecycle",
        base = %base.display(),
        %error,
        "the runtime base is refused; its lock files are not listed"
    );
    error
}

/// The path of a regular file among the entries of the locks folder. The type of a directory entry does not follow
/// a link, so a link is not a lock file.
fn lock_file_of(entry: io::Result<fs::DirEntry>) -> Option<io::Result<PathBuf>> {
    let entry = match entry {
        Ok(entry) => entry,
        Err(error) => return Some(Err(error)),
    };
    match entry.file_type() {
        Ok(kind) if kind.is_file() => Some(Ok(entry.path())),
        Ok(_) => None,
        Err(error) => Some(Err(error)),
    }
}

/// The record in the lock file `lock_path`, read with no lock. `None` for an empty or a cut line: the
/// daemon has taken the lock and has not written its record yet, or the daemon ended and cut it. The record of a
/// daemon that died stays in the file, so check [`DaemonRecord::state`].
///
/// The caller checks the base first: a path from [`registry`] is checked, and any other path is not.
///
/// # Errors
/// The file cannot be read. A file that does not exist is [`io::ErrorKind::NotFound`]: no such member.
pub fn read_record(lock_path: &Path) -> io::Result<Option<DaemonRecord>> {
    record_in(&File::open(lock_path)?)
}

/// The record in the open lock `file`, read from its start; the position of the file does not move.
///
/// # Errors
/// The file cannot be read.
pub(crate) fn record_in(file: &File) -> io::Result<Option<DaemonRecord>> {
    use std::os::unix::fs::FileExt as _;
    record_read_by(|part, offset| file.read_at(part, offset))
}

/// The record in the bytes that `read_at` gives, read from offset 0 up to [`RECORD_LIMIT`]. A read that a signal
/// interrupts is tried again.
fn record_read_by(
    mut read_at: impl FnMut(&mut [u8], u64) -> io::Result<usize>,
) -> io::Result<Option<DaemonRecord>> {
    // A record is some 200 bytes: one read of this buffer gets it, and a longer one takes more reads.
    let mut part = [0u8; 512];
    let mut bytes: Vec<u8> = Vec::new();
    let mut offset: u64 = 0;
    while offset < RECORD_LIMIT {
        let count = match read_at(&mut part, offset) {
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            read => read?,
        };
        if count == 0 {
            break;
        }
        bytes.extend_from_slice(&part[..count]);
        offset = offset.saturating_add(u64::try_from(count).unwrap_or(u64::MAX));
    }
    bytes.truncate(usize::try_from(RECORD_LIMIT).unwrap_or(usize::MAX));
    let text = String::from_utf8(bytes)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
    Ok(DaemonRecord::parse(&text))
}

/// Take the lock of `lock_path`, and wait for the daemon that holds it to end: the call returns when the daemon is
/// gone, which is when it has removed its files. The wait has no time limit inside it, so the caller sets one, and
/// it blocks the thread that calls it. Drop the guard at once: a daemon that starts for the member while the guard
/// lives is refused.
///
/// The caller checks the base first: a path from [`registry`] is checked, and any other path is not.
///
/// # Errors
/// The file cannot be opened or locked. A file that does not exist is [`io::ErrorKind::NotFound`].
pub fn wait_daemon_lock(lock_path: &Path) -> io::Result<FreeGuard> {
    wait_on_opened(open_existing(lock_path)?, lock_path)
}

/// [`wait_daemon_lock`] on `file`, which the caller opened at `lock_path`. A run makes its lock file again when a
/// cleaner of old temp files deletes it, and lets go of the old file: the lock of a file that the path no longer names
/// is no end of the daemon, so the wait goes on with the file at the path.
///
/// A path that names no file ends the wait only when the record in the held file names no live process. The end of
/// a run cuts its record, and the record of a daemon that died names a process that is gone. A record that names a
/// live process is a run that let go of this file for a new one, and a cleaner deleted the new one too: the run makes
/// its file again at the path, or ends. An in-process run that ends while its file is not at the path leaves the
/// record of the old file, and the wait then goes on until the process ends, so the caller's time limit ends it.
///
/// # Errors
/// As [`wait_daemon_lock`], and a record that cannot be read.
pub(crate) fn wait_on_opened(file: File, lock_path: &Path) -> io::Result<FreeGuard> {
    use std::os::unix::fs::MetadataExt as _;
    let mut file = file;
    loop {
        file.lock()?;
        let held = file.metadata()?;
        match fs::metadata(lock_path) {
            Ok(named) if (named.dev(), named.ino()) != (held.dev(), held.ino()) => {
                drop(file.unlock());
                file = open_existing(lock_path)?;
            }
            Err(error) if error.kind() != io::ErrorKind::NotFound => return Err(error),
            Err(_) if names_live_process(&file)? => thread::sleep(MISSING_PATH_POLL),
            Ok(_) | Err(_) => return Ok(FreeGuard::new(file)),
        }
    }
}

/// How long a wait sleeps before it looks at a path that named no file again.
const MISSING_PATH_POLL: Duration = Duration::from_millis(20);

/// Whether the record in the lock file `file` names a live process.
fn names_live_process(file: &File) -> io::Result<bool> {
    let record: Option<DaemonRecord> = record_in(file)?;
    Ok(record.is_some_and(|line| matches!(line.state(), DaemonState::Live)))
}

/// The lock file as it is, read only: a missing file is no member, and none is made.
pub(crate) fn open_existing(lock_path: &Path) -> io::Result<File> {
    OpenOptions::new().read(true).open(lock_path)
}

#[cfg(test)]
mod tests {
    use std::fs::{OpenOptions, TryLockError};
    use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _, symlink};
    use std::path::{Path, PathBuf};
    use std::sync::mpsc;
    use std::time::Duration;
    use std::{env, fs, io, process, thread};

    use crate::util::FileStem;

    use super::{DaemonRecord, read_record, registry, wait_daemon_lock};
    use crate::protocol::{Mesh, MeshConfig, MeshId, MeshName, Nickname, Seed};
    use crate::util::js_number::JsUint;

    /// A folder that goes away when the test ends, also when an assert fails.
    struct TempDir(PathBuf);

    impl TempDir {
        fn new(name: &str) -> Self {
            let dir = env::temp_dir().join(format!("{name}-{}", process::id()));
            drop(fs::remove_dir_all(&dir));
            fs::create_dir_all(&dir).expect("a temp dir");
            // Set, not left to the umask: a base that group or others can write to is refused.
            fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).expect("a private dir");
            Self(dir)
        }

        fn path(&self) -> &Path {
            &self.0
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            drop(fs::remove_dir_all(&self.0));
        }
    }

    /// The record of a daemon, on the id of a real mesh.
    /// The stem of a mesh folder holds no `-`, so the first one of a lock name ends it.
    #[test]
    fn a_lock_name_splits_in_1_way() {
        let _guard = ::habilis_network_test_tracing::init();
        let mesh = a_record().mesh;
        for text in ["calm-otter", "Alice", "a--b", "x-", "\u{e9}t\u{e9}"] {
            let nickname = Nickname::try_new(text).expect("a nickname");
            let path = super::daemon_lock_path(Path::new("/tmp/base"), &mesh, &nickname);
            let name: &str = path
                .file_stem()
                .and_then(|name| name.to_str())
                .expect("a name");

            let (folder, member) = name.split_once('-').expect("2 parts");

            assert_eq!(folder, FileStem::of_mesh(mesh.as_str()).as_str(), "{name}");
            assert_eq!(member, FileStem::of_nickname(text).as_str(), "{name}");
        }
    }

    fn a_record() -> DaemonRecord {
        let name = MeshName::try_new("chat").expect("a name");
        let config = MeshConfig::resolve(&[], None, &[]).expect("a loopback config");
        let mesh = Mesh::try_new(Seed::new([4u8; 32]), name, config).expect("a mesh");
        let id = MeshId::try_new(&mesh.to_string()).expect("the id of a real mesh");
        let nickname = Nickname::try_new("swift-cedar").expect("a nickname");
        DaemonRecord::new(
            4242,
            JsUint::from(7),
            id,
            nickname,
            PathBuf::from("/tmp/state.json"),
        )
    }

    /// A lock file whose bytes are not UTF-8 is an error of the read, not a file with no record.
    #[test]
    fn a_lock_file_that_is_not_utf8_is_an_error_of_the_read() {
        let _guard = ::habilis_network_test_tracing::init();
        let dir = TempDir::new("registry-utf8");
        let path = dir.path().join("nick.lock");
        fs::write(&path, [0xff, 0xfe, b'{']).expect("bytes that are not UTF-8");

        let read = super::record_in(&fs::File::open(&path).expect("the lock file"));

        assert!(
            matches!(&read, Err(error) if error.kind() == io::ErrorKind::InvalidData),
            "bytes that are not UTF-8 were read as a file with no record: {read:?}"
        );
    }

    /// A read that a signal interrupts is tried again, as `read_to_end` does.
    #[test]
    fn a_read_that_a_signal_interrupts_is_tried_again() {
        let _guard = ::habilis_network_test_tracing::init();
        let line: Vec<u8> = b"not a record\n".to_vec();
        let mut interrupted = false;

        let read = super::record_read_by(|part, offset| {
            if !interrupted {
                interrupted = true;
                return Err(io::Error::from(io::ErrorKind::Interrupted));
            }
            let start = usize::try_from(offset)
                .expect("a small offset")
                .min(line.len());
            let rest: &[u8] = &line[start..];
            let count = rest.len().min(part.len());
            part[..count].copy_from_slice(&rest[..count]);
            Ok(count)
        });

        assert!(
            matches!(read, Ok(None)),
            "an interrupted read failed the read of the record: {read:?}"
        );
    }

    /// A record longer than one read of the buffer is read whole.
    #[test]
    fn a_record_longer_than_one_read_is_read_whole() {
        let _guard = ::habilis_network_test_tracing::init();
        let dir = TempDir::new("registry-long");
        let path = dir.path().join("nick.lock");
        let long_state = PathBuf::from(format!("/tmp/{}/state.json", "d".repeat(900)));
        let mut record = a_record();
        record.state_file = long_state.clone();
        fs::write(&path, record.to_line().expect("a line")).expect("the record");

        let read = super::record_in(&fs::File::open(&path).expect("the lock file"));

        let state_file: Option<PathBuf> = read.expect("a read").map(|found| found.state_file);
        assert_eq!(
            state_file,
            Some(long_state),
            "a long record was cut at the size of one read"
        );
    }

    /// The registry lists the regular files of the locks folder, and no link and no folder.
    #[test]
    fn the_registry_lists_the_regular_files_of_the_locks_folder_only() {
        let _guard = ::habilis_network_test_tracing::init();
        let dir = TempDir::new("registry-list");
        let locks = dir.path().join("locks");
        fs::create_dir_all(locks.join("a-folder.lock")).expect("a folder");
        fs::write(locks.join("b-member.lock"), "").expect("a lock file");
        fs::write(locks.join("a-member.lock"), "").expect("a lock file");
        symlink(locks.join("a-member.lock"), locks.join("c-link.lock")).expect("a link");

        let entries = registry(dir.path()).expect("the locks folder is read");
        let mut listed: Vec<PathBuf> = entries
            .map(|entry| entry.expect("an entry is read"))
            .collect();
        listed.sort();

        assert_eq!(
            listed,
            vec![locks.join("a-member.lock"), locks.join("b-member.lock")],
            "two regular files: no folder, no link"
        );
    }

    /// Plant a lock file with a record in `<base>/locks`.
    fn plant_a_lock(base: &Path) -> PathBuf {
        let locks = base.join("locks");
        fs::create_dir_all(&locks).expect("a locks folder");
        let lock = locks.join("planted-member.lock");
        fs::write(&lock, "").expect("a lock file");
        lock
    }

    /// The kind of the error with which the registry refuses `base`, with the WARN that it logs expected.
    fn refusal_of(base: &Path) -> io::ErrorKind {
        ::habilis_network_test_tracing::expect_warn(
            "habilis_network::lifecycle",
            "the runtime base is refused",
        );
        match registry(base) {
            Err(error) => error.kind(),
            Ok(entries) => panic!("expected a refusal, listed {} files", entries.count()),
        }
    }

    /// A base that is a link is refused, so the lock files behind it are not listed: another user
    /// could have made the link, and a record in its target says where a client connects.
    #[test]
    fn a_base_that_is_a_link_is_refused() {
        let _guard = ::habilis_network_test_tracing::init();
        let dir = TempDir::new("registry-link-base");
        let target = dir.path().join("target");
        fs::create_dir(&target).expect("the target folder");
        plant_a_lock(&target);
        let base = dir.path().join("base");
        symlink(&target, &base).expect("a link as the base");

        assert_eq!(
            refusal_of(&base),
            io::ErrorKind::AlreadyExists,
            "a link as the base is refused, so the lock file behind it is not listed"
        );
    }

    /// The user id that owns what this process creates, read from a file it makes in `dir`.
    fn own_uid(dir: &Path) -> u32 {
        let probe = dir.join("uid-probe");
        fs::write(&probe, "").expect("a probe file");
        fs::metadata(&probe).expect("the probe is read").uid()
    }

    /// A base of another user is refused: `/usr` belongs to root. Skipped as root, which owns it too.
    #[test]
    fn a_base_of_another_user_is_refused() {
        let _guard = ::habilis_network_test_tracing::init();
        let dir = TempDir::new("registry-foreign-base");
        if own_uid(dir.path()) == 0 {
            return;
        }

        assert_eq!(
            refusal_of(Path::new("/usr")),
            io::ErrorKind::PermissionDenied,
            "a base that root owns is refused for a user"
        );
    }

    /// A regular file at the base path is not a base: it is refused.
    #[test]
    fn a_file_as_the_base_is_refused() {
        let _guard = ::habilis_network_test_tracing::init();
        let dir = TempDir::new("registry-file-base");
        let base = dir.path().join("base");
        fs::write(&base, "").expect("a file at the base path");

        assert_eq!(
            refusal_of(&base),
            io::ErrorKind::AlreadyExists,
            "a regular file as the base is refused"
        );
    }

    /// Gives a folder its mode back when the test ends, also when an assert fails, so that the
    /// `TempDir` that holds it can be removed.
    struct RestoreMode(PathBuf);

    impl Drop for RestoreMode {
        fn drop(&mut self) {
            drop(fs::set_permissions(
                &self.0,
                fs::Permissions::from_mode(0o700),
            ));
        }
    }

    /// A base that cannot be read at all (no search permission on its parent) is an error of the
    /// check itself, not a refusal: the registry passes it on, with the same WARN as a refusal.
    /// Skipped as root, who can search any folder.
    #[test]
    fn a_base_that_cannot_be_read_is_an_error() {
        let _guard = ::habilis_network_test_tracing::init();
        let dir = TempDir::new("registry-unreadable-base");
        if own_uid(dir.path()) == 0 {
            return;
        }
        let parent = dir.path().join("parent");
        fs::create_dir(&parent).expect("the parent folder");
        let base = parent.join("base");
        fs::create_dir(&base).expect("the base folder");
        // Declared after the `TempDir`, so that it drops first.
        let _restore = RestoreMode(parent.clone());
        fs::set_permissions(&parent, fs::Permissions::from_mode(0o000)).expect("close the parent");

        assert_eq!(
            refusal_of(&base),
            io::ErrorKind::PermissionDenied,
            "a base behind a folder that cannot be searched is an error"
        );
    }

    /// A base that others can write to is refused: any user could plant a lock file in it.
    #[test]
    fn a_base_that_others_can_write_to_is_refused() {
        let _guard = ::habilis_network_test_tracing::init();
        let dir = TempDir::new("registry-open-base");
        let base = dir.path().join("base");
        fs::create_dir(&base).expect("the base folder");
        plant_a_lock(&base);
        fs::set_permissions(&base, fs::Permissions::from_mode(0o777)).expect("an open base");

        assert_eq!(
            refusal_of(&base),
            io::ErrorKind::PermissionDenied,
            "a base with mode 0777 is refused, so the lock file in it is not listed"
        );
    }

    /// The guard of the two tests above, and of an absent base: a private base of the user, with a lock file, is listed.
    #[test]
    fn a_private_base_of_the_user_lists_its_lock_file() {
        let _guard = ::habilis_network_test_tracing::init();
        let dir = TempDir::new("registry-private-base");
        let base = dir.path().join("base");
        fs::create_dir(&base).expect("the base folder");
        fs::set_permissions(&base, fs::Permissions::from_mode(0o700)).expect("a private base");
        let lock = plant_a_lock(&base);

        let entries = registry(&base).expect("a private base is read");
        let listed: Vec<PathBuf> = entries
            .map(|entry| entry.expect("an entry is read"))
            .collect();

        assert_eq!(
            listed,
            vec![lock],
            "the lock file of a private base is listed"
        );
    }

    /// A base that does not exist has no daemons: the listing is empty, not an error, and makes nothing.
    #[test]
    fn an_absent_base_lists_nothing_and_makes_nothing() {
        let _guard = ::habilis_network_test_tracing::init();
        let dir = TempDir::new("registry-absent");
        let base = dir.path().join("base");

        let listed = registry(&base).expect("an absent base is read");

        assert_eq!(listed.count(), 0, "no lock files");
        assert!(!base.exists(), "reading the registry makes no base");
    }

    /// A runtime base with no locks folder has no daemons, and reading it makes nothing.
    #[test]
    fn a_base_with_no_locks_folder_lists_nothing_and_makes_nothing() {
        let _guard = ::habilis_network_test_tracing::init();
        let dir = TempDir::new("registry-none");

        let listed = registry(dir.path()).expect("a base with no locks folder is read");

        assert_eq!(listed.count(), 0, "no lock files");
        assert!(
            !dir.path().join("locks").exists(),
            "reading the registry makes no folder"
        );
    }

    /// A record is read with no lock, and a missing file, an empty file and a cut line say so.
    #[test]
    fn a_record_is_read_and_a_missing_or_cut_record_is_not_one() {
        let _guard = ::habilis_network_test_tracing::init();
        let dir = TempDir::new("registry-record");
        let file = dir.path().join("member.lock");
        let written = a_record();
        let line = written.to_line().expect("the record is text");
        fs::write(&file, &line).expect("a record");

        let read = read_record(&file).expect("the file is read");

        assert_eq!(
            read,
            Some(written),
            "the record comes back as it was written"
        );
        assert_eq!(line.lines().count(), 1, "one line: {line:?}");

        fs::write(&file, "").expect("an empty file");
        assert!(
            read_record(&file).expect("read").is_none(),
            "an empty file has no record"
        );
        fs::write(&file, &line[..30]).expect("a cut line");
        assert!(
            read_record(&file).expect("read").is_none(),
            "a cut line has no record"
        );
        let missing = read_record(&dir.path().join("none.lock")).expect_err("no such file");
        assert_eq!(missing.kind(), io::ErrorKind::NotFound, "no such member");
    }

    /// The wait takes the lock of an existing file, holds it while the guard lives, and makes no file.
    #[test]
    fn the_wait_takes_the_lock_of_an_existing_file_and_makes_none() {
        let _guard = ::habilis_network_test_tracing::init();
        let dir = TempDir::new("registry-lock");
        let file = dir.path().join("member.lock");
        let missing = dir.path().join("none.lock");
        fs::write(&file, "").expect("a lock file");

        let guard = wait_daemon_lock(&file).expect("the lock is free");
        let other = OpenOptions::new()
            .read(true)
            .open(&file)
            .expect("the file opens");
        let held = other.try_lock();
        drop(guard);
        let freed = other.try_lock();
        let wait_missing = wait_daemon_lock(&missing).expect_err("no such file");

        assert!(
            matches!(held, Err(TryLockError::WouldBlock)),
            "the guard holds the lock: {held:?}"
        );
        assert!(
            freed.is_ok(),
            "the lock is free when the guard drops: {freed:?}"
        );
        assert_eq!(
            wait_missing.kind(),
            io::ErrorKind::NotFound,
            "no such member"
        );
        assert!(!missing.exists(), "the wait makes no lock file");
    }

    /// The wait does not return while a daemon holds the lock, and it returns when the holder is gone: the rule of
    /// `leave`, which confirms a stop by the lock.
    #[test]
    fn the_wait_returns_when_the_holder_is_gone_and_not_before() {
        let _guard = ::habilis_network_test_tracing::init();
        let dir = TempDir::new("registry-wait");
        let file = dir.path().join("member.lock");
        fs::write(&file, "").expect("a lock file");
        let holder = wait_daemon_lock(&file).expect("the lock is free");
        let (sender, receiver) = mpsc::channel();
        let waiter = thread::spawn(move || {
            let taken = wait_daemon_lock(&file);
            sender.send(taken.is_ok()).expect("the result is sent");
        });

        let while_held = receiver.recv_timeout(Duration::from_millis(200));
        drop(holder);
        let after = receiver.recv_timeout(Duration::from_secs(10));
        waiter.join().expect("the waiter ends");

        assert!(
            while_held.is_err(),
            "the wait returned while the lock was held: {while_held:?}"
        );
        assert_eq!(after, Ok(true), "the wait returns when the holder is gone");
    }

    /// The record of a daemon that the live process `pid` stands for.
    fn record_of(pid: u32) -> DaemonRecord {
        use crate::util::process as system;
        use crate::util::process_start::ProcessStart;
        let ProcessStart::Live(start) = system::start_of(pid) else {
            panic!("the start of pid {pid} could not be read");
        };
        let sample = a_record();
        DaemonRecord::new(
            pid,
            JsUint::new(start).expect("a start below the bound"),
            sample.mesh,
            sample.nickname,
            sample.state_file,
        )
    }

    // A run let go of its old lock file when it took a new one, and a cleaner then deleted the new file at the path.
    // A wait that holds the old file reads the record of the run in it: while that process lives, the run can hold
    // the new file, so the wait does not confirm the end of the daemon.
    #[test]
    fn a_wait_with_no_file_at_the_path_goes_on_while_the_process_of_the_record_lives() {
        let base = TempDir::new("wait-let-go");
        let lock = base.path().join("let-go.lock");
        let mut daemon = process::Command::new("sleep")
            .arg("60")
            .spawn()
            .expect("a process that stands for the run");
        let line = record_of(daemon.id()).to_line().expect("a record line");
        fs::write(&lock, line).expect("the old lock file holds the record of the run");
        let file = super::open_existing(&lock).expect("the wait opens the old lock file");
        fs::remove_file(&lock).expect("the cleaner deletes the file at the path");
        let (done_tx, done_rx) = mpsc::channel();
        let waiter = thread::spawn(move || {
            let _ = done_tx.send(super::wait_on_opened(file, &lock).is_ok());
        });
        let while_live = done_rx.recv_timeout(Duration::from_millis(300));
        drop(daemon.kill());
        drop(daemon.wait());
        let after = done_rx.recv_timeout(Duration::from_secs(5));
        drop(waiter.join());

        assert!(
            while_live.is_err(),
            "the wait confirmed the end of the daemon while the process of its record runs: {while_live:?}"
        );
        assert_eq!(
            after,
            Ok(true),
            "the wait did not end once the process of the record was gone"
        );
    }
}
