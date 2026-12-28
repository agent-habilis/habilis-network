//! The files of a live run that a cleaner of old temp files must not delete, and the restore of each one that it
//! deleted.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Read as _, Seek as _, SeekFrom, Write as _};
use std::os::unix::fs::{MetadataExt as _, OpenOptionsExt as _};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::SystemTime;
use std::{fmt, process};

use rustix::io::Errno;
use zeroize::Zeroizing;

use super::daemon_lock::DaemonLock;
use super::kept_socket::KeptSocket;
use super::key_lock::KeyLock;
use super::locks_folder::LocksFolder;
use super::registry::Departure;
use super::setup::{self, LockTry};
use super::shutdown::{OwnedFiles, Owner};
use crate::util::folder_walk::{self, FolderWalk};
use crate::util::tuning::LOCKS_FOLDER_END_WAIT;

/// The files that a live run keeps fresh on each state refresh, and makes again when they are gone. A cleaner of the
/// temp folder deletes a file whose times are all old: the macOS `tmp_cleaner` takes a regular file whose access,
/// change and modification times are all 3 days old, and a read does not move the access time of a file that was
/// read once after its last write. This is not [`OwnedFiles`]: those are the files that
/// a clean end removes.
#[derive(Debug, Default)]
pub(crate) struct KeepFresh {
    /// The lock of the one live daemon, with its record: the registry finds this daemon by it, and a twin start
    /// meets it.
    daemon_lock: Option<DaemonLock>,
    /// Whether another daemon holds the lock file that the restore made for this daemon.
    standing: Standing,
    /// Whether the restore of the daemon lock fails.
    daemon_lock_streak: Streak,
    /// The files of the member key: a restart reads them to keep its identity.
    member: Option<MemberFiles>,
    /// The chunk folder, whose chunks of a held value a peer fetches. A folder in it that is empty can go, because a
    /// write makes its folder again. The blob server keeps its own spool fresh.
    chunk_folder: Option<PathBuf>,
    /// When a walk of the chunk folder is due.
    walk: FolderWalk,
    /// The control socket, when the run bound one.
    socket: Option<KeptSocket>,
    /// Whether the bind of the control socket again fails.
    socket_streak: Streak,
}

/// Whether this daemon holds the lock at the path of its lock file.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
enum Standing {
    /// This daemon holds the lock at the path of its lock file, or it has no lock file.
    #[default]
    Holds,
    /// The lock file of this daemon is gone or replaced, and this daemon could not take the lock again: a process
    /// that no live record names as another daemon holds the file at the path, or the file could not be made. The
    /// control socket and the chunk folder at the path are not this daemon's to bind or to remove.
    Lost,
    /// The lock file of this daemon is gone or replaced, and the file at its path holds the lock of another live
    /// daemon: the control socket and the chunk folder are that daemon's too.
    BesideTwin,
}

/// Whether a restore fails now. The first failure of a streak goes to the log as an error, and the next ones do not,
/// because the refresh tries again each 10 s.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
enum Streak {
    /// The last try worked, or there was none.
    #[default]
    Clear,
    /// The last try failed, and the log has its error.
    Failing,
}

/// The files of the member key of a state file.
#[derive(Debug)]
struct MemberFiles {
    /// The lock of the member key: a second start of the state file meets it.
    key_lock: Option<KeptKeyLock>,
    /// The member key.
    key: HeldCopy,
    /// The run counter.
    run: HeldCopy,
    /// The lock of the run counter. It is kept fresh and is not made again: a start opens it, or makes it, for the
    /// one step that allocates a run, and a live run does not use it after that step.
    run_lock: PathBuf,
}

/// The lock of the member key, and the path of its file.
#[derive(Debug)]
struct KeptKeyLock {
    // shared with the keys of the run, which hold the same lock until the restore makes a new one
    lock: Arc<KeyLock>,
    path: PathBuf,
    streak: Streak,
    /// The process that the run lives for, which the lock names.
    owner: Option<Owner>,
    /// A newer run of the member replaced the run, which the lock says.
    replaced: bool,
}

impl KeptKeyLock {
    /// Writes in the line of the lock what the run has to say of itself: each new lock file needs it again.
    fn write_words(&self) {
        if let Some(owner) = self.owner
            && let Err(error) = setup::say_holder_owner(self.lock.file(), owner)
        {
            tracing::warn!(target: "habilis_network::lifecycle", %error, "a new start cannot read the owner of this run");
        }
        if self.replaced
            && let Err(error) = setup::say_holder_replaced(self.lock.file())
        {
            tracing::warn!(target: "habilis_network::lifecycle", %error, "a new start cannot read that this run was replaced");
        }
    }
}

/// A file of the member key, and the file that this run opened at its path. The open file keeps the bytes of a file
/// that a cleaner deleted.
#[derive(Debug)]
struct HeldCopy {
    path: PathBuf,
    file: Option<File>,
    streak: Streak,
    folder: FolderSync,
}

/// Whether the folder of a file that the restore linked at its path is synced, so that the link lasts a power loss.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FolderSync {
    /// The folder holds the file of the copy for good, or the run did not link it.
    Done,
    /// The restore linked the file of the copy, and a sync of its folder has not worked yet.
    Pending,
}

impl KeepFresh {
    /// The files of a run: its locks, the files of the member key under `state` (the path that the keys live
    /// under), and the chunk folder.
    pub(crate) fn new(
        daemon_lock: Option<DaemonLock>,
        // shared with the keys of the run, which hold the same lock
        key_lock: Option<Arc<KeyLock>>,
        state: Option<&Path>,
        chunk_folder: Option<PathBuf>,
    ) -> Self {
        let member: Option<MemberFiles> = state.map(|state| MemberFiles {
            key_lock: key_lock.map(|lock| KeptKeyLock {
                lock,
                path: setup::key_lock_path(state),
                streak: Streak::Clear,
                owner: None,
                replaced: false,
            }),
            key: HeldCopy::open(setup::key_path(state)),
            run: HeldCopy::open(setup::run_path(state)),
            run_lock: setup::run_lock_path(state),
        });
        Self {
            daemon_lock,
            standing: Standing::Holds,
            daemon_lock_streak: Streak::Clear,
            member,
            chunk_folder,
            walk: FolderWalk::default(),
            socket: None,
            socket_streak: Streak::Clear,
        }
    }

    /// Says in the key lock that this run ends, so that a start that meets it waits for it and is not refused, and
    /// in the daemon lock that it departs ([`Self::say_departs`]).
    pub(in crate::daemon) fn say_ends(&mut self) {
        self.say_departs(Departure::Ends);
        let kept = self
            .member
            .as_ref()
            .and_then(|member| member.key_lock.as_ref());
        if let Some(kept) = kept
            && let Err(error) = setup::say_holder_ends(kept.lock.file())
        {
            tracing::warn!(target: "habilis_network::lifecycle", %error, "a new start cannot read that this run ends");
        }
    }

    /// Says in the daemon lock that this run begins `departure`, so that a reader of the registry does not take its
    /// silence for a hang.
    pub(in crate::daemon) fn say_departs(&mut self, departure: Departure) {
        if let Some(lock) = self.daemon_lock.as_mut()
            && let Err(error) = lock.say_departs(departure)
        {
            tracing::warn!(target: "habilis_network::lifecycle", %error, "a reader cannot see that this run departs");
        }
    }

    /// Says in the daemon lock that this run, which left the mesh, answers its app again.
    pub(in crate::daemon) fn say_serves(&mut self) {
        if let Some(lock) = self.daemon_lock.as_mut()
            && let Err(error) = lock.say_serves()
        {
            tracing::warn!(target: "habilis_network::lifecycle", %error, "a reader cannot see that this run serves");
        }
    }

    /// Names in the key lock the process that this run lives for, also in each lock file that the refresh makes
    /// again.
    pub(in crate::daemon) fn say_owner(&mut self, owner: Owner) {
        let kept = self
            .member
            .as_mut()
            .and_then(|member| member.key_lock.as_mut());
        if let Some(kept) = kept {
            kept.owner = Some(owner);
            kept.write_words();
        }
    }

    /// Says in the key lock that a newer run of the member replaced this run.
    pub(in crate::daemon) fn say_replaced(&mut self) {
        let kept = self
            .member
            .as_mut()
            .and_then(|member| member.key_lock.as_mut());
        if let Some(kept) = kept {
            kept.replaced = true;
            kept.write_words();
        }
    }

    /// Keeps the control socket that the run bound: the refresh binds it again when its file is gone.
    pub(crate) fn keep_socket(&mut self, socket: Option<KeptSocket>) {
        self.socket = socket;
    }

    /// Makes each lock file and each file of the member key again when it is gone, then sets the access time of each
    /// file to now. Gives the chunk folder when its walk is due at the wall time `now`: a walk reads up to some 16
    /// thousand files, so the caller runs it off the runtime.
    pub(crate) fn refresh(&mut self, now: SystemTime) -> Option<PathBuf> {
        // The refresh runs on the event loop, so it tries the locks folder once: while another holds it, the lock
        // file and the socket wait for the next turn.
        let taken: Option<anyhow::Result<Option<LocksFolder>>> = self
            .daemon_lock
            .as_ref()
            .map(|lock| setup::try_hold_locks_folder(lock.claim()));
        let hold: FolderHold =
            taken.map_or(FolderHold::Unheld, |taken| self.restore_daemon_lock(taken));
        if !matches!(hold, FolderHold::Busy(_)) && self.standing == Standing::Holds {
            self.restore_socket();
        }
        drop(hold);
        if let Some(member) = self.member.as_mut() {
            member.restore();
        }
        if let Some(lock) = self.daemon_lock.as_ref() {
            note_failure(None, folder_walk::touch_file(lock.file()));
        }
        if let Some(member) = self.member.as_ref() {
            member.touch();
        }
        let folder: &Path = self.chunk_folder.as_deref()?;
        self.walk.due(now).then(|| folder.to_path_buf())
    }

    /// Sets aside the files that the run made, at its end, only while this daemon holds the lock file at the path of
    /// its lock: it removes the control socket and moves the chunk folder to a new name, which it gives back for the
    /// caller to remove off the runtime. The restore before it takes a lock file that no process holds. Another
    /// process that holds the lock can be a twin, or a start of this nickname that has not written its record yet: it
    /// binds the control socket at the same path and uses the same chunk folder, so the end of this daemon leaves them.
    /// The wait for the locks folder sleeps on the runtime, up to [`LOCKS_FOLDER_END_WAIT`], which the leave counts in
    /// its deadline; past it the files stay, as they do beside a twin.
    pub(in crate::daemon) async fn release(&mut self, owned: &OwnedFiles) -> Option<PathBuf> {
        let taken: Option<anyhow::Result<Option<LocksFolder>>> = match self.daemon_lock.as_ref() {
            Some(lock) => Some(setup::hold_locks_folder(lock.claim(), LOCKS_FOLDER_END_WAIT).await),
            None => None,
        };
        let hold: FolderHold =
            taken.map_or(FolderHold::Unheld, |taken| self.restore_daemon_lock(taken));
        if let FolderHold::Busy(lock_path) = &hold {
            tracing::warn!(target: "habilis_network::lifecycle", path = %lock_path.display(), wait_secs = LOCKS_FOLDER_END_WAIT.as_secs(), "another start or run held the locks folder for the whole wait: this daemon leaves its control socket and its chunk folder");
            return None;
        }
        let aside: Option<PathBuf> = if self.standing == Standing::Holds {
            owned.set_aside()
        } else {
            None
        };
        drop(hold);
        aside
    }

    /// Takes the daemon lock again on a new file when the file of the lock is gone or replaced, as a start takes it.
    /// A lock file that another process holds is left: the next refresh tries again. It is a twin only when its
    /// record names a live daemon that is not this one. Gives the lock of the locks folder, which the caller holds
    /// until the step that acts on the standing ends: no start takes a new lock file in between. `taken` is the try of
    /// the caller for the locks folder: while another holds it, the standing stays as it was. A locks folder that
    /// cannot be held leaves the files of this run to nobody, as a lock file that cannot be made does.
    fn restore_daemon_lock(&mut self, taken: anyhow::Result<Option<LocksFolder>>) -> FolderHold {
        let Some(lock) = self.daemon_lock.as_mut() else {
            return FolderHold::Unheld;
        };
        let held: LocksFolder = match taken {
            Ok(Some(held)) => held,
            Ok(None) => return FolderHold::Busy(lock.claim().lock_path.clone()),
            Err(error) => {
                self.daemon_lock_streak.fail(
                    &lock.claim().lock_path,
                    &error,
                    "the locks folder could not be held",
                );
                if self.standing != Standing::BesideTwin {
                    self.standing = Standing::Lost;
                }
                return FolderHold::Unheld;
            }
        };
        let standing: Standing = if moved_away(lock.file(), &lock.claim().lock_path) {
            match setup::take_daemon_lock_in(lock.claim(), &held) {
                Ok(LockTry::Taken(file)) => {
                    lock.replace_file(file);
                    self.daemon_lock_streak = Streak::Clear;
                    tracing::info!(target: "habilis_network::lifecycle", path = %lock.claim().lock_path.display(), "the daemon lock file was gone, and the daemon made it again");
                    Standing::Holds
                }
                Ok(LockTry::Held { holder }) => {
                    self.daemon_lock_streak = Streak::Clear;
                    if holder.is_some_and(is_another_process) {
                        Standing::BesideTwin
                    } else {
                        Standing::Lost
                    }
                }
                Err(error) => {
                    self.daemon_lock_streak.fail(
                        &lock.claim().lock_path,
                        &error,
                        "the daemon lock file could not be made again",
                    );
                    if self.standing == Standing::BesideTwin {
                        Standing::BesideTwin
                    } else {
                        Standing::Lost
                    }
                }
            }
        } else {
            self.daemon_lock_streak = Streak::Clear;
            Standing::Holds
        };
        if standing == Standing::BesideTwin && self.standing != Standing::BesideTwin {
            tracing::warn!(target: "habilis_network::lifecycle", path = %lock.claim().lock_path.display(), "the daemon lock file was gone, and another daemon of this nickname holds a new one: this daemon leaves the control socket and the chunk folder at its end");
        }
        self.standing = standing;
        FolderHold::Held { _folder: held }
    }
}

/// What a run holds of the locks folder for one step.
#[derive(Debug)]
enum FolderHold {
    /// The run holds the lock of the folder until this value drops.
    Held {
        /// Held for its lock, and never read.
        _folder: LocksFolder,
    },
    /// The run has no daemon lock, or the folder failed: the standing says what the step may do.
    Unheld,
    /// Another start or run held the folder for the whole wait. Holds the path of the lock file of this run.
    Busy(PathBuf),
}

impl KeepFresh {
    /// Binds the control socket again when its file is gone or replaced. The caller does it only while no twin holds
    /// the lock: a twin bound its own socket at the path.
    fn restore_socket(&mut self) {
        let Some(socket) = self.socket.as_mut() else {
            return;
        };
        match socket.restore() {
            Ok(()) => self.socket_streak = Streak::Clear,
            Err(error) => self.socket_streak.fail(
                socket.path(),
                &error,
                "the control socket could not be bound again",
            ),
        }
    }
}

/// Whether `pid` is a process other than this one. A twin is told apart by its process only: 2 nodes of one nickname
/// on one mesh in one process are not seen as twins, so each takes the lock file of the other for its own, binds the
/// control socket at the shared path again, and removes the shared files at its end. A start refuses the second
/// node while the first holds the lock, so only a cleaner that deletes the lock file between the 2 starts lets both
/// run.
fn is_another_process(pid: u32) -> bool {
    pid != process::id()
}

impl MemberFiles {
    /// Makes the files of the member key again when they are gone. The key and the counter are written only while
    /// this run holds the lock of the member key: the files of a key that another process locked are its own.
    fn restore(&mut self) {
        if self.holds_key_lock() {
            self.key.restore(|_| true);
            let key_path: &Path = &self.key.path;
            self.run
                .restore(|copy| !run_counter_is_behind(copy, key_path));
        }
    }

    fn touch(&self) {
        if let Some(kept) = self.key_lock.as_ref() {
            note_failure(None, folder_walk::touch_file(kept.lock.file()));
        }
        for path in [&self.key.path, &self.run.path, &self.run_lock] {
            note_failure(Some(path), folder_walk::touch_path(path));
        }
    }

    /// Whether this run holds the lock of the member key, after it takes the lock again on a new file when its file
    /// is gone or replaced. A run with no lock of the member key holds no lock to lose.
    fn holds_key_lock(&mut self) -> bool {
        let Some(kept) = self.key_lock.as_mut() else {
            return true;
        };
        if !moved_away(kept.lock.file(), &kept.path) {
            return true;
        }
        match setup::take_key_lock(&kept.path) {
            Ok(LockTry::Taken(file)) => {
                // shared as the run shares the lock that it replaces
                kept.lock = Arc::new(KeyLock::new(file));
                kept.streak = Streak::Clear;
                kept.write_words();
                true
            }
            Ok(LockTry::Held { .. }) => {
                kept.streak = Streak::Clear;
                false
            }
            Err(error) => {
                kept.streak.fail(
                    &kept.path,
                    &error,
                    "the lock file of the member key could not be made again",
                );
                false
            }
        }
    }
}

/// Whether `copy`, the counter of this run, names a run below the last run that the key file at `key_path` names, or
/// the key file names no run (it is gone, short, or not trusted). Another start of the state path took that run while
/// this run did not hold the lock of the member key, and its counter file is gone too. The counter stays missing then:
/// the next start counts as it does for a lost counter, and gives a run above the last one.
fn run_counter_is_behind(copy: &File, key_path: &Path) -> bool {
    use std::os::unix::fs::FileExt as _;
    let mut counter = [0u8; 8];
    if copy.read_exact_at(&mut counter, 0).is_err() {
        return false;
    }
    setup::last_recorded_run_in(key_path).is_none_or(|last| u64::from_le_bytes(counter) < last)
}

impl Streak {
    /// Notes a failure of a restore, and logs it when it starts a streak.
    fn fail(&mut self, path: &Path, error: &dyn fmt::Display, what: &str) {
        if *self == Self::Clear {
            tracing::error!(target: "habilis_network::lifecycle", path = %path.display(), %error, "{what}");
        }
        *self = Self::Failing;
    }
}

impl HeldCopy {
    fn open(path: PathBuf) -> Self {
        let file = open_kept(&path);
        Self {
            path,
            file,
            streak: Streak::Clear,
            folder: FolderSync::Done,
        }
    }

    /// Writes the file again from the open copy when it is gone and `may_write` allows the copy: the check comes from
    /// the same read of the path as the write. A file that another write put at the path is the newer one: the copy
    /// follows it, and it is not written over. A file there that the copy cannot open keeps the copy that the run
    /// has. A file at the path that the copy holds ends a streak of failures.
    fn restore(&mut self, may_write: impl FnOnce(&File) -> bool) {
        match fs::symlink_metadata(&self.path) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                let Some(copy) = self.file.as_ref().filter(|copy| may_write(copy)) else {
                    return;
                };
                match write_again(&self.path, copy) {
                    Ok(Some(file)) => {
                        tracing::info!(target: "habilis_network::lifecycle", path = %self.path.display(), "a file of the member key was gone, and the daemon made it again");
                        self.file = Some(file);
                        self.folder = FolderSync::Pending;
                        self.sync_folder();
                    }
                    Ok(None) => {
                        self.streak = Streak::Clear;
                        if let Some(file) = open_kept(&self.path) {
                            self.file = Some(file);
                        }
                    }
                    Err(write_error) => self.streak.fail(
                        &self.path,
                        &write_error,
                        "a file of the member key could not be made again",
                    ),
                }
            }
            Err(error) => {
                self.streak.fail(
                    &self.path,
                    &error,
                    "a file of the member key could not be read",
                );
            }
            Ok(_) => {
                let moved = self
                    .file
                    .as_ref()
                    .is_none_or(|file| moved_away(file, &self.path));
                if !moved {
                    self.sync_folder();
                } else if let Some(file) = open_kept(&self.path) {
                    // The file at the path is another write's, and that write syncs its own folder.
                    self.file = Some(file);
                    self.folder = FolderSync::Done;
                    self.streak = Streak::Clear;
                }
            }
        }
    }

    /// Syncs the folder of the file when the restore linked it and no sync has worked yet. The streak of failures
    /// ends once the folder holds the file for good.
    fn sync_folder(&mut self) {
        if self.folder == FolderSync::Pending {
            match sync_folder_of(&self.path) {
                Ok(()) => self.folder = FolderSync::Done,
                Err(error) => {
                    self.streak.fail(
                        &self.path,
                        &error,
                        "the folder of a file of the member key could not be synced",
                    );
                    return;
                }
            }
        }
        self.streak = Streak::Clear;
    }
}

/// The file at `path`, opened as a start opens the member key: no link followed, a regular file of this user that
/// nobody else can access. `None` when there is no such file.
fn open_kept(path: &Path) -> Option<File> {
    let mut reading = OpenOptions::new();
    reading.read(true);
    setup::open_trusted_key_file(path, &mut reading).ok()
}

/// Makes the file at `path` with the bytes of `copy`, private to this user, and gives it open. The bytes go into a
/// temp file in the same folder first, which is synced, then linked to `path`: a reader of `path` sees the whole file
/// or none, and a crash leaves no cut short key. The link refuses a file that another write put at `path` in the
/// meantime: that file stays, and the result is `None`, because a newer file at the path is no failure. The caller
/// syncs the folder after ([`sync_folder_of`]), so that the new name lasts a power loss.
fn write_again(path: &Path, copy: &File) -> io::Result<Option<File>> {
    let mut bytes: Zeroizing<Vec<u8>> = Zeroizing::new(Vec::new());
    let mut reader = copy;
    reader.seek(SeekFrom::Start(0))?;
    reader.read_to_end(&mut bytes)?;
    let folder: &Path = folder_of(path);
    let name = path.file_name().unwrap_or_default().to_string_lossy();
    let temp: PathBuf = folder.join(format!(".{name}.restore-{}", process::id()));
    // A run of this pid that ended between the create and the removal left the file, and the create needs the
    // name. The pid names one live process, so no other writer uses the name now.
    match fs::remove_file(&temp) {
        Err(error) if error.kind() != io::ErrorKind::NotFound => return Err(error),
        Ok(()) | Err(_) => {}
    }
    let mut options = OpenOptions::new();
    options.read(true).write(true).create_new(true).mode(0o600);
    let mut file = options.custom_flags(setup::no_link_flags()).open(&temp)?;
    let linked: io::Result<()> = file
        .write_all(&bytes)
        .and_then(|()| file.sync_all())
        .and_then(|()| fs::hard_link(&temp, path));
    let removed: io::Result<()> = fs::remove_file(&temp);
    published(linked, removed, file, &temp)
}

/// What a write gives once the link and the removal of the temp name are done. A link that worked gives the file,
/// whatever the removal gave: the caller keeps it and syncs the folder.
fn published(
    linked: io::Result<()>,
    removed: io::Result<()>,
    file: File,
    temp: &Path,
) -> io::Result<Option<File>> {
    match linked {
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
            return removed.map(|()| None);
        }
        Err(error) => return Err(error),
        Ok(()) => {}
    }
    // The key is back at its path, so the write is done. The temp name holds the same bytes, private to this user,
    // and the next write of this pid removes it first.
    if let Err(error) = removed {
        tracing::warn!(target: "habilis_network::lifecycle", path = %temp.display(), %error, "the temp name of a restored file of the member key could not be removed");
    }
    Ok(Some(file))
}

/// The folder of `path`: `.` for a bare name.
fn folder_of(path: &Path) -> &Path {
    match path.parent() {
        Some(parent) if parent != Path::new("") => parent,
        Some(_) | None => Path::new("."),
    }
}

/// Syncs the folder of `path`, so that a name that a link made there lasts a power loss.
fn sync_folder_of(path: &Path) -> io::Result<()> {
    File::open(folder_of(path))?.sync_all()
}

/// The device and the inode of a file: two paths with one id name one file.
fn file_id(meta: &fs::Metadata) -> (u64, u64) {
    (meta.dev(), meta.ino())
}

/// Whether `path` no longer names `file`: no file is there, or another file is. A path that cannot be read for
/// another reason is taken as unchanged, and the next refresh looks again.
pub(super) fn moved_away(file: &File, path: &Path) -> bool {
    let Ok(held) = file.metadata() else {
        return false;
    };
    match fs::symlink_metadata(path) {
        Ok(named) => file_id(&named) != file_id(&held),
        Err(error) => error.kind() == io::ErrorKind::NotFound,
    }
}

/// A file that is gone is no fault: the next start, or the restore of the run, makes it again. Another failure
/// goes to the log, and the next refresh tries again.
fn note_failure(path: Option<&Path>, result: Result<(), Errno>) {
    if let Err(error) = result
        && error != Errno::NOENT
    {
        tracing::debug!(target: "habilis_network::lifecycle", path = ?path, %error, "a kept file was not refreshed");
    }
}

#[cfg(test)]
mod tests {
    use std::fs::{self, File, Metadata};
    use std::os::unix::fs as unix_fs;
    use std::os::unix::net::UnixListener;
    use std::path::{Path, PathBuf};
    use std::sync::{Arc, mpsc};
    use std::thread::{self, JoinHandle};
    use std::time::{Duration, SystemTime};
    use std::{env, future, io, process};

    use interprocess::local_socket::tokio::Listener;
    use rustix::fs::{AtFlags, CWD, Timespec, Timestamps, utimensat};
    use tokio::{runtime, time};

    use super::{KeepFresh, Standing, Streak};
    use crate::daemon::daemon_lock::DaemonLock;
    use crate::daemon::kept_socket::KeptSocket;
    use crate::daemon::key_lock::KeyLock;
    use crate::daemon::{registry, setup};
    use crate::protocol::{MeshId, Nickname};
    use crate::transport::ipc;
    use crate::util::folder_walk;

    /// Older than the 3 days after which the cleaner deletes a file.
    const OLD: Duration = Duration::from_hours(96);

    /// A folder that goes away when the test ends, also when an assert fails.
    struct TempDir(PathBuf);

    impl TempDir {
        fn new(name: &str) -> Self {
            let dir = env::temp_dir().join(format!("keep-fresh-{name}-{}", process::id()));
            drop(fs::remove_dir_all(&dir));
            fs::create_dir_all(&dir).expect("a temp dir");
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

    fn old_time() -> Timespec {
        let since_epoch: Duration = (SystemTime::now() - OLD)
            .duration_since(SystemTime::UNIX_EPOCH)
            .expect("after the epoch");
        let secs = since_epoch.as_secs();
        Timespec {
            tv_sec: i64::try_from(secs).expect("a time that fits"),
            tv_nsec: 0,
        }
    }

    /// Sets the access and the modification time of `path` (not of what a link points to) to [`OLD`] ago.
    fn backdate(path: &Path) {
        let times = Timestamps {
            last_access: old_time(),
            last_modification: old_time(),
        };
        utimensat(CWD, path, &times, AtFlags::SYMLINK_NOFOLLOW).expect("a backdate");
    }

    fn modified_of(path: &Path) -> SystemTime {
        times_of(path).modified().expect("a modification time")
    }

    fn times_of(path: &Path) -> Metadata {
        fs::symlink_metadata(path).expect("the file is there")
    }

    fn age(time: SystemTime) -> Duration {
        SystemTime::now()
            .duration_since(time)
            .unwrap_or(Duration::ZERO)
    }

    /// The daemon lock of a run in the runtime base `base`, taken as a start takes it, and the path of its file.
    fn daemon_lock_of(base: &Path, state: &Path) -> (DaemonLock, PathBuf) {
        let mesh = MeshId::from("abcdefghijkmnpqr");
        let author = Nickname::from("nick");
        let lock = setup::hold_daemon_lock_now(Some(base), &mesh, &author, Some(state))
            .expect("the daemon lock is taken")
            .expect("a base gives a lock");
        (lock, registry::daemon_lock_path(base, &mesh, &author))
    }

    /// Runs `future` on a runtime of its own in this thread. `paused`: the clock of the runtime moves on by its sleeps
    /// only, so a wait of seconds takes no time.
    fn on_runtime<F: Future>(paused: bool, future: F) -> F::Output {
        let mut builder = runtime::Builder::new_current_thread();
        builder.enable_time().start_paused(paused);
        builder.build().expect("a runtime").block_on(future)
    }

    /// Whether another open of `path` finds its lock held.
    fn lock_is_held(path: &Path) -> bool {
        let other = File::open(path).expect("the lock file is there");
        other.try_lock().is_err()
    }

    fn name_of(entry: &fs::DirEntry) -> String {
        entry.file_name().to_string_lossy().into_owned()
    }

    /// The line of a daemon record of the live process `pid`.
    fn record_of(pid: u32, state: &Path) -> Vec<u8> {
        use crate::daemon::registry::DaemonRecord;
        use crate::util::js_number::JsUint;
        use crate::util::process as system;
        use crate::util::process_start::ProcessStart;
        let ProcessStart::Live(start) = system::start_of(pid) else {
            panic!("the start of pid {pid} could not be read");
        };
        let record = DaemonRecord::new(
            pid,
            JsUint::new(start).expect("a start below the bound"),
            MeshId::from("abcdefghijkmnpqr"),
            Nickname::from("nick"),
            state.to_path_buf(),
        );
        record.to_line().expect("a record line").into_bytes()
    }

    fn pid_in_record(path: &Path) -> Option<u32> {
        let record = registry::read_record(path).expect("the lock file reads");
        record.map(|record| record.pid)
    }

    fn private_file(path: &Path, bytes: &[u8]) {
        use std::os::unix::fs::OpenOptionsExt as _;
        let mut options = fs::OpenOptions::new();
        options.write(true).create_new(true).mode(0o600);
        let mut file = options.open(path).expect("a private file");
        io::Write::write_all(&mut file, bytes).expect("the bytes are written");
    }

    fn locked_file(path: &Path) -> File {
        let file = File::create(path).expect("a lock file");
        file.try_lock().expect("the lock is free");
        file
    }

    #[test]
    fn a_refresh_makes_the_access_time_of_each_kept_file_new_and_keeps_its_modification_time() {
        let _guard = ::habilis_network_test_tracing::init();
        let dir = TempDir::new("all");
        let state = dir.path().join("nick.state.json");
        let (held_daemon_lock, daemon_lock) = daemon_lock_of(dir.path(), &state);
        let key_lock = dir.path().join("nick.state.key.lock");
        let chunks = dir.path().join("nick.chunks");
        let chunk = chunks.join("chunks").join("ab").join("abcd");
        let map = chunks.join("maps").join("root");
        let binds = chunks.join("binds.tsv");
        fs::create_dir_all(chunk.parent().expect("a shard")).expect("a shard folder");
        fs::create_dir_all(map.parent().expect("maps")).expect("a maps folder");
        let state_files: Vec<PathBuf> = ["key", "run", "run.lock"]
            .into_iter()
            .map(|extension| state.with_extension(extension))
            .collect();
        let mut kept: Vec<PathBuf> = vec![daemon_lock, key_lock.clone()];
        kept.extend(state_files);
        kept.extend([chunk, map, binds]);
        for path in &kept[2..] {
            fs::write(path, b"x").expect("a kept file");
        }
        let mut fresh = KeepFresh::new(
            Some(held_daemon_lock),
            // shared as the run shares it with its keys
            Some(Arc::new(KeyLock::new(locked_file(&key_lock)))),
            Some(&state),
            Some(chunks),
        );
        for path in &kept {
            backdate(path);
        }
        let modified: Vec<SystemTime> = kept.iter().map(|path| modified_of(path)).collect();

        // The caller walks the folder that the refresh gives, as the state tick does.
        let walked: PathBuf = fresh
            .refresh(SystemTime::now())
            .expect("the first refresh gives the chunk folder to walk");
        folder_walk::touch_files_under(&walked);

        let with_times = kept.iter().zip(modified);
        for (path, before) in with_times {
            let after = times_of(path);
            let accessed = after.accessed().expect("an access time");
            assert!(
                age(accessed) < Duration::from_mins(1),
                "the access time of {} is {:?} old: the cleaner deletes the file",
                path.display(),
                age(accessed)
            );
            assert_eq!(
                after.modified().expect("a modification time"),
                before,
                "{} keeps its modification time: the wait for the run lock reads it as the sign of a start",
                path.display()
            );
        }
    }

    #[test]
    fn a_refresh_makes_no_file_that_is_gone() {
        let _guard = ::habilis_network_test_tracing::init();
        let dir = TempDir::new("gone");
        let state = dir.path().join("nick.state.json");
        let chunks = dir.path().join("nick.chunks");
        let mut fresh = KeepFresh::new(None, None, Some(&state), Some(chunks));

        fresh.refresh(SystemTime::now());

        let entries = fs::read_dir(dir.path()).expect("the folder");
        let left: Vec<PathBuf> = entries
            .map(|entry| entry.expect("an entry").path())
            .collect();
        assert!(left.is_empty(), "a refresh made {left:?}");
    }

    #[test]
    fn a_refresh_follows_no_link() {
        let _guard = ::habilis_network_test_tracing::init();
        let dir = TempDir::new("link");
        let outside = dir.path().join("outside");
        fs::create_dir_all(&outside).expect("a folder outside");
        let target = outside.join("target");
        fs::write(&target, b"x").expect("a target");
        let state = dir.path().join("nick.state.json");
        let chunks = dir.path().join("nick.chunks");
        fs::create_dir_all(&chunks).expect("a chunk folder");
        unix_fs::symlink(&target, state.with_extension("key")).expect("a link at the key");
        unix_fs::symlink(&outside, chunks.join("chunks")).expect("a link in the chunk folder");
        backdate(&target);
        let mut fresh = KeepFresh::new(None, None, Some(&state), Some(chunks));

        fresh.refresh(SystemTime::now());

        let accessed = times_of(&target).accessed().expect("an access time");
        assert!(
            age(accessed) > Duration::from_hours(72),
            "a refresh went through a link and moved the access time of {}",
            target.display()
        );
    }

    #[test]
    fn a_refresh_walks_the_chunk_folder_once_an_hour_and_the_member_key_at_each_tick() {
        let _guard = ::habilis_network_test_tracing::init();
        let dir = TempDir::new("hour");
        let state = dir.path().join("nick.state.json");
        let key = state.with_extension("key");
        let chunks = dir.path().join("nick.chunks");
        let chunk = chunks.join("chunks").join("ab").join("abcd");
        fs::create_dir_all(chunk.parent().expect("a shard")).expect("a shard folder");
        fs::write(&key, b"x").expect("a member key");
        fs::write(&chunk, b"x").expect("a chunk");
        let mut fresh = KeepFresh::new(None, None, Some(&state), Some(chunks.clone()));
        let start = SystemTime::now();
        assert_eq!(
            fresh.refresh(start),
            Some(chunks),
            "the first refresh did not give the chunk folder to walk"
        );
        backdate(&key);
        backdate(&chunk);

        let early = fresh.refresh(start + Duration::from_mins(59));

        let key_age = age(times_of(&key).accessed().expect("an access time"));
        let chunk_age = age(times_of(&chunk).accessed().expect("an access time"));
        assert!(
            key_age < Duration::from_mins(1),
            "each tick refreshes the member key, which is {key_age:?} old"
        );
        assert!(
            chunk_age > Duration::from_hours(72),
            "a refresh touched the chunk folder: up to 16k files on the runtime"
        );
        assert_eq!(
            early, None,
            "a walk 59 min after the last one: up to 16k files each 10 s"
        );

        let due = fresh.refresh(start + Duration::from_hours(1));
        let walked: &Path = due.as_deref().expect("the walk an hour after the last one");
        folder_walk::touch_files_under(walked);

        let walked_age = age(times_of(&chunk).accessed().expect("an access time"));
        assert!(
            walked_age < Duration::from_mins(1),
            "the walk an hour after the last one left the chunk {walked_age:?} old"
        );
    }

    #[test]
    fn a_refresh_makes_a_deleted_daemon_lock_file_again_and_holds_it() {
        let _guard = ::habilis_network_test_tracing::init();
        let dir = TempDir::new("lock-gone");
        let state = dir.path().join("nick.state.json");
        let (lock, path) = daemon_lock_of(dir.path(), &state);
        let mut fresh = KeepFresh::new(Some(lock), None, None, None);
        fs::remove_file(&path).expect("the cleaner deletes the lock file");

        fresh.refresh(SystemTime::now());

        assert_eq!(
            pid_in_record(&path),
            Some(process::id()),
            "the lock file was not made again with the record of this daemon: the registry does not find it"
        );
        assert!(
            lock_is_held(&path),
            "the lock file that was made again is not held: a twin start takes it"
        );
    }

    // A leave opened the lock file and waits on its lock for the daemon to end. A cleaner deletes the path, and the
    // refresh takes the lock again on a new file: the daemon still runs, so the wait goes on.
    #[test]
    fn a_wait_for_the_end_of_the_daemon_does_not_end_when_the_refresh_makes_the_lock_file_again() {
        let _guard = ::habilis_network_test_tracing::init();
        let dir = TempDir::new("lock-wait");
        let state = dir.path().join("nick.state.json");
        let (lock, path) = daemon_lock_of(dir.path(), &state);
        let mut fresh = KeepFresh::new(Some(lock), None, None, None);
        let (ended_tx, ended_rx) = mpsc::channel();
        // `registry::wait_daemon_lock`, split at the open: the waiter opens the file before the cleaner deletes it,
        // then waits.
        let opened = File::open(&path).expect("the waiter opens the lock file");
        let waited_path = path.clone();
        let waiter = thread::spawn(move || {
            let waited = registry::wait_on_opened(opened, &waited_path);
            ended_tx.send(()).expect("the test waits for the end");
            drop(waited);
        });
        fs::remove_file(&path).expect("the cleaner deletes the lock file");

        fresh.refresh(SystemTime::now());

        let ended_early = ended_rx.recv_timeout(Duration::from_millis(500)).is_ok();
        drop(fresh);
        let ended_at_drop = ended_rx.recv_timeout(Duration::from_secs(5)).is_ok();
        waiter.join().expect("the waiter ends");
        assert!(
            !ended_early,
            "the wait ended while the daemon still ran: the restore unlocked the old lock file"
        );
        assert!(ended_at_drop, "the wait did not end when the daemon ended");
    }

    /// Holds the lock of the locks folder of `lock_path` in another thread, as a start or a run in another process
    /// holds it, until the sender drops.
    fn hold_locks_folder_in_a_thread(lock_path: &Path) -> (mpsc::Sender<()>, JoinHandle<()>) {
        let folder = File::open(lock_path.parent().expect("the locks folder"))
            .expect("the locks folder opens");
        folder.lock().expect("the locks folder is locked");
        let (release_tx, release_rx): (mpsc::Sender<()>, mpsc::Receiver<()>) = mpsc::channel();
        let holder = thread::spawn(move || {
            // A closed channel is the release too.
            let _released: Result<(), mpsc::RecvError> = release_rx.recv();
            drop(folder.unlock());
        });
        (release_tx, holder)
    }

    // A run checks that it holds its lock file, then it removes its files. A start that takes a new lock file between
    // the 2 steps (after a cleaner deleted the old one) would lose its socket and its chunk folder. The start holds
    // the locks folder while it takes the lock file, so the end of the run waits for it.
    #[test]
    fn the_end_of_a_daemon_removes_no_file_while_a_start_holds_the_locks_folder() {
        use crate::daemon::shutdown::OwnedFiles;
        let _guard = ::habilis_network_test_tracing::init();
        let dir = TempDir::new("release-waits");
        let state = dir.path().join("nick.state.json");
        let (lock, path) = daemon_lock_of(dir.path(), &state);
        let socket = dir.path().join("nick.ipc.sock");
        let chunks = dir.path().join("nick.chunks");
        fs::write(&socket, b"x").expect("a socket file");
        fs::create_dir_all(&chunks).expect("a chunk folder");
        let owned = OwnedFiles {
            socket: Some(socket.clone()),
            chunks: Some(chunks.clone()),
        };
        let mut fresh = KeepFresh::new(Some(lock), None, None, None);
        let (release_tx, holder) = hold_locks_folder_in_a_thread(&path);
        let (ended_tx, ended_rx) = mpsc::channel();
        let ender = thread::spawn(move || {
            let _aside: Option<PathBuf> = on_runtime(false, fresh.release(&owned));
            ended_tx.send(()).expect("the test waits for the end");
        });

        let early_end = ended_rx.recv_timeout(Duration::from_millis(300)).is_ok();
        let kept_while_held = socket.exists() && chunks.exists();
        drop(release_tx);
        let late_end = ended_rx.recv_timeout(Duration::from_secs(5)).is_ok();
        holder.join().expect("the holder ends");
        ender.join().expect("the end ends");
        assert!(
            !early_end && kept_while_held,
            "the end of the daemon removed its files while a start held the locks folder"
        );
        assert!(
            late_end && !socket.exists() && !chunks.exists(),
            "the end of the daemon did not remove its files once the start let the locks folder go"
        );
    }

    // The refresh runs on the event loop, so it does not wait for the locks folder: while another holds it, the
    // refresh skips the restore of the lock file in this turn, and the next turn makes the file again.
    #[test]
    fn a_refresh_skips_the_lock_restore_while_another_holds_the_locks_folder() {
        let _guard = ::habilis_network_test_tracing::init();
        let dir = TempDir::new("refresh-skips");
        let state = dir.path().join("nick.state.json");
        let (lock, path) = daemon_lock_of(dir.path(), &state);
        let mut fresh = KeepFresh::new(Some(lock), None, None, None);
        fs::remove_file(&path).expect("the cleaner deletes the lock file");
        let (release_tx, holder) = hold_locks_folder_in_a_thread(&path);
        let (done_tx, done_rx) = mpsc::channel();
        let refresher = thread::spawn(move || {
            fresh.refresh(SystemTime::now());
            done_tx.send(()).expect("the test waits for the refresh");
            fresh
        });

        let returned = done_rx.recv_timeout(Duration::from_secs(2)).is_ok();
        let skipped = !path.exists();
        drop(release_tx);
        let mut back: KeepFresh = refresher.join().expect("the refresh ends");
        holder.join().expect("the holder ends");
        back.refresh(SystemTime::now());
        let restored = path.exists();
        assert!(
            returned,
            "the refresh waited for the locks folder that another held"
        );
        assert!(
            skipped,
            "the refresh made the lock file again while another held the locks folder"
        );
        assert!(
            restored,
            "the next refresh did not make the lock file again once the folder was free"
        );
    }

    // A start that finds the locks folder held for the whole cap fails with the typed error, and does not wait more.
    #[test]
    fn a_start_fails_with_a_typed_error_once_the_locks_folder_stays_held_past_the_cap() {
        use crate::daemon::SetupError;
        let _guard = ::habilis_network_test_tracing::init();
        let dir = TempDir::new("start-cap");
        let state = dir.path().join("nick.state.json");
        let (lock, path) = daemon_lock_of(dir.path(), &state);
        drop(lock);
        let (release_tx, holder) = hold_locks_folder_in_a_thread(&path);
        let (done_tx, done_rx) = mpsc::channel();
        let base = dir.path().to_path_buf();
        let starter = thread::spawn(move || {
            let mesh = MeshId::from("abcdefghijkmnpqr");
            let author = Nickname::from("nick");
            let taken = on_runtime(
                true,
                setup::hold_daemon_lock(Some(&base), &mesh, &author, Some(&state)),
            );
            let typed: Option<bool> = taken.err().map(|error| {
                let setup_error: Option<&SetupError> = error.downcast_ref();
                matches!(setup_error, Some(SetupError::LocksFolderHeld { .. }))
            });
            done_tx.send(typed).expect("the test waits for the start");
        });

        let outcome: Option<Option<bool>> = done_rx.recv_timeout(Duration::from_secs(3)).ok();
        drop(release_tx);
        starter.join().expect("the start ends");
        holder.join().expect("the holder ends");
        assert_eq!(
            outcome,
            Some(Some(true)),
            "the start did not fail with LocksFolderHeld once the cap passed (None: it still waited)"
        );
    }

    // The end of a run waits for the locks folder for a bounded time: past the cap it leaves its files, as it does
    // beside a twin, and says so in the log.
    #[test]
    fn the_end_of_a_daemon_leaves_its_files_once_the_locks_folder_stays_held_past_the_cap() {
        use crate::daemon::shutdown::OwnedFiles;
        let guard = ::habilis_network_test_tracing::init();
        guard.expect_warn("habilis_network::lifecycle", "the locks folder");
        let dir = TempDir::new("release-cap");
        let state = dir.path().join("nick.state.json");
        let (lock, path) = daemon_lock_of(dir.path(), &state);
        let socket = dir.path().join("nick.ipc.sock");
        let chunks = dir.path().join("nick.chunks");
        fs::write(&socket, b"x").expect("a socket file");
        fs::create_dir_all(&chunks).expect("a chunk folder");
        let owned = OwnedFiles {
            socket: Some(socket.clone()),
            chunks: Some(chunks.clone()),
        };
        let mut fresh = KeepFresh::new(Some(lock), None, None, None);
        let (release_tx, holder) = hold_locks_folder_in_a_thread(&path);
        let (ended_tx, ended_rx) = mpsc::channel();
        // The name of the test thread, so that the log guard counts the WARN of the end as a line of this test.
        let test_name: String = thread::current().name().unwrap_or_default().to_owned();
        let ender = thread::Builder::new()
            .name(test_name)
            .spawn(move || {
                let _aside: Option<PathBuf> = on_runtime(true, fresh.release(&owned));
                ended_tx.send(()).expect("the test waits for the end");
            })
            .expect("a thread for the end");

        let returned = ended_rx.recv_timeout(Duration::from_secs(3)).is_ok();
        let kept = socket.exists() && chunks.exists();
        drop(release_tx);
        ender.join().expect("the end ends");
        holder.join().expect("the holder ends");
        assert!(
            returned,
            "the end of the daemon still waited for the locks folder after the cap"
        );
        assert!(
            kept,
            "the end of the daemon removed its files with no hold of the locks folder"
        );
    }

    // The end of a run runs inside the leave, which aborts the loop at its own deadline. The wait of the end for the
    // locks folder fits in the part of the leave that the other steps of the end leave to it.
    #[test]
    fn the_end_of_a_run_waits_for_the_locks_folder_within_the_leave() {
        use crate::daemon::shutdown::OwnedFiles;
        use crate::util::tuning;
        let guard = ::habilis_network_test_tracing::init();
        guard.expect_warn("habilis_network::lifecycle", "the locks folder");
        let dir = TempDir::new("release-in-leave");
        let state = dir.path().join("nick.state.json");
        let (lock, path) = daemon_lock_of(dir.path(), &state);
        let mut fresh = KeepFresh::new(Some(lock), None, None, None);
        let (release_tx, holder) = hold_locks_folder_in_a_thread(&path);
        let other_steps = tuning::LEFT_PROPAGATION
            .saturating_add(tuning::ROUTER_SHUTDOWN)
            .saturating_add(tuning::RENDEZVOUS_CLOSE.saturating_mul(3));
        let left_to_the_end = tuning::NODE_LEAVE.saturating_sub(other_steps);

        let waited: Duration = on_runtime(true, async {
            let started = time::Instant::now();
            let _aside: Option<PathBuf> = fresh.release(&OwnedFiles::default()).await;
            started.elapsed()
        });
        drop(release_tx);
        holder.join().expect("the holder ends");
        assert!(
            waited <= left_to_the_end,
            "the end waited {waited:?} for the locks folder, past the {left_to_the_end:?} that the leave leaves to it"
        );
    }

    // The other side: a start waits while a run holds the locks folder for its check and its removal.
    #[test]
    fn a_start_waits_while_another_holds_the_locks_folder() {
        let _guard = ::habilis_network_test_tracing::init();
        let dir = TempDir::new("start-waits");
        let state = dir.path().join("nick.state.json");
        let (lock, path) = daemon_lock_of(dir.path(), &state);
        drop(lock);
        let (release_tx, holder) = hold_locks_folder_in_a_thread(&path);
        let base = dir.path().to_path_buf();
        let (taken_tx, taken_rx) = mpsc::channel();
        let starter = thread::spawn(move || {
            let mesh = MeshId::from("abcdefghijkmnpqr");
            let author = Nickname::from("nick");
            let taken = on_runtime(
                false,
                setup::hold_daemon_lock(Some(&base), &mesh, &author, Some(&state)),
            );
            taken_tx.send(()).expect("the test waits for the start");
            drop(taken);
        });

        let early_take = taken_rx.recv_timeout(Duration::from_millis(300)).is_ok();
        drop(release_tx);
        let late_take = taken_rx.recv_timeout(Duration::from_secs(5)).is_ok();
        holder.join().expect("the holder ends");
        starter.join().expect("the start ends");
        assert!(
            !early_take,
            "a start took the daemon lock while another held the locks folder"
        );
        assert!(
            late_take,
            "the start did not take the lock once the folder was free"
        );
    }

    #[test]
    fn a_refresh_takes_a_lock_file_that_a_refused_start_left_at_the_path() {
        let _guard = ::habilis_network_test_tracing::init();
        let dir = TempDir::new("lock-left");
        let state = dir.path().join("nick.state.json");
        let (lock, path) = daemon_lock_of(dir.path(), &state);
        let mut fresh = KeepFresh::new(Some(lock), None, None, None);
        fs::remove_file(&path).expect("the cleaner deletes the lock file");
        fs::write(&path, b"a line of a start that was refused\n")
            .expect("a file that nobody holds");

        fresh.refresh(SystemTime::now());

        assert_eq!(
            pid_in_record(&path),
            Some(process::id()),
            "the lock file at the path does not hold the record of this daemon"
        );
        assert!(lock_is_held(&path), "the lock file at the path is not held");
        assert_eq!(
            fresh.standing,
            Standing::Holds,
            "a file that nobody held is no twin"
        );
    }

    #[test]
    fn a_refresh_sees_a_twin_that_holds_a_new_lock_file_and_leaves_it() {
        let guard = ::habilis_network_test_tracing::init();
        guard.expect_warn(
            "habilis_network::lifecycle",
            "another daemon of this nickname holds a new one",
        );
        let dir = TempDir::new("lock-twin");
        let state = dir.path().join("nick.state.json");
        let (lock, path) = daemon_lock_of(dir.path(), &state);
        let mut fresh = KeepFresh::new(Some(lock), None, None, None);
        fs::remove_file(&path).expect("the cleaner deletes the lock file");
        let mut twin_process = process::Command::new("sleep")
            .arg("60")
            .spawn()
            .expect("a process that stands for the twin");
        let twin = locked_file(&path);
        let twin_record = record_of(twin_process.id(), &state);
        fs::write(&path, &twin_record).expect("the twin writes its record");

        fresh.refresh(SystemTime::now());

        assert_eq!(
            fresh.standing,
            Standing::BesideTwin,
            "the refresh did not see that another daemon holds the lock file"
        );
        assert_eq!(
            fs::read(&path).expect("the lock file of the twin"),
            twin_record,
            "the refresh wrote into the lock file of the twin"
        );

        drop(twin);
        drop(twin_process.kill());
        drop(twin_process.wait());
        fresh.refresh(SystemTime::now());

        assert_eq!(
            pid_in_record(&path),
            Some(process::id()),
            "the lock that the twin let go was not taken by the next refresh"
        );
        assert_eq!(fresh.standing, Standing::Holds, "the twin is gone");
    }

    // A cleaner deleted the lock file, and a twin start holds a new one and bound its socket at the same path. The end
    // of this daemon must leave the socket and the chunk folder of the twin.
    #[tokio::test]
    async fn the_end_of_a_daemon_beside_a_twin_leaves_the_socket_and_the_chunk_folder_of_the_twin()
    {
        use crate::daemon::shutdown::OwnedFiles;
        use crate::transport::ipc;
        use std::os::unix::fs::PermissionsExt as _;
        let guard = ::habilis_network_test_tracing::init();
        guard.expect_warn(
            "habilis_network::lifecycle",
            "another daemon of this nickname holds a new one",
        );
        let dir = TempDir::new("kt");
        fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700))
            .expect("a private runtime base");
        let state = dir.path().join("nick.state.json");
        let chunks = dir.path().join("nick.chunks");
        fs::create_dir_all(&chunks).expect("a chunk folder");
        let (lock, path) = daemon_lock_of(dir.path(), &state);
        let mut fresh = KeepFresh::new(Some(lock), None, None, None);
        fs::remove_file(&path).expect("the cleaner deletes the lock file");
        let mut twin_process = process::Command::new("sleep")
            .arg("60")
            .spawn()
            .expect("a process that stands for the twin");
        let twin = locked_file(&path);
        fs::write(&path, record_of(twin_process.id(), &state)).expect("the twin writes its record");
        let mesh = MeshId::from("abcdefghijkmnpqr");
        let author = Nickname::from("nick");
        let twin_listener =
            ipc::bind(dir.path(), &mesh, &author).expect("the twin binds its socket");
        let socket = PathBuf::from(ipc::socket_path(dir.path(), &mesh, &author));
        let owned = OwnedFiles {
            socket: Some(socket.clone()),
            chunks: Some(chunks.clone()),
        };

        let _aside: Option<PathBuf> = fresh.release(&owned).await;

        let socket_stays = socket.exists();
        let chunks_stay = chunks.exists();
        drop(twin_listener);
        drop(twin);
        drop(twin_process.kill());
        drop(twin_process.wait());
        assert!(
            socket_stays,
            "the end of the daemon removed the socket of its twin"
        );
        assert!(
            chunks_stay,
            "the end of the daemon removed the chunk folder of its twin"
        );
    }

    // A cleaner deleted the lock file, and a process that no live record names holds a new one: it can be a start of
    // this nickname that has not written its record yet, and the socket and the chunk folder at the path can be its
    // own. The end of this daemon leaves them.
    #[test]
    fn the_end_of_a_daemon_that_lost_its_lock_leaves_the_socket_and_the_chunk_folder() {
        use crate::daemon::shutdown::OwnedFiles;
        let _guard = ::habilis_network_test_tracing::init();
        let dir = socket_base("kx");
        let state = dir.path().join("nick.state.json");
        let chunks = dir.path().join("nick.chunks");
        fs::create_dir_all(&chunks).expect("a chunk folder");
        let socket = dir.path().join("nick.ipc.sock");
        let other = socket_of_another(&socket);
        let (lock, path) = daemon_lock_of(dir.path(), &state);
        let mut fresh = KeepFresh::new(Some(lock), None, None, None);
        fs::remove_file(&path).expect("the cleaner deletes the lock file");
        let holder = locked_file(&path);
        let owned = OwnedFiles {
            socket: Some(socket.clone()),
            chunks: Some(chunks.clone()),
        };

        let _aside: Option<PathBuf> = on_runtime(false, fresh.release(&owned));

        let socket_stays = socket.exists();
        let chunks_stay = chunks.exists();
        drop(other);
        drop(holder);
        assert!(
            socket_stays,
            "the end of the daemon removed the socket at a path whose lock another process holds"
        );
        assert!(
            chunks_stay,
            "the end of the daemon removed the chunk folder at a path whose lock another process holds"
        );
    }

    // A held lock file is a twin only when its record names a live daemon that is not this one: a file that a start
    // of this process holds, or one whose record names no live daemon, is no twin.
    #[test]
    fn a_refresh_sees_no_twin_in_a_held_lock_file_with_no_live_record_of_another_daemon() {
        let _guard = ::habilis_network_test_tracing::init();
        let dir = TempDir::new("lock-no-twin");
        let state = dir.path().join("nick.state.json");
        let (lock, path) = daemon_lock_of(dir.path(), &state);
        let mut fresh = KeepFresh::new(Some(lock), None, None, None);
        fs::remove_file(&path).expect("the cleaner deletes the lock file");
        let holder = locked_file(&path);
        fs::write(&path, b"no record of a daemon\n").expect("a line that is no record");

        fresh.refresh(SystemTime::now());

        drop(holder);
        assert_eq!(
            fresh.standing,
            Standing::Lost,
            "a held lock file with no live record of another daemon was taken for a twin"
        );
    }

    // A key file that the copy cannot open (another mode, another owner) does not take the place of the copy: a
    // cleaner that deletes it later leaves the copy to write the key again.
    #[test]
    fn a_refresh_keeps_its_copy_of_the_member_key_when_the_file_at_the_path_cannot_be_opened() {
        use std::os::unix::fs::PermissionsExt as _;
        let _guard = ::habilis_network_test_tracing::init();
        let dir = TempDir::new("key-unopened");
        let state = dir.path().join("nick.state.json");
        let key = state.with_extension("key");
        private_file(&key, b"the member key");
        let mut fresh = KeepFresh::new(None, None, Some(&state), None);
        fs::remove_file(&key).expect("the key file goes");
        fs::write(&key, b"a file that others can read").expect("a file at the path");
        fs::set_permissions(&key, fs::Permissions::from_mode(0o644)).expect("a mode for others");

        fresh.refresh(SystemTime::now());
        fs::remove_file(&key).expect("the cleaner deletes the file");
        fresh.refresh(SystemTime::now());

        assert_eq!(
            fs::read(&key).ok(),
            Some(b"the member key".to_vec()),
            "the copy of the member key was lost to a file that it could not open"
        );
    }

    // A lock of the member key that cannot be taken again does not let the restore write the key: the files of a key
    // are written only while this run holds its lock.
    #[test]
    fn a_refresh_writes_no_member_key_while_the_lock_of_the_key_cannot_be_taken_again() {
        let guard = ::habilis_network_test_tracing::init();
        guard.allow_error(
            "habilis_network::lifecycle",
            "the lock file of the member key could not be made again",
        );
        let dir = TempDir::new("key-lock-fails");
        let state = dir.path().join("nick.state.json");
        let key = state.with_extension("key");
        let key_lock = state.with_extension("key.lock");
        private_file(&key, b"the member key");
        let mut fresh = KeepFresh::new(
            None,
            // shared as the run shares it with its keys
            Some(Arc::new(KeyLock::new(locked_file(&key_lock)))),
            Some(&state),
            None,
        );
        fs::remove_file(&key_lock).expect("the cleaner deletes the lock file");
        fs::create_dir(&key_lock).expect("a folder where the lock file was");
        fs::remove_file(&key).expect("the cleaner deletes the key");

        fresh.refresh(SystemTime::now());

        assert!(
            !key.exists(),
            "the restore wrote the member key while it could not take the lock of the key"
        );
    }

    /// A private runtime base for a socket test, with a short path: a socket path has a limit of some 100 bytes.
    fn socket_base(tag: &str) -> TempDir {
        use std::os::unix::fs::PermissionsExt as _;
        let dir = TempDir::new(tag);
        fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700))
            .expect("a private runtime base");
        dir
    }

    /// The control socket of `nick` on the test mesh under `base`, bound as a run binds it.
    fn kept_socket_under(base: &Path) -> KeptSocket {
        KeptSocket::bind(
            base,
            &MeshId::from("abcdefghijkmnpqr"),
            &Nickname::from("nick"),
            Box::new(|listener| tokio::spawn(hold_listener(listener))),
        )
        .expect("the control socket is bound")
    }

    /// The device and the inode of the file at `path`.
    fn file_id_of(path: &Path) -> (u64, u64) {
        use std::os::unix::fs::MetadataExt as _;
        let meta = fs::symlink_metadata(path).expect("a file at the path");
        (meta.dev(), meta.ino())
    }

    /// Binds a socket at `path` for another process, and gives its listener.
    fn socket_of_another(path: &Path) -> UnixListener {
        drop(fs::remove_file(path));
        UnixListener::bind(path).expect("another process binds the path")
    }

    // A cleaner deleted the socket file under a live daemon: its listener answers nobody, and a client finds no
    // daemon. The refresh binds the socket again.
    #[test]
    fn a_refresh_binds_the_control_socket_again_when_its_file_is_gone() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let dir = socket_base("ks");
            let socket = kept_socket_under(dir.path());
            let path = socket.path().to_path_buf();
            let mut fresh = KeepFresh::default();
            fresh.keep_socket(Some(socket));
            fs::remove_file(&path).expect("the cleaner deletes the socket file");

            fresh.refresh(SystemTime::now());

            let mesh = MeshId::from("abcdefghijkmnpqr");
            let answers = ipc::daemon_answers(dir.path(), &mesh, &Nickname::from("nick")).await;
            drop(fresh);
            assert!(
                answers,
                "no daemon answers at the socket path after the refresh"
            );
        });
    }

    // A file that is not the socket of this daemon took its path: the refresh binds the socket again.
    #[test]
    fn a_refresh_binds_the_control_socket_again_when_another_file_replaced_it() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let dir = socket_base("kr");
            let socket = kept_socket_under(dir.path());
            let path = socket.path().to_path_buf();
            let mut fresh = KeepFresh::default();
            fresh.keep_socket(Some(socket));
            fs::remove_file(&path).expect("the socket file goes");
            fs::write(&path, b"a regular file").expect("another file at the path");

            fresh.refresh(SystemTime::now());

            let mesh = MeshId::from("abcdefghijkmnpqr");
            let answers = ipc::daemon_answers(dir.path(), &mesh, &Nickname::from("nick")).await;
            drop(fresh);
            assert!(
                answers,
                "the refresh left a regular file in the place of the socket"
            );
        });
    }

    // A socket file that is still the one the listener bound is not bound again: a second bind would drop the
    // connections that the first one queued.
    #[test]
    fn a_refresh_does_not_bind_an_intact_control_socket_again() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let dir = socket_base("ki");
            let socket = kept_socket_under(dir.path());
            let path = socket.path().to_path_buf();
            let before = file_id_of(&path);
            let mut fresh = KeepFresh::default();
            fresh.keep_socket(Some(socket));

            fresh.refresh(SystemTime::now());

            let after = file_id_of(&path);
            drop(fresh);
            assert_eq!(before, after, "the refresh bound an intact socket again");
        });
    }

    // A cleaner deleted the lock file, and a process that no live record names holds a new one: it can be a start of
    // this nickname that has not written its record yet. The socket at the path is not this daemon's to take.
    #[test]
    fn a_refresh_does_not_bind_the_socket_while_a_process_with_no_live_record_holds_the_lock() {
        ::habilis_network_test_tracing::run(::habilis_network_test_tracing::init(), async {
            let dir = socket_base("kn");
            let state = dir.path().join("nick.state.json");
            let (lock, lock_path) = daemon_lock_of(dir.path(), &state);
            let socket = kept_socket_under(dir.path());
            let path = socket.path().to_path_buf();
            let mut fresh = KeepFresh::new(Some(lock), None, None, None);
            fresh.keep_socket(Some(socket));
            fs::remove_file(&lock_path).expect("the cleaner deletes the lock file");
            let holder = locked_file(&lock_path);
            let other = socket_of_another(&path);
            let other_id = file_id_of(&path);

            fresh.refresh(SystemTime::now());

            let after = file_id_of(&path);
            drop(fresh);
            drop(other);
            drop(holder);
            assert_eq!(
                after, other_id,
                "the refresh took the socket path from the process that holds the lock"
            );
        });
    }

    // A twin holds the lock file and bound its own socket at the path: the refresh leaves that socket.
    #[test]
    fn a_refresh_does_not_bind_the_socket_beside_a_twin() {
        let guard = ::habilis_network_test_tracing::init();
        guard.expect_warn(
            "habilis_network::lifecycle",
            "another daemon of this nickname holds a new one",
        );
        ::habilis_network_test_tracing::run(guard, async {
            let dir = socket_base("kw");
            let state = dir.path().join("nick.state.json");
            let (lock, lock_path) = daemon_lock_of(dir.path(), &state);
            let socket = kept_socket_under(dir.path());
            let path = socket.path().to_path_buf();
            let mut fresh = KeepFresh::new(Some(lock), None, None, None);
            fresh.keep_socket(Some(socket));
            fs::remove_file(&lock_path).expect("the cleaner deletes the lock file");
            let mut twin_process = process::Command::new("sleep")
                .arg("60")
                .spawn()
                .expect("a process that stands for the twin");
            let twin = locked_file(&lock_path);
            fs::write(&lock_path, record_of(twin_process.id(), &state))
                .expect("the twin writes its record");
            let twin_socket = socket_of_another(&path);
            let twin_id = file_id_of(&path);

            fresh.refresh(SystemTime::now());

            let after = file_id_of(&path);
            drop(fresh);
            drop(twin_socket);
            drop(twin);
            drop(twin_process.kill());
            drop(twin_process.wait());
            assert_eq!(
                after, twin_id,
                "the refresh took the socket path from the twin"
            );
        });
    }

    /// A private folder with the member key `nick.key` in it, and the open copy of the key that a run holds.
    fn kept_key(tag: &str) -> (TempDir, PathBuf, File) {
        let dir = socket_base(tag);
        let key = dir.path().join("nick.key");
        fs::write(&key, b"the bytes of the key").expect("a member key");
        let copy = File::open(&key).expect("the copy of the key");
        (dir, key, copy)
    }

    // A run that died between the create of its temp file and its removal left the temp file. A later run of the
    // same pid writes the key again all the same.
    #[test]
    fn a_leftover_temp_file_of_an_earlier_restore_does_not_stop_the_write() {
        let _guard = ::habilis_network_test_tracing::init();
        let (dir, key, copy) = kept_key("kl");
        let leftover = dir
            .path()
            .join(format!(".nick.key.restore-{}", process::id()));
        fs::write(&leftover, b"half a key").expect("a leftover temp file");
        fs::remove_file(&key).expect("the cleaner deletes the key");

        let written = super::write_again(&key, &copy);

        let bytes = fs::read(&key);
        assert!(
            matches!(written, Ok(Some(_))),
            "the leftover temp file stopped the write: {written:?}"
        );
        assert_eq!(
            bytes.expect("the key is back"),
            b"the bytes of the key",
            "the key holds the bytes of the copy"
        );
        assert!(!leftover.exists(), "the write leaves no temp file");
    }

    // The link put the key at its path, and only the removal of the temp name failed: the key is back, so the write
    // gives it, and the folder sync that makes the new name last still runs.
    #[test]
    fn a_failed_removal_of_the_temp_name_after_the_link_still_gives_the_key() {
        let guard = ::habilis_network_test_tracing::init();
        guard.expect_warn("habilis_network::lifecycle", "could not be removed");
        let (dir, _key, copy) = kept_key("kp");
        let temp = dir.path().join(".nick.key.restore-test");

        let written = super::published(
            Ok(()),
            Err(io::Error::from(io::ErrorKind::PermissionDenied)),
            copy,
            &temp,
        );

        assert!(
            matches!(written, Ok(Some(_))),
            "the write lost the key that its link put at the path: {written:?}"
        );
    }

    // Another write put a file at the path after the check that found none: that file is the newer one, and the
    // write is no failure.
    #[test]
    fn a_file_that_took_the_path_first_is_no_failure_of_the_write() {
        let _guard = ::habilis_network_test_tracing::init();
        let (dir, key, copy) = kept_key("ka");
        fs::remove_file(&key).expect("the cleaner deletes the key");
        fs::write(&key, b"a newer key").expect("another write makes the key");

        let written = super::write_again(&key, &copy);

        let bytes = fs::read(&key);
        let leftover = dir
            .path()
            .join(format!(".nick.key.restore-{}", process::id()));
        assert!(
            matches!(written, Ok(None)),
            "a file that took the path first was taken for a failure: {written:?}"
        );
        assert_eq!(
            bytes.expect("the newer key"),
            b"a newer key",
            "the write keeps the newer file"
        );
        assert!(!leftover.exists(), "the write leaves no temp file");
    }

    async fn hold_listener(listener: Listener) {
        let _held = listener;
        let forever: future::Pending<()> = future::pending();
        forever.await;
    }

    #[test]
    fn a_refresh_makes_the_deleted_files_of_the_member_key_again_from_the_open_copies() {
        use std::os::unix::fs::PermissionsExt as _;
        let _guard = ::habilis_network_test_tracing::init();
        let dir = TempDir::new("key-gone");
        let state = dir.path().join("nick.state.json");
        let key = state.with_extension("key");
        let run = state.with_extension("run");
        let key_lock = state.with_extension("key.lock");
        // The seed and the 8 unused bytes, then the last run, as a start writes them.
        let mut seed: Vec<u8> = (0u8..40).collect();
        seed.extend_from_slice(&7u64.to_le_bytes());
        private_file(&key, &seed);
        private_file(&run, &7u64.to_le_bytes());
        let mut fresh = KeepFresh::new(
            None,
            // shared as the run shares it with its keys
            Some(Arc::new(KeyLock::new(locked_file(&key_lock)))),
            Some(&state),
            None,
        );
        for path in [&key, &run, &key_lock] {
            fs::remove_file(path).expect("the cleaner deletes the file");
        }

        fresh.refresh(SystemTime::now());

        assert_eq!(
            fs::read(&key).ok(),
            Some(seed),
            "the member key was not made again"
        );
        assert_eq!(
            fs::read(&run).ok(),
            Some(7u64.to_le_bytes().to_vec()),
            "the run counter was not made again"
        );
        let key_meta: Metadata = fs::metadata(&key).expect("the key");
        let mode: u32 = key_meta.permissions().mode() & 0o777;
        assert_eq!(
            mode, 0o600,
            "the member key that was made again is not private"
        );
        let entries = fs::read_dir(dir.path()).expect("the state folder");
        let mut left: Vec<String> = entries
            .map(|entry| name_of(&entry.expect("an entry")))
            .collect();
        left.sort();
        assert_eq!(
            left,
            ["nick.state.key", "nick.state.key.lock", "nick.state.run"],
            "the restore left a temp file in the state folder"
        );
        assert!(
            key_lock.exists() && lock_is_held(&key_lock),
            "the lock of the member key was not taken again"
        );
    }

    // Another start of the state path took run 9 while this run lost the lock of the member key: it wrote 9 into the
    // key file, in place, and its counter file is gone. A restore of the old counter (run 7) would let the next start
    // give run 9 again.
    #[test]
    fn a_refresh_does_not_make_a_run_counter_again_below_the_last_run_of_the_key_file() {
        use std::os::unix::fs::FileExt as _;
        let _guard = ::habilis_network_test_tracing::init();
        let dir = TempDir::new("run-behind");
        let state = dir.path().join("nick.state.json");
        let key = state.with_extension("key");
        let run = state.with_extension("run");
        let mut key_bytes: Vec<u8> = vec![1; 40];
        key_bytes.extend_from_slice(&7u64.to_le_bytes());
        private_file(&key, &key_bytes);
        private_file(&run, &7u64.to_le_bytes());
        let mut fresh = KeepFresh::new(None, None, Some(&state), None);
        let key_file = fs::OpenOptions::new()
            .write(true)
            .open(&key)
            .expect("the key file opens");
        key_file
            .write_all_at(&9u64.to_le_bytes(), 40)
            .expect("the other start records its run in the key file");
        fs::remove_file(&run).expect("the cleaner deletes the counter file");

        fresh.refresh(SystemTime::now());

        let restored: Option<Vec<u8>> = fs::read(&run).ok();
        assert_eq!(
            restored, None,
            "the restore made a run counter below the last run that the key file names"
        );
    }

    /// Makes the counter file of `state` with run 7, opens the copies of the run, then lets `change_key` change the
    /// key file and deletes the counter file, as a cleaner does. Gives the counter file after one refresh.
    fn counter_after_a_refresh(
        name: &str,
        key_bytes: Option<&[u8]>,
        change_key: fn(&Path),
    ) -> Option<Vec<u8>> {
        let dir = TempDir::new(name);
        let state = dir.path().join("nick.state.json");
        let key = state.with_extension("key");
        let run = state.with_extension("run");
        if let Some(bytes) = key_bytes {
            private_file(&key, bytes);
        }
        private_file(&run, &7u64.to_le_bytes());
        let mut fresh = KeepFresh::new(None, None, Some(&state), None);
        change_key(&key);
        fs::remove_file(&run).expect("the cleaner deletes the counter file");

        fresh.refresh(SystemTime::now());

        fs::read(&run).ok()
    }

    // The key file names no run: it is shorter than the place of the last run. The counter stays missing, so the next
    // start counts from the clock, as it does for a lost counter, and does not take the old run again.
    #[test]
    fn a_refresh_does_not_make_a_run_counter_again_when_the_key_file_names_no_run() {
        let _guard = ::habilis_network_test_tracing::init();
        let restored = counter_after_a_refresh("run-short-key", Some(&[1; 40]), |_| {});
        assert_eq!(
            restored, None,
            "the restore made a run counter while the key file names no last run"
        );
    }

    // The key file is not one that a start trusts (group and others can read it), so it names no run.
    #[test]
    fn a_refresh_does_not_make_a_run_counter_again_beside_a_key_file_that_is_not_trusted() {
        let _guard = ::habilis_network_test_tracing::init();
        let mut key_bytes: Vec<u8> = vec![1; 40];
        key_bytes.extend_from_slice(&7u64.to_le_bytes());
        let restored = counter_after_a_refresh("run-open-key", Some(&key_bytes), |key| {
            use std::os::unix::fs::PermissionsExt as _;
            fs::set_permissions(key, fs::Permissions::from_mode(0o644)).expect("a mode");
        });
        assert_eq!(
            restored, None,
            "the restore made a run counter beside a key file that a start does not trust"
        );
    }

    // No member key file: the run has no copy of a key, so nothing names the last run.
    #[test]
    fn a_refresh_does_not_make_a_run_counter_again_with_no_member_key() {
        let _guard = ::habilis_network_test_tracing::init();
        let restored = counter_after_a_refresh("run-no-key", None, |_| {});
        assert_eq!(
            restored, None,
            "the restore made a run counter with no member key to name the last run"
        );
    }

    /// Sets the mode of `folder`.
    fn set_mode(folder: &Path, mode: u32) {
        use std::os::unix::fs::PermissionsExt as _;
        fs::set_permissions(folder, fs::Permissions::from_mode(mode)).expect("a mode");
    }

    // A restore of the member key failed, and its error is in the log. Another write then puts a key file at the path,
    // and the copy follows it. That ends the failure: a later failure starts a new streak, and the log gets its error.
    #[test]
    fn a_member_key_file_that_another_write_made_ends_the_streak_of_failures() {
        let guard = ::habilis_network_test_tracing::init();
        guard.allow_error(
            "habilis_network::lifecycle",
            "a file of the member key could not be made again",
        );
        let dir = TempDir::new("key-streak");
        let folder = dir.path().join("state");
        fs::create_dir_all(&folder).expect("a state folder");
        let state = folder.join("nick.state.json");
        let key = state.with_extension("key");
        private_file(&key, b"the first key");
        let mut fresh = KeepFresh::new(None, None, Some(&state), None);
        fs::remove_file(&key).expect("the cleaner deletes the key file");
        set_mode(&folder, 0o500);
        fresh.refresh(SystemTime::now());
        set_mode(&folder, 0o700);
        let failing = fresh.member.as_ref().map(|member| member.key.streak);
        private_file(&key, b"the key that the owner wrote");

        fresh.refresh(SystemTime::now());

        let streak = fresh.member.as_ref().map(|member| member.key.streak);
        assert_eq!(failing, Some(Streak::Failing), "the restore did not fail");
        assert_eq!(
            streak,
            Some(Streak::Clear),
            "the copy followed a new key file, and the streak of failures did not end"
        );
    }

    // The restore linked the member key at its path, but the sync of the folder failed: the folder can be written and
    // not read. A power loss can still undo the link, so the restore is not done: the next refreshes sync the folder
    // again, and the failure lasts until a sync works.
    #[test]
    fn a_restore_whose_folder_sync_failed_syncs_the_folder_on_the_next_refresh() {
        let guard = ::habilis_network_test_tracing::init();
        guard.allow_error("habilis_network::lifecycle", "could not be synced");
        guard.allow_error(
            "habilis_network::lifecycle",
            "a file of the member key could not be made again",
        );
        let dir = TempDir::new("key-sync");
        let folder = dir.path().join("state");
        fs::create_dir_all(&folder).expect("a state folder");
        let state = folder.join("nick.state.json");
        let key = state.with_extension("key");
        private_file(&key, b"the member key");
        let mut fresh = KeepFresh::new(None, None, Some(&state), None);
        fs::remove_file(&key).expect("the cleaner deletes the key file");
        set_mode(&folder, 0o300);
        fresh.refresh(SystemTime::now());
        let linked = fs::symlink_metadata(&key).is_ok();

        fresh.refresh(SystemTime::now());
        let unsynced = fresh.member.as_ref().map(|member| member.key.streak);
        set_mode(&folder, 0o700);
        fresh.refresh(SystemTime::now());
        let synced = fresh.member.as_ref().map(|member| member.key.streak);

        assert!(linked, "the restore did not link the key at its path");
        assert_eq!(
            unsynced,
            Some(Streak::Failing),
            "the folder of the restored key could not be synced, and the next refresh saw no failure"
        );
        assert_eq!(
            synced,
            Some(Streak::Clear),
            "the folder could be synced again, and the failure did not end"
        );
    }

    // A restore of the daemon lock failed. The lock file of this daemon then comes back to its path (a rename back),
    // and the daemon holds it again: the streak of failures ends.
    #[test]
    fn the_lock_file_of_the_daemon_back_at_its_path_ends_the_streak_of_failures() {
        let guard = ::habilis_network_test_tracing::init();
        guard.allow_error("habilis_network::lifecycle", "could not be made again");
        guard.allow_error(
            "habilis_network::lifecycle",
            "the locks folder could not be held",
        );
        let dir = TempDir::new("lock-streak");
        let state = dir.path().join("nick.state.json");
        let (lock, path) = daemon_lock_of(dir.path(), &state);
        let locks = path.parent().expect("the locks folder").to_path_buf();
        let aside = locks.join("aside");
        let mut fresh = KeepFresh::new(Some(lock), None, None, None);
        fs::rename(&path, &aside).expect("the lock file moves aside");
        set_mode(&locks, 0o500);
        fresh.refresh(SystemTime::now());
        set_mode(&locks, 0o700);
        let failing = fresh.daemon_lock_streak;
        fs::rename(&aside, &path).expect("the lock file comes back");

        fresh.refresh(SystemTime::now());

        assert_eq!(failing, Streak::Failing, "the restore did not fail");
        assert_eq!(
            fresh.daemon_lock_streak,
            Streak::Clear,
            "the lock file of the daemon is back at its path, and the streak of failures did not end"
        );
    }

    #[test]
    fn a_refresh_keeps_a_member_key_file_that_another_write_made_and_follows_it() {
        let _guard = ::habilis_network_test_tracing::init();
        let dir = TempDir::new("key-new");
        let state = dir.path().join("nick.state.json");
        let key = state.with_extension("key");
        private_file(&key, b"the first key");
        let mut fresh = KeepFresh::new(None, None, Some(&state), None);
        fs::remove_file(&key).expect("the key file goes");
        private_file(&key, b"the key that the owner wrote");

        fresh.refresh(SystemTime::now());
        fs::remove_file(&key).expect("the cleaner deletes the key file");
        fresh.refresh(SystemTime::now());

        assert_eq!(
            fs::read(&key).ok(),
            Some(b"the key that the owner wrote".to_vec()),
            "the restore wrote an old member key"
        );
    }
}
