use std::fs::File;
use std::mem;
use std::path::PathBuf;

use super::registry::DaemonRecord;

/// The lock of the one live daemon of a nickname on a mesh in a runtime base, held for as long as the daemon runs.
///
/// The drop unlocks explicitly, and does not rely on closing the file: a `flock` belongs to the open file
/// description, and a copy of the descriptor that a child process holds between fork and exec would keep the lock
/// after this file is closed. A restart of the nickname in that moment was refused as "another daemon already
/// runs".
///
/// The drop also cuts the record before the unlock: the lock goes when a setup fails and when a run ends, and a
/// record that stays would name a process that lives on with no daemon, as an in-process driver does. A daemon that
/// dies runs no drop, and its record names a process that is gone.
#[derive(Debug)]
#[must_use = "the lock goes when it drops"]
pub(crate) struct DaemonLock {
    // The lock belongs to the open file, so the file is held until the drop unlocks it.
    file: File,
    claim: DaemonClaim,
}

/// What a run needs to take the daemon lock again when a cleaner of old temp files deleted its file: the runtime
/// base, the path of the lock file, and the record of the run.
#[derive(Debug, Clone)]
pub(crate) struct DaemonClaim {
    /// The runtime base, whose locks folder holds the lock file.
    pub(crate) base: PathBuf,
    /// The lock file.
    pub(crate) lock_path: PathBuf,
    /// The record of this daemon, written into the lock file under the lock.
    pub(crate) record: DaemonRecord,
}

impl DaemonLock {
    /// Wrap the lock file, which holds the lock already, with the claim that took it.
    pub(crate) fn new(file: File, claim: DaemonClaim) -> Self {
        Self { file, claim }
    }

    /// The claim that took the lock.
    pub(crate) fn claim(&self) -> &DaemonClaim {
        &self.claim
    }

    /// Hold the lock of `file` as the lock file, and let go of the old file. A leave that opened the old file before a
    /// cleaner deleted it gets its lock, finds that the path names `file`, and waits on `file`
    /// ([`registry::wait_daemon_lock`](super::registry::wait_daemon_lock)).
    pub(crate) fn replace_file(&mut self, file: File) {
        let old = mem::replace(&mut self.file, file);
        // An unlock that fails leaves nothing to undo: the close right after ends the lock.
        drop(old.unlock());
    }

    /// The lock file, to write the record of the daemon under the lock, or for a copy of its descriptor in a test.
    pub(crate) fn file(&self) -> &File {
        &self.file
    }
}

impl Drop for DaemonLock {
    fn drop(&mut self) {
        // A cut that fails leaves the record of this process, which is what a daemon that dies leaves.
        drop(self.file.set_len(0));
        // The unlock releases the lock for every copy of the descriptor, because they share one open file
        // description. That is safe here: the start opened the file itself, so the description is its own and the
        // unlock can never free the lock of another daemon.
        // An unlock that fails leaves nothing to undo: closing the file, right after, still ends the lock unless a
        // copy of the descriptor lives, and nobody can act on the error here.
        drop(self.file.unlock());
    }
}

#[cfg(test)]
mod tests {
    use std::fs::{self, File};
    use std::path::PathBuf;
    use std::sync::mpsc;
    use std::time::Duration;
    use std::{env, process, thread};

    use super::{DaemonClaim, DaemonLock};
    use crate::daemon::registry::{self, DaemonRecord};
    use crate::protocol::{MeshId, Nickname};
    use crate::util::js_number::JsUint;

    /// A folder that goes away when the test ends, also when an assert fails.
    struct TestFolder(PathBuf);

    impl Drop for TestFolder {
        fn drop(&mut self) {
            drop(fs::remove_dir_all(&self.0));
        }
    }

    // A leave opened the first lock file and waits on its lock for the daemon to end. A cleaner deletes the lock file
    // again and again, and the run makes it again each time. The daemon still runs, so the wait goes on, however many
    // files the run made. A cleaner deletes only a file that is 3 days old, so it never deletes the file that the run
    // just made: here a rename puts each new file at the path in one step.
    #[test]
    fn a_wait_on_the_first_lock_file_goes_on_while_the_daemon_makes_the_file_again_and_again() {
        let folder =
            TestFolder(env::temp_dir().join(format!("daemon-lock-follow-{}", process::id())));
        drop(fs::remove_dir_all(&folder.0));
        fs::create_dir_all(&folder.0).expect("a test folder");
        let path = folder.0.join("nick.lock");
        let made = folder.0.join("nick.lock.new");
        let lock_again = || -> File {
            let file = File::create(&made).expect("a lock file");
            file.lock().expect("the lock of a new file");
            fs::rename(&made, &path).expect("the new lock file at the path");
            file
        };
        let record = DaemonRecord::new(
            process::id(),
            JsUint::new(1).expect("a start below the bound"),
            MeshId::from("abcdefghijkmnpqr"),
            Nickname::from("nick"),
            folder.0.join("nick.state.json"),
        );
        let claim = DaemonClaim {
            base: folder.0.clone(),
            lock_path: path.clone(),
            record,
        };
        let mut lock = DaemonLock::new(lock_again(), claim);
        let opened = File::open(&path).expect("the leave opens the lock file");
        let (ended_tx, ended_rx) = mpsc::channel();
        let waited_path = path.clone();
        let waiter = thread::spawn(move || {
            let waited = registry::wait_on_opened(opened, &waited_path);
            ended_tx.send(()).expect("the test waits for the end");
            drop(waited);
        });

        for _ in 0..9 {
            lock.replace_file(lock_again());
        }

        let ended_early = ended_rx.recv_timeout(Duration::from_millis(500)).is_ok();
        drop(lock);
        let ended_at_drop = ended_rx.recv_timeout(Duration::from_secs(5)).is_ok();
        waiter.join().expect("the waiter ends");
        assert!(
            !ended_early,
            "the wait on the first lock file ended while the daemon still ran"
        );
        assert!(ended_at_drop, "the wait did not end when the daemon ended");
    }
}
