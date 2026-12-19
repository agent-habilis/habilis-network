use std::collections::VecDeque;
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
#[derive(Debug)]
#[must_use = "the lock goes when it drops"]
pub(crate) struct DaemonLock {
    // The lock belongs to the open file, so the file is held until the drop unlocks it.
    file: File,
    /// The lock files that a cleaner deleted, which the restore replaced, oldest first. Their locks stay until the
    /// daemon ends, up to [`REPLACED_CAP`] of them: a leave that opened one of them before the delete waits on its lock
    /// for the end of the daemon.
    replaced: VecDeque<File>,
    claim: DaemonClaim,
}

/// The most replaced lock files that a lock keeps open. A cleaner deletes a lock file that is 3 days old, and the
/// refresh keeps the file new, so a run replaces few files; the cap bounds the open descriptors all the same.
const REPLACED_CAP: usize = 8;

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
        Self {
            file,
            replaced: VecDeque::new(),
            claim,
        }
    }

    /// The claim that took the lock.
    pub(crate) fn claim(&self) -> &DaemonClaim {
        &self.claim
    }

    /// Hold the lock of `file` as the lock file. The old file keeps its lock until the drop: a leave that opened it
    /// before a cleaner deleted it waits on that lock, and the daemon has not ended. When [`REPLACED_CAP`] files are
    /// kept, the oldest one lets go of its lock: a leave that opened it so long ago has seen the newer files.
    pub(crate) fn replace_file(&mut self, file: File) {
        let old = mem::replace(&mut self.file, file);
        if self.replaced.len() == REPLACED_CAP
            && let Some(oldest) = self.replaced.pop_front()
        {
            // An unlock that fails leaves nothing to undo: the close right after ends the lock.
            drop(oldest.unlock());
        }
        self.replaced.push_back(old);
    }

    /// The lock file, to write the record of the daemon under the lock, or for a copy of its descriptor in a test.
    pub(crate) fn file(&self) -> &File {
        &self.file
    }
}

impl Drop for DaemonLock {
    fn drop(&mut self) {
        // The unlock releases the lock for every copy of the descriptor, because they share one open file
        // description. That is safe here: the start opened the file itself, so the description is its own and the
        // unlock can never free the lock of another daemon.
        // An unlock that fails leaves nothing to undo: closing the file, right after, still ends the lock unless a
        // copy of the descriptor lives, and nobody can act on the error here.
        drop(self.file.unlock());
        for old in &self.replaced {
            drop(old.unlock());
        }
    }
}

#[cfg(test)]
mod tests {
    use std::fs::{self, File};
    use std::path::PathBuf;
    use std::{env, process};

    use super::{DaemonClaim, DaemonLock, REPLACED_CAP};
    use crate::daemon::registry::DaemonRecord;
    use crate::protocol::{MeshId, Nickname};
    use crate::util::js_number::JsUint;

    /// A folder that goes away when the test ends, also when an assert fails.
    struct TestFolder(PathBuf);

    impl Drop for TestFolder {
        fn drop(&mut self) {
            drop(fs::remove_dir_all(&self.0));
        }
    }

    // A cleaner that deletes the lock file again and again makes the refresh replace it each time. The lock keeps the
    // newest replaced files only, so the count of open descriptors has a bound, and the oldest file lets go of its lock.
    #[test]
    fn a_lock_keeps_at_most_the_cap_of_replaced_files_and_the_oldest_lets_go() {
        let folder = TestFolder(env::temp_dir().join(format!("daemon-lock-cap-{}", process::id())));
        drop(fs::remove_dir_all(&folder.0));
        fs::create_dir_all(&folder.0).expect("a test folder");
        let lock_at = |index: usize| -> File {
            let file = File::create(folder.0.join(format!("{index}.lock"))).expect("a lock file");
            file.lock().expect("the lock of a new file");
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
            lock_path: folder.0.join("0.lock"),
            record,
        };
        let mut lock = DaemonLock::new(lock_at(0), claim);

        for index in 1..=REPLACED_CAP + 1 {
            lock.replace_file(lock_at(index));
        }

        let oldest = File::open(folder.0.join("0.lock")).expect("the oldest lock file");
        assert!(
            lock.replaced.len() <= REPLACED_CAP,
            "the lock kept {} replaced files, above the cap of {REPLACED_CAP}",
            lock.replaced.len()
        );
        assert!(
            oldest.try_lock().is_ok(),
            "the oldest replaced file still holds its lock after the newer files filled the cap"
        );
    }
}
