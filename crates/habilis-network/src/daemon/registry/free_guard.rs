use std::fs::File;

/// The lock of a registry file, held by a caller that waited for the daemon of the member to end. While the guard
/// lives, no daemon can start for that member, so drop it at once. The lock goes when the guard drops.
///
/// The drop unlocks explicitly, and does not rely on closing the file: a `flock` belongs to the open file
/// description, and a copy of the descriptor that a child process holds between fork and exec would keep the lock
/// after this file is closed.
#[derive(Debug)]
#[must_use = "the lock goes when the guard drops"]
pub struct FreeGuard {
    // The lock belongs to the open file, so the file is held until the drop unlocks it.
    file: File,
}

impl FreeGuard {
    pub(super) fn new(file: File) -> Self {
        Self { file }
    }
}

impl Drop for FreeGuard {
    fn drop(&mut self) {
        // The unlock releases the lock for every copy of the descriptor, because they share one open file
        // description. That is safe here: the guard opened the file itself, so the description is its own and
        // the unlock can never free the lock of a daemon.
        // An unlock that fails leaves nothing to undo: closing the file, right after, still ends the lock
        // unless a copy of the descriptor lives, and nobody can act on the error here.
        drop(self.file.unlock());
    }
}

#[cfg(test)]
mod tests {
    use std::fs::{self, File};
    use std::os::unix::fs::PermissionsExt;
    use std::{env, process};

    use super::FreeGuard;

    /// A copy of the descriptor that a child holds between fork and exec: a `dup` shares the open
    /// file description with the guard's file, and a `flock` belongs to that description.
    #[test]
    fn the_lock_is_free_after_the_guard_drops_while_a_copy_of_the_descriptor_lives() {
        let _guard = ::habilis_network_test_tracing::init();
        let dir = env::temp_dir().join(format!("free-guard-copy-{}", process::id()));
        drop(fs::remove_dir_all(&dir));
        fs::create_dir_all(&dir).expect("a temp dir");
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o700))
            .expect("the owner may set the mode of its own dir");
        let lock_path = dir.join("member.lock");
        File::create(&lock_path).expect("the lock file is new");

        let file = File::open(&lock_path).expect("the lock file exists");
        file.lock().expect("nobody holds the lock");
        let inherited = file.try_clone().expect("a descriptor can be duplicated");
        let free_guard = FreeGuard::new(file);
        drop(free_guard);

        let other = File::open(&lock_path).expect("the lock file exists");
        let outcome = other.try_lock();
        drop(inherited);
        drop(fs::remove_dir_all(&dir));
        assert!(
            outcome.is_ok(),
            "a copy of the descriptor kept the lock after the guard dropped: {outcome:?}"
        );
    }
}
