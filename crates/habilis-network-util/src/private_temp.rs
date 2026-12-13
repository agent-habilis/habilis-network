//! A private, unpredictably-named sibling of a path, for an atomic-rename write.
//!
//! A write that goes temp-file-then-rename is only as safe as its temp name: a name built from
//! the pid or a fixed suffix (`<path>.tmp.<pid>`, `<path>.tmp`) is guessable by anything that can
//! read `/proc` or just watch the directory, so a local attacker can plant a symlink or a
//! hard-linked file at that exact path ahead of the writer's open. `create_private_temp` closes
//! this with two independent guards: the name itself carries 64 bits of randomness, and the open
//! still refuses to follow a symlink (`O_NOFOLLOW`) or to open anything already there
//! (`O_EXCL`/`create_new`) on the rare chance a name collides anyway.

use std::ffi::OsStr;
use std::path::{Path, PathBuf};
use std::{fs, io};

/// Build an unpredictable sibling of `path`: its directory and name, with
/// `.tmp.<16 random hex digits>` appended.
fn random_temp_sibling(path: &Path) -> PathBuf {
    let mut file_name = path
        .file_name()
        .map(OsStr::to_os_string)
        .unwrap_or_default();
    let suffix: u64 = rand::random();
    file_name.push(format!(".tmp.{suffix:016x}"));
    path.with_file_name(file_name)
}

/// `O_NOFOLLOW` as the raw flag value `custom_flags` needs: a symlink planted at the temp path is
/// refused rather than followed to whatever it points at.
fn no_follow_flag() -> i32 {
    use rustix::fs::OFlags;
    i32::try_from(OFlags::NOFOLLOW.bits()).unwrap_or(0)
}

/// Create a new, private (mode 0600) file at an unpredictable sibling of `path`, for an
/// atomic-rename write. Returns the file and the path it was opened at: the caller writes its
/// payload, `sync_all`s if the write must survive a crash, then `fs::rename`s this path onto
/// `path`.
///
/// The open uses `O_EXCL` (`create_new`) and `O_NOFOLLOW`, so a name that still collides with
/// something a stranger planted is refused rather than opened or followed; a fresh random name is
/// then drawn and the create retried, up to `attempts` times (an `attempts` of 0 is treated as 1).
///
/// # Errors
///
/// Returns the last open error once every attempt either collided with something already at its
/// drawn name or failed for another reason (for example a missing parent directory).
pub fn create_private_temp(path: &Path, attempts: u32) -> io::Result<(PathBuf, fs::File)> {
    create_private_temp_at(attempts, || random_temp_sibling(path))
}

/// [`create_private_temp`]'s loop, over any source of candidate paths: a seam that lets a test
/// hand it a name a plant already occupies and prove the retry draws past it, without exposing
/// that seam to a real caller (who has, and needs, only one unpredictable sibling to retry on).
fn create_private_temp_at(
    attempts: u32,
    mut next_candidate: impl FnMut() -> PathBuf,
) -> io::Result<(PathBuf, fs::File)> {
    use std::os::unix::fs::OpenOptionsExt as _;

    let mut last_error = None;
    for _ in 0..attempts.max(1) {
        let temp = next_candidate();
        let mut options = fs::OpenOptions::new();
        options
            .write(true)
            .create_new(true)
            .mode(0o600)
            .custom_flags(no_follow_flag());
        match options.open(&temp) {
            Ok(file) => return Ok((temp, file)),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => last_error = Some(error),
            Err(error) => return Err(error),
        }
    }
    Err(last_error.unwrap_or_else(|| io::Error::other("no attempt ran")))
}

/// Remove every stray `<name>.tmp.<hex>` in `dir` — a crash between `create_private_temp`'s
/// open and its caller's `rename` leaves one behind with a random name, which nothing later can
/// target by path since nothing recorded it; a directory-wide sweep for the `.tmp.` marker
/// `create_private_temp`'s own naming puts in every temp name it draws is the only way to
/// reclaim it. Best-effort: a directory that cannot be read, or an entry that cannot be removed,
/// is left for the next sweep rather than treated as an error here (review round 2, R9).
pub fn remove_stale_temp_files_in(dir: &Path) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        if entry.file_name().to_string_lossy().contains(".tmp.") {
            let _ = fs::remove_file(entry.path());
        }
    }
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::PermissionsExt as _;
    use std::path::PathBuf;
    use std::{env, fs, process};

    fn unique_path(tag: &str) -> PathBuf {
        let suffix: u64 = rand::random();
        env::temp_dir().join(format!(
            "habilis-network-util-private-temp-{tag}-{}-{suffix}",
            process::id(),
        ))
    }

    #[test]
    fn opens_a_private_file_at_an_unpredictable_sibling() {
        let path = unique_path("basic");
        let (temp, file) = super::create_private_temp(&path, 8).expect("a fresh temp file opens");
        assert_ne!(
            temp, path,
            "the temp path is a sibling, not the path itself"
        );
        let temp_name = temp.file_name().expect("a file name").to_string_lossy();
        let original_name = path.file_name().expect("a file name").to_string_lossy();
        assert!(
            temp_name.starts_with(&*original_name),
            "the sibling keeps the original name as its prefix"
        );
        let permissions = file
            .metadata()
            .expect("metadata of an open file")
            .permissions();
        let mode = permissions.mode() & 0o777;
        assert_eq!(
            mode, 0o600,
            "the file is private at creation, mode {mode:o}"
        );
        let _ = fs::remove_file(&temp);
    }

    #[test]
    fn two_calls_for_the_same_path_never_collide() {
        let path = unique_path("distinct");
        let (first, _file_a) =
            super::create_private_temp(&path, 8).expect("the first temp file opens");
        let (second, _file_b) =
            super::create_private_temp(&path, 8).expect("the second temp file opens");
        assert_ne!(
            first, second,
            "two unpredictable names for the same path do not collide"
        );
        let _ = fs::remove_file(&first);
        let _ = fs::remove_file(&second);
    }

    #[test]
    fn a_symlink_at_the_drawn_name_is_refused_and_the_next_draw_still_succeeds() {
        use std::os::unix::fs as unix_fs;

        let target = unique_path("symlink-escape");
        let planted = unique_path("symlink-planted");
        unix_fs::symlink(&target, &planted).expect("a symlink can be planted");
        let mut candidates = [planted.clone(), unique_path("symlink-free")].into_iter();
        let (temp, _file) = super::create_private_temp_at(2, || {
            candidates.next().expect("two candidates for two attempts")
        })
        .expect("the second, unplanted candidate still opens");
        assert_ne!(temp, planted, "the refused symlink path is not reused");
        assert!(
            !target.exists(),
            "the symlink's target was never created or written through"
        );
        let _ = fs::remove_file(&planted);
        let _ = fs::remove_file(&temp);
    }

    #[test]
    fn a_stranger_s_regular_file_at_the_drawn_name_is_refused_and_the_next_draw_still_succeeds() {
        let planted = unique_path("stranger-planted");
        fs::write(&planted, b"a stranger's bytes").expect("a stranger's file can be planted");
        let mut candidates = [planted.clone(), unique_path("stranger-free")].into_iter();
        let (temp, _file) = super::create_private_temp_at(2, || {
            candidates.next().expect("two candidates for two attempts")
        })
        .expect("the second, unplanted candidate still opens");
        assert_ne!(temp, planted, "the refused stranger's path is not reused");
        assert_eq!(
            fs::read(&planted).expect("the planted file still reads"),
            b"a stranger's bytes",
            "the stranger's file was never truncated or written through"
        );
        let _ = fs::remove_file(&planted);
        let _ = fs::remove_file(&temp);
    }

    #[test]
    fn attempts_exhausted_against_nothing_but_plants_fails_with_the_plant_s_error() {
        let planted_one = unique_path("exhausted-one");
        let planted_two = unique_path("exhausted-two");
        fs::write(&planted_one, b"one").expect("a stranger's file can be planted");
        fs::write(&planted_two, b"two").expect("a stranger's file can be planted");
        let mut candidates = [planted_one.clone(), planted_two.clone()].into_iter();
        let result = super::create_private_temp_at(2, || {
            candidates.next().expect("two candidates for two attempts")
        });
        assert!(
            result.is_err(),
            "every candidate is a plant, so no attempt can open a fresh file"
        );
        assert_eq!(
            fs::read(&planted_one).expect("still reads"),
            b"one",
            "neither plant was truncated or written through"
        );
        assert_eq!(
            fs::read(&planted_two).expect("still reads"),
            b"two",
            "the second plant was never truncated or written through"
        );
        let _ = fs::remove_file(&planted_one);
        let _ = fs::remove_file(&planted_two);
    }

    /// Review round 2, R9: a crash between `create_private_temp`'s open and the caller's
    /// `rename` leaves a `.tmp.<hex>` sibling behind with no name anything recorded; the sweep
    /// must find and remove it by the marker alone, and must leave an unrelated file untouched.
    #[test]
    fn remove_stale_temp_files_in_sweeps_a_crash_leftover_and_nothing_else() {
        let dir = unique_path("sweep-dir");
        fs::create_dir_all(&dir).expect("test dir");
        let stray = dir.join("state.json.tmp.a1b2c3d4e5f60708");
        fs::write(&stray, b"half-written").expect("the stray can be planted");
        let unrelated = dir.join("state.json");
        fs::write(&unrelated, b"the real file").expect("the unrelated file can be written");

        super::remove_stale_temp_files_in(&dir);

        let stray_gone = !stray.exists();
        let unrelated_contents = fs::read(&unrelated).unwrap_or_default();
        let _ = fs::remove_dir_all(&dir);

        assert!(stray_gone, "a crash-leftover temp file must be swept");
        assert_eq!(
            unrelated_contents, b"the real file",
            "a file with no `.tmp.` marker in its name must be left alone"
        );
    }
}
