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
use std::time::Duration;
use std::{fs, io};

/// The exact length of the `.tmp.<16 lowercase hex digits>` suffix [`random_temp_sibling`]
/// appends: 5 bytes of `.tmp.` plus 16 hex digits.
const TEMP_SUFFIX_LEN: usize = 21;

/// How long a stale temp file must sit before [`remove_stale_temp_files_in`] takes it: long
/// enough that a live writer's own fresh temp file (drawn moments ago, between its
/// `create_private_temp` open and its own `rename`) is never mistaken for one a past crash left
/// behind (review round 3, F3).
const STALE_TEMP_FILE_MIN_AGE: Duration = Duration::from_secs(60);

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

/// Whether `candidate` is exactly [`random_temp_sibling`]'s own suffix: `.tmp.` then 16
/// lowercase hex digits, and nothing else.
fn is_temp_suffix(candidate: &[u8]) -> bool {
    if candidate.len() != TEMP_SUFFIX_LEN || !candidate.starts_with(b".tmp.") {
        return false;
    }
    let hex_digits = &candidate[5..];
    hex_digits
        .iter()
        .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(byte))
}

/// Whether `entry_name` is one of our own stray temp siblings: [`is_temp_suffix`]'s suffix, with
/// `is_final_name` accepting what precedes it. The base is handed over by raw byte, never by
/// char: an entry name is not required to be valid UTF-8, and even one that is can still have
/// [`random_temp_sibling`]'s own all-ASCII suffix straddled by a multi-byte character ahead of
/// it; a `str` cut at a byte index that is not a char boundary panics; `OsStr::as_encoded_bytes`
/// never does (review round 4, G1).
fn is_our_temp_name(entry_name: &OsStr, is_final_name: &impl Fn(&[u8]) -> bool) -> bool {
    let entry_bytes = entry_name.as_encoded_bytes();
    entry_bytes.len() >= TEMP_SUFFIX_LEN
        && is_temp_suffix(&entry_bytes[entry_bytes.len() - TEMP_SUFFIX_LEN..])
        && is_final_name(&entry_bytes[..entry_bytes.len() - TEMP_SUFFIX_LEN])
}

/// [`remove_stale_temp_files_in`]'s `is_final_name` for the common case: exactly 1 fixed path,
/// 1 name, with its own temp siblings to sweep (unlike the blob spool, 1 entry per content
/// hash, which builds its own predicate directly against its naming scheme instead).
pub fn exact_name(name: &OsStr) -> impl Fn(&[u8]) -> bool + '_ {
    move |base| base == name.as_encoded_bytes()
}

/// Whether `metadata` is old enough that a live writer could not still be between its
/// `create_private_temp` open and its own `rename` of it (review round 3, F3): `modified`'s own
/// failure, or a clock that reads as running backward, reads as "too young" rather than panicking
/// or being swept by mistake.
fn is_stale(metadata: &fs::Metadata) -> bool {
    let Ok(modified) = metadata.modified() else {
        return false;
    };
    let Ok(age) = modified.elapsed() else {
        return false;
    };
    age >= STALE_TEMP_FILE_MIN_AGE
}

/// Remove every stray temp sibling in `dir` that [`create_private_temp`] could have drawn for a
/// name `is_final_name` accepts — a crash between its open and the caller's `rename` leaves one
/// behind with a random name, which nothing later can target by path since nothing recorded it;
/// a directory-wide sweep is the only way to reclaim it. [`exact_name`] covers the common case
/// of 1 fixed path; the blob spool (an entry per content hash, no 1 fixed name) builds its own
/// predicate directly against its naming scheme instead — the old "no 1 final name to check
/// against" case accepted anything there at all (review round 5, J4), including a file no
/// program of ours ever created. An entry is removed only past a minimum age (60 seconds) and
/// only once confirmed a regular file by `symlink_metadata` (not `metadata`, so a symlink
/// planted at a name that happens to match is never followed): review round 3, F3 found the
/// earlier sweep removing any entry whose name merely *contained* `.tmp.` anywhere, with no age
/// check, which also matched an unrelated file of the user's own (for example `notes.tmp.txt`)
/// and, with a `--state-file`/`--log-dir` override pointed at a shared directory, a second
/// daemon's still-live writer. Best-effort: a directory that cannot be read, or an entry that
/// cannot be removed, is left for the next sweep rather than treated as an error here (review
/// round 2, R9).
pub fn remove_stale_temp_files_in(dir: &Path, is_final_name: impl Fn(&[u8]) -> bool) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        if !is_our_temp_name(&entry.file_name(), &is_final_name) {
            continue;
        }
        let Ok(metadata) = fs::symlink_metadata(entry.path()) else {
            continue;
        };
        if metadata.file_type().is_file() && is_stale(&metadata) {
            let _ = fs::remove_file(entry.path());
        }
    }
}

#[cfg(test)]
mod tests {
    use std::ffi::OsStr;
    use std::os::unix::fs::PermissionsExt as _;
    use std::path::PathBuf;
    use std::time::{Duration, SystemTime};
    use std::{env, fs, process};

    use super::STALE_TEMP_FILE_MIN_AGE;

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
        let stray_file = fs::File::create(&stray).expect("the stray can be planted");
        age_by(
            &stray_file,
            STALE_TEMP_FILE_MIN_AGE + Duration::from_secs(1),
        );
        let unrelated = dir.join("state.json");
        fs::write(&unrelated, b"the real file").expect("the unrelated file can be written");

        super::remove_stale_temp_files_in(&dir, super::exact_name(OsStr::new("state.json")));

        let stray_gone = !stray.exists();
        let unrelated_contents = fs::read(&unrelated).unwrap_or_default();
        let _ = fs::remove_dir_all(&dir);

        assert!(stray_gone, "a stale crash-leftover temp file must be swept");
        assert_eq!(
            unrelated_contents, b"the real file",
            "a file with no `.tmp.` marker in its name must be left alone"
        );
    }

    /// Set `file`'s modified time `age` in the past, so [`super::is_stale`]'s check reads it as
    /// older than [`STALE_TEMP_FILE_MIN_AGE`] without a real sleep in the test.
    fn age_by(file: &fs::File, age: Duration) {
        file.set_modified(SystemTime::now() - age)
            .expect("set the file's modified time back");
    }

    /// Review round 3, F3: the sweep used to remove any entry whose name merely *contained*
    /// `.tmp.` anywhere, which also matched an unrelated file of the user's own that happens to
    /// have that substring in it, with no `.tmp.<16 hex>` suffix at all.
    #[test]
    fn remove_stale_temp_files_in_leaves_an_unrelated_file_with_tmp_in_its_name() {
        let dir = unique_path("sweep-dir-notes");
        fs::create_dir_all(&dir).expect("test dir");
        let notes = dir.join("notes.tmp.txt");
        fs::write(&notes, b"the user's own notes").expect("the user's file can be written");

        super::remove_stale_temp_files_in(&dir, |_| true);

        let notes_contents = fs::read(&notes).unwrap_or_default();
        let _ = fs::remove_dir_all(&dir);

        assert_eq!(
            notes_contents, b"the user's own notes",
            "a file whose name contains `.tmp.` but has no `.tmp.<16 hex digits>` suffix must \
             be left alone"
        );
    }

    /// Review round 3, F3: the sweep used to remove any entry whose name merely contained
    /// `.tmp.`, with no age check at all; a second writer's own fresh temp file, mid-write at
    /// the very moment this writer's own attach sweeps the directory, matches the exact same
    /// name pattern and must survive on age alone.
    #[test]
    fn remove_stale_temp_files_in_leaves_a_fresh_temp_file_of_another_writer() {
        let dir = unique_path("sweep-dir-fresh");
        fs::create_dir_all(&dir).expect("test dir");
        let fresh = dir.join("state.json.tmp.a1b2c3d4e5f60708");
        fs::write(&fresh, b"another writer's in-flight write")
            .expect("the fresh file can be written");

        super::remove_stale_temp_files_in(&dir, super::exact_name(OsStr::new("state.json")));

        let fresh_contents = fs::read(&fresh).unwrap_or_default();
        let _ = fs::remove_dir_all(&dir);

        assert_eq!(
            fresh_contents, b"another writer's in-flight write",
            "a fresh temp file, just drawn by a live writer, must not be swept"
        );
    }

    /// Review round 4, G1: the `final_name: None` match slices `to_string_lossy()`'s *chars* by
    /// a *byte* index 21 short of the end; a multi-byte character straddling that cut panics
    /// instead of simply failing the match. "é" is 1 char but 2 bytes, so a 22-byte name made of
    /// it plus 20 ASCII digits cuts inside that character's second byte.
    #[test]
    fn remove_stale_temp_files_in_leaves_a_non_ascii_name_alone() {
        let dir = unique_path("sweep-dir-non-ascii");
        fs::create_dir_all(&dir).expect("test dir");
        let odd = dir.join("é12345678901234567890");
        fs::write(&odd, b"not a temp file").expect("the odd-named file can be written");

        super::remove_stale_temp_files_in(&dir, |_| true);

        let odd_contents = fs::read(&odd).unwrap_or_default();
        let _ = fs::remove_dir_all(&dir);

        assert_eq!(
            odd_contents, b"not a temp file",
            "a non-ASCII name with no temp suffix must be left alone, not panic the sweep"
        );
    }

    /// Review round 4, G1: a name that is not valid UTF-8 at all goes through
    /// `to_string_lossy()` first, which replaces the invalid byte with `U+FFFD` (3 bytes for 1),
    /// shifting the cut index into the middle of that replacement character. Checked against
    /// `is_our_temp_name` directly, not through the filesystem: macOS filesystems refuse to
    /// create a file whose name is not valid UTF-8 at all, so a real file of this name cannot
    /// exist on every platform this crate runs on, only the in-memory `OsStr` can.
    #[cfg(unix)]
    #[test]
    fn is_our_temp_name_rejects_a_non_utf8_name_with_no_panic() {
        use std::os::unix::ffi::OsStrExt as _;

        let mut raw = vec![0xffu8];
        raw.extend_from_slice(b"12345678901234567890");
        let odd = OsStr::from_bytes(&raw);

        assert!(
            !super::is_our_temp_name(odd, &|_| true),
            "a non-UTF-8 name with no temp suffix is not one of our own temp names"
        );
    }
}
