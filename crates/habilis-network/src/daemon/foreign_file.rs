//! The files of a state path, and the check of a start: it takes a path only where it overwrites no file that a run
//! did not make.
//!
//! Each file that a run writes or removes under a name that another program can have too is absent, empty, or
//! holds what a run writes there. A temp file whose name holds the pid of the run is not checked.

use std::error::Error;
use std::fmt;
use std::path::{Path, PathBuf};

#[cfg(all(unix, feature = "host"))]
const UNRECOGNIZED: &str = "was not written by a run";

/// A file that a run would write or remove, and that no run made.
#[derive(Debug)]
pub struct ForeignFile {
    path: PathBuf,
    why: String,
}

impl ForeignFile {
    /// The file at `path` was not written by a run.
    #[cfg(all(unix, feature = "host"))]
    pub(crate) fn unrecognized(path: &Path) -> Self {
        Self {
            path: path.to_path_buf(),
            why: UNRECOGNIZED.to_owned(),
        }
    }

    /// The file that is refused.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl fmt::Display for ForeignFile {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "{} {}, and a start replaces only a file that a run wrote: use another state file, or move this one away",
            self.path.display(),
            self.why
        )
    }
}

impl Error for ForeignFile {}

#[cfg(all(unix, feature = "host"))]
pub use checks::{check_own_file, check_state_file, check_state_path};

#[cfg(all(unix, feature = "host"))]
mod checks {
    use std::fs::{File, OpenOptions};
    use std::io::{self, BufRead as _, BufReader, Read as _};
    use std::os::unix::fs::{MetadataExt as _, OpenOptionsExt as _, PermissionsExt as _};
    use std::path::Path;

    use rustix::io::Errno;
    use rustix::process::geteuid;
    use zeroize::Zeroizing;

    use super::{ForeignFile, UNRECOGNIZED};
    use crate::daemon::key_file::{KeyFile, parse_run};
    use crate::daemon::{setup, state_file};

    /// The endings of the names of the files that a run keeps beside a state file.
    const COMPANION_ENDINGS: [&str; 5] = [".key", ".key.lock", ".run", ".run.lock", ".run.tmp"];

    /// Who can have access to a file that a run keeps.
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Access {
        Any,
        OwnerOnly,
    }

    /// Checks a file that an app keeps beside a state file: it is absent or empty, or it is a regular file of this
    /// user that `made_by_a_run` accepts when it reads it. The check changes nothing.
    ///
    /// # Errors
    /// The file is none of these.
    pub fn check_own_file(
        path: &Path,
        made_by_a_run: impl FnOnce(&mut File) -> io::Result<bool>,
    ) -> Result<(), ForeignFile> {
        check(path, Access::Any, made_by_a_run)
    }

    /// [`check_own_file`] for the state file. An app that writes it without a run, as the record of a start that
    /// failed, calls it first.
    ///
    /// # Errors
    /// The name is the one of a file that a run keeps beside a state file, or the file there holds no snapshot.
    pub fn check_state_file(path: &Path) -> Result<(), ForeignFile> {
        if has_a_companion_name(path) {
            return Err(ForeignFile {
                path: path.to_path_buf(),
                why: "has the name of a file that a run keeps beside a state file".to_owned(),
            });
        }
        check_own_file(path, is_state_file)
    }

    /// Checks each file that a run at the state path `state` writes or removes. A start calls it before its first
    /// write, and an app calls it before it removes a file of a run that ended.
    ///
    /// # Errors
    /// One of the files is not one that a run wrote.
    pub fn check_state_path(state: &Path) -> Result<(), ForeignFile> {
        check_state_file(state)?;
        check(
            &setup::key_path(state),
            Access::OwnerOnly,
            at_most(KeyFile::MAX_LEN, |bytes| {
                all_zeros(bytes) || KeyFile::parse(bytes).is_some()
            }),
        )?;
        check_own_file(
            &setup::key_lock_path(state),
            at_most(setup::KEY_LINE_BOUND, |bytes| {
                all_zeros(bytes) || setup::is_key_lock(bytes)
            }),
        )?;
        check_own_file(
            &setup::run_path(state),
            at_most(8, |bytes| parse_run(bytes).is_some()),
        )?;
        // a run locks this file and writes no byte to it
        check_own_file(&setup::run_lock_path(state), |_| Ok(false))?;
        // a write of the counter that did not end leaves a part of its 8 bytes
        check_own_file(
            &setup::run_tmp_path(state),
            at_most(8, |bytes| bytes.len() < 8 || parse_run(bytes).is_some()),
        )
    }

    fn has_a_companion_name(path: &Path) -> bool {
        let name = path.file_name().unwrap_or_default();
        let name = name.as_encoded_bytes().to_ascii_lowercase();
        COMPANION_ENDINGS
            .iter()
            .any(|ending| name.ends_with(ending.as_bytes()))
    }

    /// A power loss can leave the bytes of a write that was not synced as zeros: such a file holds nothing.
    fn all_zeros(bytes: &[u8]) -> bool {
        bytes.iter().all(|byte| *byte == 0)
    }

    /// Whether the state file holds a snapshot, or only zeros. An app adds fields of its own to a snapshot, so its
    /// size has no bound.
    fn is_state_file(file: &mut File) -> io::Result<bool> {
        let mut reader = BufReader::new(file);
        // a run writes an object, and serde takes an array of the 2 values for one too
        if reader.fill_buf()?.first() == Some(&b'{') {
            return Ok(state_file::is_snapshot(reader));
        }
        loop {
            let chunk = reader.fill_buf()?;
            if chunk.is_empty() {
                return Ok(true);
            }
            if !all_zeros(chunk) {
                return Ok(false);
            }
            let length = chunk.len();
            reader.consume(length);
        }
    }

    /// The test of a file that a run keeps at `most` bytes or fewer. The member key is among these files, so the
    /// buffer wipes itself.
    fn at_most(
        most: usize,
        made_by_a_run: impl FnOnce(&[u8]) -> bool,
    ) -> impl FnOnce(&mut File) -> io::Result<bool> {
        move |file| {
            let past = most.saturating_add(1);
            let mut bytes: Zeroizing<Vec<u8>> = Zeroizing::new(Vec::with_capacity(past));
            let limit = u64::try_from(past).unwrap_or(u64::MAX);
            file.take(limit).read_to_end(&mut bytes)?;
            Ok(bytes.len() <= most && made_by_a_run(&bytes))
        }
    }

    fn check(
        path: &Path,
        access: Access,
        made_by_a_run: impl FnOnce(&mut File) -> io::Result<bool>,
    ) -> Result<(), ForeignFile> {
        refusal(path, access, made_by_a_run).map_err(|why| ForeignFile {
            path: path.to_path_buf(),
            why,
        })
    }

    /// Why the file at `path` is refused.
    fn refusal(
        path: &Path,
        access: Access,
        made_by_a_run: impl FnOnce(&mut File) -> io::Result<bool>,
    ) -> Result<(), String> {
        let unreadable = |error: io::Error| format!("cannot be read ({error})");
        let mut options = OpenOptions::new();
        options.read(true).custom_flags(setup::no_link_flags());
        let mut file: File = match options.open(path) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(error) if error.raw_os_error() == Some(Errno::LOOP.raw_os_error()) => {
                return Err("is a link".to_owned());
            }
            Err(error) => return Err(unreadable(error)),
        };
        let meta = file.metadata().map_err(unreadable)?;
        if !meta.file_type().is_file() {
            return Err("is not a regular file".to_owned());
        }
        if meta.uid() != geteuid().as_raw() {
            return Err("belongs to another user".to_owned());
        }
        if access == Access::OwnerOnly && meta.permissions().mode() & 0o077 != 0 {
            return Err("is open to group or others".to_owned());
        }
        if meta.len() == 0 || made_by_a_run(&mut file).map_err(unreadable)? {
            Ok(())
        } else {
            Err(UNRECOGNIZED.to_owned())
        }
    }
}

#[cfg(all(test, unix, feature = "host"))]
mod tests {
    use std::os::unix::fs::{DirBuilderExt as _, PermissionsExt as _, symlink};
    use std::path::{Path, PathBuf};
    use std::{env, fs, process};

    use super::{check_state_file, check_state_path};
    use crate::daemon::key_file::KeyFile;

    /// A private folder of 1 test, removed on drop.
    struct TempDir(PathBuf);

    impl TempDir {
        fn new(name: &str) -> Self {
            let path = env::temp_dir().join(format!("habilis-state-path-{name}-{}", process::id()));
            let _ = fs::remove_dir_all(&path);
            fs::DirBuilder::new()
                .mode(0o700)
                .create(&path)
                .expect("the temp folder is writable");
            Self(path)
        }

        fn file(&self, name: &str) -> PathBuf {
            self.0.join(name)
        }

        fn names(&self) -> Vec<String> {
            let entries = fs::read_dir(&self.0).expect("the folder is readable");
            let file_names = entries.map(|entry| entry.expect("a readable entry").file_name());
            let mut names: Vec<String> = file_names
                .map(|name| name.to_string_lossy().into_owned())
                .collect();
            names.sort();
            names
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn place(path: &Path, contents: &[u8], mode: u32) {
        fs::write(path, contents).expect("the folder is writable");
        fs::set_permissions(path, fs::Permissions::from_mode(mode)).expect("an own file");
    }

    fn key_file() -> Vec<u8> {
        KeyFile {
            seed: &[7; 32],
            last_run: Some(3),
        }
        .encode()
        .to_vec()
    }

    /// The files of the state path `s.json`, each with what a run writes there.
    fn files_of_a_run() -> Vec<(&'static str, Vec<u8>)> {
        vec![
            (
                "s.json",
                br#"{"ready":true,"last_updated":1,"nickname":"alice"}"#.to_vec(),
            ),
            ("s.key", key_file()),
            ("s.key.lock", b"4242 99 owner 1 2 replaced ends\n".to_vec()),
            ("s.run", 3_u64.to_le_bytes().to_vec()),
            ("s.run.lock", Vec::new()),
            ("s.run.tmp", vec![3, 0, 0]),
        ]
    }

    fn refused(dir: &TempDir, named: &str) {
        let error = check_state_path(&dir.file("s.json")).expect_err(named);
        assert_eq!(error.path(), dir.file(named), "{error}");
        assert!(
            error.to_string().contains("a start replaces only a file"),
            "{error}"
        );
    }

    #[test]
    fn a_state_path_with_no_file_passes_and_the_check_makes_none() {
        let dir = TempDir::new("absent");

        check_state_path(&dir.file("s.json")).expect("a first start");

        assert!(dir.names().is_empty(), "the check made {:?}", dir.names());
    }

    #[test]
    fn the_files_that_a_run_writes_pass_and_keep_their_bytes() {
        let dir = TempDir::new("own");
        for (name, contents) in files_of_a_run() {
            place(&dir.file(name), &contents, 0o600);
        }

        check_state_path(&dir.file("s.json")).expect("a restart");

        for (name, contents) in files_of_a_run() {
            assert_eq!(fs::read(dir.file(name)).expect(name), contents, "{name}");
        }
    }

    #[test]
    fn an_empty_file_passes_at_each_name() {
        for (name, _) in files_of_a_run() {
            let dir = TempDir::new("empty");
            place(&dir.file(name), b"", 0o600);

            check_state_path(&dir.file("s.json")).expect(name);
        }
    }

    #[test]
    fn a_file_that_no_run_wrote_is_refused_at_each_name() {
        let foreign: [&[u8]; 2] = [
            b"keep me: a file that no run wrote\n",
            br#"{"name":"mine"}"#,
        ];
        for (name, _) in files_of_a_run() {
            for contents in foreign {
                let dir = TempDir::new("foreign");
                place(&dir.file(name), contents, 0o600);

                refused(&dir, name);
            }
        }
    }

    #[test]
    fn a_counter_or_a_key_with_a_number_that_no_run_writes_is_refused_and_keeps_its_bytes() {
        let mut key = key_file();
        key[40..].fill(0xff);
        let cases = [
            ("s.run", vec![0xff; 8]),
            ("s.key", key),
            ("s.run.tmp", vec![0xff; 8]),
            ("s.run.tmp", b"a text!\n".to_vec()),
        ];
        for (name, contents) in cases {
            let dir = TempDir::new("bound");
            place(&dir.file(name), &contents, 0o600);

            refused(&dir, name);

            assert_eq!(fs::read(dir.file(name)).expect(name), contents, "{name}");
        }
    }

    /// A write that was not synced can leave zeros where its bytes were. Such a file holds nothing.
    #[test]
    fn a_file_of_zeros_passes_where_a_run_does_not_sync_its_write() {
        for (name, length) in [("s.json", 4096), ("s.key", 48), ("s.key.lock", 20)] {
            let dir = TempDir::new("zeros");
            place(&dir.file(name), &vec![0; length], 0o600);

            check_state_path(&dir.file("s.json")).expect(name);
        }
    }

    #[test]
    fn a_key_file_that_others_can_read_is_refused() {
        let dir = TempDir::new("open-key");
        place(&dir.file("s.key"), &key_file(), 0o644);

        refused(&dir, "s.key");
    }

    #[test]
    fn a_link_and_a_folder_are_refused_at_each_name() {
        for (name, contents) in files_of_a_run() {
            let dir = TempDir::new("link");
            let target = dir.file("target");
            place(&target, &contents, 0o600);
            symlink(&target, dir.file(name)).expect("the folder is writable");
            refused(&dir, name);

            let folders = TempDir::new("folder");
            fs::create_dir(folders.file(name)).expect("the folder is writable");
            refused(&folders, name);
        }
    }

    #[test]
    fn a_state_path_with_the_name_of_a_file_of_the_run_is_refused() {
        let names = [
            "x.key",
            "x.run",
            "x.KEY",
            "x.key.lock",
            "x.run.lock",
            "x.run.tmp",
            "x.Run.Lock",
            "s.KEY.LOCK",
        ];
        for name in names {
            let dir = TempDir::new("own-name");

            let error = check_state_path(&dir.file(name)).expect_err(name);

            assert_eq!(error.path(), dir.file(name), "{error}");
            assert!(dir.names().is_empty(), "{name}: {:?}", dir.names());
        }
    }

    #[test]
    fn a_name_that_only_holds_an_ending_is_a_state_path() {
        for name in ["s.key.json", "keys.json"] {
            let dir = TempDir::new("holds-ending");

            check_state_path(&dir.file(name)).expect(name);
        }
    }

    #[test]
    fn no_state_file_is_written_at_the_name_of_a_file_of_the_run() {
        let dir = TempDir::new("record-name");

        for name in ["x.key", "x.run"] {
            let error = check_state_file(&dir.file(name)).expect_err(name);

            assert_eq!(error.path(), dir.file(name), "{error}");
        }
    }

    /// An app adds fields of its own to a snapshot, so no size makes a snapshot foreign.
    #[test]
    fn a_snapshot_of_any_size_is_a_state_file() {
        let dir = TempDir::new("large");
        let field = "a".repeat(17 * 1024 * 1024);
        let snapshot = format!(r#"{{"ready":true,"last_updated":1,"token":"{field}"}}"#);
        place(&dir.file("s.json"), snapshot.as_bytes(), 0o600);

        check_state_path(&dir.file("s.json")).expect("a restart");
    }

    #[test]
    fn a_document_that_is_not_an_object_is_no_state_file() {
        for contents in [b"[true,1]".as_slice(), b"[true,1]\n"] {
            let dir = TempDir::new("array");
            place(&dir.file("s.json"), contents, 0o600);

            refused(&dir, "s.json");
        }
    }

    #[test]
    fn a_record_of_a_failed_start_is_a_state_file() {
        let dir = TempDir::new("record");
        let state = dir.file("s.json");
        place(
            &state,
            br#"{"ready":false,"last_updated":1,"error":"the port is taken"}"#,
            0o600,
        );

        check_state_file(&state).expect("a start after a failed start");
    }
}
