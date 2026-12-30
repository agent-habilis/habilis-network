//! The cleanup of a target folder that grew large, and the lock that keeps it away from a task
//! whose programs run.

use std::collections::BTreeSet;
use std::error::Error;
use std::fs::{self, File, TryLockError};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use xshell::{Shell, cmd};

use crate::util::{output, repo_root};

/// Past this size, the `incremental` folders leave a target folder, and if that is not enough, the
/// crates of this repository. The dependencies stay, because they are the slow part of a build.
const MAX_KIB: u64 = 35 << 20;

/// The loss of the `incremental` folders is enough only if it leaves this much room below
/// [`MAX_KIB`]. With less, they grow past the limit again soon, and each cleanup takes the fast
/// edits away for a small gain.
const LEAN_KIB: u64 = 25 << 20;

/// A cleanup that leaves the folder past [`MAX_KIB`] would else run at each start, for nothing.
/// The next one waits until the folder grew by this much.
const STEP_KIB: u64 = 5 << 20;

/// `du` reads each file of a folder, so a start this soon after a check does not measure.
const CHECK_EVERY: Duration = Duration::from_mins(30);

/// A check that a held lock stopped from a cleanup counts as this old, so the next one comes 5
/// minutes later, not 30.
const BLOCKED_AGE: Duration = Duration::from_mins(25);

/// Past this size each check names it: the limit moves up with the folder, and only a person
/// removes the dependencies.
const WARN_KIB: u64 = 2 * MAX_KIB;

/// What a task does with the target folder before it uses it.
#[derive(Clone, Copy)]
pub(crate) enum Claim {
    CleanFirst,
    Keep,
}

/// The wasm32 builds of the gate, the suites and the benchmark. Without the triple,
/// `cargo clean -p` removes nothing that was built for it.
const WASM_TRIPLE: &str = "wasm32-unknown-unknown";

type Outcome<T> = Result<T, Box<dyn Error>>;

/// Returns the lock that says that this task uses the target folder, after the cleanup of one
/// past its limit, if no other task uses it. Cargo holds no lock while tests run or between 2 of
/// its calls, so a cleanup without this lock could remove what a task needs. A direct `cargo` or
/// `bun` command takes no lock and is not protected.
pub(crate) fn claim_target(sh: &Shell, claim: Claim) -> Option<File> {
    lock_target(sh, claim)
        .inspect_err(|error| warn(error.as_ref()))
        .ok()
}

/// A cleanup is no check, so its failure stops nothing.
fn warn(error: &dyn Error) {
    output::caution(
        "Warning",
        &format!("the cleanup of the target folder: {error}"),
    );
}

fn lock_target(sh: &Shell, claim: Claim) -> Outcome<File> {
    let target = target_folder(sh)?;
    fs::create_dir_all(&target)?;
    let lock = File::create(target.join("tasks.lock"))?;
    if matches!(claim, Claim::CleanFirst) && check_is_due(&target) {
        match lock.try_lock() {
            Ok(()) => {
                if let Err(error) = clean_if_large(sh, &target) {
                    warn(error.as_ref());
                }
                lock.unlock()?;
            }
            // A task that runs for hours holds the lock, and the folder can grow all that time.
            Err(TryLockError::WouldBlock) => {
                if let Err(error) = warn_of(sh, &target) {
                    warn(error.as_ref());
                }
                note_check(&target, SystemTime::now() - BLOCKED_AGE);
            }
            Err(TryLockError::Error(error)) => return Err(error.into()),
        }
    }
    match lock.try_lock_shared() {
        Ok(()) => {}
        Err(TryLockError::WouldBlock) => {
            output::status("Waiting", "for another task that cleans the target folder");
            lock.lock_shared()?;
        }
        Err(TryLockError::Error(error)) => return Err(error.into()),
    }
    Ok(lock)
}

const CHECK_RECORD: &str = "tasks.checked";

/// Whether the last check is old enough, and if so, notes this one. A time in the future comes
/// from a clock that was wrong, so it counts as old.
fn check_is_due(target: &Path) -> bool {
    let young = fs::metadata(target.join(CHECK_RECORD))
        .ok()
        .filter(fs::Metadata::is_file)
        .and_then(|record| record.modified().ok())
        .and_then(|at| at.elapsed().ok())
        .is_some_and(|age| age < CHECK_EVERY);
    if !young {
        note_check(target, SystemTime::now());
    }
    !young
}

/// A record that cannot be written, as on a full disk, warns and stops nothing: that is when the
/// cleanup is needed most.
fn note_check(target: &Path, at: SystemTime) {
    let noted = File::create(target.join(CHECK_RECORD)).and_then(|record| record.set_modified(at));
    if let Err(error) = noted {
        warn(&error);
    }
}

fn warn_of(sh: &Shell, target: &Path) -> Outcome<()> {
    warn_if_too_large(target, kib(sh, target)?);
    Ok(())
}

/// What cargo says. It reads its configs, so no variable and no default here can name another
/// target folder than the one that it builds in.
fn metadata(sh: &Shell, manifest: &Path, flags: &[&str]) -> Outcome<serde_json::Value> {
    let printed = cmd!(
        sh,
        "cargo metadata --locked --manifest-path {manifest} --format-version 1 {flags...}"
    )
    .quiet()
    .read()?;
    Ok(serde_json::from_str(&printed)?)
}

fn target_folder(sh: &Shell) -> Outcome<PathBuf> {
    let metadata = metadata(sh, &repo_root().join("Cargo.toml"), &["--no-deps"])?;
    let target = metadata["target_directory"].as_str();
    Ok(target.ok_or("cargo names no target folder")?.into())
}

/// The target folder of a workspace whose builds are all in it. With a `build-dir` elsewhere,
/// `cargo clean` removes them there, whatever `CARGO_TARGET_DIR` says.
pub(crate) fn target_folder_with_the_builds(sh: &Shell, manifest: &Path) -> Outcome<PathBuf> {
    let metadata = metadata(sh, manifest, &["--no-deps"])?;
    let target = metadata["target_directory"].as_str();
    let target = target.ok_or("cargo names no target folder")?;
    if let Some(build) = metadata["build_directory"].as_str()
        && build != target
    {
        return Err(
            format!("{build} is a `build-dir` apart from the target folder {target}").into(),
        );
    }
    Ok(target.into())
}

/// The lock of the target folder, held alone: no task builds in it or runs its programs.
pub(crate) fn lock_alone(sh: &Shell) -> Outcome<File> {
    let target = target_folder(sh)?;
    fs::create_dir_all(&target)?;
    let lock = File::create(target.join("tasks.lock"))?;
    match lock.try_lock() {
        Ok(()) => {}
        Err(TryLockError::WouldBlock) => {
            output::status("Waiting", "for another task that uses the target folder");
            lock.lock()?;
        }
        Err(TryLockError::Error(error)) => return Err(error.into()),
    }
    Ok(lock)
}

/// The package ids of the crates that are built from this repository: the members of the workspace, and those that it
/// reaches by path, but not the one named `keep`. A name that a dependency has too is ambiguous to
/// `-p`, an id is not.
pub(crate) fn local_crates(
    sh: &Shell,
    manifest: &Path,
    keep: Option<&str>,
) -> Outcome<BTreeSet<String>> {
    let metadata = metadata(sh, manifest, &[])?;
    let packages = metadata["packages"].as_array().ok_or("no package list")?;
    Ok(packages
        .iter()
        .filter(|package| package["source"].is_null())
        .filter(|package| keep.is_none_or(|keep| package["name"] != keep))
        .filter_map(|package| package["id"].as_str())
        .map(str::to_owned)
        .collect())
}

fn clean_if_large(sh: &Shell, target: &Path) -> Outcome<()> {
    // The size that the last cleanup left.
    let record = target.join("tasks.cleaned");
    let before = kib(sh, target)?;
    if before <= MAX_KIB {
        // The folder is small again, so the next growth starts from the limit.
        drop(fs::remove_file(&record));
        return Ok(());
    }
    let left = fs::read_to_string(&record).ok();
    let left: Option<u64> = left.and_then(|text| text.parse().ok());
    // A folder that a cleanup left at or below the limit keeps the limit where it is.
    let left = left.filter(|&left| left > MAX_KIB);
    // A person made the folder smaller: the growth counts from there.
    let limit = left.map_or(MAX_KIB, |left| left.min(before) + STEP_KIB);
    if before <= limit {
        if left.is_some_and(|left| before < left) {
            fs::write(&record, before.to_string())?;
        }
        warn_if_too_large(target, before);
        return Ok(());
    }
    let name = target.display();
    output::status(
        "Cleaning",
        &format!("{name}: {}, past the limit of {}", gib(before), gib(limit)),
    );
    remove_incremental(target, 2)?;
    let mut after = kib(sh, target)?;
    if after > LEAN_KIB {
        remove_local_crates(sh, target)?;
        after = kib(sh, target)?;
    }
    fs::write(&record, after.to_string())?;
    let rest = if after > MAX_KIB && after <= WARN_KIB {
        "; `cargo task clean` removes the dependencies too"
    } else {
        ""
    };
    output::status(
        "Cleaned",
        &format!("{name}: {} before, {} after{rest}", gib(before), gib(after)),
    );
    warn_if_too_large(target, after);
    Ok(())
}

fn warn_if_too_large(target: &Path, kib: u64) {
    if kib > WARN_KIB {
        let (name, size) = (target.display(), gib(kib));
        output::status(
            "Warning",
            &format!("{name}: {size}; `cargo task clean` removes the dependencies too"),
        );
    }
}

/// The first step of a cleanup: each `incremental` folder of a profile, also below a triple. Its
/// loss makes no unit stale, and the next edit of a crate compiles that crate from the start.
fn remove_incremental(folder: &Path, depth: u8) -> Outcome<()> {
    for entry in fs::read_dir(folder)? {
        let entry = entry?;
        if !entry.file_type()?.is_dir() {
            continue;
        }
        let of_a_profile = folder.ends_with("debug") || folder.ends_with("release");
        if of_a_profile && entry.file_name() == "incremental" {
            fs::remove_dir_all(entry.path())?;
        } else if depth > 0 {
            remove_incremental(&entry.path(), depth - 1)?;
        }
    }
    Ok(())
}

fn remove_local_crates(sh: &Shell, target: &Path) -> Outcome<()> {
    let manifest = repo_root().join("Cargo.toml");
    // This program runs from the target folder, so its own crate stays.
    let crates = local_crates(sh, &manifest, Some(env!("CARGO_PKG_NAME")))?;
    let triple = target.join(WASM_TRIPLE).exists().then_some(WASM_TRIPLE);
    remove_crates(sh, &manifest, triple, &crates)
}

/// Removes the builds of `crates` for the host and, if given, for `triple`.
pub(crate) fn remove_crates(
    sh: &Shell,
    manifest: &Path,
    triple: Option<&str>,
    crates: &BTreeSet<String>,
) -> Outcome<()> {
    let packages: Vec<&str> = crates.iter().flat_map(|name| ["-p", name]).collect();
    for target in [None].into_iter().chain(triple.map(Some)) {
        let target_flags: Vec<&str> = target.iter().flat_map(|name| ["--target", name]).collect();
        for profile in ["dev", "release"] {
            let (target_flags, packages) = (&target_flags, &packages);
            cmd!(
                sh,
                "cargo clean --quiet --manifest-path {manifest} --profile {profile} {target_flags...} {packages...}"
            )
            .quiet()
            .run()?;
        }
    }
    Ok(())
}

/// What `du` says: it counts a hard link 1 time, and a target folder is full of them. `-H`
/// measures the folder behind a link, as a linked `CARGO_TARGET_DIR` is.
fn kib(sh: &Shell, folder: &Path) -> Outcome<u64> {
    let printed = cmd!(sh, "du -skH {folder}").quiet().read()?;
    let first = printed.split_whitespace().next().unwrap_or_default();
    Ok(first.parse()?)
}

fn gib(kib: u64) -> String {
    let tenths = ((kib % (1 << 20)) * 10) >> 20;
    format!("{}.{tenths} GiB", kib >> 20)
}

#[cfg(all(test, unix))]
mod tests {
    use std::os::unix::fs::symlink;
    use std::{env, fs, process};

    use xshell::Shell;

    use super::kib;

    /// A `CARGO_TARGET_DIR` can be a link, and `du` gives a link itself a size of 0.
    #[test]
    fn a_link_to_a_folder_has_the_size_of_the_folder() {
        let _guard = ::habilis_network_test_tracing::init();
        let dir = env::temp_dir().join(format!("tasks-kib-{}", process::id()));
        fs::create_dir_all(dir.join("real")).expect("the temporary folder is writable");
        fs::write(dir.join("real/file"), vec![1_u8; 1 << 20]).expect("the new folder is writable");
        symlink(dir.join("real"), dir.join("link")).expect("the new folder is writable");
        let shell = Shell::new().expect("a shell needs only the current folder");

        let measured = kib(&shell, &dir.join("link")).expect("du reads the folder");
        fs::remove_dir_all(&dir).expect("this test made the folder");

        assert!(
            measured >= 1024,
            "a folder with 1 MiB measured {measured} KiB"
        );
    }
}
