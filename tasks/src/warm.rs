//! A new checkout that builds no dependency again.

use std::collections::BTreeSet;
use std::ffi::OsString;
use std::path::{Path, PathBuf, absolute};
use std::{error, fs};

use xshell::{Shell, cmd};

use crate::TaskOutcome;
use crate::scope::git;
use crate::util::{
    local_crates, lock_alone, output, remove_crates, repo_root, target_folder_with_the_builds,
};

type Failure = Box<dyn error::Error>;

const TRIPLE: &str = "wasm32-unknown-unknown";

/// The records of the cleanup and the lock are of the folder that they are in.
const OWN_RECORDS: [&str; 3] = ["tasks.lock", "tasks.cleaned", "tasks.checked"];

/// The target folder of this checkout, and where its copy goes.
struct Copy {
    from: PathBuf,
    to: PathBuf,
    half: PathBuf,
    crates: Vec<(PathBuf, BTreeSet<String>)>,
}

pub(crate) fn run(sh: &Shell, checkout: &Path) -> TaskOutcome {
    let checkout = absolute(checkout)?;
    if fs::canonicalize(&checkout).ok() == fs::canonicalize(repo_root()).ok() {
        return Err("this checkout is the source: name the checkout to warm".into());
    }
    refuse_a_stranger(sh, &checkout)?;
    refuse_another_toolchain(&checkout)?;
    let _alone = lock_alone(sh)?;
    let from = target_folder_with_the_builds(sh, &repo_root().join("Cargo.toml"))?;
    let to = {
        // Cargo reads its config from the folder that it runs in, not from the manifest's.
        let _there = sh.push_dir(&checkout);
        target_folder_with_the_builds(sh, &checkout.join("Cargo.toml"))?
    };
    if is_one_folder(&to, &from) {
        let shared = from.display();
        return Err(
            format!("the 2 checkouts share the target folder {shared}: nothing to warm").into(),
        );
    }
    // Profile folders are 3 levels below the target folder, and 1 more below the triple.
    if let Some(link) = linked_folder(&from, 4)? {
        let link = link.display();
        return Err(format!("{link} is a link: warm would remove builds behind it").into());
    }
    let mut name = OsString::from(&to);
    name.push(".tmp");
    let half = PathBuf::from(name);
    if let Some(taken) = [&to, &half].into_iter().find(|folder| folder.exists()) {
        let taken = taken.display();
        return Err(format!("the checkout already has {taken}; delete it first").into());
    }
    // Read before the copy, so that a failure leaves no folder.
    let crates = crates_of_both(sh, &checkout)?;
    let copy = Copy {
        from,
        to,
        half,
        crates,
    };
    prepare(sh, &copy)?;
    fs::rename(&copy.half, &copy.to)?;
    Ok(())
}

/// The crates of the workspace, here and in `checkout`, each with its manifest. The copy holds
/// builds of this checkout's crates, and can hold builds of a crate that was renamed or deleted
/// here and that the other checkout still has.
fn crates_of_both(
    sh: &Shell,
    checkout: &Path,
) -> Result<Vec<(PathBuf, BTreeSet<String>)>, Failure> {
    [repo_root().as_path(), checkout]
        .into_iter()
        .map(|root| {
            let manifest = root.join("Cargo.toml");
            let _there = sh.push_dir(root);
            let crates = local_crates(sh, &manifest, None).map_err(|error| {
                format!("cannot read the crates of {}: {error}", root.display())
            })?;
            Ok((manifest, crates))
        })
        .collect()
}

/// Whether the 2 paths name 1 folder, also through a link above it.
fn is_one_folder(left: &Path, right: &Path) -> bool {
    let real = (fs::canonicalize(left), fs::canonicalize(right));
    left == right || matches!(real, (Ok(first), Ok(second)) if first == second)
}

/// The first link to a folder at `folder` or at most `depth` levels below it. `cp` copies the link,
/// and the cleanup of the copy would go through it to the builds of the source.
fn linked_folder(folder: &Path, depth: u8) -> Result<Option<PathBuf>, Failure> {
    if folder.is_symlink() {
        return Ok(folder.is_dir().then(|| folder.to_path_buf()));
    }
    if depth == 0 || !folder.is_dir() {
        return Ok(None);
    }
    for entry in fs::read_dir(folder)? {
        if let Some(link) = linked_folder(&entry?.path(), depth - 1)? {
            return Ok(Some(link));
        }
    }
    Ok(None)
}

/// Refuses a folder that is not the top of a checkout of this repository.
fn refuse_a_stranger(sh: &Shell, checkout: &Path) -> TaskOutcome {
    let asked = |folder: &Path| {
        git(sh)
            .arg("-C")
            .arg(folder)
            .args([
                "rev-parse",
                "--path-format=absolute",
                "--git-common-dir",
                "--show-toplevel",
            ])
            .quiet()
            .ignore_stderr()
            .read()
    };
    let own = asked(&repo_root())?;
    let same = asked(checkout).is_ok_and(|other| {
        let top = other.lines().nth(1).map(fs::canonicalize);
        other.lines().next() == own.lines().next()
            && matches!((top, fs::canonicalize(checkout)), (Some(Ok(top)), Ok(given)) if top == given)
    });
    if same {
        return Ok(());
    }
    let name = checkout.display();
    Err(format!("{name} is no checkout of this repository").into())
}

/// Cargo cannot use a build of another toolchain, so a copy for it only costs disk.
fn refuse_another_toolchain(checkout: &Path) -> TaskOutcome {
    let channel = |root: &Path| -> Result<Option<String>, Failure> {
        let file = fs::read_to_string(root.join("rust-toolchain.toml"))?;
        let line = file.lines().find(|line| line.starts_with("channel"));
        Ok(line.map(str::to_owned))
    };
    if channel(&repo_root())? == channel(checkout)? {
        return Ok(());
    }
    Err("the 2 checkouts name another toolchain in rust-toolchain.toml: nothing to warm".into())
}

/// Cargo trusts the age of a file, so a copied build of this checkout's crates can count as one of
/// the other checkout's, whose sources differ. The copy gets its name only without those crates.
fn prepare(sh: &Shell, copy: &Copy) -> TaskOutcome {
    let Copy {
        from,
        to,
        half,
        crates,
    } = copy;
    output::status("Warming", &to.display().to_string());
    // A clone on APFS and on Btrfs: it takes no time and no space.
    let clone: &[&str] = if cfg!(target_os = "macos") {
        &["-c", "-R", "-p"]
    } else {
        &["-a", "--reflink=auto"]
    };
    // A cargo config of the new checkout can name a folder whose parents are not there yet.
    if let Some(parent) = half.parent() {
        fs::create_dir_all(parent)?;
    }
    cmd!(sh, "cp {clone...} {from} {half}").quiet().run()?;
    for record in OWN_RECORDS {
        sh.remove_path(half.join(record))?;
    }
    keep_folders(half, &["debug", "release", TRIPLE])?;
    if half.join(TRIPLE).is_dir() {
        keep_folders(&half.join(TRIPLE), &["debug", "release"])?;
    }
    // Not `--target-dir`: with it, cargo refuses a folder without its `CACHEDIR.TAG`.
    let _env = sh.push_env("CARGO_TARGET_DIR", half);
    let _build = sh.push_env("CARGO_BUILD_BUILD_DIR", half);
    let triple = half.join(TRIPLE).is_dir().then_some(TRIPLE);
    for (manifest, packages) in crates {
        remove_crates(sh, manifest, triple, packages)?;
    }
    remove_outputs(half)?;
    if let Some(triple) = triple {
        remove_outputs(&half.join(triple))?;
    }
    Ok(())
}

/// `cargo clean -p` leaves the files at the top of a profile folder, as the program that
/// `cargo task e2e --no-build` runs by its path.
fn remove_outputs(target: &Path) -> Result<(), Failure> {
    for profile in ["debug", "release"] {
        let folder = target.join(profile);
        if !folder.is_dir() {
            continue;
        }
        // Only the crates of this repository build there, and `cargo clean -p` leaves some.
        let incremental = folder.join("incremental");
        if incremental.is_dir() {
            fs::remove_dir_all(incremental)?;
        }
        for entry in fs::read_dir(folder)? {
            let entry = entry?;
            if !entry.file_type()?.is_dir() {
                fs::remove_file(entry.path())?;
            }
        }
    }
    Ok(())
}

/// `cargo clean -p` reaches the 2 profiles. Another folder, as of Kani or of mutants, could keep a
/// crate of this repository, so it leaves the copy.
fn keep_folders(target: &Path, reached: &[&str]) -> Result<(), Failure> {
    for entry in fs::read_dir(target)? {
        let entry = entry?;
        let name = entry.file_name();
        if entry.file_type()?.is_dir() && !reached.iter().any(|kept| name == *kept) {
            fs::remove_dir_all(entry.path())?;
        }
    }
    Ok(())
}
