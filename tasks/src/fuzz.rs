//! `cargo task fuzz` — run the fuzz targets of the crates, with the libFuzzer engine of `cargo bolero`.
//!
//! A target is a `bolero::check!` harness that is an ordinary `#[test]` of its crate. Under `cargo test` it replays the corpus and the
//! crashes that are checked in and runs no random input, so a pull request pays for replay only. This task runs the engine: with no
//! target it lists them, and with one it fuzzes it for `--secs` seconds with the limits of its row in [`FUZZ_TARGETS`]. It is not part of
//! `cargo task ci`: the engine needs `cargo-bolero`, and a run takes minutes. A crash is minimized, checked in under the crate's
//! `fuzz-regressions/`, and given a plain `#[test]` (see `## Fuzzing` in AGENTS.md).

#[cfg(test)]
use std::path::PathBuf;
use std::process::Command;
use std::time::Duration;

use crate::TaskOutcome;
use crate::scope::Scope;
use crate::util::{output, repo_root};

mod fuzz_target;

#[cfg(test)]
pub(crate) use fuzz_target::{CORPUS_MAX_BYTES, CORPUS_MAX_FILES};
pub(crate) use fuzz_target::{FUZZ_TARGETS, FuzzTarget};

/// How to get `cargo bolero`, printed when the subcommand is missing. CI installs the same version.
const INSTALL: &str = "cargo install --locked cargo-bolero --version 0.13.5 --no-default-features --features libfuzzer";

/// How long a run lasts when the caller names no time.
const DEFAULT_SECS: u64 = 60;

/// The targets of the table that `name` names, or all of them when it names none.
fn selected(name: Option<&str>, packages: &[String]) -> Vec<&'static FuzzTarget> {
    FUZZ_TARGETS
        .iter()
        .filter(|target| name.is_none_or(|wanted| wanted == target.name))
        .filter(|target| {
            packages.is_empty() || packages.iter().any(|package| package == target.package)
        })
        .collect()
}

/// The folder of the corpus of `target`: `__fuzz__/<test path with `::` as `__`>/corpus` beside the source of the harness.
#[cfg(test)]
pub(crate) fn corpus_dir(target: &FuzzTarget) -> PathBuf {
    let source = repo_root().join(target.source);
    let folder = target.test.replace("::", "__");
    source
        .parent()
        .map_or_else(PathBuf::new, PathBuf::from)
        .join("__fuzz__")
        .join(folder)
        .join("corpus")
}

/// The arguments of `cargo bolero test` for one target.
fn bolero_args(target: &FuzzTarget, duration: Duration) -> Vec<String> {
    let mut args = vec![
        "bolero".to_owned(),
        "test".to_owned(),
        target.test.to_owned(),
        "--package".to_owned(),
        target.package.to_owned(),
        "-T".to_owned(),
        format!("{}s", duration.as_secs()),
        "--max-input-length".to_owned(),
        target.max_len.to_string(),
        // libFuzzer prints the new functions it finds through a symbolizer, which hangs on macOS (`atos`); the coverage does not need it.
        "-E=-print_funcs=0".to_owned(),
        format!("-E=-rss_limit_mb={}", target.rss_mb),
        format!("-E=-malloc_limit_mb={}", target.malloc_mb),
    ];
    if !target.features.is_empty() {
        args.extend(["--features".to_owned(), target.features.to_owned()]);
    }
    args
}

/// List the targets, or run the one that `name` names for `secs` seconds.
pub(crate) fn run(
    sh: &xshell::Shell,
    scope: &Scope,
    name: Option<&str>,
    secs: Option<u64>,
) -> TaskOutcome {
    let targets = selected(name, scope.packages());
    if targets.is_empty() {
        if let Some(wanted) = name {
            return Err(
                format!("no fuzz target named {wanted}; `cargo task fuzz` lists them").into(),
            );
        }
        output::caution("Skipping", "no fuzz target in scope");
        return Ok(());
    }
    if name.is_none() && secs.is_none() {
        for target in &targets {
            println!(
                "{:<12} {}  ({}, {})",
                target.name, target.test, target.package, target.source
            );
        }
        return Ok(());
    }
    if xshell::cmd!(sh, "cargo bolero --version")
        .quiet()
        .ignore_stdout()
        .ignore_stderr()
        .run()
        .is_err()
    {
        return Err(format!("cargo bolero is not installed; run: {INSTALL}").into());
    }
    let duration = Duration::from_secs(secs.unwrap_or(DEFAULT_SECS));
    let mut failed = Vec::new();
    for target in &targets {
        output::status(
            "Fuzzing",
            &format!("{} for {}s", target.name, duration.as_secs()),
        );
        let status = Command::new("cargo")
            .args(bolero_args(target, duration))
            .current_dir(repo_root())
            .status()?;
        if !status.success() {
            failed.push(target.name);
        }
    }
    if failed.is_empty() {
        return Ok(());
    }
    Err(format!("fuzzing found a crash or failed for: {}", failed.join(", ")).into())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::fs;
    use std::path::Path;

    use super::{
        CORPUS_MAX_BYTES, CORPUS_MAX_FILES, FUZZ_TARGETS, bolero_args, corpus_dir, selected,
    };
    use std::time::Duration;

    /// The source files of the workspace, from the root, with the text of those that hold a harness.
    fn harness_files() -> Vec<(String, String)> {
        fn walk(dir: &Path, root: &Path, out: &mut Vec<(String, String)>) {
            for entry in fs::read_dir(dir).expect("a folder reads") {
                let path = entry.expect("an entry").path();
                if path.is_dir() {
                    let name = path
                        .file_name()
                        .and_then(|name| name.to_str())
                        .unwrap_or("");
                    if name != "target" && !name.starts_with('.') {
                        walk(&path, root, out);
                    }
                } else if path.extension().is_some_and(|extension| extension == "rs") {
                    let text = fs::read_to_string(&path).unwrap_or_default();
                    if text.contains("bolero::check!") {
                        let relative = path.strip_prefix(root).expect("under the root");
                        out.push((relative.to_string_lossy().replace('\\', "/"), text));
                    }
                }
            }
        }
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
        let mut found = Vec::new();
        walk(&root.join("crates"), &root, &mut found);
        found
    }

    #[test]
    fn every_harness_is_in_the_table_and_every_row_has_its_harness() {
        let files = harness_files();
        let sources: BTreeSet<&str> = files.iter().map(|(file, _)| file.as_str()).collect();
        let table: BTreeSet<&str> = FUZZ_TARGETS.iter().map(|target| target.source).collect();
        assert_eq!(
            sources, table,
            "the files that hold a bolero::check! and the sources of the table are the same"
        );
        for target in FUZZ_TARGETS {
            let (_, text) = files
                .iter()
                .find(|(file, _)| file == target.source)
                .expect("the source of the row");
            let function = target
                .test
                .rsplit("::")
                .next()
                .expect("a test path has a last part");
            assert!(
                text.contains(&format!("fn {function}(")),
                "{} has the fn {function}",
                target.source
            );
            let checks = text.matches("bolero::check!").count();
            let rows = FUZZ_TARGETS
                .iter()
                .filter(|other| other.source == target.source)
                .count();
            assert_eq!(
                checks, rows,
                "{}: one row for each bolero::check!",
                target.source
            );
        }
    }

    #[test]
    fn a_row_has_a_name_that_is_its_own_and_limits_that_make_a_run_end() {
        let names: BTreeSet<&str> = FUZZ_TARGETS.iter().map(|target| target.name).collect();
        assert_eq!(names.len(), FUZZ_TARGETS.len(), "no two rows share a name");
        for target in FUZZ_TARGETS {
            let last = target.test.rsplit("::").next().expect("a last part");
            assert!(
                !(last.starts_with("test_")
                    || last.starts_with("fuzz_")
                    || last.ends_with("_test")
                    || last.ends_with("_fuzz")),
                "{}: bolero drops those affixes from the name of its folder, so the path of the corpus would not follow the test path",
                target.name
            );
            assert!(
                target.max_len > 0 && target.rss_mb > target.malloc_mb && target.malloc_mb > 0,
                "{}: limits",
                target.name
            );
            assert!(
                target.test.contains("::"),
                "{}: a test path has a module",
                target.name
            );
        }
    }

    #[test]
    fn the_corpus_of_a_target_is_capped_so_that_replay_stays_fast() {
        for target in FUZZ_TARGETS {
            let Ok(files) = fs::read_dir(corpus_dir(target)) else {
                continue;
            };
            let mut count = 0usize;
            let mut bytes = 0u64;
            for entry in files {
                let entry = entry.expect("an entry");
                count += 1;
                bytes += entry.metadata().expect("metadata").len();
            }
            assert!(
                count <= CORPUS_MAX_FILES,
                "{}: {count} files in the corpus, at most {CORPUS_MAX_FILES}",
                target.name
            );
            assert!(
                bytes <= CORPUS_MAX_BYTES,
                "{}: {bytes} bytes in the corpus, at most {CORPUS_MAX_BYTES}",
                target.name
            );
        }
    }

    #[test]
    fn a_run_carries_the_limits_of_its_row() {
        let target = FUZZ_TARGETS.first().expect("a target");

        let args = bolero_args(target, Duration::from_secs(90));

        assert_eq!(
            &args[..3],
            ["bolero", "test", target.test],
            "the harness is named by its test path"
        );
        assert!(args.contains(&"90s".to_owned()), "the time");
        assert!(
            args.contains(&format!("-E=-rss_limit_mb={}", target.rss_mb)),
            "the memory limit"
        );
        assert!(
            args.contains(&format!("-E=-malloc_limit_mb={}", target.malloc_mb)),
            "the allocation limit"
        );
        assert_eq!(
            args.contains(&"--features".to_owned()),
            !target.features.is_empty(),
            "the features go to cargo when the row names some"
        );
    }

    #[test]
    fn a_name_and_a_package_pick_rows() {
        assert_eq!(
            selected(None, &[]).len(),
            FUZZ_TARGETS.len(),
            "no filter picks all"
        );
        assert!(
            selected(Some("no-such-target"), &[]).is_empty(),
            "an unknown name picks none"
        );
        assert!(
            selected(None, &["no-such-crate".to_owned()]).is_empty(),
            "an unknown package picks none"
        );
    }
}
