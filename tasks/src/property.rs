//! `cargo task property`: the property tests, the ones with `prop_` in their name.
//!
//! It builds only the targets that hold a property. A target that is missing from [`ROWS`] would
//! never run, so a unit test compares the table with the sources.

use xshell::{Shell, cmd};

use crate::TaskOutcome;
use crate::scope::Scope;
use crate::util::output;

/// The filter that the test programs get.
const PREFIX: &str = "prop_";

/// The library tests of a package, as a target of a [`Row`].
const LIBRARY: &str = "lib";

/// The targets of one package that hold a property.
#[derive(Debug, Clone, Copy)]
struct Row {
    /// The crate that `-p` and `--changed` name.
    scope: &'static str,
    /// The manifest of the workspace of the package. `None` is the root workspace.
    manifest: Option<&'static str>,
    package: &'static str,
    /// [`LIBRARY`], or the name of a file of `tests/`.
    targets: &'static [&'static str],
    /// The feature that a property of the package needs.
    feature: Option<&'static str>,
}

impl Row {
    /// The library tests of a package of the root workspace.
    const fn member(package: &'static str) -> Self {
        Self {
            scope: package,
            manifest: None,
            package,
            targets: &[LIBRARY],
            feature: None,
        }
    }
}

const ROWS: [Row; 9] = [
    Row {
        feature: Some("blob"),
        ..Row::member("habilis-network")
    },
    Row::member("habilis-network-doc"),
    Row::member("habilis-network-iroh-multihop-transport"),
    Row {
        feature: Some("native"),
        ..Row::member("habilis-network-iroh-webrtc-transport")
    },
    Row {
        targets: &["convergence"],
        ..Row::member("habilis-network-netplay")
    },
    Row {
        scope: "habilis-network-netplay",
        manifest: Some("crates/habilis-network-netplay/examples/light-cycles/native/Cargo.toml"),
        ..Row::member("light-cycles-native")
    },
    Row {
        scope: "habilis-network-netplay",
        manifest: Some("crates/habilis-network-netplay/examples/light-cycles/web/wasm/Cargo.toml"),
        ..Row::member("light-cycles-web")
    },
    Row::member("habilis-network-protocol"),
    Row::member("habilis-network-stream"),
];

pub(crate) fn run(sh: &Shell, scope: &Scope, args: &[String]) -> TaskOutcome {
    let calls: Vec<Vec<String>> = calls(scope.packages());
    if calls.is_empty() {
        output::caution(
            "Skipping",
            &format!("no property in {}", scope.packages().join(", ")),
        );
        return Ok(());
    }
    output::status("Running", "property-based tests (prop_)");
    let mut failed: Vec<String> = Vec::new();
    for call in &calls {
        let listed = cmd!(sh, "cargo {call...} -- --list {args...}")
            .quiet()
            .read()?;
        needs_a_test(&listed)?;
        let ran = cmd!(sh, "cargo {call...} -- {args...}").quiet().run();
        if let Err(error) = ran {
            failed.push(error.to_string());
        }
    }
    if failed.is_empty() {
        Ok(())
    } else {
        Err(failed.join("\n").into())
    }
}

/// The arguments of each `cargo` call, up to `--`: 1 call for the root workspace, and 1 for each
/// other workspace. An empty `selected` is the whole repository.
fn calls(selected: &[String]) -> Vec<Vec<String>> {
    let rows: Vec<&Row> = ROWS
        .iter()
        .filter(|row| selected.is_empty() || selected.iter().any(|name| name == row.scope))
        .collect();
    let (root, others): (Vec<&Row>, Vec<&Row>) =
        rows.into_iter().partition(|row| row.manifest.is_none());
    let mut calls: Vec<Vec<String>> = Vec::new();
    if !root.is_empty() {
        calls.push(call(&root));
    }
    calls.extend(others.iter().map(|row| call(&[row])));
    calls
}

/// 1 `cargo test` call over the rows of 1 workspace.
fn call(rows: &[&Row]) -> Vec<String> {
    let mut words: Vec<String> = vec!["test".to_owned(), "--no-fail-fast".to_owned()];
    if let Some(manifest) = rows.iter().find_map(|row| row.manifest) {
        words.extend(["--manifest-path".to_owned(), manifest.to_owned()]);
    }
    for row in rows {
        words.extend(["-p".to_owned(), row.package.to_owned()]);
        if let Some(feature) = row.feature {
            words.extend([
                "--features".to_owned(),
                format!("{}/{feature}", row.package),
            ]);
        }
    }
    if rows.iter().any(|row| row.targets.contains(&LIBRARY)) {
        words.push("--lib".to_owned());
    }
    for target in rows.iter().flat_map(|row| row.targets) {
        if *target != LIBRARY {
            words.extend(["--test".to_owned(), (*target).to_owned()]);
        }
    }
    words.push(PREFIX.to_owned());
    words
}

/// libtest passes when a filter matches nothing, which reads as a green run.
fn needs_a_test(listed: &str) -> TaskOutcome {
    if listed.lines().any(|line| line.ends_with(": test")) {
        return Ok(());
    }
    Err("no test has `prop_` in its name".into())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::fs;
    use std::path::{Path, PathBuf};

    use super::{self as property, ROWS};
    use crate::util;

    /// Each Rust file below `folder`, without the build folders.
    fn sources(folder: &Path, found: &mut Vec<PathBuf>) {
        for entry in fs::read_dir(folder).expect("a folder of the repository is readable") {
            let path = entry.expect("its entry is readable").path();
            if path.is_dir() {
                let skipped = path
                    .file_name()
                    .is_some_and(|name| name == "target" || name == "node_modules");
                if !skipped {
                    sources(&path, found);
                }
            } else if path.extension().is_some_and(|extension| extension == "rs") {
                found.push(path);
            }
        }
    }

    /// The name of the package of `file`, and the target that the file is part of.
    fn target_of(file: &Path) -> (String, String) {
        let package = file
            .ancestors()
            .skip(1)
            .find(|folder| folder.join("Cargo.toml").is_file())
            .expect("a source file is below a manifest");
        let inside = file.strip_prefix(package).expect("the file is below it");
        let target = match inside.strip_prefix("tests") {
            Ok(test) => {
                let first = test.iter().next().expect("a file of tests/ has a name");
                Path::new(first)
                    .file_stem()
                    .expect("it has a stem")
                    .to_string_lossy()
                    .into_owned()
            }
            Err(_) => property::LIBRARY.to_owned(),
        };
        let manifest = fs::read_to_string(package.join("Cargo.toml")).expect("a manifest is text");
        let name = manifest
            .lines()
            .find_map(|line| line.strip_prefix("name = \""))
            .and_then(|rest| rest.strip_suffix('"'))
            .expect("a package has a name");
        (name.to_owned(), target)
    }

    #[test]
    fn each_target_that_holds_a_property_has_a_row() {
        let root = util::repo_root();
        let mut files = Vec::new();
        for top in ["crates", "examples"] {
            sources(&root.join(top), &mut files);
        }
        let held: BTreeSet<(String, String)> = files
            .iter()
            .filter(|file| {
                fs::read_to_string(file)
                    .expect("a source file is text")
                    .contains("fn prop_")
            })
            .map(|file| target_of(file))
            .collect();
        let named: BTreeSet<(String, String)> = ROWS
            .iter()
            .flat_map(|row| {
                row.targets
                    .iter()
                    .map(|target| (row.package.to_owned(), (*target).to_owned()))
            })
            .collect();
        assert_eq!(named, held, "left is the table, right is the sources");
    }

    #[test]
    fn a_run_of_no_property_is_an_error() {
        assert!(
            property::needs_a_test("0 tests, 0 benchmarks\n").is_err(),
            "a renamed prefix would leave the task green"
        );
        assert!(
            property::needs_a_test("mod::prop_x: test\n").is_ok(),
            "1 property is enough"
        );
    }

    #[test]
    fn a_crate_with_no_property_makes_no_call() {
        assert!(
            property::calls(&["habilis-network-util".to_owned()]).is_empty(),
            "a call with no package would test the whole workspace"
        );
    }

    #[test]
    fn netplay_takes_its_test_file_and_its_two_examples() {
        let calls = property::calls(&["habilis-network-netplay".to_owned()]);
        assert_eq!(calls.len(), 3, "the root and 2 example workspaces");
        assert_eq!(
            calls[0].join(" "),
            "test --no-fail-fast -p habilis-network-netplay --test convergence prop_"
        );
    }
}
