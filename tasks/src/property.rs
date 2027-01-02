//! `cargo task property`: the property tests, the ones with `prop_` in their name.
//!
//! It runs the targets of [`ROWS`]. The library tests of netplay are built too, because 1 cargo
//! call takes `--lib` for all its packages, and they run no test. A target that is missing from
//! the table would never run, so a unit test compares the table with the sources.

use std::collections::BTreeSet;

use serde_json::Value;
use xshell::{Shell, cmd};

use crate::TaskOutcome;
use crate::scope::{Packages, Scope};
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
    // the user asked for the property tests of each named package, and `--changed` asks for none
    if let Packages::Named { crates, .. } = scope.selection() {
        let bare: Vec<&str> = crates
            .iter()
            .map(String::as_str)
            .filter(|name| ROWS.iter().all(|row| row.scope != *name))
            .collect();
        if !bare.is_empty() {
            return Err(format!("no property in {}", bare.join(", ")).into());
        }
    }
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
    let mut selected = false;
    for call in &calls {
        each_target_holds_one(sh, call)?;
        // the filters of `args` and the prefix are joined by OR, so they can select no property
        let listed = cmd!(sh, "cargo {call...} -- --list {args...}")
            .quiet()
            .read()?;
        selected |= lists_a_property(&listed);
        let ran = cmd!(sh, "cargo {call...} -- {args...}").quiet().run();
        if let Err(error) = ran {
            failed.push(error.to_string());
        }
    }
    if !failed.is_empty() {
        return Err(failed.join("\n").into());
    }
    if !selected {
        return Err("no property ran: the arguments after `--` select none".into());
    }
    Ok(())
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
    let targets = rows.iter().flat_map(|row| row.targets);
    for target in targets {
        if *target != LIBRARY {
            words.extend(["--test".to_owned(), (*target).to_owned()]);
        }
    }
    words.push(PREFIX.to_owned());
    words
}

/// libtest passes when a filter matches nothing, which reads as a green run. So each test program
/// of the call that a row names lists 1 property or more.
fn each_target_holds_one(sh: &Shell, call: &[String]) -> TaskOutcome {
    let built = cmd!(
        sh,
        "cargo {call...} --no-run --message-format=json-render-diagnostics"
    )
    .quiet()
    .read()?;
    let mut held: BTreeSet<(String, String)> = BTreeSet::new();
    for program in built.lines().filter_map(TestProgram::parse) {
        let path = &program.path;
        let listed = cmd!(sh, "{path} --list {PREFIX}").quiet().read()?;
        if lists_a_property(&listed) {
            held.insert((program.package, program.target));
        }
    }
    let empty = empty_targets(call, &held);
    if empty.is_empty() {
        return Ok(());
    }
    Err(format!("no test with `prop_` in its name: {}", empty.join(", ")).into())
}

/// Whether a `--list` output of a test program names a property.
fn lists_a_property(listed: &str) -> bool {
    listed
        .lines()
        .any(|line| line.contains(PREFIX) && line.ends_with(": test"))
}

/// 1 test program that a `cargo test --no-run` call built.
#[derive(Debug, PartialEq, Eq)]
struct TestProgram {
    package: String,
    /// As a target of a [`Row`].
    target: String,
    path: String,
}

impl TestProgram {
    /// The test program of 1 line of the JSON output of cargo, if the line names one.
    fn parse(line: &str) -> Option<Self> {
        let message: Value = serde_json::from_str(line).ok()?;
        if message["reason"] != "compiler-artifact" || message["profile"]["test"] != true {
            return None;
        }
        let path = message["executable"].as_str()?.to_owned();
        // `<source>#<version>`, or `<source>#<name>@<version>` when the folder has another name
        let (source, tail) = message["package_id"].as_str()?.rsplit_once('#')?;
        let package = match tail.split_once('@') {
            Some((name, _version)) => name,
            None => source.rsplit('/').next()?,
        };
        let kinds = message["target"]["kind"].as_array()?;
        let target = if kinds.iter().any(|kind| kind == "test") {
            message["target"]["name"].as_str()?
        } else {
            LIBRARY
        };
        Some(Self {
            package: package.to_owned(),
            target: target.to_owned(),
            path,
        })
    }
}

/// The targets of the rows of `call` that `held` lacks.
fn empty_targets(call: &[String], held: &BTreeSet<(String, String)>) -> Vec<String> {
    let mut empty = Vec::new();
    let called = ROWS
        .iter()
        .filter(|row| call.iter().any(|word| word == row.package));
    for row in called {
        for target in row.targets {
            if !held.contains(&(row.package.to_owned(), (*target).to_owned())) {
                empty.push(format!("{} {target}", row.package));
            }
        }
    }
    empty
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::fs;
    use std::path::{Path, PathBuf};

    use xshell::Shell;

    use super::{self as property, ROWS, TestProgram};
    use crate::scope::Scope;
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
    fn a_list_of_ordinary_tests_names_no_property() {
        assert!(
            !property::lists_a_property("module::an_ordinary_one: test\n"),
            "a filter of the user can select a test that is no property"
        );
        assert!(
            property::lists_a_property("module::prop_x: test\n"),
            "1 property is enough"
        );
    }

    #[test]
    fn each_package_of_a_call_needs_its_own_property() {
        let call: Vec<String> = ["-p", "habilis-network-doc", "-p", "habilis-network-stream"]
            .map(str::to_owned)
            .to_vec();
        let held = BTreeSet::from([("habilis-network-doc".to_owned(), "lib".to_owned())]);
        assert_eq!(
            property::empty_targets(&call, &held),
            ["habilis-network-stream lib"],
            "the property of 1 package does not stand for another"
        );
    }

    #[test]
    fn a_test_program_is_read_with_its_package_and_target() {
        let line = |id: &str, kind: &str, name: &str| {
            format!(
                r#"{{"reason":"compiler-artifact","package_id":"{id}","target":{{"kind":["{kind}"],"name":"{name}"}},"profile":{{"test":true}},"executable":"/t/x"}}"#
            )
        };
        let cases = [
            (
                "path+file:///r/crates/a-b#0.1.0",
                "lib",
                "a_b",
                ("a-b", "lib"),
            ),
            (
                "path+file:///r/web/wasm#c-d@0.1.0",
                "cdylib",
                "c_d",
                ("c-d", "lib"),
            ),
            (
                "path+file:///r/crates/a-b#0.1.0",
                "test",
                "convergence",
                ("a-b", "convergence"),
            ),
        ];
        for (id, kind, name, (package, target)) in cases {
            let program = TestProgram::parse(&line(id, kind, name)).expect("a test program");
            assert_eq!(
                (program.package.as_str(), program.target.as_str()),
                (package, target),
                "{id}"
            );
        }
    }

    #[test]
    fn a_crate_with_no_property_makes_no_call() {
        assert!(
            property::calls(&["habilis-network-util".to_owned()]).is_empty(),
            "a call with no package would test the whole workspace"
        );
    }

    #[test]
    fn a_named_package_with_no_property_fails() {
        let sh = Shell::new().expect("a shell opens");
        let cases: [&[&str]; 2] = [
            &["habilis-network-util"],
            &["habilis-network-doc", "habilis-network-util"],
        ];
        for names in cases {
            let error = property::run(&sh, &Scope::of_named(names), &[])
                .expect_err("0 properties of a named package is no green run");
            assert!(
                error.to_string().ends_with("habilis-network-util"),
                "the error names the package with no property: {error}"
            );
        }
    }

    #[test]
    fn a_changed_selection_with_no_property_stays_green() {
        let sh = Shell::new().expect("a shell opens");
        let scope = Scope::of_changed_selecting(&["habilis-network-util"]);
        assert!(
            property::run(&sh, &scope, &[]).is_ok(),
            "a diff that reaches no property skips the run"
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
