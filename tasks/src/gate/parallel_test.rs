//! Running the test binaries of a `cargo test` row concurrently.
//!
//! `cargo test` runs one test binary after another, and every binary waits for its slowest test.
//! The suites of this workspace wait on real timers and relays, so the machine is idle for most of
//! that wait: a measured `cargo test --workspace` took 25.9 minutes, of which the compile was 3.5
//! and a few single tests of 100 to 240 seconds were most of the rest. This module builds once with
//! `--no-run`, reads the executables from cargo's JSON, and runs them with a bounded number at a
//! time, as `.github/workflows/ci.yml` does in bash.

use std::collections::VecDeque;
use std::path::PathBuf;
use std::process::{Command, Output, Stdio};
use std::sync::Mutex;
use std::time::{Duration, Instant};
use std::{env, error, io, thread};

use crate::TaskOutcome;
use crate::util::output;

/// Binaries that start first, because each holds a test of 100 seconds or more and a binary that
/// starts last stretches the whole run. The names are the stem of the executable, without the hash
/// cargo appends. `habilis_network` is the unit tests of the library (about 160 seconds in all).
const START_FIRST: &[&str] = &[
    "webrtc_full_roster_loopback",
    "underlay_above_cap_loopback",
    "habilis_network",
    "rendezvous_release_loopback",
    "mesh_transport_lists",
    "relay_lookup_only_refusal",
];

/// Binaries that run alone, after the concurrent ones, each with the reason it cannot share the
/// machine. A test that passes alone and flakes beside others belongs here, not in a retry.
const RUN_ALONE: &[(&str, &str)] = &[];

/// How many binaries run at once when `TASK_TEST_JOBS` does not say. Measured on 106 binaries, five
/// runs each: 4 at a time took 380 to 406 seconds with no failure, 8 at a time took 227 to 313
/// seconds and two of the five runs failed a test on a relay `Ping timeout` warning, which the
/// test-tracing guard turns into a failure. Serial took 1553 seconds.
const DEFAULT_JOBS: usize = 4;

/// One test binary that cargo built.
struct Executable {
    path: PathBuf,
    /// The directory of the owning package, where `cargo test` runs the binary.
    package_dir: PathBuf,
    /// Built from a file below `tests/`.
    test_file: bool,
}

impl Executable {
    /// The file name without cargo's hash, which is what a person recognises.
    fn name(&self) -> String {
        let stem = self
            .path
            .file_name()
            .map(|name| name.to_string_lossy().into_owned())
            .unwrap_or_default();
        match stem.rsplit_once('-') {
            Some((name, _hash)) => name.to_owned(),
            None => stem,
        }
    }
}

/// What one binary did.
struct Finished {
    name: String,
    passed: bool,
    elapsed: Duration,
    tests: usize,
    output: String,
    /// A file below `tests/` that has no test in this build.
    empty_file: bool,
}

/// The packages of the workspace, from `cargo metadata --no-deps`: the members only, and only the
/// fields that decide whether a row has doctests.
#[derive(serde::Deserialize)]
struct Metadata {
    packages: Vec<Package>,
}

#[derive(serde::Deserialize)]
struct Package {
    name: String,
    manifest_path: PathBuf,
    targets: Vec<Target>,
}

#[derive(serde::Deserialize)]
struct Target {
    kind: Vec<String>,
}

impl Package {
    /// Whether `cargo test --doc` has a library to run the doctests of.
    fn has_library(&self) -> bool {
        self.targets.iter().any(|target| {
            target
                .kind
                .iter()
                .any(|kind| matches!(kind.as_str(), "lib" | "rlib" | "proc-macro"))
        })
    }
}

/// Whether the row names the targets that it tests. Cargo then runs no doctest, and it refuses
/// `--doc` beside such a flag.
fn names_targets(arguments: &[String]) -> bool {
    arguments.iter().any(|argument| {
        let flag = argument
            .split_once('=')
            .map_or(argument.as_str(), |(flag, _)| flag);
        matches!(
            flag,
            "--lib"
                | "--bin"
                | "--bins"
                | "--test"
                | "--tests"
                | "--example"
                | "--examples"
                | "--bench"
                | "--benches"
                | "--all-targets"
        )
    })
}

/// Whether any package that the row selects has a library target. With no name
/// the row selects every member (`--workspace`), `-p`/`--package` names some, and `--exclude`
/// drops some. A name that matches no member is left to cargo to refuse, so it counts as a library
/// here.
fn selects_a_library(arguments: &[String], packages: &[Package]) -> bool {
    if names_targets(arguments) {
        return false;
    }
    let mut named: Vec<&str> = Vec::new();
    let mut excluded: Vec<&str> = Vec::new();
    let mut words = arguments.iter().map(String::as_str);
    while let Some(word) = words.next() {
        match word {
            "-p" | "--package" => named.extend(words.next()),
            "--exclude" => excluded.extend(words.next()),
            _ => {
                if let Some(name) = word.strip_prefix("--package=") {
                    named.push(name);
                } else if let Some(name) = word.strip_prefix("--exclude=") {
                    excluded.push(name);
                }
            }
        }
    }
    if named
        .iter()
        .any(|name| !packages.iter().any(|package| package.name == *name))
    {
        return true;
    }
    packages.iter().any(|package| {
        let selected = named.is_empty() || named.contains(&package.name.as_str());
        selected && !excluded.contains(&package.name.as_str()) && package.has_library()
    })
}

/// The folder of each named package. A name with no package is an error, so that no run drops
/// its tests in silence.
fn package_dirs(names: &[String], packages: &[Package]) -> Result<Vec<PathBuf>, String> {
    names
        .iter()
        .map(|name| {
            packages
                .iter()
                .find(|package| package.name == *name)
                .and_then(|package| package.manifest_path.parent())
                .map(PathBuf::from)
                .ok_or_else(|| format!("no workspace package {name}"))
        })
        .collect()
}

/// The test programs of the packages in `dirs`. The others are built and do not start.
fn in_dirs(executables: Vec<Executable>, dirs: &[PathBuf]) -> Vec<Executable> {
    executables
        .into_iter()
        .filter(|executable| dirs.contains(&executable.package_dir))
        .collect()
}

/// The members of the workspace. `None` when cargo cannot say, in which case the doctests run and
/// every failure of them counts.
fn workspace_packages() -> Option<Vec<Package>> {
    let output = Command::new("cargo")
        .args(["metadata", "--no-deps", "--format-version", "1"])
        .stderr(Stdio::inherit())
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let metadata: Metadata = serde_json::from_slice(&output.stdout).ok()?;
    Some(metadata.packages)
}

/// The two fields of a cargo build message that matter here.
#[derive(serde::Deserialize)]
struct Message {
    reason: String,
    profile: Option<Profile>,
    executable: Option<PathBuf>,
    manifest_path: Option<PathBuf>,
    target: Option<Target>,
}

#[derive(serde::Deserialize)]
struct Profile {
    test: bool,
}

/// A `cargo test` row, run with its binaries concurrent.
pub(crate) struct ParallelTest {
    /// The arguments after `cargo`, as [`super::Step::command`] builds them.
    arguments: Vec<String>,
    /// The crates whose test programs run. `None`: each program that the row builds.
    only: Option<Vec<String>>,
    /// The row builds less than the whole workspace, so a test file can compile empty.
    narrowed: bool,
}

impl ParallelTest {
    pub(crate) fn new(arguments: Vec<String>, only: Option<&[String]>, narrowed: bool) -> Self {
        Self {
            arguments,
            only: only.map(<[String]>::to_vec),
            narrowed,
        }
    }

    /// Whether the row can be split by binary: it must not name libtest arguments (after `--`) or
    /// ask for no run, because those belong to one cargo invocation and not to each binary.
    pub(crate) fn applies_to(arguments: &[String]) -> bool {
        arguments.first().is_some_and(|first| first == "test")
            && !arguments
                .iter()
                .any(|argument| argument == "--" || argument == "--no-run")
    }

    /// Build once, run every binary and the doctests, and fail if any failed.
    pub(crate) fn run(&self) -> TaskOutcome {
        let started = Instant::now();
        let mut executables = self.build()?;
        executables.sort_by_key(|executable| {
            let name = executable.name();
            (!START_FIRST.contains(&name.as_str()), name)
        });
        let (alone, together): (Vec<Executable>, Vec<Executable>) = executables
            .into_iter()
            .partition(|executable| RUN_ALONE.iter().any(|(name, _)| *name == executable.name()));

        let jobs = jobs();
        output::status(
            "Running",
            &format!(
                "{} test binaries and the doctests, {jobs} at a time",
                together.len() + alone.len()
            ),
        );
        let doctests = workspace_packages()
            .is_none_or(|packages| selects_a_library(&self.arguments, &packages));
        let mut finished = self.run_together(together, jobs, doctests);
        for executable in alone {
            finished.push(report(run_binary(&executable)));
        }
        output::status("Finished", &summary(&finished, started.elapsed()));
        let empty = empty_files(&finished);
        if self.narrowed && !empty.is_empty() {
            output::caution(
                "Empty",
                &format!(
                    "{} test files ran 0 tests, the full run decides: {}",
                    empty.len(),
                    empty.join(", ")
                ),
            );
        }

        let failed: Vec<&str> = finished
            .iter()
            .filter(|binary| !binary.passed)
            .map(|binary| binary.name.as_str())
            .collect();
        if !failed.is_empty() {
            return Err(format!("test binaries failed: {}", failed.join(", ")).into());
        }
        if ran_no_test(&finished) {
            return Err("the row ran 0 tests".into());
        }
        Ok(())
    }

    /// `cargo test <row> --no-run`, and the executables it names.
    fn build(&self) -> Result<Vec<Executable>, Box<dyn error::Error>> {
        let build = Command::new("cargo")
            .args(&self.arguments)
            .args(["--no-run", "--message-format=json-render-diagnostics"])
            .stderr(Stdio::inherit())
            .output()?;
        if !build.status.success() {
            return Err("cargo test --no-run failed".into());
        }

        let mut executables: Vec<Executable> = Vec::new();
        for line in String::from_utf8_lossy(&build.stdout).lines() {
            let Ok(message) = serde_json::from_str::<Message>(line) else {
                continue;
            };
            if message.reason != "compiler-artifact" {
                continue;
            }
            let is_test = message.profile.is_some_and(|profile| profile.test);
            let (Some(path), Some(manifest)) = (message.executable, message.manifest_path) else {
                continue;
            };
            let Some(package_dir) = manifest.parent().map(PathBuf::from) else {
                continue;
            };
            if is_test && !executables.iter().any(|known| known.path == path) {
                let test_file = message
                    .target
                    .is_some_and(|target| target.kind.iter().any(|kind| kind == "test"));
                executables.push(Executable {
                    path,
                    package_dir,
                    test_file,
                });
            }
        }
        if let Some(only) = &self.only {
            let packages = workspace_packages().ok_or("cargo metadata failed")?;
            executables = in_dirs(executables, &package_dirs(only, &packages)?);
        }
        if executables.is_empty() {
            return Err("cargo built no test binaries".into());
        }
        Ok(executables)
    }

    /// Run the binaries and, when `doctests` is set, the doctests, `jobs` at a time, in the order
    /// given.
    fn run_together(
        &self,
        executables: Vec<Executable>,
        jobs: usize,
        doctests: bool,
    ) -> Vec<Finished> {
        let pending: VecDeque<Executable> = executables.into();
        let queue = Mutex::new(pending);
        let doctests = Mutex::new(doctests.then(|| self.arguments.clone()));
        let results = Mutex::new(Vec::new());

        thread::scope(|scope| {
            for _ in 0..jobs {
                scope.spawn(|| {
                    loop {
                        let next = queue.lock().expect("the queue lock").pop_front();
                        let finished = match next {
                            Some(executable) => run_binary(&executable),
                            None => match doctests.lock().expect("the doctest lock").take() {
                                Some(arguments) => run_doctests(&arguments),
                                None => return,
                            },
                        };
                        results
                            .lock()
                            .expect("the results lock")
                            .push(report(finished));
                    }
                });
            }
        });
        results.into_inner().expect("the results lock")
    }
}

/// How many binaries run at once.
fn jobs() -> usize {
    env::var("TASK_TEST_JOBS")
        .ok()
        .and_then(|text| text.parse().ok())
        .filter(|&count| count > 0)
        .unwrap_or(DEFAULT_JOBS)
}

/// Run one binary where `cargo test` would, with its output kept apart from the others.
fn run_binary(executable: &Executable) -> Finished {
    let started = Instant::now();
    let result = Command::new(&executable.path)
        .current_dir(&executable.package_dir)
        .env("CARGO_MANIFEST_DIR", &executable.package_dir)
        .output();
    let mut finished = finish(executable.name(), started, result);
    finished.empty_file = executable.test_file && has_no_test(&finished.output);
    finished
}

/// `cargo test <row> --doc`: the doctests, which cargo compiles as it runs them. Every failure
/// counts, whatever its text: a row with no library is skipped before this runs.
fn run_doctests(arguments: &[String]) -> Finished {
    let started = Instant::now();
    let result = Command::new("cargo").args(arguments).arg("--doc").output();
    finish("doctests".to_owned(), started, result)
}

fn finish(name: String, started: Instant, result: io::Result<Output>) -> Finished {
    let elapsed = started.elapsed();
    match result {
        Ok(output) => {
            let text = format!(
                "{}{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            Finished {
                name,
                passed: output.status.success(),
                elapsed,
                tests: count_tests(&text),
                output: text,
                empty_file: false,
            }
        }
        Err(error) => Finished {
            name,
            passed: false,
            elapsed,
            tests: 0,
            output: format!("could not start: {error}"),
            empty_file: false,
        },
    }
}

/// Whether a test binary has no test at all. An ignored test is one that it has.
fn has_no_test(text: &str) -> bool {
    text.lines().any(|line| line == "running 0 tests")
}

fn empty_files(finished: &[Finished]) -> Vec<&str> {
    finished
        .iter()
        .filter(|binary| binary.passed && binary.empty_file)
        .map(|binary| binary.name.as_str())
        .collect()
}

/// The tests a binary ran, from its `test result:` lines. A binary with doctests prints more than
/// one.
fn count_tests(text: &str) -> usize {
    text.lines()
        .filter(|line| line.starts_with("test result:"))
        .filter_map(|line| {
            let before = line.split("passed;").next()?;
            let word = before.rsplit(' ').find(|word| !word.is_empty())?;
            let count: Result<usize, _> = word.parse();
            count.ok()
        })
        .sum()
}

/// Print one finished binary at once, and the output of a failed one under its line.
fn report(finished: Finished) -> Finished {
    let line = format!(
        "{} ({} tests, {:.1}s)",
        finished.name,
        finished.tests,
        finished.elapsed.as_secs_f64()
    );
    if finished.passed {
        output::status("Passed", &line);
    } else {
        output::failure("FAILED", &line);
        output::verbatim(&finished.output);
    }
    finished
}

/// Whether the row ran no test at all: a binary that exits 0 does not show that it ran one.
fn ran_no_test(finished: &[Finished]) -> bool {
    finished.iter().all(|binary| binary.tests == 0)
}

fn summary(finished: &[Finished], wall: Duration) -> String {
    let tests: usize = finished.iter().map(|binary| binary.tests).sum();
    let busy: f64 = finished
        .iter()
        .map(|binary| binary.elapsed.as_secs_f64())
        .sum();
    let failed = finished.iter().filter(|binary| !binary.passed).count();
    format!(
        "{} binaries, {tests} tests, {failed} failed, {:.1}s wall, {busy:.1}s summed",
        finished.len(),
        wall.as_secs_f64()
    )
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::time::Duration;

    use super::{
        Executable, Finished, Package, ParallelTest, Target, count_tests, empty_files, has_no_test,
        in_dirs, package_dirs, ran_no_test, selects_a_library,
    };

    fn package(name: &str, kinds: &[&str]) -> Package {
        Package {
            name: name.to_owned(),
            manifest_path: PathBuf::from(format!("/crates/{name}/Cargo.toml")),
            targets: kinds
                .iter()
                .map(|kind| Target {
                    kind: vec![(*kind).to_owned()],
                })
                .collect(),
        }
    }

    fn arguments(words: &[&str]) -> Vec<String> {
        words.iter().map(|word| (*word).to_owned()).collect()
    }

    #[test]
    fn a_passed_test_file_with_no_test_is_named() {
        let _guard = ::habilis_network_test_tracing::init();
        let binary = |name: &str, passed, empty_file| Finished {
            name: name.to_owned(),
            passed,
            elapsed: Duration::ZERO,
            tests: 0,
            output: String::new(),
            empty_file,
        };
        let finished = [
            binary("gated", true, true),
            binary("full", true, false),
            binary("broken", false, true),
        ];

        assert_eq!(empty_files(&finished), ["gated"]);
        assert!(has_no_test("\nrunning 0 tests\n"));
        assert!(!has_no_test(
            "running 2 tests\ntest result: ok. 0 passed; 2 ignored"
        ));
    }

    #[test]
    fn the_tests_of_a_binary_are_the_sum_of_its_result_lines() {
        let _guard = ::habilis_network_test_tracing::init();
        let text = "running 3 tests\n\
                    test result: ok. 3 passed; 0 failed; 1 ignored; 0 measured; 0 filtered out\n\
                    test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out\n";

        assert_eq!(count_tests(text), 5);
    }

    #[test]
    fn a_failed_result_line_still_counts_the_tests_that_passed() {
        let _guard = ::habilis_network_test_tracing::init();
        let text = "test result: FAILED. 4 passed; 1 failed; 0 ignored; 0 measured; 0 filtered out";

        assert_eq!(count_tests(text), 4);
    }

    fn finished(tests: usize) -> Finished {
        Finished {
            name: "binary".to_owned(),
            passed: true,
            elapsed: Duration::ZERO,
            tests,
            output: String::new(),
            empty_file: false,
        }
    }

    #[test]
    fn a_row_whose_binaries_ran_no_test_is_void() {
        let _guard = ::habilis_network_test_tracing::init();

        assert!(ran_no_test(&[finished(0), finished(0)]));
        assert!(ran_no_test(&[]));
    }

    #[test]
    fn a_row_with_one_test_run_is_not_void() {
        let _guard = ::habilis_network_test_tracing::init();

        assert!(!ran_no_test(&[finished(0), finished(1)]));
    }

    #[test]
    fn the_name_of_a_binary_drops_the_hash_cargo_appends() {
        let _guard = ::habilis_network_test_tracing::init();
        let executable = Executable {
            path: PathBuf::from("/target/debug/deps/mesh_transport_lists-2bd6acf0153be7d3"),
            package_dir: PathBuf::from("/crates/habilis-network"),
            test_file: false,
        };

        assert_eq!(executable.name(), "mesh_transport_lists");
    }

    #[test]
    fn a_row_with_libtest_arguments_or_no_run_stays_one_cargo_call() {
        let _guard = ::habilis_network_test_tracing::init();

        assert!(ParallelTest::applies_to(&arguments(&[
            "test",
            "--workspace"
        ])));
        assert!(!ParallelTest::applies_to(&arguments(&[
            "test", "-p", "x", "--", "--exact"
        ])));
        assert!(!ParallelTest::applies_to(&arguments(&[
            "test", "-p", "x", "--no-run"
        ])));
        assert!(!ParallelTest::applies_to(&arguments(&["clippy"])));
    }

    #[test]
    fn the_selected_packages_name_the_folders_of_their_test_programs() {
        let _guard = ::habilis_network_test_tracing::init();
        let packages = vec![package("one", &["lib"]), package("two", &["lib"])];

        assert_eq!(
            package_dirs(&arguments(&["two"]), &packages),
            Ok(vec![PathBuf::from("/crates/two")])
        );
        assert!(
            package_dirs(&arguments(&["absent"]), &packages).is_err(),
            "a lost name must not drop tests in silence"
        );
    }

    #[test]
    fn no_test_program_of_an_unselected_package_starts() {
        let _guard = ::habilis_network_test_tracing::init();
        let packages = vec![package("one", &["lib"]), package("two", &["lib"])];
        let built = ["one", "two"]
            .map(|name| Executable {
                path: PathBuf::from(format!("/target/{name}_suite-0123")),
                package_dir: PathBuf::from(format!("/crates/{name}")),
                test_file: false,
            })
            .into();
        let dirs = package_dirs(&arguments(&["two"]), &packages).expect("a workspace package");

        let started: Vec<String> = in_dirs(built, &dirs).iter().map(Executable::name).collect();

        assert_eq!(started, ["two_suite"], "the other package is not selected");
    }

    #[test]
    fn a_row_that_names_targets_runs_no_doctest() {
        let _guard = ::habilis_network_test_tracing::init();
        let packages = vec![package("lib-crate", &["lib"])];

        for target in [&["--test", "one"][..], &["--test=one"], &["--lib"]] {
            let mut words = vec!["test", "-p", "lib-crate"];
            words.extend(target);

            assert!(
                !selects_a_library(&arguments(&words), &packages),
                "cargo refuses `--doc` beside {target:?}"
            );
        }
    }

    #[test]
    fn doctests_are_skipped_only_when_no_selected_package_has_a_library() {
        let _guard = ::habilis_network_test_tracing::init();
        let packages = vec![
            package("lib-crate", &["lib", "test"]),
            package("proc", &["proc-macro"]),
            package("bin-only", &["bin", "test"]),
            package("cdylib-only", &["cdylib"]),
        ];

        assert!(selects_a_library(
            &arguments(&["test", "--workspace"]),
            &packages
        ));
        assert!(selects_a_library(
            &arguments(&["test", "-p", "lib-crate"]),
            &packages
        ));
        assert!(selects_a_library(
            &arguments(&["test", "--package=proc"]),
            &packages
        ));
        assert!(!selects_a_library(
            &arguments(&["test", "-p", "bin-only"]),
            &packages
        ));
        assert!(!selects_a_library(
            &arguments(&["test", "-p", "bin-only", "-p", "cdylib-only"]),
            &packages
        ));
        assert!(selects_a_library(
            &arguments(&["test", "-p", "bin-only", "-p", "proc"]),
            &packages
        ));
        assert!(!selects_a_library(
            &arguments(&[
                "test",
                "--workspace",
                "--exclude",
                "lib-crate",
                "--exclude",
                "proc"
            ]),
            &packages
        ));
        // An unknown name is cargo's to refuse, so the doctests are not skipped over it.
        assert!(selects_a_library(
            &arguments(&["test", "-p", "nope"]),
            &packages
        ));
    }
}
