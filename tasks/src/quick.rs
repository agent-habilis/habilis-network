//! `cargo task quick`: the fast loop of an edit. It is not the gate.

use xshell::{Shell, cmd};

use crate::TaskOutcome;
use crate::util::output;

/// Lint the libraries and binaries, and run the unit tests of a name. Both steps always run, so
/// that a red in one hides no red in the other. They share the target folder of the other tasks,
/// so that the next lint builds nothing again, and therefore they run one after the other.
///
/// The last line of the output, also of a failure, says what did not run.
pub(crate) fn run(sh: &Shell, name: Option<&str>) -> TaskOutcome {
    let note = note(name);
    let mut failed = Vec::new();
    output::status("Running", "clippy of the libraries and binaries");
    let clippy = clippy();
    if let Err(error) = cmd!(sh, "cargo {clippy...}").quiet().run() {
        failed.push(format!("clippy ({error})"));
    }
    if let Some(name) = name {
        output::status(
            "Running",
            &format!("the unit tests with `{name}` in their names"),
        );
        if let Err(error) = test(sh, name) {
            failed.push(format!("tests ({error})"));
        }
    }
    if failed.is_empty() {
        output::status("quick", &note);
        Ok(())
    } else {
        Err(format!("quick failed: {}\nquick {note}", failed.join(", ")).into())
    }
}

fn test(sh: &Shell, name: &str) -> TaskOutcome {
    let list = tests(name, &["--list"]);
    require_a_match(&cmd!(sh, "cargo {list...}").quiet().read()?, name)?;
    let run = tests(name, &[]);
    cmd!(sh, "cargo {run...}").quiet().run()?;
    Ok(())
}

fn clippy() -> Vec<&'static str> {
    let cargo = [
        "clippy",
        "--workspace",
        "--lib",
        "--bins",
        "--",
        "-D",
        "warnings",
    ];
    cargo.to_vec()
}

/// `--workspace`, and not `-p`: cargo would else select fewer features for the dependencies, and
/// build them a second time.
fn tests<'a>(name: &'a str, libtest_args: &[&'a str]) -> Vec<&'a str> {
    let mut cargo = vec!["test", "--workspace", "--lib", "--bins", name];
    if !libtest_args.is_empty() {
        cargo.push("--");
        cargo.extend_from_slice(libtest_args);
    }
    cargo
}

/// libtest passes when a name matches nothing, which reads as a green test.
fn require_a_match(list: &str, name: &str) -> Result<(), String> {
    if list.lines().any(|line| line.ends_with(": test")) {
        Ok(())
    } else {
        Err(format!("no unit test has `{name}` in its name"))
    }
}

fn note(name: Option<&str>) -> String {
    let tests = name.map_or_else(
        || "no test".to_owned(),
        |name| format!("no test without `{name}` in its name"),
    );
    format!(
        "is not the gate: {tests}, no lint of test code, no mesh test, no feature that is off, \
         no wasm32, no doc and no format check ran; run cargo task ci before a push"
    )
}

#[cfg(test)]
mod tests {
    use super::{clippy, note, require_a_match, tests};

    #[test]
    fn the_plan_lints_the_workspace_and_runs_the_unit_tests_of_the_name() {
        assert_eq!(
            clippy().join(" "),
            "clippy --workspace --lib --bins -- -D warnings"
        );
        assert_eq!(
            tests("roster", &[]).join(" "),
            "test --workspace --lib --bins roster"
        );
        assert_eq!(
            tests("roster", &["--list"]).join(" "),
            "test --workspace --lib --bins roster -- --list"
        );
    }

    #[test]
    fn a_name_that_matches_no_test_is_an_error() {
        assert_eq!(
            require_a_match("\n0 tests, 0 benchmarks\n", "rooster"),
            Err("no unit test has `rooster` in its name".to_owned())
        );
        assert_eq!(
            require_a_match("roster::counts: test\n\n1 test, 0 benchmarks\n", "roster"),
            Ok(())
        );
    }

    #[test]
    fn the_last_line_names_what_did_not_run() {
        assert_eq!(
            note(None),
            "is not the gate: no test, no lint of test code, no mesh test, no feature that is \
             off, no wasm32, no doc and no format check ran; run cargo task ci before a push"
        );
        assert!(note(Some("roster")).starts_with(
            "is not the gate: no test without `roster` in its name, no lint of test code"
        ));
    }
}
