//! `cargo task quick`: the fast loop of an edit. It is not the gate.

use xshell::{Shell, cmd};

use crate::TaskOutcome;
use crate::util::output;

/// Lint the libraries and binaries, and run the unit tests of a name. Both steps always run, so
/// that a red in one hides no red in the other. They use the target folder of the other tasks, and
/// cargo lets 1 command at a time use a folder, so they run one after the other.
///
/// The last line of the output, also of a failure, says what did not run.
pub(crate) fn run(sh: &Shell, name: Option<&str>) -> TaskOutcome {
    if let Some(name) = name {
        require_a_name(name)?;
    }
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
    let listed = tests(name, &["--list"]);
    let ignored = tests(name, &["--list", "--ignored"]);
    require_a_match(
        &cmd!(sh, "cargo {listed...}").quiet().read()?,
        &cmd!(sh, "cargo {ignored...}").quiet().read()?,
        name,
    )?;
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

/// Cargo would take a name such as `-q` as its own flag, and run every test.
fn require_a_name(name: &str) -> Result<(), String> {
    if name.starts_with('-') {
        Err(format!(
            "`{name}` starts with `-`: a name is a part of a test name, not a flag"
        ))
    } else {
        Ok(())
    }
}

/// libtest passes when a name matches nothing, or ignored tests only, which reads as a green
/// test. `--list` names the ignored tests too.
fn require_a_match(listed: &str, ignored: &str, name: &str) -> Result<(), String> {
    let count = |list: &str| list.lines().filter(|line| line.ends_with(": test")).count();
    match count(listed) {
        0 => Err(format!("no unit test has `{name}` in its name")),
        all if all == count(ignored) => {
            Err(format!("only ignored tests have `{name}` in their names"))
        }
        _ => Ok(()),
    }
}

fn note(name: Option<&str>) -> String {
    let tests = name.map_or_else(
        || "no test".to_owned(),
        |name| format!("no test without `{name}` in its name"),
    );
    format!(
        "is not the gate: {tests}, no lint of test code, no mesh test, no `blob` code, no \
         wasm32, no doc and no format check ran; run cargo task ci before a push"
    )
}

#[cfg(test)]
mod tests {
    use super::{clippy, note, require_a_match, require_a_name, tests};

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
            require_a_match("\n0 tests, 0 benchmarks\n", "", "rooster"),
            Err("no unit test has `rooster` in its name".to_owned())
        );
        assert_eq!(
            require_a_match(
                "roster::counts: test\n\n1 test, 0 benchmarks\n",
                "",
                "roster"
            ),
            Ok(())
        );
    }

    #[test]
    fn a_name_that_matches_only_ignored_tests_is_an_error() {
        let slow = "clock::slow: test\n\n1 test, 0 benchmarks\n";
        assert_eq!(
            require_a_match(slow, slow, "slow"),
            Err("only ignored tests have `slow` in their names".to_owned())
        );
        let both = "clock::slow: test\nclock::slower: test\n\n2 tests, 0 benchmarks\n";
        assert_eq!(require_a_match(both, slow, "slow"), Ok(()));
    }

    #[test]
    fn a_name_that_starts_with_a_dash_is_refused() {
        assert_eq!(
            require_a_name("-q"),
            Err("`-q` starts with `-`: a name is a part of a test name, not a flag".to_owned())
        );
        assert_eq!(require_a_name("roster-counts"), Ok(()));
    }

    #[test]
    fn the_last_line_names_what_did_not_run() {
        assert_eq!(
            note(None),
            "is not the gate: no test, no lint of test code, no mesh test, no `blob` code, no \
             wasm32, no doc and no format check ran; run cargo task ci before a push"
        );
        assert!(note(Some("roster")).starts_with(
            "is not the gate: no test without `roster` in its name, no lint of test code"
        ));
    }
}
