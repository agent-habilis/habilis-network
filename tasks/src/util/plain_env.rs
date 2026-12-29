//! The environment of a plain cargo command, for every process that the runner starts.
//!
//! `cargo run` gives the runner the variables of its own package. A cargo call inside it passes
//! them to the build scripts, and `ring` has `rerun-if-env-changed` on them. So each switch
//! between `cargo task` and a plain cargo command compiled `ring` again, and each crate above it.

use std::process::Command;
use std::{env, io};

/// Replace this process with the same invocation without the variables that `cargo run` added.
/// `None` when there is none, which is the case in the new image. `Some` only when that fails:
/// `exec` keeps the process id, so a signal and the exit status reach the caller of the runner.
#[cfg(unix)]
pub(crate) fn exec_plain() -> Option<io::Error> {
    use std::os::unix::process::CommandExt;

    env::var_os("CARGO_PKG_NAME")?;
    Some(match env::current_exe() {
        Ok(runner) => {
            let mut command = Command::new(runner);
            command.args(env::args_os().skip(1));
            remove_cargo_run_env(&mut command);
            command.exec()
        }
        Err(error) => error,
    })
}

/// Only Unix can replace a process, so elsewhere the runner keeps the variables.
#[cfg(not(unix))]
pub(crate) fn exec_plain() -> Option<io::Error> {
    None
}

/// Whether `cargo run` adds the variable for the package that it runs. A variable that a person
/// sets, such as `CARGO_TARGET_DIR`, is not one.
fn is_from_cargo_run(name: &str) -> bool {
    name.starts_with("CARGO_PKG_")
        || matches!(
            name,
            "CARGO_MANIFEST_DIR"
                | "CARGO_MANIFEST_PATH"
                | "CARGO_BIN_NAME"
                | "CARGO_CRATE_NAME"
                | "CARGO_PRIMARY_PACKAGE"
        )
}

fn remove_cargo_run_env(command: &mut Command) {
    for (name, _) in env::vars_os() {
        if name.to_str().is_some_and(is_from_cargo_run) {
            command.env_remove(name);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::process::Command;

    use super::{is_from_cargo_run, remove_cargo_run_env};

    /// `cargo test` sets the same variables as `cargo run`, so this process has them to remove.
    #[test]
    fn a_child_sees_no_variable_that_cargo_run_adds() {
        let mut command = Command::new("env");
        remove_cargo_run_env(&mut command);

        let output = command.output().expect("`env` runs");
        let text = String::from_utf8_lossy(&output.stdout);
        let names: Vec<&str> = text
            .lines()
            .filter_map(|line| line.split_once('='))
            .map(|(name, _)| name)
            .collect();

        let added: Vec<&&str> = names
            .iter()
            .filter(|name| is_from_cargo_run(name))
            .collect();
        assert!(added.is_empty(), "the child still sees {added:?}");
        assert!(names.contains(&"PATH"), "the other variables stay");
    }

    #[test]
    fn a_variable_that_a_person_sets_stays() {
        for name in ["CARGO_TARGET_DIR", "CARGO_HOME", "CARGO_TERM_COLOR"] {
            assert!(!is_from_cargo_run(name), "{name} is not from cargo run");
        }
    }
}
