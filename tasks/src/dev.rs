//! The gate a contributor runs before pushing: `fmt`, `lint`, `check`, `doc`,
//! `test`, and `ci`, which is all of them in the order CI runs them.
//!
//! Each task is a filter over [`crate::gate::STEPS`] rather than a list of its
//! own, so what a task runs and what CI runs are the same statement.

use xshell::{Shell, cmd};

use crate::TaskOutcome;
use crate::gate::{self, Kind, ParallelTest, Step};
use crate::scope::Scope;
use crate::util::output;

use crate::wasm;
pub(crate) fn fmt(sh: &Shell, scope: &Scope, check: bool) -> TaskOutcome {
    // No `--workspace`: `cargo fmt` already covers every member of a virtual
    // workspace, and does not accept the flag.
    let packages = scope.package_flags();
    let check: &[&str] = if check { &["--check"] } else { &[] };
    output::status("Formatting", &subject(scope, check));
    cmd!(sh, "cargo fmt {packages...} {check...}")
        .quiet()
        .run()?;
    Ok(())
}

pub(crate) fn lint(sh: &Shell, scope: &Scope) -> TaskOutcome {
    run(sh, Kind::Lint, scope)
}

pub(crate) fn check(sh: &Shell, scope: &Scope) -> TaskOutcome {
    run(sh, Kind::Check, scope)
}

pub(crate) fn test(sh: &Shell, scope: &Scope) -> TaskOutcome {
    run(sh, Kind::Test, scope)
}

/// A doc link that does not resolve is the same drift as a stale comment, and
/// nothing else in the gate would catch it: 25 had accumulated when this was
/// first turned on, including a method renamed out from under its own docs.
pub(crate) fn doc(sh: &Shell, scope: &Scope) -> TaskOutcome {
    let packages = scope.flags();
    let args: &[&str] = &["--no-deps", "--all-features"];
    output::status(
        "Documenting",
        &[&packages.join(" "), " ", &args.join(" ")].concat(),
    );
    // Scoped to this `Shell`, so it cannot leak into a later step. `RUSTFLAGS`
    // could not be set this way — see `wasm::run`.
    let _restore = sh.push_env("RUSTDOCFLAGS", "-D rustdoc::broken_intra_doc_links");
    cmd!(sh, "cargo doc {packages...} {args...}")
        .quiet()
        .run()?;
    Ok(())
}

pub(crate) fn clean(sh: &Shell) -> TaskOutcome {
    output::status("Cleaning", "build artifacts");
    cmd!(sh, "cargo clean").quiet().run()?;
    Ok(())
}

/// The whole gate, in `.github/workflows/ci.yml`'s order. `?` short-circuits,
/// so the first failure is the last thing printed.
pub(crate) fn ci(sh: &Shell, scope: &Scope) -> TaskOutcome {
    fmt(sh, scope, true)?;
    lint(sh, scope)?;
    doc(sh, scope)?;
    let checks = gate::select(Kind::Check, scope.packages());
    let checks = checks.into_iter().filter(|step| !step.skipped_in_ci());
    run_steps(sh, Kind::Check, scope, checks.collect())?;
    scripts(sh)?;
    wasm::run(sh, scope)?;
    test(sh, scope)?;
    output::status("Finished", "the gate is green");
    Ok(())
}

fn scripts(sh: &Shell) -> TaskOutcome {
    for &script in gate::SCRIPTS {
        output::status("Running", script);
        cmd!(sh, "bun {script}").quiet().run()?;
    }
    Ok(())
}

/// Run every table row of `kind` that survives the scope filter.
pub(crate) fn run(sh: &Shell, kind: Kind, scope: &Scope) -> TaskOutcome {
    run_steps(sh, kind, scope, gate::select(kind, scope.packages()))
}

fn run_steps(sh: &Shell, kind: Kind, scope: &Scope, steps: Vec<&Step>) -> TaskOutcome {
    let packages = scope.packages();
    if steps.is_empty() {
        // Never silent: a scoped run that had nothing to do and said nothing is
        // indistinguishable from one that passed.
        output::caution(
            "Skipping",
            &format!("{} — no step for {}", kind.label(), packages.join(", ")),
        );
        return Ok(());
    }
    for step in steps {
        let (verb, subject) = step.describe(scope.selection());
        let only = step.runs_only(scope.selection());
        let note = only
            .filter(|_| kind == Kind::Test)
            .map_or_else(String::new, |names| {
                format!(" — only the test programs of {} start", names.join(", "))
            });
        output::status(verb, &[subject, note].concat());
        let argv = step.command(scope.selection());
        // A test row runs its binaries concurrently; the rows that name libtest arguments or
        // `--no-run` stay one cargo call.
        if kind == Kind::Test && ParallelTest::applies_to(&argv) {
            ParallelTest::new(argv, only, scope.builds_less()).run()?;
            continue;
        }
        cmd!(sh, "cargo {argv...}").quiet().run()?;
    }
    Ok(())
}

fn subject(scope: &Scope, args: &[&str]) -> String {
    let named = scope.packages().join(", ");
    let target = if named.is_empty() {
        "the workspace"
    } else {
        &named
    };
    if args.is_empty() {
        target.to_owned()
    } else {
        format!("{target} {}", args.join(" "))
    }
}
