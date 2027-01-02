//! Task runner for the workspace. Run `cargo task <task>` from anywhere in it.
//!
//! Two jobs. The first is the quality gate: everything
//! `.github/workflows/ci.yml` runs — the clippy passes for features that are
//! off by default, the doc-link check, the wasm32 half — lives in
//! [`gate::STEPS`] as data, so a contributor can run the gate instead of
//! transcribing YAML, and can narrow it to one crate with `-p`.
//!
//! The second is `e2e`, which is a runner for a different reason: the `WebRTC`
//! crate's browser tests need a preamble that is four things long, and every one
//! of them fails in a way that does not name its cause. Homebrew clang or
//! `ring`'s C core silently does not link; `--release` or the wasm is too big to
//! load; a matching driver or session creation 404s; the browser's mDNS switch
//! or ICE never leaves `new`. A runner that gets all four right is the
//! difference between a suite anyone can run and one only its author can.

use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use clap::{Parser, Subcommand};
use xshell::Shell;

use std::error;
mod bench;
mod dev;
mod e2e;
mod ffi;
mod gate;
mod kani;
mod matrix;
mod mutants;
mod property;
mod scope;
mod selection;
mod util;
mod warm;
mod wasm;

use scope::Scope;
use util::Claim;

/// Task result; any `Err` is printed and turns into a non-zero exit.
pub(crate) type TaskOutcome = Result<(), Box<dyn error::Error>>;

/// The workspace's quality gate and its browser test suite.
#[derive(Parser)]
#[command(bin_name = "cargo task", long_about = None)]
struct Cli {
    #[command(subcommand)]
    task: Task,
}

// Variant doc comments *are* the `--help` text — no separate usage block to
// drift out of step with the code.
#[derive(Subcommand)]
enum Task {
    /// Run the whole gate: fmt, clippy, doc links, the check matrix, wasm, tests.
    Ci {
        #[command(flatten)]
        scope: Scope,
    },
    /// Format the source.
    Fmt {
        /// Report unformatted files instead of rewriting them, as CI does.
        #[arg(long)]
        check: bool,
        #[command(flatten)]
        scope: Scope,
    },
    /// Run clippy, including the passes for features that are off by default.
    Lint {
        #[command(flatten)]
        scope: Scope,
    },
    /// Type-check the feature matrix.
    Check {
        #[command(flatten)]
        scope: Scope,
    },
    /// Build the docs and fail on a broken intra-doc link.
    Doc {
        #[command(flatten)]
        scope: Scope,
    },
    /// Run the tests, including the suites behind non-default features.
    Test {
        #[command(flatten)]
        scope: Scope,
    },
    /// Run the property tests, the tests with `prop_` in their name.
    ///
    /// Builds the library tests of the packages that hold a property, and their test files that
    /// hold one. A package that `-p` names and that holds none fails the run. Arguments after `--`
    /// go to the test program. `PROPERTY_SEED` sets another base
    /// seed. `PROPERTY_REPLAY` runs the case that a failure named, which never passes. It replays
    /// that case in EVERY property of the run, so name the one property:
    /// `PROPERTY_REPLAY=7 cargo task property -p habilis-network-doc -- --exact <full path>`.
    Property {
        #[command(flatten)]
        scope: Scope,
        /// Extra arguments for the test programs.
        #[arg(last = true)]
        args: Vec<String>,
    },
    /// Check and lint the crates that reach `wasm32-unknown-unknown`.
    Wasm {
        #[command(flatten)]
        scope: Scope,
    },
    /// Run the Kani proofs of the crates that carry them.
    ///
    /// Not part of `ci`, which must work without CBMC. Arguments after `--` go to
    /// `cargo kani`, for example `-- --harness <name>`.
    Kani {
        #[command(flatten)]
        scope: Scope,
        /// Only the proof crates of this shard, out of the ones that the scope keeps. CI runs each shard in its own job.
        #[arg(long)]
        shard: Option<kani::Shard>,
        /// Extra arguments for `cargo kani`.
        #[arg(last = true)]
        args: Vec<String>,
    },
    /// Run cargo-mutants over the crates of `MUTANT_CRATES`: the tests that a change leaves green.
    ///
    /// Not part of `ci`, which must work without cargo-mutants. With `--changed` only the mutants of the lines that the
    /// diff touches run, as the CI job does. Arguments after `--` go to `cargo mutants`, for example `-- --jobs 4`.
    Mutants {
        #[command(flatten)]
        scope: Scope,
        /// Only list the mutants that would run, and run none.
        #[arg(long)]
        list: bool,
        /// Run one slice of the mutants, `k/n` (zero-based `k`).
        #[arg(long, value_name = "K/N")]
        shard: Option<String>,
        /// Run a slice of the mutants of each crate that fits this many minutes in all, by the measured seconds per mutant.
        #[arg(long, value_name = "MINUTES")]
        budget: Option<u64>,
        /// Extra arguments for `cargo mutants`.
        #[arg(last = true)]
        args: Vec<String>,
    },
    /// Build the C ABI staticlib and diff its exports against `habilis_network.h`.
    Ffi,
    /// Build habilis-network-wasm and emit its JS glue into packages/habilis-network-wasm/wasm.
    BuildWasm,
    /// Drive the `WebRTC` browser tests against real browsers.
    ///
    /// The default `matrix` suite sweeps browser × build profile × main-thread
    /// pressure and prints one summary table; `--suite loopback` runs the fast
    /// four-test regression suite against a single browser instead.
    E2e(e2e::Args),
    /// Measure bulk throughput over the transports: habilis-network over `WebRTC`
    /// (browser↔browser, browser↔native, native↔native) against plain iroh
    /// and a bare data channel.
    Benchmark(bench::Args),
    /// Run every cell of the send ladder matrix, one at a time: transport list,
    /// blocked rungs and a third member, each with the rung it must settle on and
    /// a message that must arrive. Then the D11 gate: the ceiling of direct
    /// connections and a lane pair, on real members. The gate runs two of the
    /// cells; the rest are the nightly's.
    Matrix {
        /// Only list the tests that would run, and run none.
        #[arg(long)]
        list: bool,
    },
    /// Remove build artifacts.
    Clean,
    /// Give a new checkout of this repository a copy of this target folder without the builds of
    /// the crates of the repository, so that it builds no dependency again.
    Warm {
        /// The top folder of the new checkout. It must have no target folder.
        checkout: PathBuf,
    },
}

fn main() -> ExitCode {
    if let Some(error) = util::exec_plain() {
        return fail(&format!("cannot run the task runner again: {error}"));
    }
    let cli = Cli::parse();
    let sh = match Shell::new() {
        Ok(sh) => sh,
        Err(error) => return fail(&error.to_string()),
    };
    // Every task runs from the workspace root, so `cargo task check -p x` means
    // the same thing from a crate directory as it does from the top — cargo
    // would otherwise resolve `--workspace` and the config the same way but
    // print paths relative to wherever you happened to stand.
    sh.change_dir(util::repo_root());

    // `cargo task` can clean only here, before it starts a build. Each other task that starts
    // cargo needs files of the target folder while cargo holds no lock of its own.
    let claim = match cli.task {
        Task::Test { .. } | Task::Ci { .. } => Some(Claim::CleanFirst),
        Task::Lint { .. }
        | Task::Check { .. }
        | Task::Doc { .. }
        | Task::Property { .. }
        | Task::Wasm { .. }
        | Task::Kani { .. }
        | Task::Mutants { .. }
        | Task::Ffi
        | Task::BuildWasm
        | Task::E2e(_)
        | Task::Benchmark(_)
        | Task::Matrix { .. } => Some(Claim::Keep),
        // `warm` takes the lock itself, alone.
        Task::Fmt { .. } | Task::Clean | Task::Warm { .. } => None,
    };
    let _target = claim.and_then(|claim| util::claim_target(&sh, claim));

    match dispatch(&sh, cli.task) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => fail(&error.to_string()),
    }
}

fn dispatch(sh: &Shell, task: Task) -> TaskOutcome {
    match task {
        Task::Warm { checkout } => warm::run(sh, &checkout),
        Task::Ci { scope } => scoped(sh, &scope, dev::ci),
        Task::Fmt { check, scope } => {
            let Some(scope) = scope.resolve(sh)? else {
                return Ok(());
            };
            dev::fmt(sh, &scope, check)
        }
        Task::Lint { scope } => scoped(sh, &scope, dev::lint),
        Task::Check { scope } => scoped(sh, &scope, dev::check),
        Task::Doc { scope } => scoped(sh, &scope, dev::doc),
        Task::Test { scope } => scoped(sh, &scope, dev::test),
        Task::Wasm { scope } => scoped(sh, &scope, wasm::run),
        Task::Property { scope, args } => {
            let Some(scope) = scope.resolve(sh)? else {
                return Ok(());
            };
            property::run(sh, &scope, &args)
        }
        Task::Kani { scope, shard, args } => {
            let Some(scope) = scope.resolve(sh)? else {
                return Ok(());
            };
            kani::run(sh, &scope, shard, &args)
        }
        Task::Mutants {
            scope,
            list,
            shard,
            budget,
            args,
        } => {
            let Some(resolved) = scope.resolve(sh)? else {
                return Ok(());
            };
            let options = mutants::Options::new(
                &scope,
                &resolved,
                list,
                shard,
                budget.map(Duration::from_mins),
                args,
            );
            mutants::run(sh, &resolved, &options)
        }
        Task::Ffi => ffi::run(sh),
        Task::BuildWasm => wasm::build_peer(sh),
        Task::E2e(args) => e2e::run(&args),
        Task::Benchmark(args) => bench::run(&args),
        Task::Matrix { list } => matrix::run(sh, list),
        Task::Clean => dev::clean(sh),
    }
}

/// Reject an unknown `-p` name, or turn `--changed` into the crates it names, before the task
/// builds anything. A diff that touches no crate runs nothing.
fn scoped(sh: &Shell, scope: &Scope, task: fn(&Shell, &Scope) -> TaskOutcome) -> TaskOutcome {
    match scope.resolve(sh)? {
        Some(resolved) => task(sh, &resolved.with_features(sh)?),
        None => Ok(()),
    }
}

fn fail(message: &str) -> ExitCode {
    util::output::failure("error", message);
    ExitCode::FAILURE
}
