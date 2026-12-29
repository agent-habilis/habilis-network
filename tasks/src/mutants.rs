//! `cargo task mutants` — run cargo-mutants over the crates that carry dense, hermetically tested logic.
//!
//! A mutant is a small change to the code (`>` to `>=`, a body replaced by a default). A test suite that stays green under
//! one does not pin that behavior. cargo-mutants builds and tests the mutated package once per mutant, so the table below
//! names, for each crate, the tests that are fast and hermetic (`--lib`, and the named binaries that need no network) and a
//! timeout for one mutant. The task mirrors the CI job: `--changed` runs only the mutants of the lines that the diff touches.
//! It is not part of `cargo task ci`: the gate must work without the tool, and a run takes minutes.
//!
//! The mutants that cannot be caught, and the code that no unit test reaches, are recorded in `.cargo/mutants.toml`, each
//! with a reason (a unit test below refuses an entry without one).

use std::error::Error;
use std::fmt::Write as _;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};
use std::{env, fs};

use xshell::{Shell, cmd};

mod mutant_crate;
mod options;

use crate::TaskOutcome;
use crate::scope::{Scope, diff_text};
use crate::util::{output, repo_root};
pub(crate) use mutant_crate::{MUTANT_CRATES, MutantCrate, Stage};
pub(crate) use options::Options;

/// How to get `cargo mutants`, printed when the subcommand is missing. CI installs the same version.
const INSTALL: &str = "cargo install --locked cargo-mutants --version 27.1.0";

/// The workers that one run uses: the docs advise starting at two or three, and a four-core runner cannot do more.
const JOBS: &str = "2";

/// What a crate costs before its first mutant: cargo-mutants builds the unmutated tree and runs its tests once (minutes on a cold
/// cache), and the share of the budget counts only the mutants. A slice is sized to the share minus this.
const BASELINE_ALLOWANCE: Duration = Duration::from_mins(2);

/// What a run of cargo-mutants says by its exit code.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Outcome {
    /// Every mutant was caught, or none was in scope.
    Clean,
    /// A mutant passed the tests.
    Missed,
    /// A mutant made the tests run past the timeout.
    TimedOut,
    /// The run itself failed: a usage error, a baseline that does not pass, or a signal.
    Broken,
}

impl Outcome {
    /// The outcome that cargo-mutants' exit code names: 0 clean, 2 missed mutants, 3 timeouts, anything else broken.
    fn of(code: Option<i32>) -> Self {
        match code {
            Some(0) => Self::Clean,
            Some(2) => Self::Missed,
            Some(3) => Self::TimedOut,
            Some(_) | None => Self::Broken,
        }
    }

    /// Whether the run of a crate at `stage` fails. A timeout is reported and never fails; a missed mutant fails at the gate.
    const fn fails(self, stage: Stage) -> bool {
        match self {
            Self::Clean | Self::TimedOut => false,
            Self::Missed => matches!(stage, Stage::Gate),
            Self::Broken => true,
        }
    }
}

/// The crates of the table that `packages` names, or all of them when it names none.
fn selected(packages: &[String]) -> Vec<&'static MutantCrate> {
    MUTANT_CRATES
        .iter()
        .filter(|krate| packages.is_empty() || packages.iter().any(|name| name == krate.name))
        .collect()
}

/// What is left of `budget` after `elapsed`.
fn time_left(budget: Duration, elapsed: Duration) -> Duration {
    budget.saturating_sub(elapsed)
}

/// The share of the time that is left for each of the `crates_left` crates that have not run, this one included. A crate that
/// ends early leaves its time to the next ones, because the next call divides what is left.
fn share_of_left(left: Duration, crates_left: usize) -> Duration {
    left / u32::try_from(crates_left.max(1)).unwrap_or(u32::MAX)
}

/// Whether a crate that has this share starts at all: with a budget, a share of nothing means that the deadline has passed.
fn budget_spent(share: Option<Duration>) -> bool {
    share.is_some_and(|share| share.is_zero())
}

/// The slice `(k, n)` of `count` mutants that fits `share`, or `None` when all of them fit. The run of a crate costs its baseline
/// ([`BASELINE_ALLOWANCE`]) and then `count` times the seconds of one mutant; a slice of `1/n` takes the `n`th of the mutants.
/// A share that the baseline eats still runs one mutant.
fn slice_for(count: u64, seconds_per_mutant: u64, share: Duration) -> Option<(u64, u64)> {
    let needed = count.saturating_mul(seconds_per_mutant);
    let available = share
        .saturating_sub(BASELINE_ALLOWANCE)
        .as_secs()
        .max(seconds_per_mutant)
        .max(1);
    if needed <= available {
        return None;
    }
    Some((0, needed.div_ceil(available)))
}

/// The arguments of `cargo mutants` for one crate.
fn mutants_args(
    krate: &MutantCrate,
    options: &Options,
    diff: Option<&Path>,
    shard: Option<&str>,
    out: &Path,
) -> Vec<String> {
    let mut args = vec![
        "mutants".to_owned(),
        "--package".to_owned(),
        krate.name.to_owned(),
        "--no-shuffle".to_owned(),
        "--jobs".to_owned(),
        JOBS.to_owned(),
        "--timeout".to_owned(),
        krate.timeout.as_secs().to_string(),
        "--output".to_owned(),
        out.display().to_string(),
    ];
    if let Some(features) = krate.features {
        args.push("--features".to_owned());
        args.push(features.to_owned());
    }
    for test_arg in krate.test_args {
        args.push(format!("--cargo-test-arg={test_arg}"));
    }
    if let Some(diff) = diff {
        args.push("--in-diff".to_owned());
        args.push(diff.display().to_string());
    }
    if let Some(shard) = shard {
        args.push("--shard".to_owned());
        args.push(shard.to_owned());
    }
    if options.list {
        args.push("--list".to_owned());
    }
    args.extend(options.extra.iter().cloned());
    args
}

/// Run cargo-mutants over the crates of `scope`.
pub(crate) fn run(sh: &Shell, scope: &Scope, options: &Options) -> TaskOutcome {
    let crates = selected(scope.packages());
    if crates.is_empty() {
        output::caution("Skipping", "no crate under mutation in scope");
        return Ok(());
    }
    if cmd!(sh, "cargo mutants --version")
        .quiet()
        .ignore_stdout()
        .ignore_stderr()
        .run()
        .is_err()
    {
        return Err(format!("cargo mutants is not installed; run: {INSTALL}").into());
    }
    let work = repo_root().join("target").join("mutants");
    fs::create_dir_all(&work)?;
    let diff = match &options.in_diff {
        Some(reference) => Some(write_diff(sh, &work, reference)?),
        None => None,
    };
    output::status(
        "Mutating",
        &crates
            .iter()
            .map(|krate| krate.name)
            .collect::<Vec<_>>()
            .join(", "),
    );
    let mut summary = String::new();
    let mut failed = Vec::new();
    let started = Instant::now();
    for (done, krate) in crates.iter().enumerate() {
        // The budget is a deadline from the start of the run: a crate that starts after it is skipped, and the share of each
        // crate is what is left divided by the crates left.
        let time = options
            .budget
            .map(|budget| share_of_left(time_left(budget, started.elapsed()), crates.len() - done));
        if budget_spent(time) && !options.list {
            let line = format!("{}: skipped: budget spent", krate.name);
            output::caution("Skipping", &line);
            let _ = writeln!(summary, "- {line}");
            continue;
        }
        let out = work.join(krate.name);
        let shard = shard_of(sh, krate, options, diff.as_deref(), &out, time)?;
        let args = mutants_args(krate, options, diff.as_deref(), shard.as_deref(), &out);
        let status = Command::new("cargo")
            .args(&args)
            .current_dir(repo_root())
            .status()?;
        if options.list {
            continue;
        }
        let outcome = Outcome::of(status.code());
        let line = report(krate, &out, shard.as_deref(), outcome);
        output::status("Mutated", &line);
        let _ = writeln!(summary, "- {line}");
        if outcome.fails(krate.stage) {
            failed.push(krate.name);
        }
    }
    write_summary(&summary);
    if failed.is_empty() {
        return Ok(());
    }
    Err(format!("cargo mutants failed for: {}", failed.join(", ")).into())
}

/// The slice that one crate runs: the one that the caller named, or the one that fits its share of the budget.
fn shard_of(
    sh: &Shell,
    krate: &MutantCrate,
    options: &Options,
    diff: Option<&Path>,
    out: &Path,
    share: Option<Duration>,
) -> Result<Option<String>, Box<dyn Error>> {
    if options.shard.is_some() {
        return Ok(options.shard.clone());
    }
    let Some(share) = share else {
        return Ok(None);
    };
    let listing = Options {
        list: true,
        shard: None,
        in_diff: options.in_diff.clone(),
        budget: None,
        extra: Vec::new(),
    };
    let args = mutants_args(krate, &listing, diff, None, out);
    let listed = cmd!(sh, "cargo {args...}").quiet().read()?;
    let count = u64::try_from(listed.lines().count()).unwrap_or(u64::MAX);
    let Some((first, total)) = slice_for(count, krate.seconds_per_mutant, share) else {
        return Ok(None);
    };
    output::caution(
        "Sharding",
        &format!(
            "{}: ran 1/{total} of {count} mutants to fit the budget",
            krate.name
        ),
    );
    Ok(Some(format!("{first}/{total}")))
}

/// Write the diff against the merge base with `reference` to `work`, for `--in-diff`.
fn write_diff(sh: &Shell, work: &Path, reference: &str) -> Result<PathBuf, Box<dyn Error>> {
    let diff = diff_text(sh, reference)?;
    let path = work.join("git.diff");
    fs::write(&path, format!("{diff}\n"))?;
    Ok(path)
}

/// The line that says what a crate's run found: the counts of its `mutants.out`.
fn report(krate: &MutantCrate, out: &Path, shard: Option<&str>, outcome: Outcome) -> String {
    let count = |name: &str| {
        fs::read_to_string(out.join("mutants.out").join(name))
            .map_or(0, |text| text.lines().count())
    };
    let slice = shard.map_or_else(String::new, |shard| format!(" (slice {shard})"));
    format!(
        "{}{slice}: {} caught, {} missed, {} timeout, {} unviable ({outcome:?})",
        krate.name,
        count("caught.txt"),
        count("missed.txt"),
        count("timeout.txt"),
        count("unviable.txt"),
    )
}

/// Append the lines to the job summary of `GitHub` Actions, when the run is one.
fn write_summary(lines: &str) {
    if lines.is_empty() {
        return;
    }
    let Some(path) = env::var_os("GITHUB_STEP_SUMMARY") else {
        return;
    };
    let text = format!("### cargo mutants\n\n{lines}");
    if let Ok(mut file) = fs::OpenOptions::new().append(true).create(true).open(path) {
        let _ = file.write_all(text.as_bytes());
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::path::Path;
    use std::time::Duration;

    use super::{
        BASELINE_ALLOWANCE, MUTANT_CRATES, Options, Outcome, Scope, Stage, budget_spent,
        mutants_args, selected, share_of_left, slice_for, time_left,
    };

    /// A diff with no line of a crate under mutation runs 0 mutants and passes, so a run of the
    /// whole workspace takes none.
    #[test]
    fn a_run_of_the_whole_workspace_takes_no_diff() {
        let _guard = ::habilis_network_test_tracing::init();
        let changed = Scope::of_changed();

        let options = Options::new(&changed, &Scope::default(), false, None, None, Vec::new());

        assert_eq!(options.in_diff, None);
    }

    /// The configuration that cargo-mutants reads.
    const CONFIG: &str = include_str!("../../.cargo/mutants.toml");

    /// The entries of the arrays of `mutants.toml`, each with the line above it.
    fn entries_with_above(text: &str) -> Vec<(String, String)> {
        let mut entries = Vec::new();
        let mut above = String::new();
        for line in text.lines().map(str::trim) {
            if line.starts_with('"') && line.ends_with("\",") {
                entries.push((line.to_owned(), above.clone()));
            }
            if !line.is_empty() {
                above = line.to_owned();
            }
        }
        entries
    }

    #[test]
    fn every_entry_of_the_config_has_a_reason_on_the_line_above() {
        let entries = entries_with_above(CONFIG);
        assert!(
            entries.len() > 10,
            "the config has its entries: {}",
            entries.len()
        );
        for (entry, above) in entries {
            assert!(
                above.starts_with("# reason: ") && above.len() > "# reason: ".len() + 10,
                "{entry} has no `# reason:` line above it, or the reason is empty"
            );
        }
    }

    #[test]
    fn an_entry_without_a_reason_is_found() {
        let text = "exclude_re = [\n    \"impl Debug\",\n]\n";
        let entries = entries_with_above(text);
        assert_eq!(entries.len(), 1, "the entry is read");
        assert!(
            !entries[0].1.starts_with("# reason: "),
            "and it has no reason"
        );
    }

    #[test]
    fn every_listed_crate_exists() {
        let crates = Path::new(env!("CARGO_MANIFEST_DIR")).join("../crates");
        for krate in MUTANT_CRATES {
            let manifest = crates.join(krate.name).join("Cargo.toml");
            assert!(
                manifest.is_file(),
                "{} is not a crate of the workspace",
                krate.name
            );
        }
    }

    #[test]
    fn the_pull_request_job_watches_every_listed_crate() {
        let workflow = include_str!("../../.github/workflows/ci.yml");
        for krate in MUTANT_CRATES {
            assert!(
                workflow.contains(&format!("crates/{}/src/", krate.name)),
                "{} is not in the paths of the mutants job of ci.yml",
                krate.name
            );
        }
    }

    #[test]
    fn no_crate_is_listed_twice() {
        let mut seen = HashSet::new();
        for krate in MUTANT_CRATES {
            assert!(seen.insert(krate.name), "{} is listed twice", krate.name);
        }
    }

    #[test]
    fn a_scope_that_names_no_crate_runs_every_crate_and_a_named_one_runs_alone() {
        assert_eq!(selected(&[]).len(), MUTANT_CRATES.len(), "all of them");
        let one = selected(&["habilis-network-util".to_owned()]);
        assert_eq!(one.len(), 1, "one");
        assert_eq!(one[0].name, "habilis-network-util", "the named one");
        assert!(
            selected(&["habilis-network-ffi".to_owned()]).is_empty(),
            "a crate that is not listed"
        );
    }

    #[test]
    fn the_arguments_name_the_package_its_tests_and_its_slice() {
        let chunks = MUTANT_CRATES
            .iter()
            .find(|krate| krate.name == "habilis-network-chunks")
            .expect("chunks is listed");
        let options = Options {
            extra: vec!["--jobs".to_owned(), "4".to_owned()],
            ..Options::default()
        };

        let args = mutants_args(
            chunks,
            &options,
            Some(Path::new("git.diff")),
            Some("1/8"),
            Path::new("out"),
        );

        assert_eq!(
            &args[..3],
            ["mutants", "--package", "habilis-network-chunks"],
            "the package"
        );
        for wanted in [
            "--cargo-test-arg=--lib",
            "--cargo-test-arg=--test",
            "--cargo-test-arg=conformance",
            "--in-diff",
            "git.diff",
            "--shard",
            "1/8",
        ] {
            assert!(
                args.iter().any(|arg| arg == wanted),
                "{wanted} is passed: {args:?}"
            );
        }
        assert_eq!(
            &args[args.len() - 2..],
            ["--jobs", "4"],
            "the caller's arguments come last"
        );
        assert!(
            !args.iter().any(|arg| arg == "--list"),
            "a run does not list"
        );
    }

    #[test]
    fn a_missed_mutant_fails_a_crate_at_the_gate_and_never_in_report() {
        assert!(!Outcome::of(Some(2)).fails(Stage::Report), "report only");
        assert!(Outcome::of(Some(2)).fails(Stage::Gate), "gated");
        assert!(
            !Outcome::of(Some(3)).fails(Stage::Gate),
            "a timeout is reported, not failed"
        );
        assert!(!Outcome::of(Some(0)).fails(Stage::Gate), "clean");
        assert!(
            Outcome::of(Some(4)).fails(Stage::Report),
            "a baseline that does not pass is broken"
        );
        assert!(Outcome::of(None).fails(Stage::Report), "a signal is broken");
    }

    #[test]
    fn a_run_that_does_not_fit_the_budget_takes_the_slice_that_does() {
        // The share is 5 minutes plus the baseline allowance, so 5 minutes of mutants fit.
        let share = Duration::from_mins(5) + BASELINE_ALLOWANCE;
        assert_eq!(
            slice_for(10, 30, share),
            None,
            "10 mutants of 30 s fit 5 minutes"
        );
        assert_eq!(
            slice_for(20, 30, share),
            Some((0, 2)),
            "600 s in 300 s: half"
        );
        assert_eq!(
            slice_for(21, 30, share),
            Some((0, 3)),
            "630 s in 300 s: a third, rounded up"
        );
        assert_eq!(slice_for(0, 30, share), None, "no mutants");
    }

    #[test]
    fn the_baseline_of_a_crate_is_taken_from_its_share() {
        let share = Duration::from_mins(5);

        assert_eq!(
            slice_for(10, 30, share),
            Some((0, 2)),
            "300 s of mutants do not fit the 180 s that remain after the baseline allowance"
        );
        assert_eq!(
            slice_for(6, 30, share),
            None,
            "180 s of mutants fit exactly"
        );
    }

    #[test]
    fn a_share_that_the_baseline_eats_still_runs_one_mutant() {
        let share = Duration::from_mins(1);

        assert_eq!(
            slice_for(5, 30, share),
            Some((0, 5)),
            "five slices of one mutant each: the share is below the baseline"
        );
        assert_eq!(slice_for(1, 30, share), None, "one mutant always fits");
        assert_eq!(
            slice_for(5, 30, Duration::ZERO),
            Some((0, 5)),
            "an empty share still runs a mutant"
        );
    }

    #[test]
    fn what_is_left_of_the_budget_never_goes_below_zero() {
        let budget = Duration::from_mins(9);

        assert_eq!(
            time_left(budget, Duration::from_mins(4)),
            Duration::from_mins(5),
            "the time left is the budget minus the time spent"
        );
        assert_eq!(
            time_left(budget, Duration::from_mins(9)),
            Duration::ZERO,
            "a budget spent to the second is spent"
        );
        assert_eq!(
            time_left(budget, Duration::from_mins(20)),
            Duration::ZERO,
            "a run that overran has nothing left, not a negative"
        );
    }

    #[test]
    fn a_crate_that_ends_early_leaves_its_time_to_the_next_ones() {
        let budget = Duration::from_mins(9);

        let first = share_of_left(time_left(budget, Duration::ZERO), 3);
        let second = share_of_left(time_left(budget, Duration::from_mins(1)), 2);
        let last = share_of_left(time_left(budget, Duration::from_mins(2)), 1);

        assert_eq!(
            first,
            Duration::from_mins(3),
            "three crates share nine minutes"
        );
        assert_eq!(
            second,
            Duration::from_mins(4),
            "the first took one minute of its three: the other two share eight"
        );
        assert_eq!(
            last,
            Duration::from_mins(7),
            "the last crate gets all that is left"
        );
        assert_eq!(
            share_of_left(Duration::from_mins(6), 0),
            Duration::from_mins(6),
            "no crate left divides by one, not by zero"
        );
    }

    #[test]
    fn a_crate_is_skipped_only_when_there_is_a_budget_and_none_of_it_is_left() {
        assert!(
            budget_spent(Some(Duration::ZERO)),
            "the deadline has passed: skipped"
        );
        assert!(
            !budget_spent(Some(Duration::from_secs(1))),
            "a second left: the crate runs"
        );
        assert!(!budget_spent(None), "no budget means no deadline");
    }
}
