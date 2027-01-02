//! `cargo task kani` — run the Kani proofs of the crates that carry them.
//!
//! A `cargo kani` call with a `-p` per proof-bearing crate that needs no feature, so their harnesses share one
//! build, and a call of its own for each crate whose proofs sit behind a feature. Each call verifies its harnesses
//! on every core (`--jobs`), and its output is read by the vacuity guard. The task is not part of `cargo task ci`: the
//! gate must keep working on a machine with no CBMC, and the CI workflow has its own `kani` job.

use std::io::{BufRead as _, BufReader};
use std::path::Path;
use std::process::{Command, ExitStatus, Stdio};
use std::{error, fs};

use xshell::{Shell, cmd};

mod vacuous_cover;

use crate::TaskOutcome;
use crate::scope::Scope;
use crate::util::{output, repo_root};
use vacuous_cover::{VacuousCover, harness_total};

/// The crates with a `#[cfg(kani)]` proof module. A crate joins the list in the commit that
/// brings its first proof.
const PROOF_CRATES: &[&str] = &[
    "habilis-network",
    "habilis-network-iroh-multihop-transport",
    "habilis-network-iroh-transport-util",
    "habilis-network-protocol",
    "habilis-network-util",
    "habilis-network-chunks",
    "habilis-network-netplay",
    "habilis-network-ffi",
    "habilis-network-iroh-webrtc-transport",
    "habilis-network-stream",
    "habilis-network-doc",
    "habilis-network-logging",
];

/// The features that a proof crate needs, as `(crate, feature)`: its proofs sit behind them.
const PROOF_FEATURES: &[(&str, &str)] = &[
    ("habilis-network", "blob,multihop"),
    ("habilis-network-iroh-webrtc-transport", "native"),
];

/// The proof crate that takes about as long as all the others together.
const ENGINE: &str = "habilis-network";

/// A part of [`PROOF_CRATES`] that runs in a CI job of its own. A shard holds whole crates, so it builds no crate of
/// another shard for its proofs, and the count of its harnesses stays the one of its sources.
#[derive(Clone, Copy, Debug, PartialEq, Eq, clap::ValueEnum)]
pub(crate) enum Shard {
    /// The proofs of `habilis-network`.
    Engine,
    /// The proofs of every other crate.
    Rest,
}

impl Shard {
    fn holds(self, name: &str) -> bool {
        match self {
            Self::Engine => name == ENGINE,
            Self::Rest => name != ENGINE,
        }
    }
}

/// The unstable features of Kani that a call uses: a crate with a contract does not build without the first,
/// `stub_verified` needs the second, and `--cbmc-args` needs the third.
const UNSTABLE: &[&str] = &[
    "-Z",
    "function-contracts",
    "-Z",
    "stubbing",
    "-Z",
    "unstable-options",
];

/// The number of address bits that name an object in CBMC, where Kani takes 16. The check of a contract allocates
/// sets with an entry for each object that these bits can name, so fewer bits make it faster. A harness with more
/// objects than fit fails, so it cannot pass by mistake. The largest harnesses need 11 bits, and 12 leave them room.
const OBJECT_BITS: &[&str] = &["--cbmc-args", "--object-bits", "12"];

/// How to get `cargo kani`, printed when the subcommand is missing.
const INSTALL: &str = "cargo install --locked kani-verifier --version 0.69.0 && cargo kani setup";

/// Run the proofs of the crates in `scope` that `shard` holds, with `extra` passed to `cargo kani` as it is.
pub(crate) fn run(
    sh: &Shell,
    scope: &Scope,
    shard: Option<Shard>,
    extra: &[String],
) -> TaskOutcome {
    let crates = selected(scope.packages(), shard);
    if crates.is_empty() {
        output::caution("Skipping", "no crate with Kani proofs in scope");
        return Ok(());
    }
    if cmd!(sh, "cargo kani --version")
        .quiet()
        .ignore_stdout()
        .ignore_stderr()
        .run()
        .is_err()
    {
        return Err(format!("cargo kani is not installed; run: {INSTALL}").into());
    }
    output::status("Proving", &crates.join(", "));
    let filtered = names_a_harness(extra);
    let mut outputs: Vec<(String, String)> = Vec::new();
    let mut failed = None;
    for call in kani_calls(&crates) {
        let run = stream_kani(sh, &call, extra)?;
        if filtered && !run.status.success() && matched_nothing(&run.stdout) {
            output::caution(
                "Skipping",
                &format!("{}: no harness matches the filter", call.join(" ")),
            );
            continue;
        }
        outputs.push((package_flags(&call), run.stdout));
        if !run.status.success() && failed.is_none() {
            failed = Some(run.status);
        }
    }
    if filtered && verified_total(&outputs) == 0 {
        return Err("the filter matched no harness: nothing was verified".into());
    }
    let mut vacuous = vacuous_in_calls(&outputs);
    if !filtered {
        vacuous.extend(count_finding(
            expected_harnesses(&repo_root(), &crates),
            &outputs,
        ));
    }
    for cover in &vacuous {
        output::failure(
            "Vacuous",
            &format!(
                "{} · {} ({})",
                cover.harness, cover.description, cover.status
            ),
        );
    }
    if let Some(status) = failed {
        return Err(format!(
            "cargo kani failed: {status}; {} cover finding(s) above",
            vacuous.len()
        )
        .into());
    }
    if !vacuous.is_empty() {
        return Err(format!(
            "{} cover(s) that no execution reaches: Kani exits 0 for them, so the harness proves nothing there",
            vacuous.len()
        )
        .into());
    }
    Ok(())
}

/// What `cargo kani` prints on stdout when no harness has the name that `--harness` asks for.
const NO_HARNESS_MATCHED: &str = "Failed to match the following harness(es)";

/// Whether a call that Kani refused matched nothing: it says so and it verified no harness. A call that verified a
/// harness and then failed matched, and it is guarded like any other.
fn matched_nothing(stdout: &str) -> bool {
    stdout.contains(NO_HARNESS_MATCHED) && !stdout.contains("Checking harness ")
}

/// The harnesses that the calls verified, by their `Complete` lines.
fn verified_total(outputs: &[(String, String)]) -> usize {
    outputs
        .iter()
        .map(|(_, output)| harness_total(output).unwrap_or(0))
        .sum()
}

/// Whether the caller's own flags ask for some harnesses only.
fn names_a_harness(extra: &[String]) -> bool {
    extra
        .iter()
        .any(|flag| flag == "--harness" || flag.starts_with("--harness="))
}

/// The proof attributes in the sources of `crates`: the harnesses that a whole run must
/// verify. Every feature in [`PROOF_FEATURES`] is passed to its crate's call, so the proofs behind
/// those features are in the count and every other proof is built whatever the flags.
/// A proof under a `cfg` that no call can pass (`not(feature = ...)`, a target) must not be added: the
/// count would expect it and no run would verify it. A proof behind a feature that is not in the
/// list reads `NOT ALL RUN`, which is what forces the feature into [`PROOF_FEATURES`].
fn expected_harnesses(root: &Path, crates: &[&str]) -> usize {
    crates
        .iter()
        .map(|name| proofs_under(&root.join("crates").join(name).join("src")))
        .sum()
}

/// Whether `line` is the attribute of a harness: a plain proof, or the proof of the contract of a function.
fn is_proof_attribute(line: &str) -> bool {
    line == "#[kani::proof]"
        || line
            .strip_prefix("#[kani::proof_for_contract(")
            .is_some_and(|rest| rest.ends_with(")]"))
}

/// The proof attributes of the `.rs` files under `dir`.
fn proofs_under(dir: &Path) -> usize {
    let Ok(entries) = fs::read_dir(dir) else {
        return 0;
    };
    let mut count = 0;
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            count += proofs_under(&path);
        } else if path.extension().is_some_and(|extension| extension == "rs")
            && let Ok(text) = fs::read_to_string(&path)
        {
            count += text
                .lines()
                .filter(|line| is_proof_attribute(line.trim()))
                .count();
        }
    }
    count
}

/// The finding when the calls verified a different number of harnesses than the sources declare: a
/// proof that no call built (a `mod proofs;` that went missing, a feature that is not passed) never runs, and
/// every guard that reads the output would pass without it.
fn count_finding(expected: usize, outputs: &[(String, String)]) -> Option<VacuousCover> {
    let ran = verified_total(outputs);
    (ran != expected).then(|| VacuousCover {
        harness: String::new(),
        description: format!(
            "the sources declare {expected} harness(es) and the calls verified {ran}"
        ),
        status: "NOT ALL RUN".to_owned(),
    })
}

/// What one `cargo kani` call printed and how it ended.
struct KaniRun {
    stdout: String,
    status: ExitStatus,
}

/// Run `cargo kani` with the stdout streamed as it comes and kept, and its exit status: the vacuity guard reads
/// the output even when a harness failed, so one run reports both.
fn stream_kani(
    sh: &Shell,
    packages: &[String],
    extra: &[String],
) -> Result<KaniRun, Box<dyn error::Error>> {
    let mut child = Command::new("cargo")
        .args(kani_arguments(packages, extra))
        .current_dir(sh.current_dir())
        .stdout(Stdio::piped())
        .spawn()?;
    let mut kept = String::new();
    if let Some(stdout) = child.stdout.take() {
        for line in BufReader::new(stdout).lines() {
            let line = line?;
            println!("{line}");
            kept.push_str(&line);
            kept.push('\n');
        }
    }
    let status = child.wait()?;
    Ok(KaniRun {
        stdout: kept,
        status,
    })
}

/// The `-p` flags of a call, without its `--features`: `cargo task kani` adds the feature of a crate itself.
fn package_flags(call: &[String]) -> String {
    let flags: Vec<&str> = call
        .iter()
        .map(String::as_str)
        .take_while(|word| *word != "--features")
        .collect();
    flags.join(" ")
}

/// The arguments of `cargo` for one call. `--cbmc-args` takes every word after it, so it goes after `extra`, and
/// a caller that sets it replaces the default.
fn kani_arguments(packages: &[String], extra: &[String]) -> Vec<String> {
    let object_bits = if extra.iter().any(|flag| sets_cbmc_arguments(flag)) {
        &[]
    } else {
        OBJECT_BITS
    };
    let owned =
        |words: &[&str]| -> Vec<String> { words.iter().map(|&word| word.to_owned()).collect() };
    [
        owned(&["kani"]),
        packages.to_vec(),
        owned(UNSTABLE),
        owned(parallel(extra)),
        extra.to_vec(),
        owned(object_bits),
    ]
    .concat()
}

/// Whether `flag` is `--cbmc-args`, alone or with a value after `=`.
fn sets_cbmc_arguments(flag: &str) -> bool {
    flag.strip_prefix("--cbmc-args")
        .is_some_and(|rest| rest.is_empty() || rest.starts_with('='))
}

/// The flags that verify the harnesses on every core, without the ones that `extra` sets itself. Kani
/// refuses more than one job with any format but the terse one, so a caller that sets the format gets no jobs.
fn parallel(extra: &[String]) -> &'static [&'static str] {
    let sets_format = extra.iter().any(|flag| flag.starts_with("--output-format"));
    let sets_jobs = extra.iter().any(|flag| {
        flag.starts_with("--jobs")
            || flag
                .strip_prefix("-j")
                .is_some_and(|count| count.bytes().all(|byte| byte.is_ascii_digit()))
    });
    if sets_format {
        &[]
    } else if sets_jobs {
        &["--output-format=terse"]
    } else {
        &["--jobs", "--output-format=terse"]
    }
}

/// The covers that fail the guard in the output of each call, given as the scope of the call (its
/// `-p` flags) and its output. Each call is read on its own: it prints its own `Complete - N
/// total.` line, which counts only its own harnesses.
fn vacuous_in_calls(calls: &[(String, String)]) -> Vec<VacuousCover> {
    calls
        .iter()
        .flat_map(|(scope, output)| VacuousCover::in_output(output, scope))
        .collect()
}

/// The arguments of each `cargo kani` call for `crates`: one call for the crates that need no feature, so
/// that their harnesses share a build, and one call for each crate with a feature, because `--features`
/// reaches every package of a call.
fn kani_calls(crates: &[&str]) -> Vec<Vec<String>> {
    let (featured, plain): (Vec<&str>, Vec<&str>) = crates
        .iter()
        .partition(|name| PROOF_FEATURES.iter().any(|(featured, _)| featured == *name));
    let mut calls: Vec<Vec<String>> = Vec::new();
    if !plain.is_empty() {
        calls.push(
            plain
                .iter()
                .flat_map(|name| ["-p".to_owned(), (*name).to_owned()])
                .collect(),
        );
    }
    for (name, feature) in PROOF_FEATURES {
        if featured.contains(name) {
            calls.push(vec![
                "-p".to_owned(),
                (*name).to_owned(),
                "--features".to_owned(),
                (*feature).to_owned(),
            ]);
        }
    }
    calls
}

/// The proof crates that `packages` and `shard` keep: no package and no shard each keep all of them.
fn selected(packages: &[String], shard: Option<Shard>) -> Vec<&'static str> {
    PROOF_CRATES
        .iter()
        .copied()
        .filter(|name| packages.is_empty() || packages.iter().any(|package| package == name))
        .filter(|name| shard.is_none_or(|shard| shard.holds(name)))
        .collect()
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::path::{Path, PathBuf};
    use std::{env, fs, process};

    use clap::ValueEnum;

    use super::{
        ENGINE, NO_HARNESS_MATCHED, PROOF_CRATES, PROOF_FEATURES, Shard, count_finding,
        expected_harnesses, is_proof_attribute, kani_arguments, kani_calls, matched_nothing,
        names_a_harness, package_flags, parallel, selected, vacuous_in_calls, verified_total,
    };
    use crate::util::repo_root;

    /// Whether any `.rs` file under `dir` has a `#[cfg(kani)]` line.
    fn holds_kani_proofs(dir: &Path) -> bool {
        let Ok(entries) = fs::read_dir(dir) else {
            return false;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let has_proofs = if path.is_dir() {
                holds_kani_proofs(&path)
            } else {
                path.extension().is_some_and(|extension| extension == "rs")
                    && fs::read_to_string(&path)
                        .is_ok_and(|text| text.lines().any(|line| line.trim() == "#[cfg(kani)]"))
            };
            if has_proofs {
                return true;
            }
        }
        false
    }

    /// Every `proofs.rs` file under `dir`.
    fn proof_files(dir: &Path, found: &mut Vec<PathBuf>) {
        let Ok(entries) = fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                proof_files(&path, found);
            } else if path.file_name().is_some_and(|name| name == "proofs.rs") {
                found.push(path);
            }
        }
    }

    /// A `proofs.rs` that no `mod proofs;` declares is never built, so its harnesses never run: the module file
    /// beside its folder (`foo.rs`, `foo/mod.rs`, or `lib.rs` at the root of `src`) declares it.
    #[test]
    fn every_proofs_file_is_declared_by_its_module() {
        let mut files: Vec<PathBuf> = Vec::new();
        for entry in fs::read_dir(repo_root().join("crates"))
            .expect("the crates folder")
            .flatten()
        {
            proof_files(&entry.path().join("src"), &mut files);
        }
        assert!(
            !files.is_empty(),
            "the scan finds the proof files of the crates"
        );
        for file in files {
            let folder = file.parent().expect("a file has a folder");
            let name = folder.file_name().expect("a folder has a name");
            let owner = if name == "src" {
                ["lib.rs", "main.rs"].map(|root| folder.join(root)).to_vec()
            } else {
                vec![folder.with_extension("rs"), folder.join("mod.rs")]
            };
            let declared = owner.iter().any(|module| {
                fs::read_to_string(module)
                    .is_ok_and(|text| text.lines().any(|line| line.trim() == "mod proofs;"))
            });
            assert!(
                declared,
                "{} is declared by no `mod proofs;`",
                file.display()
            );
        }
    }

    /// A crate with a proof module that is not in `PROOF_CRATES` is never proved in CI, and a crate in the list
    /// that has none would make `cargo kani` fail: the two sets are the same.
    #[test]
    fn the_proof_crates_are_the_crates_that_declare_kani_proofs() {
        let mut found: BTreeSet<String> = BTreeSet::new();
        for entry in fs::read_dir(repo_root().join("crates"))
            .expect("the crates folder")
            .flatten()
        {
            if holds_kani_proofs(&entry.path().join("src")) {
                found.insert(entry.file_name().to_string_lossy().into_owned());
            }
        }
        let listed: BTreeSet<String> = PROOF_CRATES.iter().map(|name| (*name).to_owned()).collect();
        assert_eq!(
            found, listed,
            "every crate with a #[cfg(kani)] module is in PROOF_CRATES, and no other"
        );
    }

    #[test]
    fn no_package_selects_every_proof_crate() {
        assert_eq!(selected(&[], None), PROOF_CRATES);
    }

    /// A crate in no shard would run on no CI job, and the `NOT ALL RUN` count of each shard would still be right.
    #[test]
    fn the_shards_hold_each_proof_crate_one_time() {
        let mut held: Vec<&str> = Shard::value_variants()
            .iter()
            .flat_map(|shard| selected(&[], Some(*shard)))
            .collect();
        held.sort_unstable();
        let mut all = PROOF_CRATES.to_vec();
        all.sort_unstable();
        assert_eq!(held, all);
    }

    #[test]
    fn a_shard_narrows_the_packages_of_the_scope() {
        let packages = [ENGINE.to_owned(), "habilis-network-util".to_owned()];
        assert_eq!(selected(&packages, Some(Shard::Engine)), [ENGINE]);
        assert_eq!(
            selected(&packages, Some(Shard::Rest)),
            ["habilis-network-util"]
        );
        let none: Vec<&str> = Vec::new();
        assert_eq!(
            selected(&packages[..1], Some(Shard::Rest)),
            none,
            "a diff that reaches the engine alone leaves the other shard empty"
        );
    }

    #[test]
    fn a_crate_whose_proofs_need_a_feature_gets_a_call_of_its_own() {
        let calls = kani_calls(&[
            "habilis-network-util",
            "habilis-network-iroh-webrtc-transport",
        ]);
        assert_eq!(
            calls,
            [
                vec!["-p", "habilis-network-util"],
                vec![
                    "-p",
                    "habilis-network-iroh-webrtc-transport",
                    "--features",
                    "native"
                ],
            ]
        );
        assert_eq!(
            kani_calls(&["habilis-network-util"]).len(),
            1,
            "no feature, one call"
        );
    }

    #[test]
    fn every_crate_with_a_feature_is_a_proof_crate() {
        for (name, _) in PROOF_FEATURES {
            assert!(
                PROOF_CRATES.contains(name),
                "{name} needs a feature but is not selected"
            );
        }
    }

    #[test]
    fn a_package_without_proofs_selects_nothing() {
        let kept: Vec<&str> = selected(&["habilis-network-wasm".to_owned()], None);
        let none: Vec<&str> = Vec::new();
        assert_eq!(kept, none);
    }

    #[test]
    fn a_proof_crate_among_others_is_kept() {
        let packages = [
            "habilis-network-wasm".to_owned(),
            PROOF_CRATES[0].to_owned(),
        ];
        assert_eq!(selected(&packages, None), [PROOF_CRATES[0]]);
    }

    /// Two calls, each clean with its own `Complete` line: read as one text, the last line would count
    /// only the second call's harness and the guard would fail a clean run.
    #[test]
    fn each_call_is_guarded_on_its_own_count() {
        let call = |name: &str| {
            format!(
                "Thread 0: Checking harness {name}...\nThread 0: \nThread 0: VERIFICATION RESULT:\nThread 0:  ** 1 of 1 cover properties satisfied\nThread 0: VERIFICATION:- SUCCESSFUL\nComplete - 1 successfully verified harnesses, 0 failures, 1 total.\n"
            )
        };
        let outputs = [
            ("-p plain".to_owned(), call("plain::proofs::one")),
            ("-p featured".to_owned(), call("featured::proofs::two")),
        ];
        assert_eq!(
            vacuous_in_calls(&outputs),
            Vec::new(),
            "two clean calls are a clean run"
        );
    }

    /// A `proof_for_contract` harness is in the `Complete` line of a run, so the count of the sources has it too.
    #[test]
    fn a_contract_harness_is_a_proof_attribute() {
        assert!(is_proof_attribute("#[kani::proof]"), "a plain harness");
        assert!(
            is_proof_attribute("#[kani::proof_for_contract(averaged_loss)]"),
            "a contract harness"
        );
        for other in [
            "#[kani::proof] // why",
            "#[kani::proof_for_contract(averaged_loss)] // why",
            "#[cfg_attr(kani, kani::proof)]",
            "#[kani::stub_verified(averaged_loss)]",
        ] {
            assert!(!is_proof_attribute(other), "{other} is no exact attribute");
        }
    }

    fn flags(words: &[&str]) -> Vec<String> {
        words.iter().map(|word| (*word).to_owned()).collect()
    }

    /// The caller's own parallelism or output format is left alone, in every spelling of `-j`.
    #[test]
    fn a_caller_that_sets_its_own_jobs_or_format_keeps_them() {
        for own in [
            &["-j"][..],
            &["-j4"],
            &["-j", "4"],
            &["--jobs"],
            &["--jobs=4"],
        ] {
            assert_eq!(
                parallel(&flags(own)),
                ["--output-format=terse"],
                "Kani refuses more than 1 job with its regular format: {own:?}"
            );
        }
        for own in [
            &["--output-format=regular"][..],
            &["--jobs=1", "--output-format=terse"],
        ] {
            assert!(
                parallel(&flags(own)).is_empty(),
                "Kani refuses a flag that is there 2 times: {own:?}"
            );
        }
        assert_eq!(
            parallel(&flags(&["--harness", "x"])),
            ["--jobs", "--output-format=terse"],
            "a filter alone leaves the parallel defaults"
        );
        assert_eq!(
            parallel(&flags(&["-jx"])),
            ["--jobs", "--output-format=terse"],
            "`-jx` is no count"
        );
    }

    #[test]
    fn a_call_with_no_flag_of_the_caller_has_the_defaults_in_their_order() {
        assert_eq!(
            kani_arguments(&flags(&["-p", "demo"]), &[]).join(" "),
            "kani -p demo -Z function-contracts -Z stubbing -Z unstable-options --jobs --output-format=terse \
             --cbmc-args --object-bits 12",
            "`--cbmc-args` takes every word after it"
        );
    }

    #[test]
    fn the_scope_of_a_hint_is_what_the_task_takes() {
        for call in kani_calls(PROOF_CRATES) {
            let scope = package_flags(&call);
            assert!(scope.starts_with("-p habilis-network"), "{scope}");
            assert!(!scope.contains("--features"), "{scope}");
        }
    }

    #[test]
    fn the_flag_of_cbmc_comes_after_the_flags_of_the_caller() {
        let arguments = kani_arguments(&flags(&["-p", "demo"]), &flags(&["--harness", "one"]));
        let place = arguments.iter().position(|word| word == "--cbmc-args");
        let harness = arguments.iter().position(|word| word == "--harness");
        assert!(harness < place, "{arguments:?}");
        assert!(
            arguments.ends_with(&flags(&["--cbmc-args", "--object-bits", "12"])),
            "{arguments:?}"
        );
    }

    #[test]
    fn a_caller_that_joins_the_flag_of_cbmc_to_its_value_replaces_the_default() {
        let own = flags(&["--cbmc-args=--trace"]);
        let arguments = kani_arguments(&flags(&["-p", "demo"]), &own);
        assert!(
            arguments.ends_with(&own),
            "CBMC would get 12 bits that the caller did not ask for: {arguments:?}"
        );
    }

    #[test]
    fn a_caller_that_sets_the_flag_of_cbmc_replaces_the_default() {
        let own = flags(&["--cbmc-args", "--object-bits", "14"]);
        let arguments = kani_arguments(&flags(&["-p", "demo"]), &own);
        assert!(arguments.ends_with(&own), "{arguments:?}");
        assert_eq!(
            arguments
                .iter()
                .filter(|word| *word == "--cbmc-args")
                .count(),
            1,
            "{arguments:?}"
        );
    }

    #[test]
    fn a_harness_flag_in_either_form_is_a_filter() {
        assert!(names_a_harness(&flags(&["--harness", "x"])));
        assert!(names_a_harness(&flags(&["--harness=x"])));
        assert!(!names_a_harness(&flags(&["--jobs"])));
    }

    /// The text that a real `cargo kani --harness <no match>` prints on stdout, captured from Kani 0.69.
    #[test]
    fn the_text_of_a_filter_that_matches_nothing_is_the_one_kani_prints() {
        assert!(
            include_str!("kani/real_no_match.txt").contains(NO_HARNESS_MATCHED),
            "the constant is the line of a real run"
        );
    }

    #[test]
    fn the_expected_count_is_the_proof_attributes_of_the_selected_crates() {
        let root = env::temp_dir().join(format!("kani-count-{}", process::id()));
        let src = root.join("crates/demo/src/nested");
        fs::create_dir_all(&src).expect("make the folder");
        fs::write(
            root.join("crates/demo/src/proofs.rs"),
            "#[kani::proof]\nfn one() {}\n    #[kani::proof]\nfn two() {}\n// #[kani::proof] in a comment\n",
        )
        .expect("write");
        fs::write(src.join("proofs.rs"), "#[kani::proof]\nfn three() {}\n").expect("write");
        assert_eq!(
            expected_harnesses(&root, &["demo"]),
            3,
            "an attribute counts on its own line, at any depth, and a comment does not"
        );
        assert_eq!(
            expected_harnesses(&root, &["other"]),
            0,
            "a crate with no source has none"
        );
        fs::remove_dir_all(&root).expect("clean up");
    }

    #[test]
    fn a_run_that_verified_fewer_harnesses_than_the_sources_declare_is_a_finding() {
        let call = |total: usize| {
            (
                "-p demo".to_owned(),
                format!(
                    "Complete - {total} successfully verified harnesses, 0 failures, {total} total.\n"
                ),
            )
        };
        assert_eq!(
            count_finding(3, &[call(2), call(1)]),
            None,
            "2 + 1 is all three"
        );
        assert_eq!(
            count_finding(3, &[call(2)]).map(|cover| cover.status),
            Some("NOT ALL RUN".to_owned()),
            "a proof that no call built is a finding"
        );
        assert_eq!(
            count_finding(1, &[("-p demo".to_owned(), String::new())]).map(|cover| cover.status),
            Some("NOT ALL RUN".to_owned()),
            "a call with no total counts none"
        );
    }

    /// A call that verified a harness and failed it matched: it is guarded, and never skipped.
    #[test]
    fn a_call_that_checked_a_harness_matched_even_if_it_says_failed_to_match() {
        let nothing = include_str!("kani/real_no_match.txt");
        assert!(matched_nothing(nothing), "the real no-match output");
        let failed_one = format!("Checking harness demo::proofs::a...\n{nothing}");
        assert!(
            !matched_nothing(&failed_one),
            "a call that checked a harness is not skipped"
        );
    }

    #[test]
    fn a_filtered_run_needs_at_least_one_verified_harness() {
        let call = |text: &str| ("-p demo".to_owned(), text.to_owned());
        assert_eq!(verified_total(&[]), 0, "no call, nothing verified");
        assert_eq!(
            verified_total(&[call(
                "Complete - 0 successfully verified harnesses, 0 failures, 0 total.\n"
            )]),
            0,
            "a call with zero harnesses is nothing"
        );
        assert_eq!(
            verified_total(&[call(
                "Complete - 1 successfully verified harnesses, 0 failures, 1 total.\n"
            )]),
            1,
            "one harness is the floor"
        );
    }

    /// The count of the sources reads the exact line `#[kani::proof]` or `#[kani::proof_for_contract(<fn>)]`: a proof
    /// that is spelled any other way (a trailing comment, a `cfg_attr`, a path) is counted by no one and no run would
    /// notice it missing.
    #[test]
    fn every_proof_attribute_of_the_proof_crates_is_the_exact_line() {
        fn offenders(dir: &Path, found: &mut Vec<String>) {
            let Ok(entries) = fs::read_dir(dir) else {
                return;
            };
            for entry in entries.flatten() {
                let path = entry.path();
                if path.is_dir() {
                    offenders(&path, found);
                } else if path.extension().is_some_and(|extension| extension == "rs")
                    && let Ok(text) = fs::read_to_string(&path)
                {
                    for line in text.lines() {
                        let line = line.trim();
                        if line.contains("kani::proof")
                            && !is_proof_attribute(line)
                            && !line.starts_with("//")
                        {
                            found.push(format!("{}: {line}", path.display()));
                        }
                    }
                }
            }
        }
        let mut found: Vec<String> = Vec::new();
        for name in PROOF_CRATES {
            offenders(
                &repo_root().join("crates").join(name).join("src"),
                &mut found,
            );
        }
        assert!(
            found.is_empty(),
            "a proof attribute that the count cannot see: {found:#?}"
        );
    }
}
