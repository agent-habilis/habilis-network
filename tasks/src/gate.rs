//! The quality gate, as data.
//!
//! Every clippy, check, and test invocation in `.github/workflows/ci.yml` is
//! one row of [`STEPS`], in the workflow's order. Two things follow from that.
//!
//! One, the gate is readable in a single screen instead of being spread across
//! a hundred lines of YAML and shell continuations, and `cargo task ci` is
//! provably the same list rather than a sincere attempt at the same list.
//!
//! Two, `-p` is a filter over the table rather than a second code path. A task
//! scoped to one crate keeps that crate's rows and drops the rest, so a scoped
//! run can never quietly diverge from the full run — there is only one
//! description of what a crate needs.

pub(crate) use kind::Kind;
pub(crate) use parallel_test::ParallelTest;
pub(crate) use scope::Scope;
pub(crate) use step::Step;

mod kind;
mod parallel_test;
mod scope;
mod step;

/// `.github/workflows/ci.yml`, transcribed. Keep the two in step: if they
/// disagree, this file is the one that is wrong, because CI is what gates the
/// branch.
///
/// Known drift in the test rows, kept as it is until the owner decides which side is right:
/// - The `ci.yml` step `Test (relay rung follower)` (nine `--ignored` tests of
///   `lookup::relay::tests`, about 60 s) has no row here, so `cargo task test` never runs them.
/// - The row of `send_ladder_matrix` (two `--include-ignored` cells, about 75 s) has no step in
///   `ci.yml`, so CI never runs them; only `cargo task test` and the nightly matrix do.
/// - The `blob` step of `ci.yml` sets `RUST_LOG=habilis_network::beacon=debug,...`; the row here
///   does not.
pub(crate) const STEPS: &[Step] = &[
    Step {
        kind: Kind::Lint,
        scope: Scope::Workspace,
        args: &["--all-targets"],
    },
    // `blob` is off by default (only agent-gossip enables it), so the row above
    // never lints `src/blob/` — ~1,300 lines including its own ALPN server. The
    // `--all-features` check row below only *checks* it.
    Step {
        kind: Kind::Lint,
        scope: Scope::Crate("habilis-network"),
        args: &["--features", "blob", "--all-targets"],
    },
    // `habilis-network-iroh-webrtc-transport` compiles one of two mutually exclusive
    // backends and neither is on by default, so every default-feature row above
    // builds neither. `native` is the str0m one, and it owns the loopback test.
    Step {
        kind: Kind::Lint,
        scope: Scope::Crate("habilis-network-iroh-webrtc-transport"),
        args: &["--features", "native,bench", "--all-targets"],
    },
    // `--all-targets` is what the first row has and the `--all-features` check
    // row lacks, so without this one the `mesh` feature's e2e suites are
    // compiled but never linted — the only Rust in the workspace that isn't.
    Step {
        kind: Kind::Lint,
        scope: Scope::Workspace,
        args: &["--all-targets", "--all-features"],
    },
    Step {
        kind: Kind::Check,
        scope: Scope::Workspace,
        args: &["--all-targets"],
    },
    // The `mdns` and `dht` features exist so a consumer can drop iroh's
    // discovery closure, and `async-io` so `habilis-network-util` can shed tokio.
    // Nothing else proves those combinations still compile.
    Step {
        kind: Kind::Check,
        scope: Scope::Workspace,
        args: &["--no-default-features"],
    },
    Step {
        kind: Kind::Check,
        scope: Scope::Workspace,
        args: &["--all-features"],
    },
    // Gate only: the e2e workflow compiles this set, so CI would catch a break
    // late. `tasks/mesh` turns on `iroh-test-utils` for the library and nothing
    // else. No `--all-targets` here, because that builds the dev-dependencies,
    // and they turn on `test-fixtures` of the protocol crate. That feature adds
    // `From<&str>` for `Nickname`, so a library that needs it compiles in every
    // other row and fails only here.
    Step {
        kind: Kind::Check,
        scope: Scope::Crate("habilis-network"),
        args: &["--features", "iroh-test-utils"],
    },
    Step {
        kind: Kind::Check,
        scope: Scope::Crate("habilis-network-iroh-webrtc-transport"),
        args: &["--features", "native,bench", "--all-targets"],
    },
    // Six crates are reachable on wasm32 and between them that is a
    // substantial amount of code nothing else compiles: `habilis-network-chunks`'s
    // IndexedDB backend, the whole `web` backend of the WebRTC transport, the
    // portable half of the engine, `habilis-network-netplay`'s simulation,
    // `habilis-network-stream`'s byte streams, and `habilis-network-wasm`, the browser peer.
    // Without these rows that code rots silently, and the `#[expect(...)]`
    // attributes inside it are never lint-checked either.
    // `wasm-simd` only changes blake3's codegen, so checking with it on costs
    // nothing and keeps the feature from rotting.
    Step {
        kind: Kind::WasmCheck,
        scope: Scope::Crate("habilis-network-chunks"),
        args: &["--all-targets", "--features", "wasm-simd"],
    },
    Step {
        kind: Kind::WasmCheck,
        scope: Scope::Crate("habilis-network-iroh-webrtc-transport"),
        args: &["--features", "web,bench"],
    },
    // The multihop transport forwards through a browser too, so its crate must
    // build for the browser by itself: the engine's own rows do not reach it
    // while `host` is the only thing that turns it on.
    Step {
        kind: Kind::WasmCheck,
        scope: Scope::Crate("habilis-network-iroh-multihop-transport"),
        args: &[],
    },
    // The engine itself must reach the browser, not merely be avoidable from
    // it. `--no-default-features` is the portable half: no `host`, so no IPC
    // listener, no state file, no process helpers.
    //
    // Not `--all-targets`: the unit tests pull proptest and insta, which are
    // host-only dev-deps. The one wasm test target is named on the next row.
    Step {
        kind: Kind::WasmCheck,
        scope: Scope::Crate("habilis-network"),
        args: &["--no-default-features"],
    },
    Step {
        kind: Kind::WasmCheck,
        scope: Scope::Crate("habilis-network"),
        args: &["--no-default-features", "--test", "wasm_runtime"],
    },
    // `habilis-network-netplay` sits above the engine (rollback netcode for peer-to-peer
    // games, not part of it) but must be just as portable: a browser peer is
    // exactly who needs it, and a match between a browser and a terminal only
    // works if both run a bit-identical simulation.
    Step {
        kind: Kind::WasmCheck,
        scope: Scope::Crate("habilis-network-netplay"),
        args: &["--no-default-features"],
    },
    // `habilis-network-stream` runs unchanged in a tab, where a producer's accept side
    // and a consumer's dial both live; the browser package needs it to build.
    Step {
        kind: Kind::WasmCheck,
        scope: Scope::Crate("habilis-network-stream"),
        args: &[],
    },
    // The browser peer itself — `packages/habilis-network-wasm`'s Rust half. wasm32 is
    // the only target it has: the crate is a `cdylib` over wasm-bindgen, so
    // nothing else builds it as the browser will.
    Step {
        kind: Kind::WasmCheck,
        scope: Scope::Crate("habilis-network-wasm"),
        args: &[],
    },
    // The browser side of `cargo task benchmark`, a cdylib like the peer.
    Step {
        kind: Kind::WasmCheck,
        scope: Scope::Crate("habilis-network-bench-wasm"),
        args: &[],
    },
    // Clippy, not just check. The `web` backend had never been linted before
    // these rows existed and carried 18 findings on its first pass.
    Step {
        kind: Kind::WasmClippy,
        scope: Scope::Crate("habilis-network-chunks"),
        args: &["--all-targets", "--features", "wasm-simd"],
    },
    Step {
        kind: Kind::WasmClippy,
        scope: Scope::Crate("habilis-network-iroh-webrtc-transport"),
        args: &["--features", "web,bench"],
    },
    Step {
        kind: Kind::WasmClippy,
        scope: Scope::Crate("habilis-network-iroh-multihop-transport"),
        args: &[],
    },
    Step {
        kind: Kind::WasmClippy,
        scope: Scope::Crate("habilis-network"),
        args: &["--no-default-features"],
    },
    Step {
        kind: Kind::WasmClippy,
        scope: Scope::Crate("habilis-network-netplay"),
        args: &["--no-default-features"],
    },
    Step {
        kind: Kind::WasmClippy,
        scope: Scope::Crate("habilis-network-stream"),
        args: &[],
    },
    Step {
        kind: Kind::WasmClippy,
        scope: Scope::Crate("habilis-network-wasm"),
        args: &[],
    },
    Step {
        kind: Kind::WasmClippy,
        scope: Scope::Crate("habilis-network-bench-wasm"),
        args: &[],
    },
    // Every crate that builds for wasm32 has a row of its own, so the `-D
    // clippy::disallowed_methods` that every row passes reaches it as a primary package: the rows
    // above reach these six only as dependencies of another crate.
    Step {
        kind: Kind::WasmClippy,
        scope: Scope::Crate("habilis-network-protocol"),
        args: &["--no-default-features"],
    },
    Step {
        kind: Kind::WasmClippy,
        scope: Scope::Crate("habilis-network-util"),
        args: &["--no-default-features"],
    },
    Step {
        kind: Kind::WasmClippy,
        scope: Scope::Crate("habilis-network-iroh-transport-util"),
        args: &[],
    },
    Step {
        kind: Kind::WasmClippy,
        scope: Scope::Crate("habilis-network-doc"),
        args: &["--no-default-features"],
    },
    Step {
        kind: Kind::WasmClippy,
        scope: Scope::Crate("habilis-network-logging"),
        args: &["--no-default-features"],
    },
    Step {
        kind: Kind::WasmClippy,
        scope: Scope::Crate("habilis-network-test-tracing"),
        args: &[],
    },
    Step {
        kind: Kind::WasmClippy,
        scope: Scope::Crate("habilis-network-browser-tokio"),
        args: &[],
    },
    Step {
        kind: Kind::Test,
        scope: Scope::Workspace,
        args: &[],
    },
    // Not covered by the workspace row: `blob` is off by default, so its ticket
    // round-trips and the loopback offload→fetch test never run there. These rows run only the
    // tests that exist with `blob`, because the workspace row runs all other tests.
    Step {
        kind: Kind::Test,
        scope: Scope::Crate("habilis-network"),
        args: &[
            "--features",
            "blob",
            "--lib",
            "--",
            "blob::",
            "lookup::relay::tests::blob_tickets::",
        ],
    },
    Step {
        kind: Kind::Test,
        scope: Scope::Crate("habilis-network"),
        args: &["--features", "blob", "--test", "blob_constructors"],
    },
    Step {
        kind: Kind::Test,
        scope: Scope::Crate("habilis-network"),
        args: &["--features", "blob", "--doc", "--", "blob::"],
    },
    // Not covered by the workspace row either: the loopback suite is behind
    // `required-features = ["native"]`. It stands up two real endpoints and
    // completes a QUIC handshake over a str0m data channel, offline via
    // `IceConfig::host_only()`.
    Step {
        kind: Kind::Test,
        scope: Scope::Crate("habilis-network-iroh-webrtc-transport"),
        args: &["--features", "native"],
    },
    // Not covered by the workspace row: the runner's page helpers, and their
    // tests, are behind the `mesh` and `bench` features. Both are on, so the
    // tests of the mesh sweep run too, such as the tally of the goodbyes.
    Step {
        kind: Kind::Test,
        scope: Scope::Crate("tasks"),
        args: &["--features", "bench,mesh"],
    },
    // The workspace row runs the tests with `iroh-test-utils` on: the dev-dependencies of
    // habilis-network-stream and habilis-network-stream-cli turn it on, and cargo unifies
    // features across the workspace. The next 2 rows compile without that help, so no test
    // rots if both crates drop the feature. The check row type-checks each test program,
    // because most test files have a `cfg` of the feature. The test row links the
    // relay-policy proofs, which the file name picks: `relay_lookup_only_*` and
    // `mesh_transport_lists`.
    Step {
        kind: Kind::Check,
        scope: Scope::Crate("habilis-network"),
        args: &["--features", "iroh-test-utils", "--tests"],
    },
    Step {
        kind: Kind::Test,
        scope: Scope::Crate("habilis-network"),
        args: &[
            "--features",
            "iroh-test-utils",
            "--test",
            "mesh_transport_lists",
            "--test",
            "relay_lookup_only_loopback",
            "--test",
            "relay_lookup_only_public_link",
            "--test",
            "relay_lookup_only_refusal",
            "--no-run",
        ],
    },
    // The two gate cells of the send ladder matrix (`tests/send_ladder_matrix.rs`):
    // the default list with IP blocked, and the pair that goes through a third
    // member. Every cell is `#[ignore]`, so that no plain `cargo test` runs a cell
    // next to another test; this row names the two and runs them one at a time,
    // since each runs three real members. The rest belong to `cargo task matrix`
    // and its nightly.
    Step {
        kind: Kind::Test,
        scope: Scope::Crate("habilis-network"),
        args: &[
            "--features",
            "iroh-test-utils",
            "--test",
            "send_ladder_matrix",
            "--",
            "--include-ignored",
            "--exact",
            "udp_webrtc_multihop_ip_direct",
            "udp_webrtc_multihop_ip_webrtc_via_third",
            "--test-threads=1",
        ],
    },
];

/// The rows of `kind` that survive a `-p` filter, in table order.
///
/// An empty `packages` means the unscoped run: every row, workspace rows
/// covering the workspace.
pub(crate) fn select(kind: Kind, packages: &[String]) -> Vec<&'static Step> {
    STEPS
        .iter()
        .filter(|step| step.kind == kind)
        .filter(|step| match step.scope {
            Scope::Workspace => true,
            Scope::Crate(name) => packages.is_empty() || packages.iter().any(|want| want == name),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::fs;
    use std::process::Command;

    use xshell::Shell;

    use super::{Kind, ParallelTest, STEPS, Scope, Step};
    use crate::scope::Packages;
    use crate::util::{metadata, repo_root};

    /// Workspace members that never build for wasm32, each with its reason. Every other member
    /// needs a wasm32 clippy row of its own: that row is what puts `-D
    /// clippy::disallowed_methods` on the crate, with the feature set the crate needs. A new
    /// crate fails the first test below until it has a row or an entry here.
    const NATIVE_ONLY: &[(&str, &str)] = &[
        ("tasks", "the task runner drives the host"),
        ("chat", "the native chat example"),
        ("habilis-network-ffi", "the C ABI for native hosts"),
        ("habilis-network-stream-cli", "a command-line binary"),
    ];

    /// The names of the workspace members, from `cargo metadata`.
    fn workspace_members() -> Vec<String> {
        let sh = Shell::new().expect("a shell");
        metadata(&sh)
            .expect("cargo metadata runs")
            .packages
            .into_iter()
            .map(|package| package.name)
            .collect()
    }

    /// The crates that have a wasm32 clippy row of their own.
    fn wasm_clippy_crates() -> Vec<&'static str> {
        STEPS
            .iter()
            .filter(|step| step.kind == Kind::WasmClippy)
            .filter_map(|step| match step.scope {
                Scope::Crate(name) => Some(name),
                Scope::Workspace => None,
            })
            .collect()
    }

    #[test]
    fn every_workspace_crate_that_builds_for_wasm32_has_a_wasm_clippy_row() {
        let _guard = ::habilis_network_test_tracing::init();
        let rows = wasm_clippy_crates();
        let missing: Vec<String> = workspace_members()
            .into_iter()
            .filter(|name| !rows.contains(&name.as_str()))
            .filter(|name| !NATIVE_ONLY.iter().any(|(native, _)| native == name))
            .collect();

        assert!(
            missing.is_empty(),
            "no wasm32 clippy row, and not native-only: {missing:?}. Add a `Kind::WasmClippy` \
             step to `STEPS` and a line to `ci.yml`, or list the crate in `NATIVE_ONLY` with a reason"
        );
    }

    /// The blob test rows run `blob::`, `lookup::relay::tests::blob_tickets::` and the test file
    /// `blob_constructors`. A test behind `blob` in another place would run in no row, and so
    /// would a second gate in a listed file.
    #[test]
    fn each_gate_of_blob_is_one_that_the_blob_rows_cover() {
        let _guard = ::habilis_network_test_tracing::init();
        let grep = Command::new("git")
            .current_dir(repo_root())
            .args(["grep", "--untracked", "-c", r#"feature = "blob""#, "--"])
            .args(["crates/habilis-network/src", "crates/habilis-network/tests"])
            .output()
            .expect("git runs");
        let counts = String::from_utf8_lossy(&grep.stdout);
        let outside: Vec<&str> = counts
            .lines()
            .filter_map(|line| line.strip_prefix("crates/habilis-network/"))
            .filter(|line| !line.starts_with("src/blob/"))
            .collect();
        let test_files = include_str!("../../crates/habilis-network/Cargo.toml")
            .lines()
            .filter(|line| line.starts_with("required-features") && line.contains(r#""blob""#))
            .count();

        assert_eq!(
            outside,
            [
                "src/lib.rs:1",
                "src/lookup/relay.rs:1",
                "src/ops.rs:1",
                "src/transport/mod.rs:1",
                "src/transport/payload_path.rs:1",
            ],
            "if the new gate holds a test, add it to a blob test row in `STEPS` and in `ci.yml`"
        );
        assert_eq!(
            test_files, 1,
            "a second test file that needs `blob` runs in no row until a row names it"
        );
    }

    fn blob_test_rows() -> impl Iterator<Item = &'static Step> {
        STEPS.iter().filter(|step| {
            matches!(step.kind, Kind::Test) && step.args.starts_with(&["--features", "blob"])
        })
    }

    /// Whether `path`, as in `lookup::relay::tests`, names a module of the engine library.
    fn names_a_module(path: &str) -> bool {
        let mut folder = repo_root().join("crates/habilis-network/src");
        let mut source = fs::read_to_string(folder.join("lib.rs")).expect("the library root");
        let segments = path.split("::").filter(|segment| !segment.is_empty());
        for segment in segments {
            let declared = format!("mod {segment}");
            // A child of this body has no indent, so a module deeper down does not match.
            let Some(at) = source.lines().position(|line| {
                let item = line.trim_start_matches("pub(crate) ");
                let rest = item.trim_start_matches("pub ").strip_prefix(&declared);
                rest.is_some_and(|rest| rest == ";" || rest == " {")
            }) else {
                return false;
            };
            let rest: Vec<&str> = source.lines().skip(at).collect();
            folder.push(segment);
            source = if rest[0].ends_with(';') {
                fs::read_to_string(folder.with_extension("rs"))
                    .or_else(|_| fs::read_to_string(folder.join("mod.rs")))
                    .expect("a declared module has a file")
            } else {
                inline_body(&rest[1..])
            };
        }
        true
    }

    /// The lines up to the closing brace of an inline module, without the 1 level of indent that
    /// `rustfmt` gives them.
    fn inline_body(lines: &[&str]) -> String {
        let body = lines.iter().take_while(|line| **line != "}");
        let dedented: Vec<&str> = body
            .map(|line| line.strip_prefix("    ").unwrap_or(line))
            .collect();
        dedented.join("\n")
    }

    #[test]
    fn a_filter_that_skips_a_module_names_no_module() {
        let _guard = ::habilis_network_test_tracing::init();
        assert!(
            names_a_module("lookup::relay::tests::blob_tickets::"),
            "the module is a child of `lookup::relay::tests`"
        );
        assert!(
            !names_a_module("lookup::relay::blob_tickets::"),
            "cargo runs 0 tests for this filter"
        );
    }

    /// Cargo runs 0 tests and exits 0 when a filter matches no name, as after a rename.
    #[test]
    fn each_filter_of_a_blob_row_names_a_module() {
        let _guard = ::habilis_network_test_tracing::init();
        let filters: Vec<&str> = blob_test_rows()
            .flat_map(|step| step.args.iter().skip_while(|arg| **arg != "--").skip(1))
            .copied()
            .collect();

        assert!(!filters.is_empty(), "no blob row has a filter");
        let lost: Vec<&str> = filters
            .into_iter()
            .filter(|filter| !names_a_module(filter))
            .collect();
        assert!(lost.is_empty(), "these filters match no test: {lost:?}");
    }

    #[test]
    fn the_blob_job_of_ci_runs_the_blob_rows() {
        let _guard = ::habilis_network_test_tracing::init();
        let workflow = include_str!("../../.github/workflows/ci.yml");
        let in_ci: Vec<&str> = workflow
            .lines()
            .map(str::trim)
            .filter(|line| line.starts_with("cargo test") && line.contains("--features blob "))
            .collect();
        let in_gate: Vec<String> = blob_test_rows()
            .map(|step| format!("cargo {}", step.command(Packages::Workspace).join(" ")))
            .collect();

        assert_eq!(
            in_ci, in_gate,
            "`ci.yml` and `STEPS` must run the same blob tests"
        );
    }

    #[test]
    fn each_workspace_check_of_ci_is_a_gate_row() {
        let _guard = ::habilis_network_test_tracing::init();
        let workflow = include_str!("../../.github/workflows/ci.yml");
        let in_ci: BTreeSet<String> = workflow
            .lines()
            .filter_map(|line| line.trim().strip_prefix("run: "))
            .filter(|command| command.starts_with("cargo check --workspace"))
            .map(str::to_owned)
            .collect();
        let in_gate: BTreeSet<String> = STEPS
            .iter()
            .filter(|step| step.kind == Kind::Check && matches!(step.scope, Scope::Workspace))
            .map(|step| format!("cargo {}", step.command(Packages::Workspace).join(" ")))
            .collect();

        assert_eq!(
            in_ci, in_gate,
            "`ci.yml` and `STEPS` must run the same checks"
        );
    }

    #[test]
    fn a_row_skipped_in_ci_has_a_clippy_row_with_the_same_targets() {
        let _guard = ::habilis_network_test_tracing::init();
        let skipped: Vec<&Step> = STEPS.iter().filter(|step| step.skipped_in_ci()).collect();

        assert_eq!(skipped.len(), 1, "1 check row is left to clippy");
        for row in skipped {
            assert!(
                STEPS.iter().any(|step| step.kind == Kind::Lint
                    && matches!(step.scope, Scope::Workspace)
                    && step.args == row.args),
                "no clippy row does the work of {:?}",
                row.args
            );
        }
    }

    #[test]
    fn only_the_names_of_a_person_narrow_the_build_of_a_workspace_row() {
        let _guard = ::habilis_network_test_tracing::init();
        let names = [String::from("habilis-network-util")];
        for step in STEPS {
            let whole = step.command(Packages::Workspace);
            let changed = step.command(Packages::Changed(&names));
            let by_hand = step.command(Packages::Named {
                crates: &names,
                features: &[],
            });
            match step.scope {
                Scope::Workspace => {
                    assert_eq!(changed, whole, "--changed builds what the full run builds");
                    assert!(
                        !by_hand.iter().any(|arg| arg == "--workspace"),
                        "-p builds no dependent: {by_hand:?}"
                    );
                    assert_eq!(
                        step.runs_only(Packages::Changed(&names)),
                        Some(&names[..]),
                        "--changed runs the tests of its crates only"
                    );
                }
                Scope::Crate(_) => {
                    assert_eq!(changed, whole, "a row for 1 crate keeps its command");
                    assert_eq!(by_hand, whole, "a row for 1 crate keeps its command");
                }
            }
        }
    }

    #[test]
    fn a_named_run_adds_the_features_to_each_workspace_row_with_no_set_of_its_own() {
        let _guard = ::habilis_network_test_tracing::init();
        let crates = [String::from("a")];
        let features = [String::from("a/x"), String::from("a/y")];
        for step in STEPS {
            let argv = step.command(Packages::Named {
                crates: &crates,
                features: &features,
            });
            let added = argv
                .windows(2)
                .any(|pair| pair == ["--features", "a/x,a/y"]);
            let own_set = step
                .args
                .iter()
                .any(|&arg| matches!(arg, "--all-features" | "--no-default-features"));
            assert_eq!(
                added,
                matches!(step.scope, Scope::Workspace) && !own_set,
                "{argv:?}"
            );
        }
    }

    /// A row that stays 1 cargo call starts every test program that it builds, so a
    /// `--changed` run would test the whole workspace.
    #[test]
    fn each_workspace_test_row_starts_its_programs_one_by_one() {
        let _guard = ::habilis_network_test_tracing::init();
        let names = [String::from("habilis-network-util")];
        let rows: Vec<Vec<String>> = STEPS
            .iter()
            .filter(|step| step.kind == Kind::Test && matches!(step.scope, Scope::Workspace))
            .map(|step| step.command(Packages::Changed(&names)))
            .collect();

        assert!(!rows.is_empty(), "the workspace has a test row");
        for argv in rows {
            assert!(
                ParallelTest::applies_to(&argv),
                "no libtest argument and no `--no-run` in a workspace test row: {argv:?}"
            );
        }
    }

    #[test]
    fn the_feature_row_names_each_relay_policy_proof() {
        let _guard = ::habilis_network_test_tracing::init();
        let tests = repo_root().join("crates/habilis-network/tests");
        let proofs: Vec<String> = fs::read_dir(tests)
            .expect("the tests folder")
            .map(|entry| entry.expect("an entry").file_name())
            .filter_map(|name| name.to_str()?.strip_suffix(".rs").map(str::to_owned))
            .filter(|name| name.starts_with("relay_lookup_only_") || name == "mesh_transport_lists")
            .collect();
        let named: Vec<&str> = STEPS
            .iter()
            .filter(|step| step.args.contains(&"--no-run"))
            .flat_map(|step| step.args.windows(2))
            .filter_map(|pair| (pair[0] == "--test").then_some(pair[1]))
            .collect();

        assert!(
            !proofs.is_empty(),
            "a scan that finds nothing proves nothing"
        );
        for proof in &proofs {
            assert!(
                named.contains(&proof.as_str()),
                "{proof} is a relay-policy proof, and no --no-run row compiles it alone"
            );
        }
        assert_eq!(
            named.len(),
            proofs.len(),
            "the row names a file that is no proof"
        );

        let workflow = include_str!("../../.github/workflows/ci.yml");
        let (_, step) = workflow
            .split_once("- name: Check (relay-policy tests compile)")
            .expect("`ci.yml` has the step");
        let step = step.split("\n\n").next().unwrap_or(step);
        let words: Vec<&str> = step.split_whitespace().collect();
        let in_ci: BTreeSet<&str> = words
            .windows(2)
            .filter_map(|pair| (pair[0] == "--test").then_some(pair[1]))
            .collect();
        let in_gate: BTreeSet<&str> = named.into_iter().collect();

        assert_eq!(
            in_ci, in_gate,
            "`ci.yml` and the row must name the same proofs"
        );
    }

    #[test]
    fn ci_and_the_gate_check_each_test_with_the_feature_alone() {
        let _guard = ::habilis_network_test_tracing::init();
        let workflow = include_str!("../../.github/workflows/ci.yml");
        let row = STEPS
            .iter()
            .find(|step| step.kind == Kind::Check && step.args.ends_with(&["--tests"]))
            .expect("a check row for the tests");
        let command = format!("cargo {}", row.command(Packages::Workspace).join(" "));

        assert_eq!(
            command,
            "cargo check -p habilis-network --features iroh-test-utils --tests"
        );
        assert!(!row.skipped_in_ci(), "no other row does its work");
        assert!(
            workflow
                .lines()
                .any(|line| line.trim().strip_prefix("run: ") == Some(command.as_str())),
            "`ci.yml` does not run {command}"
        );
    }

    #[test]
    fn the_rows_and_the_exemptions_name_workspace_crates_and_do_not_overlap() {
        let _guard = ::habilis_network_test_tracing::init();
        let members = workspace_members();
        let rows = wasm_clippy_crates();
        let unknown: Vec<&str> = rows
            .iter()
            .copied()
            .chain(NATIVE_ONLY.iter().map(|(name, _)| *name))
            .filter(|name| !members.iter().any(|member| member == name))
            .collect();
        let both: Vec<&str> = NATIVE_ONLY
            .iter()
            .map(|(name, _)| *name)
            .filter(|name| rows.contains(name))
            .collect();

        assert!(
            unknown.is_empty(),
            "names that are no workspace crate: {unknown:?}"
        );
        assert!(
            both.is_empty(),
            "native-only crates that have a wasm32 row: {both:?}"
        );
    }
}
