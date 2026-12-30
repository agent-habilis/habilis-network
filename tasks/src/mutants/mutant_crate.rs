//! The crates under mutation and how the tests of each run.

use std::time::Duration;

/// What a missed mutant does to the run of its crate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Stage {
    /// A missed mutant is reported, and the run passes.
    Report,
    /// A missed mutant fails the run. A crate moves here once its baseline is clean.
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "no crate is at the gate yet: a clean baseline moves a crate here by one line"
        )
    )]
    Gate,
}

/// One crate under mutation and how its tests run.
#[derive(Debug)]
pub(crate) struct MutantCrate {
    /// The package name.
    pub(crate) name: &'static str,
    /// The features that the mutated build and its tests need, comma separated.
    pub(crate) features: Option<&'static str>,
    /// The arguments of `cargo test` for one mutant: the unit tests, and the named binaries that are hermetic.
    pub(crate) test_args: &'static [&'static str],
    /// The longest that the tests of one mutant may run.
    pub(crate) timeout: Duration,
    /// The seconds that one mutant takes at two jobs; the budget divides by it. Measured under mutation: transport-util (4.8) and util
    /// (1.9) at two jobs; multihop (7, with topology.rs), webrtc (1) and logging (1) at one job on a quiet machine, with the cold
    /// baseline build taken out; chunks (2) and netplay (4) at one job on a loaded machine, halved for two jobs; protocol (10: shards
    /// 0 to 4 of 10, 537 mutants, 214 caught, 270 unviable, 53 missed that tests now kill or the config excludes) on a loaded machine.
    /// Estimated from one baseline build and test, not measured under mutation: doc.
    pub(crate) seconds_per_mutant: u64,
    /// What a missed mutant does.
    pub(crate) stage: Stage,
}

/// The crates that run under mutation. Tier 1: the hermetic unit tests are fast and the logic is dense. A crate joins the list
/// in the commit that brings its baseline.
pub(crate) const MUTANT_CRATES: &[MutantCrate] = &[
    MutantCrate {
        // Its tests are in `tests/`, so no `--lib`.
        name: "habilis-network-property",
        features: None,
        test_args: &[],
        timeout: Duration::from_mins(2),
        seconds_per_mutant: 5,
        stage: Stage::Report,
    },
    MutantCrate {
        name: "habilis-network-protocol",
        features: None,
        test_args: &["--lib"],
        timeout: Duration::from_mins(2),
        seconds_per_mutant: 10,
        stage: Stage::Report,
    },
    MutantCrate {
        // Baseline, run at one job in three parts under a heavy machine load (the seconds are not valid): 245 mutants. Before the tests of this
        // part, 10 missed (the doc error source, the pending expiry boundary, `pointers`, the slice cap boundary, `held_keys`, three in
        // the token bucket, one log-only) and 4 timeouts (loops that hang: `keep_in`, `seal_body`); after, 0 missed but the log-only one, which is excluded.
        name: "habilis-network-doc",
        features: None,
        test_args: &["--lib"],
        timeout: Duration::from_mins(2),
        seconds_per_mutant: 20,
        stage: Stage::Report,
    },
    MutantCrate {
        name: "habilis-network-iroh-transport-util",
        features: None,
        test_args: &["--lib"],
        timeout: Duration::from_mins(2),
        seconds_per_mutant: 5,
        stage: Stage::Report,
    },
    MutantCrate {
        name: "habilis-network-util",
        features: Some("host"),
        test_args: &["--lib"],
        timeout: Duration::from_mins(2),
        seconds_per_mutant: 2,
        stage: Stage::Report,
    },
    // Baseline at -j1: 267 mutants, 121 caught, 0 missed, 0 timeout, 146 unviable, 944 s (3.5 s each).
    MutantCrate {
        name: "habilis-network-chunks",
        features: None,
        test_args: &["--lib", "--test", "conformance"],
        timeout: Duration::from_mins(2),
        seconds_per_mutant: 2, // measured at -j1, halved for -j2
        stage: Stage::Report,
    },
    // Baseline at -j1 (the machine was loaded): 499 mutants, 226 caught, 57 missed, 1 timeout, 215 unviable, 3768 s (7.5 s each).
    // The misses are in peer_protocol.rs (26), sync.rs (9), p2p_session.rs (8) and lobby.rs (5).
    MutantCrate {
        name: "habilis-network-netplay",
        features: None,
        test_args: &[
            "--lib",
            "--test",
            "peers",
            "--test",
            "determinism",
            "--test",
            "convergence",
        ],
        timeout: Duration::from_mins(2),
        seconds_per_mutant: 4, // measured at -j1, halved for -j2
        stage: Stage::Report,
    },
    MutantCrate {
        name: "habilis-network-iroh-multihop-transport",
        features: None,
        test_args: &["--lib"],
        timeout: Duration::from_mins(2),
        seconds_per_mutant: 7,
        stage: Stage::Report,
    },
    MutantCrate {
        name: "habilis-network-iroh-webrtc-transport",
        features: None,
        test_args: &["--lib"],
        timeout: Duration::from_mins(2),
        seconds_per_mutant: 1,
        stage: Stage::Report,
    },
    MutantCrate {
        name: "habilis-network-logging",
        features: None,
        test_args: &["--lib"],
        timeout: Duration::from_mins(2),
        seconds_per_mutant: 1,
        stage: Stage::Report,
    },
];
