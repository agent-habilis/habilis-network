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
    /// The seconds that one mutant takes at two jobs; the budget divides by it. Measured under mutation for transport-util (4.8) and
    /// util (1.9); estimated from one baseline build and test, not measured under mutation, for doc, chunks and netplay. Protocol
    /// keeps its placeholder until its part measures it.
    pub(crate) seconds_per_mutant: u64,
    /// What a missed mutant does.
    pub(crate) stage: Stage,
}

/// The crates that run under mutation. Tier 1: the hermetic unit tests are fast and the logic is dense. A crate joins the list
/// in the commit that brings its baseline.
pub(crate) const MUTANT_CRATES: &[MutantCrate] = &[
    MutantCrate {
        name: "habilis-network-protocol",
        features: None,
        test_args: &["--lib"],
        timeout: Duration::from_mins(2),
        seconds_per_mutant: 30,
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
    MutantCrate {
        name: "habilis-network-chunks",
        features: None,
        test_args: &["--lib", "--test", "conformance"],
        timeout: Duration::from_mins(2),
        seconds_per_mutant: 10,
        stage: Stage::Report,
    },
    MutantCrate {
        name: "habilis-network-netplay",
        features: None,
        test_args: &["--lib"],
        timeout: Duration::from_mins(2),
        seconds_per_mutant: 5,
        stage: Stage::Report,
    },
];
