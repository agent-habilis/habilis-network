//! What a `cargo task mutants` call asked for.

use std::time::Duration;

/// What the caller asked for.
#[derive(Debug, Default)]
pub(crate) struct Options {
    /// Only list the mutants.
    pub(crate) list: bool,
    /// A slice of the mutants, `k/n`.
    pub(crate) shard: Option<String>,
    /// Only the mutants of the lines that differ from the merge base with this commit.
    pub(crate) in_diff: Option<String>,
    /// The time that the whole run may take: each crate runs the slice that fits its share.
    pub(crate) budget: Option<Duration>,
    /// Arguments for `cargo mutants` as they are.
    pub(crate) extra: Vec<String>,
}
