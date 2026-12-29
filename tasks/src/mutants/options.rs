//! What a `cargo task mutants` call asked for.

use std::time::Duration;

use crate::scope::Scope;

/// What the caller asked for.
#[derive(Debug, Default)]
pub(crate) struct Options {
    /// Only list the mutants.
    pub(super) list: bool,
    /// A slice of the mutants, `k/n`.
    pub(super) shard: Option<String>,
    /// Only the mutants of the lines that differ from the merge base with this commit.
    pub(super) in_diff: Option<String>,
    /// The time that the whole run may take: each crate runs the slice that fits its share.
    pub(super) budget: Option<Duration>,
    /// Arguments for `cargo mutants` as they are.
    pub(super) extra: Vec<String>,
}

impl Options {
    /// The options of a run. `requested` is the scope of the command line, and `resolved` is
    /// the one that it selects.
    #[must_use]
    pub(crate) fn new(
        requested: &Scope,
        resolved: &Scope,
        list: bool,
        shard: Option<String>,
        budget: Option<Duration>,
        extra: Vec<String>,
    ) -> Self {
        Self {
            list,
            shard,
            in_diff: requested.diff_base(resolved),
            budget,
            extra,
        }
    }
}
