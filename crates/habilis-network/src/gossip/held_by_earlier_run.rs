/// What an earlier run of a member holds, so that a new start waits for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum HeldByEarlierRun {
    /// The state file of the start: the earlier run holds the member key beside it.
    StateFile,
    /// The nickname of the start in this runtime folder.
    Nickname,
}
