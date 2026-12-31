/// Why [`ReassemblyStore::sweep_stale`](super::ReassemblyStore::sweep_stale) dropped a partial group.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Reaped {
    /// It gained nothing for the stale window. A shard that comes later is a new send of it.
    Stale,
    /// It was older than the lifetime ceiling and still gained. A shard that comes soon belongs to
    /// the same send.
    Expired,
}
