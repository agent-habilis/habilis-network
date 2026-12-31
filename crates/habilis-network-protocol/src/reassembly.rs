//! Multipart body reassembly with byte budgets.
//!
//! Folded in from its own crate for the same reason as [`crate::directory`].

mod budget_plan;
mod byte_ledger;
pub use reaped::Reaped;
mod group_rules;
mod reaped;
mod reassembly_store;
pub use reassembly_store::{ReassemblyStore, slot_charge, synthesize_from};
mod repair_ticket;
pub use repair_ticket::RepairTicket;
mod shard_cache;
pub use shard_cache::{CacheReach, ShardCache};
mod shard_cut;
pub use shard_cut::ShardCut;
mod shard_ingest;
mod slot_map;
mod split;
pub use shard_ingest::ShardIngest;
pub use split::{escaped_char_len, probe_shard, shard_body_budget, split_body};

#[cfg(test)]
mod tests;
