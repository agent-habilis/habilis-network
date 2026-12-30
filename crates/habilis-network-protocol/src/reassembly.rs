//! Multipart body reassembly with byte budgets.
//!
//! Folded in from its own crate for the same reason as [`crate::directory`].

mod admission;
mod budget_plan;
mod byte_ledger;
mod chunks;
pub use chunks::Chunks;
mod group_rules;
mod reassembly_store;
pub use reassembly_store::{ReassemblyStore, slot_charge, synthesize_from};
mod repair_ticket;
pub use repair_ticket::RepairTicket;
mod shard_cache;
pub use shard_cache::ShardCache;
mod shard_ingest;
mod slot_map;
mod split;
pub use shard_ingest::ShardIngest;
pub use split::{escaped_char_len, probe_shard, shard_body_budget, split_body};

#[cfg(test)]
mod tests;
