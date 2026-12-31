---
default: major
---

# A receiver pulls the shards that it lacks, so a large message completes on a slow or lossy link

An app that sends multipart messages must change:

- Implement `NodeApp::on_shard_asks`: send each `RepairTicket` to its author. Stop calling `ReassemblyStore::repair_tickets` from a tick of your own, it is removed.
- A `RepairTicket` has `held`, `total` and `missing` ranges in place of a list of indexes. `is_complete` says that the receiver holds the whole group.
- Serve an ask with `ShardCache::frames`, which now takes the ranges. Expand nothing.
- Give `ShardCache::insert` a `CacheReach`. `drop_broadcast` drops a broadcast group early.
- `ReassemblyStore::sweep_stale` returns the groups that it dropped, each with why (`Reaped`), not their count.
- The constants `REASSEMBLY_REPAIR_IDLE` and `REASSEMBLY_REPAIR_MAX_IDXS` are replaced by `REASSEMBLY_ASK_IDLE`, `REASSEMBLY_ASK_MAX_WAIT`, `REASSEMBLY_ASK_MAX_SHARDS` and `REASSEMBLY_ASK_MAX_RANGES`.
- A shard of a completed group starts no group. A shard of a group that outlived its lifetime starts none for `REASSEMBLY_STALE`.
