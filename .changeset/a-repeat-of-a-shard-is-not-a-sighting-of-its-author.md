---
default: patch
---

# A repeat of a shard is not a sighting of its author

A shard stayed out of the dedup set, so each copy of a shard of a group that was not complete reached the lifecycle and refreshed its author. A node that sent one signed shard again and again kept a dead peer in the roster. A shard is now in a dedup set of its own: a repeat reaches only the reassembly store, so a reaped group still completes. The set holds as many shard ids as the reassembly store can hold shards (196,608 ids, below 9 MiB), so a large body does not push the ids of other frames out of their dedup set. A shard header on a frame that is not an app frame no longer parses, because only an app frame is cut into shards.
