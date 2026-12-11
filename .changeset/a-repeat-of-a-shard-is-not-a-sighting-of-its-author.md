---
default: patch
---

# A repeat of a shard is not a sighting of its author

A shard stayed out of the dedup set, so each copy of a shard of a group that was not complete reached the lifecycle and refreshed its author. A node that sent one signed shard again and again kept a dead peer in the roster. A shard is now in the dedup set as any frame is: a repeat reaches only the reassembly store, so a reaped group still completes. A shard header on a frame that is not an app frame no longer parses, because only an app frame is cut into shards.
