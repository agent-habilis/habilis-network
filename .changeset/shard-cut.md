---
default: major
---

# The cut of a body gives the count and the ends of its shards in 1 walk

`split_body` returns a `ShardCut`: `count`, `range(index)` and `chunks(body)`. It replaces the
`Chunks` iterator, which walked the body a second time. The shards are the same.
