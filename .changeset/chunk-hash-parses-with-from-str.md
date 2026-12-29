---
default: major
---

# `ChunkHash` and `Root` parse with `text.parse()`

`ChunkHash` and `Root` of `habilis-network-chunks` implement `FromStr`, and their `TryFrom<&str>` is gone. A caller of `Root::try_from(text)` writes `text.parse()`. The accepted text and the errors are the same.
