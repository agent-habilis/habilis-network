---
default: patch
---

# Adopting a file refuses a rewrite of the same size during the read

`DiskOrigin::adopt` compared only the size of what it read with the described size. A rewrite of the same size while it read gave a row that mixed the two versions: its root named neither, so it could never be served, and its coverage still said complete. `adopt` now takes the stat of the file before and after the read, and refuses with `ChunkError::Malformed` when they differ.
