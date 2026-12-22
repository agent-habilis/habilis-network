---
default: patch
---

# A shared chunk is served when its first file gives other bytes

`DiskOrigin::get` stopped at the first file that still matched its stat. When that file had changed under a stable stat, its bytes failed the re-hash and `get` gave `None`, though a second adopted file still held the chunk. It now passes over that file to the next owner. A file that went or shrank between its stat and the read is passed over too, instead of failing with a store error.
