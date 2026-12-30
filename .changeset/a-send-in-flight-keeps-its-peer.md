---
default: patch
---

# A send in flight keeps its peer

A peer with a send or a stream in flight is not evicted from the direct connections, also when its connection closed and opened again while an older send ended.
