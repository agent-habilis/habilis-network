---
default: patch
---

# A connection for directed frames holds 64 frames at once

A receiver held 16 frames of one connection at once, so at a round trip of 100 ms a large directed
body went at about 0.5 MB/s. It now holds 64, and its inbox holds 1024 frames of all connections.
