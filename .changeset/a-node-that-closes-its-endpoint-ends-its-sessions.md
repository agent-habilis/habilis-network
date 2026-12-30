---
default: patch
---

# A node that closes its endpoint ends its WebRTC sessions

When a node closes its endpoint, it ends each of its WebRTC sessions too, and the far side of each session hears it. A handle that the application keeps does not hold a session open.
