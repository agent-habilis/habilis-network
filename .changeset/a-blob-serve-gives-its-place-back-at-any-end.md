---
default: patch
---

# A blob serve gives its place back at any end of its task

The blob server counted a serve down only when the serve task returned. A task that panicked, or that was cancelled, kept its place in the in-flight count, and each such place refused one connection for the rest of the life of the server. The place is now a value that counts down when it is dropped.
