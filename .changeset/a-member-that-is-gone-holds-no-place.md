---
default: patch
---

# A member that is gone holds no place that another member can take

A node starts at most 4 WebRTC rounds at the same time. When it picked the next member at random, a member that is gone could take a place again and again, and each such round can last 45 s. The node now offers first to the members whose last round did not fail.
