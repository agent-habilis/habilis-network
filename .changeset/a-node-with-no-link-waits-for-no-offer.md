---
default: patch
---

# A node with no link to a member does not wait for an offer that never comes

Of a new pair that needs a WebRTC session, the member with the lower id offers first, and a member at its cap offers none. A node that has no link to a member now offers its own sessions 1 s after it hears a member, so its first link does not wait for the next alive tick.
