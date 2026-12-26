---
default: patch
---

# A failed dial counts only for the network it was made on

A node can find an outage, or get another IP address of its own, or its first relay. A dial that failed before that no longer stops a new dial of the same member. A caller that waits for a dial of before makes its own dial when that one fails.
