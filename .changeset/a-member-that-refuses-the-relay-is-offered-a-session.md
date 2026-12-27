---
default: patch
---

# A member that refuses the relay is offered a session at once

When a member closes a gossip link because the pair has no direct path, the node offers it a session at once.
