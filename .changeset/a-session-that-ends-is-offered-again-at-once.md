---
default: patch
---

# A session that ends is offered again at once

When a session ends and the pair still needs one, the node offers it again at once. A peer whose sessions end soon after they start waits longer after each one, as after a failed offer. The sessions of the multihop underlay follow the same rule.
