---
default: patch
---

# Closing a stream node ends its data channels

`StreamNode::close` now ends each WebRTC session of the node, and no session comes after it returns: the offers of an `open` that still runs and the answers to other peers stop first. Before, each session stayed open after the close. The shutdown of the node's router now has a limit of 8 s, as in a mesh node.
