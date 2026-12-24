---
default: patch
---

# The last word of a closed connection is no path of a pair

A node follows the path of the connection that a send to a member opened, and the pool closes that connection when no send uses it. The last path that the node saw on it now counts only while that connection is open. After the close, the other connections of the pair answer, as they do for a pair that got no send. A pair that loses its last direct path after such a close is offered a WebRTC session at once, in a mesh whose relay is lookup only. Before, the pair read as direct until the alive tick removed the old word.
