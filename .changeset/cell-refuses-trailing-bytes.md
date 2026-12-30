---
default: patch
---

# A multihop cell with bytes after it is refused

A node took a multihop frame that held more bytes than its cell, and ignored the rest. The frame of a cell now holds the cell and nothing else: after a frame that holds other bytes, the node stops the stream of that neighbor, and the neighbor opens a new connection for its next cell. No released writer adds bytes, so members of different releases still understand each other.
