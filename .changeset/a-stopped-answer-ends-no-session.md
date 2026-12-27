---
default: patch
---

# A stopped answer ends no session

A node that answers a WebRTC offer beside a session of the pair replaces that session only when the peer took the whole answer. A peer that stops the answer ends the new round, and the session stays.
