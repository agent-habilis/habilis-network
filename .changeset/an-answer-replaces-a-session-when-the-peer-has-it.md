---
default: patch
---

# An answer replaces a session when the peer has it

A node that answers a `WebRTC` offer keeps the session that it holds with the peer until the peer has the answer. The pair holds one place of the table the whole time. A round that fails beside a session of the pair counts for no backoff.
