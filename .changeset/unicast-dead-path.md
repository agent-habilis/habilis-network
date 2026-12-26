---
default: patch
---

# A directed message is not stuck on a connection with no allowed path

A path that is not a relay is dropped after 15 s of silence, the connection lives on, and nothing opens the path again. Each directed send took that pooled connection again and was refused, so in a browser tab that came back from a freeze they failed for about 30 s. The send now closes such a connection and dials once more. It does not dial again for that peer for 10 s when the new connection has no allowed path either. The longest time of one send, `LONGEST_SEND_CALL`, grows by 10 s.

A dial that stood still while the process was frozen no longer starts the 10 s cooldown of the peer.
