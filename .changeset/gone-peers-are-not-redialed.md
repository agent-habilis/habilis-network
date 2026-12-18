---
default: patch
---

# A peer that is gone for good is not dialed any more

A peer that ended without a goodbye (a crash, a kill, a host that went away) was dialed for ever at its last address: by the fill of the active view and the probes while this node held a link, and by the re-bridge of the known endpoints on every heal tick while it held none. The operating system can give that port to another program, which then gets the dials. Once such a peer is quiet for more than the quiet TTL (1 hour), no path dials it: it leaves the member addresses and the known endpoints. It keeps its dial hint, so it is reached again when it comes back. A peer that left with a goodbye was already forgotten at once.
