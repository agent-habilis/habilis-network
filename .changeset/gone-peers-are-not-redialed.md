---
default: patch
---

# A peer that is gone for good is not dialed any more

A peer that ended without a goodbye (a crash, a kill, a host that went away) was dialed for ever at its last address. The fill of the active view and the probes dialed it while this node held a link, and the re-bridge of the known endpoints dialed it on every heal tick while the node held none. The operating system can give that port to another program, which then gets the dials. Once such a peer is quiet for more than the quiet TTL (1 hour), the fill, the probes and the re-bridge stop dialing it, and an idle `WebRTC` session to it is detached. It keeps its dial hint, so it is reached again when it comes back. The known endpoints keep only endpoints that are linked or that a peer or a quiet key uses, which also drops the endpoint of a ghost or of a late `PeerInfo` of a gone key. The cost: a node with no link for more than the quiet TTL comes back only through the rendezvous. A peer that left with a goodbye was already forgotten at once.
