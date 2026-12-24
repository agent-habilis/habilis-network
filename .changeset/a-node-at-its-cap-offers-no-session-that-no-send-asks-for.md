---
default: patch
---

# A node at its connection cap offers no WebRTC session that no send asks for

At its connection cap, a node offers a new WebRTC session only for a send: a frame waits for the member, or a send used the member lately. An offer for a new gossip link, and an offer to a member that nobody sends to, wait until a place is free. A gossip neighbor holds its place already. A node that answers an offer can still give it the place of an idle member.
