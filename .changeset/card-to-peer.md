---
default: minor
---

# An embedder can send its `PeerInfo` to one peer

`ops::send_peer_info_to(key, state, context)` sends the frame of the flood to 1 peer. Use it for a peer that shows no sign of having the card, as one that lost the flood.
