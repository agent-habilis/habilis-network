---
default: patch
---

# A full relay does not split a mesh

A relay that is full keeps its clients and refuses new ones. A joiner that it refused opened a second group on the next relay, and the two groups never met. The holder of the rendezvous now asks one later relay each minute who holds it there, and links to that holder. The relay after its own is asked every 2 minutes, but no time is promised: an ask can miss. On a mesh whose relay carries no payload, the link also waits for a direct path: the holder is first asked about after 60 s, and a probe that misses costs about 2 minutes more, as does a `WebRTC` offer that fails, after which the holder probes again. On such a mesh, a node at its connection ceiling probes nobody, so it makes no link until it has room. The relays of the list also stay in its address book for that holder.
