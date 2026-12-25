---
default: patch
---

# A full relay does not split a mesh

A relay that is full keeps its clients and refuses new ones. A joiner that it refuses opens a second group on the next available relay. The holder of the rendezvous asks one later relay each minute, at most, who holds it there, and links to a holder that is outside its mesh, so the two groups become one mesh. No time is promised: an ask can miss, and on a mesh whose relay carries no payload the link also waits for a direct path. `docs/architecture.md` describes the order of the asks.
