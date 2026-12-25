---
default: patch
---

# A full relay does not split a mesh

A relay that is full keeps its clients and refuses new ones. A joiner that it refuses opens a second group on the next relay. The holder of the rendezvous asks one later relay each minute who holds it there, and links to that holder, so the two groups become one mesh. The relay after its own is asked every 2 minutes, or every minute when it is the only relay after its own, but no time is promised: an ask can miss. A holder on the last relay asks nobody. On a mesh whose relay carries no payload, the link also waits for a direct path. The first ask goes out 60 s after the holder claimed, to the relay after its own, and the relays after that one are asked later. A probe that misses, or a `WebRTC` offer that fails, is followed by the next try only when the same relay is asked again and answers. On such a mesh, a node at its connection ceiling starts no probe, but a probe that started before can still end well and make the link. The relays of the list also stay in its address book for that holder.
