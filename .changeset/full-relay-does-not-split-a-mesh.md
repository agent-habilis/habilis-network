---
default: patch
---

# A full relay does not split a mesh

A relay that is full keeps its clients and refuses new ones. A joiner that it refused opened a second group on the next relay, and the two groups never met. The holder of the rendezvous now asks one later relay each minute who holds it there, and links to that holder. A group on the next relay is found in 2 minutes at most. On a mesh whose relay carries no payload, the link then waits for a direct path, and a browser on the next relay is linked in 4 minutes at most.
