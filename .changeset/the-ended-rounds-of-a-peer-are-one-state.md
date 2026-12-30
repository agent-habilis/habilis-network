---
default: patch
---

# A released endpoint leaves nothing of its `WebRTC` rounds

- A failed round no longer leaves an entry for the life of the process: the entry goes when the endpoint is released.
- An endpoint that is released keeps no planned re-graft and no wanted session.
- A member that refused at its connection cap no longer takes the place of another member when a round ends.
