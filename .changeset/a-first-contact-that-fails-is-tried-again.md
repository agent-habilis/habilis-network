---
default: patch
---

# A first contact that fails is tried again

After the first contact with a member, a node leaves the member alone for 10 seconds. When the `WebRTC` round of that contact failed, the node dropped its next try in that time. The next one came with a tick, up to 30 seconds later. The node now offers the `WebRTC` session again when the wait of the failed round ends.
