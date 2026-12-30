---
default: patch
---

# A member that cannot start a round takes no place

A node with the multihop transport opens a limited number of `WebRTC` rounds between the underlay addresses at one time. A member whose offer cannot start now no longer takes one of these places, so another member gets it.
