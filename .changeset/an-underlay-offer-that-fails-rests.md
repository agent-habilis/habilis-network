---
default: patch
---

# The underlay waits after a WebRTC round that fails

A node with the multihop transport also opens WebRTC sessions between the underlay addresses of its members. The rounds of the underlay now use the same wait as the other rounds: 1 s after the first failure, and twice as long after each further one in a row, up to 15 s. A change of the network ends the wait. A member that waits no longer takes the place of a member that can start now.
