---
default: patch
---

# A pair that offers at one time has one round

When 2 nodes offer each other a `WebRTC` session at the same time, the offer of the lower id wins. The node with the higher id now reads that from a close code of its own (`signal-crossed`), waits for the offer that won, and takes its session. An offer takes the place of another round only when it is admitted, so a refused offer ends no round. 2 stream nodes that open a stream of each other at one time both get their data channel.
