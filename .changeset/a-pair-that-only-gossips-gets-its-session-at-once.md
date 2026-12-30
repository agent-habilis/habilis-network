---
default: patch
---

# A pair that only gossips gets its session when its last direct path goes

This applies to a mesh whose relay is lookup only. Two members that send each other no directed message have only a gossip link. Each connection now reports when it takes a direct path, when it leaves one, and when it got none in its first 5 s. When the last direct path of the pair goes, the pair is offered a WebRTC session at once, without a wait for the alive tick. The same is true when all the connections of the pair close and the next one comes up on the relay. There is 1 offer for each loss.
