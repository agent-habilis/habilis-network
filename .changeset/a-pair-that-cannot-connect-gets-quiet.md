---
default: patch
---

# A pair that cannot connect gets quiet

After a WebRTC round that failed, a node offered again after 1 second, each time and with no end. A pair behind networks that never let a WebRTC session through thus made hundreds of rounds in 10 minutes. The wait now doubles after each failed round in a row, up to 15 seconds. A session starts the wait over, and so does another IP address of the node, or its first relay. Another address of the peer does so only during the longest wait: a peer that moves during a shorter one waits for the rest of it, 8 seconds at most. The growing wait has a price when a fault ends and no address changes. The next round then comes after 4 to 8 seconds in most cases, and after 15 seconds at most. Before, it came after 1 second. A browser is one such case: it names only its relay, so a change of its network leaves its address as it was.
