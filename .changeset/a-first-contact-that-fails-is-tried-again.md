---
default: patch
---

# A first contact that fails is tried again after 1 second

After the first contact with a member, a node leaves the member alone for 10 seconds. When the WebRTC round of that contact failed, the node dropped its next try in that time. The next one came with a tick, up to 30 seconds later. The node now offers the WebRTC session again after the wait of the failed round, which starts at 1 second. After a fault of 5 seconds, a pair on 1 host linked after 1.5 seconds, before after 24 seconds. This has a price for a longer fault. The waits now grow from the first contact and are thus at their longest step sooner, so a pair can wait up to 15 seconds after the end of the fault. After a fault of 60 seconds, the same pair linked after 15 seconds, before after 1 second. For the faults of 60 to 80 seconds together, the mean wait after the fault grows from 4.3 to 8.6 seconds. For all faults up to 80 seconds together, it falls from 12.0 to 6.9 seconds. These means are calculated from the measured offers.
