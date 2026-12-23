---
default: patch
---

# A member whose WebRTC round failed is offered a session again soon

A node marked a member as "in progress" when it offered a WebRTC session. If the round failed, nothing removed the mark, and the mark hid the member from the passes that offer again. The pair then waited for the next alive tick, up to 30 s, or longer if no message was sent. The mark is now used only for a probe of an IP path, which always ends, and the result of an older probe does not change the mark of a new one. The price: while a path stays down, the pair makes a few more offers than before. The wait between them grows to 15 s, as after each failed round.
