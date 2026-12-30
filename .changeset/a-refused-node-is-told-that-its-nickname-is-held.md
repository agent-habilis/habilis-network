---
default: patch
---

# A node that peers refuse is told that its nickname is held

A nickname belongs to one member. Peers dropped the frames of a second member under that nickname and did not say it, so its messages reached nobody and it did not know why.

Now each peer that refuses the member tells it, and the node raises `NodeEvent::NicknameHeld`. `EventLoopState::name_refusal` gives the number of peers that refuse it at that moment. The second node is told at once. The node that holds the name is told when the two nodes have a gossip link. Its messages arrive as before. A peer that runs an older version does not say it, so a node in such a mesh is not told, as before.
