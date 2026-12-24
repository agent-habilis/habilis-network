---
default: patch
---

# A frame from before a node joined does not give a nickname to its sender

A node that joined after a member left could give the nickname of that member to its old session.

Now a frame from before the join of a node binds no nickname. A live member with a slow clock still binds its name, after 3 frames at the pace of the clock of the node.

Until that bind, the name of a live member is not protected at the new node, for at most about 60 s. Messages to the member arrive in that time.

A limit stays: the time of a frame comes from the clock of its sender, and the rule accepts a clock that is ahead by up to 1 hour.
