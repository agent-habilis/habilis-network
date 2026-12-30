---
default: patch
---

# Messages through a third member arrive again after a path fault

A node could stop taking the cells of a neighbor while the neighbor saw a direct path and kept sending. Messages through a third member were then lost for the life of that connection. After at least 5 s of refused cells the node now closes such a connection, and the neighbor opens a new one, which gives the messages another chance to arrive. There is no new wire, so members of different releases still understand each other. The repair is on the side that receives.
