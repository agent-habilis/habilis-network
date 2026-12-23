---
default: patch
---

# A node on the relay asks each member for a link

A node that lost every link asks one member for a place, and that member makes room if it must. The node picked only a member with a proven direct path, also when the relay can carry the messages. If each member was reached through the relay, the node asked nobody, and it waited up to 15 s longer for its first link. The node now asks a member with no direct path too when the relay can carry the messages. That member can be gone, as a member with a direct path can be too. The node asks for the next place only after 5 minutes, and it asks its members for a normal link on each heal tick in that time.
