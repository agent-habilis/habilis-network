---
default: patch
---

# A node with more members than free connections probes each member in turn

A node that uses the relay for lookup only probes the direct path of each member that it has no link to. It started 1 probe for each member, but it can open only as many connections as it has free places (16 by default). Each probe above that number ended at once and marked its member as "relay only", with no measurement. The probes also went in the order of the endpoint ids, so all nodes of a mesh dialed the same members, and members that were gone could keep the others from a probe.

A probe now takes its place before it starts. A member that gets no place is not marked. A later pass asks it before the members that a probe found relay only. Each pass starts at a random member.
