---
default: patch
---

# A peer over multihop hears a leave

A leave closed the application and the multihop underlay at the same moment. The close of an application connection over multihop travels through the underlay, so it was dropped when the underlay closed first, and the peer waited for its close timer at its own leave: 9 to 13 s were seen. The underlay now closes after the application, or after 4 s when the application takes longer. The bound of a whole leave is unchanged, and so is a node without multihop.
