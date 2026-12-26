---
default: patch
---

# A browser tab takes a message sent to it alone without a panic

The acceptor of unicast frames spawned on Tokio's `JoinSet`, which panics in a browser. The first frame sent to a tab alone, a proof request about when the link comes up, stopped the tab's unicast plane: no directed message reached it, while broadcasts went on, so the tab looked connected. Native nodes are not changed.
