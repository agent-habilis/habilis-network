---
default: major
---

# Observer members, and every open path of a link

A node can join as an observer: it carries the mesh as any member does, sends
and answers directed requests, and writes nothing in the application. The other
members name it as an observer in their roster. A link of the topology snapshot
names the author key of its peer, every path kind that is open to it, and the
round trip.

Breaking: `MeshSender::broadcast` now returns `Result<(), SendError>`, and it
fails with `SendError::Observer` for an observer.
