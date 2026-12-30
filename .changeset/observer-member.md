---
default: minor
---

# Observer members, and every open path of a link

A node can join as an observer: it reads the mesh, sends and answers directed
requests, and writes nothing. No route goes through it, and the other members
name it as an observer in their roster. A link of the topology snapshot names
the author key of its peer, every path kind that is open to it, and the round
trip. An observer on a multihop mesh gives the link-state graph too.
