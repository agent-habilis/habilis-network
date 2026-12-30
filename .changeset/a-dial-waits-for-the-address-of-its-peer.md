---
default: patch
---

# A dial waits for the address of its peer

A dial or a send to a peer whose address is not known waits for the address, 3 s at most when the endpoint has no other lookup. When the address comes, the same dial goes on.
