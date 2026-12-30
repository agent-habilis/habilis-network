---
default: patch
---

# Each member gets its turn for a WebRTC session

A node starts a limited number of WebRTC rounds at the same time, for the direct sessions and for the sessions between the underlay addresses of its members. It now offers to the member whose last round ended first, and a member that it never tried goes before each other one. So a member waits for one turn of the others at most, whatever its platform and its id. The price: where the rounds end fast, a member whose first round failed can wait some seconds longer than before, because it waits for the full turn of the others.
