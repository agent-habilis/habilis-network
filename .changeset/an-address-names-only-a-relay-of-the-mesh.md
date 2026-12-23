---
default: patch
---

# An address of a member names only a relay of the mesh

The id of a mesh sets its relay ladder: the default one, or the URLs of a custom one. An address of a member now names only a relay of that ladder. A relay that the ladder does not hold is left out, and the other addresses of the member stay.

The default ladder is not on the wire, so the releases that share a mesh must agree on it. A new rung is added at the end of the default ladder first, and a later release can move it up.
