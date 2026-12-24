---
default: major
---

# An address of a member names only a relay of the mesh

The id of a mesh sets its relay ladder: the default one, or the URLs of a custom one. An address of a member now names only a relay of that ladder. A relay that the ladder does not hold is left out, and the other addresses of the member stay.

The default ladder is not on the wire, so all nodes of a mesh must have the same one. A change of the default ladder is a breaking change.
