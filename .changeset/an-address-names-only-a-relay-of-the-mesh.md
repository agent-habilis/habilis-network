---
default: major
---

# An address of a member names only a relay of the mesh

The id of a mesh sets its relay list: the default one, or the URLs of a custom one. An address of a member now names only a relay of that list. A relay that the list does not hold is left out, and the other addresses of the member stay.

The default list is not on the wire, so all nodes of a mesh must have the same one. A change of the default list is a breaking change.
