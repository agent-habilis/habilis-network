---
default: major
---

# Bind the multihop underlay id to its origin with a signature of the underlay key

A member could sign the underlay id of another member into its own link vector, and `app_id_of` then gave either origin. A link vector now carries a second signature, `usig`, made by the underlay key over the origin, the `seq` and the underlay id. A vector without a valid one is refused. This breaks the wire form of the link vector: a node of an older version sends vectors that this version refuses.
