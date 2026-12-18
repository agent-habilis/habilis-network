---
default: patch
---

# Two bugs found by the golden vectors: an unjoinable mesh id, and two texts for one identity proof

`Mesh::try_new` and `Mesh::for_topic` built a mesh from a config that `validate` refuses (mDNS on, the relay lookup off, the relay carrying payload), and its id did not parse back: both refuse such a config now. `IdentityProof::decode` read `+5`, `05` and `005` as the run 5, and capitals in the key or the signature: one proof had several texts, and decode now gives the proof only when the text is the one that encode makes of it.
