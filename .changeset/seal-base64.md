---
default: major
---

# Sealed bodies are Base64, not Base58

Seal and open took time with the square of the length of the body, because the sealed bytes were
Base58: about 2 minutes for a directed body of 200 KB, on the 1 thread of a daemon. The fields of a
directed envelope and the `d` of a sealed `state` or `meta` body are now URL-safe Base64 with no
padding, and the envelope version is `x25519-chacha20poly1305/2`. `seal_error::base58_bound` is gone:
`base64url::encoded_len` gives the length of a text. A build of the old version and one of this version
do not read the sealed bodies of each other: update all members of a mesh.
