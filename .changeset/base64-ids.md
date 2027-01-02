---
default: major
---

# Ids and tickets are URL-safe Base64, not Base58

A mesh id, an invite, a blob ticket, a stream hash and the seal key of a `PeerInfo` are written in
the URL-safe Base64 alphabet with no padding. The checksum stays. An id or a ticket starts with `A`,
so a command line never reads it as a flag. A Base58 id is not read: make a new one. The text of a
mesh id is signed in each message and invite, so the wire version is `19.0`: a member of another
version says "unsupported protocol version".
The `base58check` module is `base64check`, and `Base58Error` is `Base64Error`.
