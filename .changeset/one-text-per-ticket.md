---
default: patch
---

# A blob ticket and a stream hash each have one text

`BlobTicket::decode` and `StreamHash::decode` read the address inside them as free JSON, so the same ticket or hash with its address spaced out, its keys in another order, or a key the reader ignores decoded too, and wrote back a different text. Both now refuse an address that is not the exact JSON their encoder writes. Encoding is unchanged, so every ticket and hash this library wrote still decodes.
