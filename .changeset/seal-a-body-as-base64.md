---
default: major
---

# Seal a body as Base64, in a time in proportion to its length

A sealed body carried its bytes as Base58 text, and Base58 costs the square of the length: a body of 64 KiB took 4.2 s to seal and 1.4 s to open, and a body of 128 KiB took 17 s and 5.6 s, on the event loop. The sealed bytes are now standard Base64 text with padding, in the envelope of a directed body (`epk`, `n`, `ct`) and in the mesh-key envelope (`d`). A body of 128 KiB now seals in 0.4 ms. A sealed text above `MAX_SEALED_BODY_BYTES` is refused by its length, before the decode. This breaks the wire form of each sealed body: a node of an older version does not open a body that this version seals, and this version does not open a body of an older version. The length bounds `sealed_to_body_len_bound` and `sealed_body_len_bound` are now the exact lengths. `seal_error` has 3 new functions: `sealed_text`, `sealed_text_len` and `sealed_bytes`.
