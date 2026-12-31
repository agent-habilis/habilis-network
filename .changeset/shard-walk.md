---
default: patch
---

# The cut of a body into shards reads 8 bytes at a time

`split_body` takes about 26 ms for 63 MiB of plain text in wasm, where it took about 195 ms. The
shards are the same.
