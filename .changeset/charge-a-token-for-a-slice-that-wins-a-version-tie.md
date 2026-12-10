---
default: patch
---

# Charge a receive token for a slice frame that wins a version tie

A live slice frame with the version of the held slice and a lower content hash replaced the slice and took no token. One author could make each peer apply an unlimited number of writes for each second. Each live frame that replaces the held slice now takes one token. The answer to a digest pull stays free.
