---
default: patch
---

# A message body is checked by its bytes

The check for control characters reads the body 8 bytes at a time and decodes no character. It takes
about 20 ms for 63 MiB in wasm, where it took about 65 ms. The same bodies are refused.
