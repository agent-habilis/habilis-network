---
default: major
---

# The FFI nick field holds each valid nickname whole

`habilis_network_msg.nick` had 64 bytes, and a longer nickname was cut. The cut name was valid UTF-8 and read as a complete name, so a reply with `habilis_network_msg_send(meta.nick, ...)` could reach another member whose nickname was that prefix. The field now has 129 bytes: a nickname has 32 characters at most, of 4 bytes at most each, and the NUL. This breaks the C ABI: `habilis_network_msg` has 208 bytes, with `key` at offset 129, `directed` at 196 and `len` at 200. Rebuild each caller with the new header.
