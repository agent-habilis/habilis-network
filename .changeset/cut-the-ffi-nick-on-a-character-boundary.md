---
default: patch
---

# Cut the FFI nick field on a character boundary

`HabilisNetworkMsg::nick` holds 63 bytes at most. A longer nickname was cut inside a character, so the C caller got text that was not valid UTF-8. The cut is now at the last character boundary at or before byte 63.
