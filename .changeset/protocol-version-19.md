---
default: major
---

# Protocol version 19.0

The protocol version of a message is now `19.0`. This release changes 2 wire forms: a link vector carries the signature `usig` of the underlay key, and a sealed body carries its bytes as Base64. A node of another version gets the error `unsupported protocol version`, which names the version, in the place of a frame that does not verify or a body that does not open.
