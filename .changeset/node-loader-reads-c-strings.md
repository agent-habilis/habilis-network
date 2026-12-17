---
default: patch
---

# The Node loader of habilis-network-ffi reads C strings

On Node, `habilis-network-ffi` read every C string from the library (the mesh id, name and nickname, the version, the last error) with `koffi.decode(pointer, 'char *')`, which reads a pointer stored at the string's address and follows it. Every `create` and `join` on Node ended the process with an access violation (SIGSEGV on macOS). It now reads the NUL-terminated string at the address with `koffi.decode(pointer, 'char', -1)`. Bun and Deno are not affected. Fixes #43.
