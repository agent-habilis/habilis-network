---
default: patch
---

# Remove dependencies that no code uses

18 dependency entries that no source file of their crate names are removed: `web-time`, `argon2`, `chacha20poly1305`, `insta` and `divan` from `habilis-network`; `anyhow` from `habilis-network-chunks`, `-stream`, `-wasm` and `-bench-wasm`; `chacha20poly1305`, `proptest` and `insta` from `habilis-network-doc`; `serde_json`, `anyhow`, `proptest` and `insta` from `habilis-network-logging`; `tracing` from `habilis-network-stream`; and `n0-error` from the tests of `habilis-network-iroh-webrtc-transport`. `Cargo.lock` drops 5 packages that only `divan` pulled in. No code changes.
