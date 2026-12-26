# habilis-network-browser-tokio

The part of Tokio that works in a browser: `sync`, `select!`, `join!`, `try_join!` and `pin!`.

A browser has no Tokio runtime. `tokio::spawn`, `tokio::task` and `tokio::time` compile for wasm32 and
panic there. A crate that builds for wasm32 depends on `tokio` only off wasm32. On wasm32 it depends on
this crate and gives it the name `tokio`, so a path that is not here does not compile:

```rust,ignore
#[cfg(target_arch = "wasm32")]
extern crate habilis_network_browser_tokio as tokio;
```

For a task or a clock in a browser, use `n0_future`. Add a part here only if browser code needs it and it
works in a browser, and give the reason in the crate.
