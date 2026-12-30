# habilis-network-iroh-webrtc-transport

An iroh custom transport that carries QUIC datagrams over a WebRTC data
channel, on the host and in the browser. One data channel per peer, one
QUIC datagram per SCTP message, no extra framing. The channel is
unreliable and unordered: QUIC above it owns loss recovery.

One crate, two backends behind features, neither on by default:

- `native` — str0m (sans-io) driven by tokio, with its own STUN gathering.
- `web` — the browser's `RTCPeerConnection` via web-sys.

The protocol half (the JSEP envelope, the transport id, the address
convention) is always compiled, so the two backends cannot drift.
Signaling rides the iroh relay: there is no signaling server. TURN is
refused; a peer that cannot pair directly falls back to the iroh relay.

Start with [`examples/chat-webrtc`](examples/chat-webrtc): a chat room a
browser tab and a terminal both join. See `src/lib.rs` for the API.

## Keep the endpoint in a wasm app

Keep the object that owns the `Endpoint` reachable from JavaScript for as long as its connections
are in use. A `Connection` does not keep its endpoint alive. When no code can reach the owner,
`WebKit` can collect it, and its `wasm-bindgen` finalizer drops the endpoint without `close()`.
The connections of that endpoint then stop, and may never report a close.

## A hidden tab

A browser can stop a page that is out of view, and its connection is then lost. A `WKWebView` test
page stopped about 244 s after it was hidden, and Chrome ran on for the 5 min of the test. The
transport adds no keep-alive: connect again when the page runs again. The measurements are in
[`examples/hidden-tab`](examples/hidden-tab/README.md).

## Building for wasm on macOS

`ring`'s C core does not compile for wasm32 with Apple clang. Use
Homebrew LLVM:

```bash
CC=/opt/homebrew/opt/llvm/bin/clang \
CC_wasm32_unknown_unknown=/opt/homebrew/opt/llvm/bin/clang \
AR=/opt/homebrew/opt/llvm/bin/llvm-ar \
cargo check -p habilis-network-iroh-webrtc-transport --features web --target wasm32-unknown-unknown
```
