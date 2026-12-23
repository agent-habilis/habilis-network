# habilis-network-api

The TypeScript mesh API: the types both backends implement, and the
machinery they share.

This package is the contract, not a way to join a mesh. A backend package
re-exports everything here and adds `join` / `create`.

- Types: `Mesh`, `Peer`, `Message`, `MeshEvent`, `StateDoc`, `Lane`,
  `Reach`.
- Values: `openMesh`, `randomNick`, `randomTopic`, `Fanout`.
- The backend seam: `MeshBackend`, `BackendMsg`, `BackendSink`,
  `Opener`. A consumer never needs these; a third backend would.

## A page that unloads

Call `mesh.goodbye()` from a `pagehide` handler, in the same stack. It sends
the `Left` of the key before the page is gone. `leave()` waits on timers, and
a timer does not fire after `pagehide`.

```ts
window.addEventListener('pagehide', () => mesh.goodbye())
window.addEventListener('pageshow', (event) => {
  if (event.persisted) openNewMesh() // the old mesh is gone
})
```

- After `goodbye()` the mesh is closed. Each later call on it is refused,
  like after `leave()`. A second `goodbye()` and a `leave()` after it are
  safe.
- A page that comes back from the back/forward cache (`pageshow` with
  `persisted` true) has no mesh. Open a new one with `join()` or `create()`.
- Known limit: the `Left` is a race against the end of the page. The browser
  can end the page about 3 ms after `pagehide`, and the first packet needs
  about 3 ms to leave. In the reload tests of the e2e suite on an idle
  machine, about 8 in 100 reloads lost the `Left` this way. A page with a
  loaded connection loses it more often. When the `Left` is lost, the other
  peers drop the key when its alive timeout ends, 90 to 100 seconds after the
  last frame. Code that must not wait for this must not rely on `goodbye()`
  alone.

See [`../README.md`](../README.md) for the workspace rules, and
`src/index.ts` for the full export list.
