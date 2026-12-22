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
- Known limit: a page that unloads has one macrotask to send. On a page with
  a loaded connection the `Left` can miss it. The other peers then drop the
  key when its alive timeout ends, 90 to 100 seconds after the last frame.
  An idle page sends the `Left` every time.

See [`../README.md`](../README.md) for the workspace rules, and
`src/index.ts` for the full export list.
