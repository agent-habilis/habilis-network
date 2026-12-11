## 0.7.0 (2026-12-11)

### Breaking Changes

#### Remove the gossip transport

Multihop reaches a peer with no direct path, at a lower cost to the mesh than frames that every member of the gossip topic carries. The `gossip` transport, its crate and its rung are gone, and a mesh id that has the gossip bit set is now refused as an unknown transport.

## 0.6.1 (2026-12-05)

### Features

#### Add automated tag and GitHub Release workflow

Releases are now declared by markdown change files under `.changeset/` and cut automatically on merge to `main` via `knope`, bumping the workspace version, updating `CHANGELOG.md` and all workspace/example `Cargo.lock` files, and creating the `v<version>` tag and GitHub Release.
