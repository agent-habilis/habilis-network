## 0.6.1 (2026-12-05)

### Features

#### Add automated tag and GitHub Release workflow

Releases are now declared by markdown change files under `.changeset/` and cut automatically on merge to `main` via `knope`, bumping the workspace version, updating `CHANGELOG.md` and all workspace/example `Cargo.lock` files, and creating the `v<version>` tag and GitHub Release.
