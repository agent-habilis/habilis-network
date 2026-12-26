---
default: minor
---

# A joiner says why it has no link to a member

A node that joined by id, invite or topic and has no link to a member after 20 s now sends `NodeEvent::JoinStalled` with a `JoinStall` cause: `NoRelay`, `NoPath` or `NobodyAnswered`. It sends it again only when the cause changes, and never after the first link. The creator of a room, a loopback mesh and a directory mesh never send it. The JSON of the membership API has it as `{"kind":"join_stalled","cause":"no_relay","text":"…"}`, and `MeshEvent` of `habilis-network-api` has a `join_stalled` kind. When and how a node joins does not change.

`NodeEvent`, `MembershipEvent` and `JoinStall` are `#[non_exhaustive]`, so no Rust consumer breaks. A TypeScript consumer that matches every `MeshEvent` kind needs an arm for `join_stalled`.

The C ABI has no event channel, so a C caller does not get the event.
