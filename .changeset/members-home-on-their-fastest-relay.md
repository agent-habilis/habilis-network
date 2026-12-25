---
default: minor
---

# A member uses the relay that is the fastest for it

A member timed no relay: it took the first one of the list that answered, so nearly every member was on one relay. It now times a relay connection to each relay of the list before it connects to one, and takes the fastest one that accepts it. A full relay refuses the connection, so a member does not pick it. A direct relay comes before one behind a tunnel, and another relay than the first one is taken only when it is clearly faster.

An endpoint gets its relay at the same time as before when the process already measured the list, and about 1 s later when it did not. With the first relay down, it no longer waits 10 s on it, and a kept choice whose relay refuses a probe, or leaves it unanswered for 2 s, is not waited for either: the process measures again.

An endpoint leaves its relay for a faster one only if it is a member of a mesh, whose peers learn the new address. Every other endpoint keeps its relay until that relay fails, so that a ticket or a stream hash stays true: `build_peer_endpoint`, `build_peer_webrtc`, stream nodes, blob servers and injected endpoints. `TransportHandles` has a new field, `home: HomePolicy`, and an injected endpoint that serves a mesh member can set it to `FollowFastest`.

One process measures a list once, and its endpoints share the result for 5 minutes. An endpoint measures again when its relay fails, and a member of a mesh every 5 minutes (plus or minus a fifth, so that members do not measure together), so it takes a relay that came back and leaves one that got slow. It does not leave a relay that still holds it because a probe of it got no answer. The first measurement after a failure starts 0 to 2 s after the 2 failed reads. While the measurements move nothing, the waits between them are 40, 80, 120, 120 s and so on, each plus or minus a fifth. A measurement that hangs ends after 30 s. It has no return rounds. The periodic measurement waits for every relay, so a slow one is left too. On a macOS machine that slept, a result can count as fresh for up to 5 minutes of awake time.

The rendezvous does not change: it stays on the first relay of the list that answers, so a joiner finds the mesh by the mesh id alone. The address of a member names its relay, so members on different relays reach each other.
