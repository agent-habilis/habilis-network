---
default: minor
---

# A member uses the relay that is the fastest for it

A member timed no relay: it took the first one of the list that answered, so nearly every member was on one relay. It now times a relay connection to each relay of the list after the start, and moves to the fastest one that accepts it. A full relay refuses the connection, so a member does not pick it. A direct relay comes before one behind a tunnel, and the member moves only when the other relay is clearly faster.

One process measures a list once, and its endpoints share the result for 5 minutes. A member measures again when its relay fails, and every 5 minutes, so it takes a relay that came back and leaves one that got slow. It has no return rounds. On a macOS machine that slept, a result can count as fresh for up to 5 minutes of awake time.

The rendezvous does not change: it stays on the first relay of the list that answers, so a joiner finds the mesh by the mesh id alone. The address of a member names its relay, so members on different relays reach each other.
