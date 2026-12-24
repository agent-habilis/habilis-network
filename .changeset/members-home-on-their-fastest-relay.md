---
default: minor
---

# A member uses the relay that is the fastest for it

A member timed no relay: it took the first one of the ladder that answered, so nearly every member was on one relay. It now times a relay connection to each relay of the ladder after the start, and moves to the fastest one that accepts it. A full relay refuses the connection, so a member does not pick it. A direct relay comes before one behind a tunnel, and the member moves only when the other relay is clearly faster.

The rendezvous does not change: it stays on the first relay of the ladder that answers, so a joiner finds the mesh by the mesh id alone. The address of a member names its relay, so members on different relays reach each other.
