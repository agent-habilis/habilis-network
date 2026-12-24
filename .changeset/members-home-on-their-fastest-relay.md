---
default: minor
---

# A member uses the relay that is the fastest for it

A member timed no relay: it took the first one of the list that answered, so nearly every member was on one relay. It now times a relay connection to each relay of the list after the start, and moves to the fastest one that accepts it. A full relay refuses the connection, so a member does not pick it. A direct relay comes before one behind a tunnel, and the member moves only when the other relay is clearly faster.

One process measures a list once, and its endpoints share the result for 5 minutes. A member measures again when its relay fails, and every 5 minutes (plus or minus a fifth, so that members do not measure together), so it takes a relay that came back and leaves one that got slow. It does not leave a relay that still holds it because a probe of it got no answer. While it has no relay, the wait between 2 measurements doubles from 20 s up to 5 minutes. It has no return rounds. A probe stops 1 s after the first answer, so a relay that holds the member but is more than 1 s slower than the fastest one is left only when it fails. On a macOS machine that slept, a result can count as fresh for up to 5 minutes of awake time.

The rendezvous does not change: it stays on the first relay of the list that answers, so a joiner finds the mesh by the mesh id alone. The address of a member names its relay, so members on different relays reach each other.
