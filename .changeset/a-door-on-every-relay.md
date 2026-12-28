---
default: patch
---

# A joiner links at once when the first relay of the list is full, stopped or out of its reach

A joiner that the first relay refused, or could not reach, took the next relay, found nobody there and claimed the rendezvous: two groups, joined after a minute or more. The holder of the beacon now keeps a small endpoint, a door, on every relay of the list. A new member knocks on all of them at once, and the holder dials it back. In the tests on local relays the join went from 35 to 65 s to under 1 s, with 1 group all the way.

A holder at its connection ceiling says so in the answer of its door, and the joiner that waits there reads the join reason `holder_full`, not `no_path`. That is a report up to 60 s old, so a reason that stays is still worth a look at the firewall and NAT.

A holder pays 1 idle relay connection for each relay of the list. A holder with no doors is joined as before. A mesh with a single relay, with no relay, or on the loopback ports is unchanged.
