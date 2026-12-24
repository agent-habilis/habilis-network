---
default: major
---

# The relay ladder is now the relay list

A member picks the fastest relay for itself, so the relays are a list and not a ladder. The wire format and the behavior do not change with the names.

| Old | New |
|---|---|
| `RENDEZVOUS_RELAY_LADDER` | `DEFAULT_RELAY_LIST` |
| `DefaultRung`, `RungPath` | `DefaultRelay`, `RelayPath` |
| `RelayLadder`, `RelayLadderError` | `RelayList`, `RelayListError` |
| `net::relay_ladder`, `net::probe_ladder` | `net::relay_list`, `net::probe_relay_list` |

The error texts about a custom list say "relay list" where they said "relay ladder".
