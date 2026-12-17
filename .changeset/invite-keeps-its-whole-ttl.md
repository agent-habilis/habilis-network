---
default: patch
---

# An invite keeps its whole ttl

The expiry of an invite is the first whole second at least its ttl after the mint. It was the whole second of the mint plus the ttl in whole seconds, so an invite minted late in a second lost up to a second of its ttl, and a one-second invite could expire a millisecond after it was minted.
