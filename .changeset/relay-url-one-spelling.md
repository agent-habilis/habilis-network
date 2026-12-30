---
default: patch
---

# A token with a relay URL in another spelling is refused

A blob ticket or a stream hash with a custom relay had more than 1 text: `https://relay.example` and `https://relay.example/` decoded to the same ticket. Such a token is now refused: only the text that a writer makes decodes, as for a mesh id. No released writer makes another text.
