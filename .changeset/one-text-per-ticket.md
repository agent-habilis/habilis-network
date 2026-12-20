---
default: patch
---

# A blob ticket and a stream hash each have one text

`BlobTicket::decode` and `StreamHash::decode` read the address inside them as free JSON, so the same ticket or hash with its address spaced out, its keys in another order, or a key the reader ignores decoded too, and wrote back a different text. Both now refuse an address that is not the exact JSON their encoder writes.

The address encoder now writes each socket as a reader gets it back: the IPv6 flow label, which the text of a socket does not carry, is set to 0, so two sockets that differ only in it are written once. Every ticket and hash this library wrote still decodes, except one whose address held two sockets of the same IPv6 address and port with a flow label other than 0 on one of them: the encoder now writes such sockets once or in another order, so the old text is refused and the ticket or hash is made again. A flow label other than 0 is rare.
