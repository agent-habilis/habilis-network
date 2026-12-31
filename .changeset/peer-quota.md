---
default: patch
---

# The bound of held frames is of a peer, not of a connection

A receiver bounded the frames that it held for each connection, so 1 endpoint with 16 connections
filled the inbox alone, and every other peer was told that its frame was not taken. The frames of all
connections of a peer now share 64 places, and a frame over that waits for one.
