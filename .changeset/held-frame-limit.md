---
default: patch
---

# A directed frame that never commits gives its place back

A receiver kept a place of its inbox for each frame that it held, until the sender committed or the
connection ended. A peer that went on opening streams and never committed kept its places, and 16
such connections filled the inbox, so every other peer was told that its frame was not taken. A held
frame now waits 20 seconds for its commit, and then its stream is reset.
