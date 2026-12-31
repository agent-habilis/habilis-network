---
default: patch
---

# A gossip link that a node dials carries nothing over the relay

On a mesh whose relay is for lookup only, the end that dialed a gossip link gave
it to the gossip layer at once, and gossip frames could cross the relay until the
link was closed 15 s later. The dial now waits for a direct path, as the end that
accepts does.
