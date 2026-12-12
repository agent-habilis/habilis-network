---
default: patch
---

# A multihop writer that retires keeps the health of its successor

A writer of the multihop underlay dropped its entry, and then the health of its hop, in two steps. A successor that started between the two steps lost its health entry. Such a hop was stuck at its first refusal, with no wait for a direct path, and it was still advertised as a link. The two steps are now one step under the lock of the writers, for the writer that retires and for the writer that starts.
