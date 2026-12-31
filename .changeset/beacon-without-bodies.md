---
default: patch
---

The beacon no longer gets or forwards message bodies: it only introduces the members to each other. A member that only hosted it could be pruned by a joiner, which left `has_room` true while frames to a slow joiner dropped. A node with a link to the beacon alone now reaches nobody.
