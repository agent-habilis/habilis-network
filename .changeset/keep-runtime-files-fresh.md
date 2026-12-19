---
default: patch
---

# A live daemon keeps its runtime files fresh, so that a cleaner of old temp files does not take them while the machine is awake

A refresh each 10 s and a walk of the chunk folder and the blob spool each
hour keep the times of the files new. After a sleep of the machine of 3 days
or more, the cleaner can run before the first walk, and it can then delete
chunk files and spool files (see the restore of deleted runtime files).
