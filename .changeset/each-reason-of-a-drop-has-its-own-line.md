---
default: patch
---

# Each reason of a dropped cell has its own line in the log

The multihop forwarder counts the cells that it drops for each reason. It logs the first drop of a reason and each 256th drop of that reason. The field `count` of the line is the count of that reason, and it takes the place of `total`. The text of each line is "multihop forwarder dropping cells", in place of "multihop forwarder refusing cells" and "multihop transport dropping packets".
