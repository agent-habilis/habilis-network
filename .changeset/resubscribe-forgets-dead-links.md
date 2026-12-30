---
default: patch
---

# A new gossip subscription forgets the links of the dead one

When a member lost its gossip subscription and made a new one, it kept each link of the old one. A link that went down in between stayed for ever, because the new subscription hears only of the neighbors that are live. The member then counted a peer that was gone and did not look for another one. A new subscription now starts with no link.
