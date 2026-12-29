---
default: patch
---

# Members take turns to take over a lost beacon, so two of them seldom claim it together

When the holder of a public rendezvous left, two members could claim it in the same instant, or one could claim it while the last holder was still closing. The relay then served only one of the two. Now the members take turns by endpoint id, a new holder ends the claims of the others, and one refused dial no longer counts as a free rendezvous: only refusals for 5 s do. Two members that do not know each other can still claim together, and the later contest leaves one. A member also acts on the answer of its probe at once, and no longer 3 s later. A takeover can come up to 8 s later when the members with the lowest ids cannot claim.
