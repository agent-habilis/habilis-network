---
default: patch
---

# One member takes over a lost beacon, not two

When the holder of a public rendezvous left, two members could claim it in the same instant, or one could claim it while the last holder was still closing. The relay then served only one of the two. Now the members take turns by endpoint id, a new holder ends the claims of the others, and a refused dial no longer counts as a free rendezvous. A member also acts on the answer of its probe at once, and no longer 3 s later. A takeover can come up to 8 s later when the members with the lowest ids cannot claim.
