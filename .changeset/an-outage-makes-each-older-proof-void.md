---
default: patch
---

# An outage makes each older proof of a direct path void

After a sleep of the computer, or after a long time with no traffic, a node must not trust an old proof that it has a direct path to a member. The node forgot only the proofs of the members that it asked again at once. For the members that need a WebRTC session these are at most 4, and a member that was linked a moment before or that refused a link was not asked. The others kept the old proof. A directed message to such a member asked for no session, and it was refused on the relay. The node now forgets each old proof when it finds the outage. After a sleep it also forgets the wait after a new link, so that it asks each linked member again. The wait after a failed WebRTC round ends too, and so does the wait after a refused link: a node reads silence as a refusal, and in an outage each member is silent.
