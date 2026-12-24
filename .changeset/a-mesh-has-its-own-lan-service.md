---
default: major
---

# A mesh has its own mDNS service

In an mDNS service the nodes answer for each other. A mesh now has its own service, and its name follows from the topic of the mesh. The member, its underlay, the beacon and the probes of the beacon speak in that service only. The endpoints that belong to no mesh, as a blob server and a stream node, share the service `hn1-no-mesh`.

The mesh opens the service on the endpoint of its member, and closes it when the member leaves. The lookups of the mesh decide if its member speaks on the LAN. For an injected endpoint, the mDNS switch of the lookups that it is bound with has no effect: the endpoint is a member on the LAN in each of its meshes with mDNS. Before its first mesh, and after its last one, it speaks in no mDNS service.

A node of an earlier release speaks in the service that every iroh node shares. It and a node of this release do not find each other through mDNS.

The type `runtime::MdnsHandle` is gone: a mesh opens the service itself.
