---
default: major
---

# The address book of an endpoint has its own type

`net::address_book` gives a `net::AddressBook`, and the functions of the address book take it. Before a call to `net::add_peer_addr`, make the book with `net::address_book`.
