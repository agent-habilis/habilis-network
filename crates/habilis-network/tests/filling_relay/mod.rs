//! A local relay that can be full, for the tests of a relay that refuses new clients.

mod gate;

pub(crate) use gate::spawn_relay_that_fills;
