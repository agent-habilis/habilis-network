//! A path as the tests of the selector rules give it: iroh builds its own only inside itself.

use std::time::Duration;

use iroh::endpoint::transports::FourTuple;

use crate::Candidate;

pub(crate) struct TestPath<'tuple> {
    pub(crate) tuple: &'tuple FourTuple,
    pub(crate) rtt: Option<Duration>,
}

impl Candidate for TestPath<'_> {
    fn network_path(&self) -> &FourTuple {
        self.tuple
    }

    fn rtt(&self) -> Option<Duration> {
        self.rtt
    }
}
