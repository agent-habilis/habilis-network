use iroh_gossip::{Error as ApiError, Event};

/// What the topic yields: the item of `GossipReceiver::next()`.
pub(crate) type TopicItem = Result<Event, ApiError>;
