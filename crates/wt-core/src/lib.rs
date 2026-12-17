//! Sans-IO WebTorrent tracker core: the peers / swarms bookkeeping and offer routing of
//! wt-tracker's `FastTracker`, as a single-threaded [`Shard`].

mod key;
mod request;
mod shard;

pub use key::{Key, MAX_KEY_LEN};
pub use request::{
    AnnounceEvent, ConnId, Groups, MAX_GROUP_LEVELS, NO_GROUPS, NullOutbox, Outbox, Request,
    TrackerError,
};
pub use shard::{
    FILL, OFFER_COUNTERS, OfferSelection, PeerGroupSettings, RANDOM_SHARE, Settings, Shard,
    SwarmStats,
};
