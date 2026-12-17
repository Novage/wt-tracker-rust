use std::fmt;

use crate::Key;

/// Opaque connection handle supplied by the I/O layer. One connection may carry many peer_ids.
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Debug)]
pub struct ConnId(pub u64);

/// Most group levels a connection can have (spec §5.2, peer groups).
pub const MAX_GROUP_LEVELS: usize = 8;

/// A connection's peer groups: one opaque id per level, finest level first; `0` = not in a
/// group at that level. Only used when [`crate::Settings::peer_groups`] is set.
pub type Groups = [u32; MAX_GROUP_LEVELS];

/// No groups (peer groups off, or a connection without any).
pub const NO_GROUPS: Groups = [0; MAX_GROUP_LEVELS];

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum AnnounceEvent {
    /// No `event` field (or `"paused"` / `"update"`): a periodic re-announce.
    None,
    Started,
    Completed,
}

/// A request already decoded from the wire. `O` is the opaque offer/answer payload; the core
/// never inspects it, only hands it back through [`Outbox`].
///
/// Mapping from the JSON protocol (done by the protocol layer):
/// - `action: "announce"`, `event` absent / `"paused"` / `"update"`, `answer` present →
///   [`Request::Answer`]
/// - `action: "announce"`, `event` absent / `"paused"` / `"update"` / `"started"` /
///   `"completed"` → [`Request::Announce`]
/// - `action: "announce"`, `event: "stopped"` → [`Request::Stop`]
/// - `action: "scrape"` → [`Request::Scrape`]
#[derive(Clone, Copy, Debug)]
pub enum Request<'a, O> {
    Announce {
        info_hash: &'a [u8],
        peer_id: &'a [u8],
        event: AnnounceEvent,
        /// `left == 0`: the peer has the whole content.
        left_zero: bool,
        /// `None` when `numwant` is missing or not an integer: no offers are sent.
        numwant: Option<u32>,
        offers: Option<&'a [O]>,
        /// The announcing connection's groups; taken when the peer is created.
        groups: &'a Groups,
    },
    /// Delivered only if `info_hash` names a swarm, the sender `peer_id` is a peer of the
    /// requesting connection in it, and `to_peer_id` is in it too; otherwise dropped
    /// ([`Outbox::answer_dropped`], spec §5.3).
    Answer {
        info_hash: &'a [u8],
        peer_id: &'a [u8],
        to_peer_id: &'a [u8],
        answer: &'a O,
    },
    Stop {
        info_hash: &'a [u8],
        peer_id: &'a [u8],
    },
    Scrape {
        info_hashes: &'a [&'a [u8]],
    },
}

/// Receives everything the shard wants to send. Called synchronously while a request is
/// processed; borrowed arguments must be copied/serialized before returning.
#[allow(unused_variables)]
pub trait Outbox<O> {
    fn announce_reply(
        &mut self,
        to: ConnId,
        info_hash: &Key,
        interval: u32,
        complete: u32,
        incomplete: u32,
    ) {
    }

    fn offer(&mut self, to: ConnId, from_peer_id: &Key, info_hash: &Key, offer: &O) {}

    fn answer(&mut self, to: ConnId, answer: &O) {}

    /// An answer was not delivered (spec §5.3): unknown swarm or peer, a sender of another
    /// connection, or a sender or target outside the swarm.
    fn answer_dropped(&mut self) {}

    fn scrape_entry(
        &mut self,
        to: ConnId,
        info_hash: &[u8],
        complete: u32,
        incomplete: u32,
        downloaded: u32,
    ) {
    }

    /// Ends a scrape reply; sent even when there were no entries.
    fn scrape_end(&mut self, to: ConnId) {}

    /// A peer was removed (disconnect, stop of its last swarm, expiry, or connection change).
    fn peer_removed(&mut self, peer_id: &Key, conn: ConnId) {}
}

/// An [`Outbox`] that drops everything.
pub struct NullOutbox;

impl<O> Outbox<O> for NullOutbox {}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum TrackerError {
    /// `info_hash` or `peer_id` is longer than [`crate::MAX_KEY_LEN`].
    KeyTooLong,
}

impl fmt::Display for TrackerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::KeyTooLong => "info_hash or peer_id is too long",
        })
    }
}

impl std::error::Error for TrackerError {}
