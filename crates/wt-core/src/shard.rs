use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::hash::BuildHasher;

use foldhash::fast::RandomState;
use hashbrown::HashTable;
use slab::Slab;
use smallvec::SmallVec;

use crate::{AnnounceEvent, ConnId, Groups, Key, MAX_GROUP_LEVELS, Outbox, Request, TrackerError};

/// How receivers are chosen when the swarm has more peers than offers to send.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum OfferSelection {
    /// Contiguous window from a random start index; one random number per announce (same as
    /// the JS tracker). Neighbouring swarm entries (peers that joined at similar times) tend to
    /// receive offers together.
    RandomWindow,
    /// Contiguous window from a per-swarm cursor that continues where the previous announce
    /// stopped. No RNG; spreads incoming offers evenly over the swarm.
    RoundRobin,
    /// Uniformly random set of distinct peers (Floyd's algorithm): one random number per offer.
    /// The default.
    RandomSample,
}

/// Peer groups (spec §5.2): offers go first to peers in the announcer's own groups, finest
/// level first, with a share sent to uniformly random others.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct PeerGroupSettings {
    /// Group levels in use, `1..=MAX_GROUP_LEVELS`; ids at higher levels are ignored.
    pub levels: u8,
    /// Share of each announce's offers sent to uniformly random others, in permille
    /// (`0..=1000`; the fractional offer is sent with that probability).
    pub random_permille: u16,
}

/// Length of [`Shard::offer_counters`]: one counter per group level, then the random share,
/// then the fill.
pub const OFFER_COUNTERS: usize = MAX_GROUP_LEVELS + 2;
/// Index of the random share in [`Shard::offer_counters`].
pub const RANDOM_SHARE: usize = MAX_GROUP_LEVELS;
/// Index of the fill in [`Shard::offer_counters`].
pub const FILL: usize = MAX_GROUP_LEVELS + 1;

/// A swarm gets group buckets when it reaches this many members...
const BUCKETS_FROM: usize = 128;
/// ...and loses them below this many; smaller swarms scan their slot groups.
const BUCKETS_BELOW: usize = 64;
/// Candidate sets up to this size are filtered linearly; larger ones are sampled.
const LINEAR_PICK: usize = 16;
/// `Level::bpos` of a member without a group at that level.
const NOT_BUCKETED: u32 = u32::MAX;

#[derive(Clone, Copy, Debug)]
pub struct Settings {
    /// Maximum number of offers forwarded per announce.
    pub max_offers: u32,
    /// Announce interval in seconds sent to clients; memberships idle for more than twice
    /// this are removed by [`Shard::expire`].
    pub announce_interval: u32,
    pub offer_selection: OfferSelection,
    /// `Some`: peer groups replace `offer_selection` when a swarm has more peers than offers.
    pub peer_groups: Option<PeerGroupSettings>,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            max_offers: 20,
            announce_interval: 20,
            offer_selection: OfferSelection::RandomSample,
            peer_groups: None,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct SwarmStats {
    pub peers: u32,
    pub complete: u32,
}

impl SwarmStats {
    pub fn incomplete(&self) -> u32 {
        self.peers - self.complete
    }
}

type Idx = u32;

/// Swarm member entry. Holds the receiver's connection so offer fan-out reads only this array.
#[derive(Clone, Copy)]
struct Slot {
    conn: ConnId,
    member: Idx,
}

struct Swarm {
    slots: Vec<Slot>,
    completed: u32,
    cursor: u32,
    info_hash: Key,
    /// Peer groups only (`None` while off): boxed, so that `Swarm` grows by one pointer only.
    groups: Option<Box<SwarmGroups>>,
}

/// A swarm's peer group state.
#[derive(Default)]
struct SwarmGroups {
    /// The group ids of each slot, `levels` per slot, in slot order.
    slots: Vec<u32>,
    /// The slots per group, for swarms of `BUCKETS_FROM` members or more.
    buckets: Option<Buckets>,
}

/// One group level of a swarm's buckets.
struct Level {
    /// Group id → positions in `Swarm::slots` of the members in that group (most groups of
    /// a swarm have one or two members: inline).
    map: HashMap<u32, SmallVec<[u32; 2]>, RandomState>,
    /// Per slot position: its index in its group's list (`NOT_BUCKETED`: group id 0).
    bpos: Vec<u32>,
}

/// A swarm's slots by group, per level. Kept in step with `Swarm::slots`: a push appends, and
/// a slot swap-remove is mirrored before it happens.
struct Buckets {
    levels: Vec<Level>,
}

impl Buckets {
    fn new(levels: usize) -> Self {
        Self {
            levels: (0..levels)
                .map(|_| Level {
                    map: HashMap::default(),
                    bpos: Vec::new(),
                })
                .collect(),
        }
    }

    /// Adds the slot at `pos` (the new last one) with `groups`.
    fn push(&mut self, pos: u32, groups: &[u32]) {
        for (level, &g) in self.levels.iter_mut().zip(groups) {
            if g == 0 {
                level.bpos.push(NOT_BUCKETED);
                continue;
            }
            let list = level.map.entry(g).or_default();
            level.bpos.push(list.len() as u32);
            list.push(pos);
        }
    }

    /// Mirrors `slots.swap_remove(pos)` before it: removes the slot at `pos`, and the last
    /// slot (`last`) takes position `pos`. `slot_groups`: the swarm's, still unchanged.
    fn swap_remove(&mut self, pos: usize, last: usize, slot_groups: &[u32]) {
        let levels = self.levels.len();
        for (l, level) in self.levels.iter_mut().enumerate() {
            let (removed, moved) = (
                slot_groups[pos * levels + l],
                slot_groups[last * levels + l],
            );
            if removed != 0 {
                let i = level.bpos[pos] as usize;
                let Entry::Occupied(mut list) = level.map.entry(removed) else {
                    unreachable!("bucketed slot");
                };
                list.get_mut().swap_remove(i);
                if let Some(&q) = list.get().get(i) {
                    level.bpos[q as usize] = i as u32;
                }
                if list.get().is_empty() {
                    list.remove();
                }
            }
            if last != pos && moved != 0 {
                let j = level.bpos[last] as usize;
                level.map.get_mut(&moved).expect("bucketed slot")[j] = pos as u32;
            }
            level.bpos.swap_remove(pos);
        }
    }
}

/// Adds up to `k` uniformly random candidates to `chosen`, other than `my_pos` and the
/// positions already chosen. The candidates are `at(0)..at(len)`.
fn pick(
    rng: &mut fastrand::Rng,
    len: usize,
    at: impl Fn(usize) -> u32,
    k: usize,
    my_pos: u32,
    chosen: &mut SmallVec<[u32; 32]>,
) {
    if k == 0 {
        return;
    }
    let taken = |p: u32, chosen: &SmallVec<[u32; 32]>| p == my_pos || chosen.contains(&p);
    if len <= LINEAR_PICK {
        // Partial Fisher-Yates over the free candidates.
        let mut free: SmallVec<[u32; LINEAR_PICK]> =
            (0..len).map(&at).filter(|&p| !taken(p, chosen)).collect();
        for i in 0..k.min(free.len()) {
            let j = rng.usize(i..free.len());
            free.swap(i, j);
            chosen.push(free[i]);
        }
        return;
    }
    // Rejection sampling: uniform over the free candidates; with the usual few offers most
    // draws hit a free one.
    let target = chosen.len() + k;
    let mut attempts = 8 * k + 32;
    while chosen.len() < target && attempts > 0 {
        attempts -= 1;
        let p = at(rng.usize(..len));
        if !taken(p, chosen) {
            chosen.push(p);
        }
    }
    // Only when most candidates are taken: the rest in order from a random start.
    if chosen.len() == target {
        return;
    }
    let start = rng.usize(..len);
    for i in 0..len {
        if chosen.len() == target {
            break;
        }
        let p = at((start + i) % len);
        if !taken(p, chosen) {
            chosen.push(p);
        }
    }
}

#[derive(Clone, Copy)]
struct PeerMembership {
    swarm: Idx,
    member: Idx,
}

struct Peer {
    conn: ConnId,
    members: SmallVec<[PeerMembership; 2]>,
    peer_id: Key,
}

/// A peer's presence in one swarm.
struct Member {
    peer: Idx,
    swarm: Idx,
    /// Index into `Swarm::slots`, kept up to date on swap-removal.
    pos: u32,
    last_seen: u32,
    completed: bool,
}

/// Single-threaded tracker state for a set of swarms. No I/O: requests come in through
/// [`Shard::handle`], everything to send goes out through an [`Outbox`].
///
/// A connection may carry many peer_ids, and a peer_id may be in many swarms.
pub struct Shard {
    settings: Settings,
    swarms: Slab<Swarm>,
    peers: Slab<Peer>,
    members: Slab<Member>,
    // Index tables store slab indices only; keys are read from the slabs.
    swarm_by_hash: HashTable<Idx>,
    peer_by_id: HashTable<Idx>,
    conn_peers: HashMap<ConnId, SmallVec<[Idx; 2]>, RandomState>,
    /// Peer groups only: each peer's groups, `levels` per peer index (stale for freed
    /// indices).
    peer_groups: Vec<u32>,
    /// Peer groups only: offers sent per level, random share and fill.
    offers_by_level: [u64; OFFER_COUNTERS],
    hasher: RandomState,
    rng: fastrand::Rng,
    scratch: Vec<Idx>,
}

impl Shard {
    pub fn new(settings: Settings, seed: u64) -> Self {
        Self {
            settings,
            swarms: Slab::new(),
            peers: Slab::new(),
            members: Slab::new(),
            swarm_by_hash: HashTable::new(),
            peer_by_id: HashTable::new(),
            conn_peers: HashMap::default(),
            peer_groups: Vec::new(),
            offers_by_level: [0; OFFER_COUNTERS],
            hasher: RandomState::default(),
            rng: fastrand::Rng::with_seed(seed),
            scratch: Vec::new(),
        }
    }

    pub fn settings(&self) -> &Settings {
        &self.settings
    }

    /// Processes one request from `conn`. `now` is a monotonic clock in seconds.
    pub fn handle<O>(
        &mut self,
        now: u32,
        conn: ConnId,
        request: Request<'_, O>,
        out: &mut impl Outbox<O>,
    ) -> Result<(), TrackerError> {
        match request {
            Request::Announce {
                info_hash,
                peer_id,
                event,
                left_zero,
                numwant,
                offers,
                groups,
            } => {
                let completed = event == AnnounceEvent::Completed || left_zero;
                self.announce(
                    now, conn, info_hash, peer_id, completed, numwant, offers, groups, out,
                )
            }
            Request::Answer {
                info_hash,
                peer_id,
                to_peer_id,
                answer,
            } => {
                match self.answer_target(conn, info_hash, peer_id, to_peer_id) {
                    Some(to) => out.answer(to, answer),
                    None => out.answer_dropped(),
                }
                Ok(())
            }
            Request::Stop { info_hash, peer_id } => {
                self.stop(conn, info_hash, peer_id, out);
                Ok(())
            }
            Request::Scrape { info_hashes } => {
                self.scrape(conn, info_hashes, out);
                Ok(())
            }
        }
    }

    /// The connection closed: removes all of its peers.
    pub fn disconnect<O>(&mut self, conn: ConnId, out: &mut impl Outbox<O>) {
        if let Some(peers) = self.conn_peers.remove(&conn) {
            for p in peers {
                self.remove_peer(p, false, out);
            }
        }
    }

    /// Removes memberships not refreshed for more than `2 * announce_interval` seconds, and
    /// peers left without memberships. Returns the number of memberships removed.
    pub fn expire<O>(&mut self, now: u32, out: &mut impl Outbox<O>) -> usize {
        let timeout = self.settings.announce_interval.saturating_mul(2);
        let mut expired = std::mem::take(&mut self.scratch);
        expired.clear();
        expired.extend(
            self.members
                .iter()
                .filter(|(_, m)| now.saturating_sub(m.last_seen) > timeout)
                .map(|(i, _)| i as Idx),
        );

        for &m in &expired {
            let p = self.members[m as usize].peer;
            self.remove_membership(m, p);
            if self.peers[p as usize].members.is_empty() {
                self.remove_peer(p, true, out);
            }
        }

        let count = expired.len();
        self.scratch = expired;
        count
    }

    #[allow(clippy::too_many_arguments)]
    fn announce<O>(
        &mut self,
        now: u32,
        conn: ConnId,
        info_hash: &[u8],
        peer_id: &[u8],
        completed: bool,
        numwant: Option<u32>,
        offers: Option<&[O]>,
        groups: &Groups,
        out: &mut impl Outbox<O>,
    ) -> Result<(), TrackerError> {
        let info_hash = Key::new(info_hash).ok_or(TrackerError::KeyTooLong)?;
        let peer_id = Key::new(peer_id).ok_or(TrackerError::KeyTooLong)?;

        let peer_hash = self.hasher.hash_one(peer_id.as_bytes());
        let mut peer = self.find_peer_hashed(peer_hash, peer_id.as_bytes());

        if let Some(p) = peer
            && self.peers[p as usize].conn != conn
        {
            // The peer_id moved to another connection: drop it and start over.
            self.remove_peer(p, true, out);
            peer = None;
        }

        let swarm = self.get_or_create_swarm(&info_hash);

        let member = match peer {
            None => {
                let p = self.insert_peer(peer_hash, peer_id, conn, groups);
                self.add_member(p, swarm, now, completed)
            }
            Some(p) => match self.membership(p, swarm) {
                Some(m) => {
                    let member = &mut self.members[m as usize];
                    member.last_seen = now;
                    if completed && !member.completed {
                        member.completed = true;
                        self.swarms[swarm as usize].completed += 1;
                    }
                    m
                }
                None => self.add_member(p, swarm, now, completed),
            },
        };

        let s = &self.swarms[swarm as usize];
        out.announce_reply(
            conn,
            &info_hash,
            self.settings.announce_interval,
            s.completed,
            s.slots.len() as u32 - s.completed,
        );

        if let Some(offers) = offers
            && let Some(numwant) = numwant
        {
            self.send_offers(swarm, member, &peer_id, &info_hash, offers, numwant, out);
        }

        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn send_offers<O>(
        &mut self,
        s: Idx,
        me: Idx,
        from_peer_id: &Key,
        info_hash: &Key,
        offers: &[O],
        numwant: u32,
        out: &mut impl Outbox<O>,
    ) {
        let len = self.swarms[s as usize].slots.len();
        if len <= 1 {
            return;
        }

        let others = len - 1;
        let n = others
            .min(offers.len())
            .min(self.settings.max_offers as usize)
            .min(numwant as usize);

        if let Some(groups) = self.settings.peer_groups {
            if n == others {
                self.offers_by_level[FILL] += n as u64;
            } else if n > 0 {
                let chosen = self.grouped_receivers(s, me, n, groups);
                let slots = &self.swarms[s as usize].slots;
                for (offer, &pos) in offers.iter().zip(&chosen) {
                    out.offer(slots[pos as usize].conn, from_peer_id, info_hash, offer);
                }
                return;
            }
        }

        let swarm = &mut self.swarms[s as usize];

        if n == others {
            // Enough offers for everyone else in the swarm.
            let mut offers = offers.iter();
            for slot in &swarm.slots {
                if slot.member != me
                    && let Some(offer) = offers.next()
                {
                    out.offer(slot.conn, from_peer_id, info_hash, offer);
                }
            }
            return;
        }

        if n == 0 {
            return;
        }

        let mut idx = match self.settings.offer_selection {
            OfferSelection::RandomWindow => self.rng.usize(..len),
            OfferSelection::RoundRobin => swarm.cursor as usize % len,
            OfferSelection::RandomSample => {
                // Floyd's algorithm: n distinct indices out of the `others` peers, which are
                // the slots with the announcer's own slot cut out.
                let my_pos = self.members[me as usize].pos as usize;
                let mut chosen: SmallVec<[usize; 32]> = SmallVec::new();
                for j in others - n..others {
                    let t = self.rng.usize(..=j);
                    chosen.push(if chosen.contains(&t) { j } else { t });
                }
                for (offer, &k) in offers.iter().zip(&chosen) {
                    let slot = swarm.slots[if k >= my_pos { k + 1 } else { k }];
                    out.offer(slot.conn, from_peer_id, info_hash, offer);
                }
                return;
            }
        };
        let mut sent = 0;
        while sent < n {
            let slot = swarm.slots[idx];
            if slot.member != me {
                out.offer(slot.conn, from_peer_id, info_hash, &offers[sent]);
                sent += 1;
            }
            idx += 1;
            if idx == len {
                idx = 0;
            }
        }
        swarm.cursor = idx as u32;
    }

    /// `n` distinct receivers (slot positions, never the announcer's) by peer groups (spec
    /// §5.2): the random share first, then the announcer's group at each level, finest first,
    /// then uniformly random others.
    fn grouped_receivers(
        &mut self,
        s: Idx,
        me: Idx,
        n: usize,
        settings: PeerGroupSettings,
    ) -> SmallVec<[u32; 32]> {
        let my_pos = self.members[me as usize].pos;
        let swarm = &self.swarms[s as usize];
        let len = swarm.slots.len();
        let levels = settings.levels as usize;
        let groups = swarm.groups.as_deref().expect("swarm groups");
        let my_groups = &groups.slots[my_pos as usize * levels..][..levels];
        let rng = &mut self.rng;
        let mut chosen = SmallVec::new();
        let all = |i| i as u32;

        let share = n * settings.random_permille as usize;
        let quota = share / 1000 + usize::from(rng.usize(..1000) < share % 1000);
        pick(rng, len, all, quota, my_pos, &mut chosen);
        self.offers_by_level[RANDOM_SHARE] += chosen.len() as u64;

        for (l, &group) in my_groups.iter().enumerate() {
            if chosen.len() == n {
                break;
            }
            if group == 0 {
                continue;
            }
            let before = chosen.len();
            let scanned: SmallVec<[u32; BUCKETS_FROM]>;
            let list: &[u32] = match &groups.buckets {
                Some(buckets) => buckets.levels[l].map.get(&group).map_or(&[], |list| list),
                None => {
                    scanned = (groups.slots[l..].iter())
                        .step_by(levels)
                        .enumerate()
                        .filter(|&(_, &g)| g == group)
                        .map(|(pos, _)| pos as u32)
                        .collect();
                    &scanned
                }
            };
            pick(
                rng,
                list.len(),
                |i| list[i],
                n - before,
                my_pos,
                &mut chosen,
            );
            self.offers_by_level[l] += (chosen.len() - before) as u64;
        }

        let before = chosen.len();
        pick(rng, len, all, n - before, my_pos, &mut chosen);
        self.offers_by_level[FILL] += (chosen.len() - before) as u64;
        chosen
    }

    /// The connection of an answer's target, if the answer may be delivered: the swarm exists,
    /// the sender is a peer of `conn` in it, and the target is in it too (spec §5.3).
    fn answer_target(
        &self,
        conn: ConnId,
        info_hash: &[u8],
        peer_id: &[u8],
        to_peer_id: &[u8],
    ) -> Option<ConnId> {
        let swarm = self.find_swarm(info_hash)?;
        let from = self.find_peer(peer_id)?;
        if self.peers[from as usize].conn != conn {
            return None;
        }
        self.membership(from, swarm)?;
        let to = self.find_peer(to_peer_id)?;
        self.membership(to, swarm)?;
        Some(self.peers[to as usize].conn)
    }

    /// The member of peer `p` in `swarm`, if it is in it (a peer is in few swarms: a scan).
    fn membership(&self, p: Idx, swarm: Idx) -> Option<Idx> {
        self.peers[p as usize]
            .members
            .iter()
            .find(|pm| pm.swarm == swarm)
            .map(|pm| pm.member)
    }

    /// Removes the peer from the swarm; only its own connection may (spec §5.4).
    fn stop<O>(
        &mut self,
        conn: ConnId,
        info_hash: &[u8],
        peer_id: &[u8],
        out: &mut impl Outbox<O>,
    ) {
        let Some(swarm) = self.find_swarm(info_hash) else {
            return;
        };
        let Some(p) = self.find_peer(peer_id) else {
            return;
        };
        if self.peers[p as usize].conn != conn {
            return;
        }
        let Some(m) = self.membership(p, swarm) else {
            return;
        };

        self.remove_membership(m, p);
        if self.peers[p as usize].members.is_empty() {
            self.remove_peer(p, true, out);
        }
    }

    fn scrape<O>(&self, conn: ConnId, info_hashes: &[&[u8]], out: &mut impl Outbox<O>) {
        for info_hash in info_hashes {
            let (complete, incomplete) = match self.find_swarm(info_hash) {
                Some(s) => {
                    let s = &self.swarms[s as usize];
                    (s.completed, s.slots.len() as u32 - s.completed)
                }
                None => (0, 0),
            };
            out.scrape_entry(conn, info_hash, complete, incomplete, complete);
        }
        out.scrape_end(conn);
    }

    // ---- index helpers ----

    #[inline]
    fn find_swarm(&self, info_hash: &[u8]) -> Option<Idx> {
        let hash = self.hasher.hash_one(info_hash);
        self.swarm_by_hash
            .find(hash, |&s| self.swarms[s as usize].info_hash == *info_hash)
            .copied()
    }

    #[inline]
    fn find_peer(&self, peer_id: &[u8]) -> Option<Idx> {
        self.find_peer_hashed(self.hasher.hash_one(peer_id), peer_id)
    }

    #[inline]
    fn find_peer_hashed(&self, hash: u64, peer_id: &[u8]) -> Option<Idx> {
        self.peer_by_id
            .find(hash, |&p| self.peers[p as usize].peer_id == *peer_id)
            .copied()
    }

    fn get_or_create_swarm(&mut self, info_hash: &Key) -> Idx {
        let hash = self.hasher.hash_one(info_hash.as_bytes());
        let swarms = &mut self.swarms;
        let hasher = &self.hasher;
        let entry = self.swarm_by_hash.entry(
            hash,
            |&s| swarms[s as usize].info_hash == *info_hash,
            |&s| hasher.hash_one(swarms[s as usize].info_hash.as_bytes()),
        );
        match entry {
            hashbrown::hash_table::Entry::Occupied(e) => *e.get(),
            hashbrown::hash_table::Entry::Vacant(e) => {
                let s = swarms.insert(Swarm {
                    slots: Vec::new(),
                    completed: 0,
                    cursor: 0,
                    info_hash: *info_hash,
                    groups: None,
                }) as Idx;
                e.insert(s);
                s
            }
        }
    }

    fn insert_peer(&mut self, hash: u64, peer_id: Key, conn: ConnId, groups: &Groups) -> Idx {
        let p = self.peers.insert(Peer {
            conn,
            members: SmallVec::new(),
            peer_id,
        }) as Idx;
        if let Some(settings) = self.settings.peer_groups {
            let levels = settings.levels as usize;
            let at = p as usize * levels;
            if self.peer_groups.len() < at + levels {
                self.peer_groups.resize(at + levels, 0);
            }
            self.peer_groups[at..][..levels].copy_from_slice(&groups[..levels]);
        }
        let peers = &self.peers;
        let hasher = &self.hasher;
        self.peer_by_id.insert_unique(hash, p, |&p| {
            hasher.hash_one(peers[p as usize].peer_id.as_bytes())
        });
        self.conn_peers.entry(conn).or_default().push(p);
        p
    }

    fn add_member(&mut self, p: Idx, s: Idx, now: u32, completed: bool) -> Idx {
        let swarm = &mut self.swarms[s as usize];
        let peer = &mut self.peers[p as usize];
        let m = self.members.insert(Member {
            peer: p,
            swarm: s,
            pos: swarm.slots.len() as u32,
            last_seen: now,
            completed,
        }) as Idx;
        swarm.slots.push(Slot {
            conn: peer.conn,
            member: m,
        });
        if let Some(settings) = self.settings.peer_groups {
            let levels = settings.levels as usize;
            let groups = &self.peer_groups[p as usize * levels..][..levels];
            let swarm_groups = swarm.groups.get_or_insert_default();
            swarm_groups.slots.extend_from_slice(groups);
            let pos = swarm.slots.len() - 1;
            if let Some(buckets) = &mut swarm_groups.buckets {
                buckets.push(pos as u32, groups);
            } else if swarm.slots.len() >= BUCKETS_FROM {
                let mut buckets = Buckets::new(levels);
                for (pos, groups) in swarm_groups.slots.chunks_exact(levels).enumerate() {
                    buckets.push(pos as u32, groups);
                }
                swarm_groups.buckets = Some(buckets);
            }
        }
        if completed {
            swarm.completed += 1;
        }
        peer.members.push(PeerMembership {
            swarm: s,
            member: m,
        });
        m
    }

    /// Removes member `m` of peer `p` from both its swarm and the peer.
    fn remove_membership(&mut self, m: Idx, p: Idx) {
        self.unlink_member(m);
        let members = &mut self.peers[p as usize].members;
        if let Some(i) = members.iter().position(|pm| pm.member == m) {
            members.swap_remove(i);
        }
    }

    /// Removes member `m` from its swarm (deleting the swarm if it becomes empty). Does not
    /// touch the owning peer's membership list.
    fn unlink_member(&mut self, m: Idx) {
        let member = self.members.remove(m as usize);
        let swarm = &mut self.swarms[member.swarm as usize];
        if member.completed {
            swarm.completed -= 1;
        }

        let pos = member.pos as usize;
        if let (Some(settings), Some(groups)) = (self.settings.peer_groups, &mut swarm.groups) {
            // `last`: the last slot's position, and the slot count after the removal.
            let (levels, last) = (settings.levels as usize, swarm.slots.len() - 1);
            if last < BUCKETS_BELOW {
                groups.buckets = None;
            } else if let Some(buckets) = &mut groups.buckets {
                buckets.swap_remove(pos, last, &groups.slots);
            }
            // The same swap-remove as `slots`.
            groups
                .slots
                .copy_within(last * levels..(last + 1) * levels, pos * levels);
            groups.slots.truncate(last * levels);
        }
        swarm.slots.swap_remove(pos);
        if let Some(moved) = swarm.slots.get(pos) {
            self.members[moved.member as usize].pos = pos as u32;
        }

        if swarm.slots.is_empty() {
            let hash = self.hasher.hash_one(swarm.info_hash.as_bytes());
            if let Ok(e) = self.swarm_by_hash.find_entry(hash, |&s| s == member.swarm) {
                e.remove();
            }
            self.swarms.remove(member.swarm as usize);
        }
    }

    fn remove_peer<O>(&mut self, p: Idx, unlink_conn: bool, out: &mut impl Outbox<O>) {
        let peer = self.peers.remove(p as usize);
        for pm in &peer.members {
            self.unlink_member(pm.member);
        }

        let hash = self.hasher.hash_one(peer.peer_id.as_bytes());
        if let Ok(e) = self.peer_by_id.find_entry(hash, |&i| i == p) {
            e.remove();
        }

        if unlink_conn && let Entry::Occupied(mut e) = self.conn_peers.entry(peer.conn) {
            let peers = e.get_mut();
            if let Some(i) = peers.iter().position(|&i| i == p) {
                peers.swap_remove(i);
            }
            if peers.is_empty() {
                e.remove();
            }
        }

        out.peer_removed(&peer.peer_id, peer.conn);
    }

    // ---- introspection ----

    /// Peer groups only: offers sent per group level (`0..MAX_GROUP_LEVELS`), by the random
    /// share, and by the fill (also every offer of an announce that reaches all others).
    pub fn offer_counters(&self) -> [u64; OFFER_COUNTERS] {
        self.offers_by_level
    }

    pub fn swarm_count(&self) -> usize {
        self.swarms.len()
    }

    pub fn peer_count(&self) -> usize {
        self.peers.len()
    }

    pub fn membership_count(&self) -> usize {
        self.members.len()
    }

    pub fn connection_count(&self) -> usize {
        self.conn_peers.len()
    }

    /// All swarms with their counters (e.g. for /stats.json).
    pub fn swarms(&self) -> impl Iterator<Item = (&Key, SwarmStats)> {
        self.swarms.iter().map(|(_, s)| {
            (
                &s.info_hash,
                SwarmStats {
                    peers: s.slots.len() as u32,
                    complete: s.completed,
                },
            )
        })
    }

    pub fn swarm_stats(&self, info_hash: &[u8]) -> Option<SwarmStats> {
        let s = &self.swarms[self.find_swarm(info_hash)? as usize];
        Some(SwarmStats {
            peers: s.slots.len() as u32,
            complete: s.completed,
        })
    }

    /// peer_ids of a swarm, in swarm order.
    pub fn swarm_peer_ids(&self, info_hash: &[u8]) -> Option<Vec<Key>> {
        let s = &self.swarms[self.find_swarm(info_hash)? as usize];
        Some(
            s.slots
                .iter()
                .map(|slot| {
                    let peer = self.members[slot.member as usize].peer;
                    self.peers[peer as usize].peer_id
                })
                .collect(),
        )
    }

    pub fn peer_swarms(&self, peer_id: &[u8]) -> Option<Vec<Key>> {
        let p = &self.peers[self.find_peer(peer_id)? as usize];
        Some(
            p.members
                .iter()
                .map(|pm| self.swarms[pm.swarm as usize].info_hash)
                .collect(),
        )
    }

    pub fn peer_connection(&self, peer_id: &[u8]) -> Option<ConnId> {
        Some(self.peers[self.find_peer(peer_id)? as usize].conn)
    }

    pub fn connection_peer_ids(&self, conn: ConnId) -> Vec<Key> {
        self.conn_peers
            .get(&conn)
            .map(|peers| {
                peers
                    .iter()
                    .map(|&p| self.peers[p as usize].peer_id)
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Verifies every cross-reference between swarms, peers, members, connections and index
    /// tables. Intended for tests.
    pub fn check_invariants(&self) -> Result<(), String> {
        let mut slot_total = 0;
        for (s, swarm) in &self.swarms {
            let s = s as Idx;
            if swarm.slots.is_empty() {
                return Err(format!("swarm {:?} is empty", swarm.info_hash));
            }
            if self.find_swarm(swarm.info_hash.as_bytes()) != Some(s) {
                return Err(format!("swarm {:?} not indexed", swarm.info_hash));
            }
            let mut completed = 0;
            for (pos, slot) in swarm.slots.iter().enumerate() {
                let m = self
                    .members
                    .get(slot.member as usize)
                    .ok_or_else(|| format!("slot points to missing member {}", slot.member))?;
                if m.swarm != s || m.pos as usize != pos {
                    return Err(format!("member {} has wrong swarm/pos", slot.member));
                }
                let peer = self
                    .peers
                    .get(m.peer as usize)
                    .ok_or_else(|| format!("member {} points to missing peer", slot.member))?;
                if peer.conn != slot.conn {
                    return Err(format!("slot conn mismatch for member {}", slot.member));
                }
                completed += m.completed as u32;
            }
            if completed != swarm.completed {
                return Err(format!(
                    "swarm {:?} completed count mismatch",
                    swarm.info_hash
                ));
            }
            slot_total += swarm.slots.len();
        }
        if slot_total != self.members.len() {
            return Err("slot count != member count".into());
        }

        let mut membership_total = 0;
        for (p, peer) in &self.peers {
            let p = p as Idx;
            if peer.members.is_empty() {
                return Err(format!("peer {:?} has no swarms", peer.peer_id));
            }
            if self.find_peer(peer.peer_id.as_bytes()) != Some(p) {
                return Err(format!("peer {:?} not indexed", peer.peer_id));
            }
            for (i, pm) in peer.members.iter().enumerate() {
                let m = self
                    .members
                    .get(pm.member as usize)
                    .ok_or_else(|| format!("peer {:?} points to missing member", peer.peer_id))?;
                if m.peer != p || m.swarm != pm.swarm {
                    return Err(format!("peer {:?} membership mismatch", peer.peer_id));
                }
                if peer.members[..i].iter().any(|o| o.swarm == pm.swarm) {
                    return Err(format!("peer {:?} is twice in a swarm", peer.peer_id));
                }
            }
            membership_total += peer.members.len();
            if !self
                .conn_peers
                .get(&peer.conn)
                .is_some_and(|peers| peers.contains(&p))
            {
                return Err(format!(
                    "peer {:?} missing from its connection",
                    peer.peer_id
                ));
            }
        }
        if membership_total != self.members.len() {
            return Err("peer membership count != member count".into());
        }

        let mut conn_total = 0;
        for (conn, peers) in &self.conn_peers {
            if peers.is_empty() {
                return Err(format!("connection {conn:?} has no peers"));
            }
            for &p in peers {
                if self
                    .peers
                    .get(p as usize)
                    .is_none_or(|peer| peer.conn != *conn)
                {
                    return Err(format!("connection {conn:?} lists a foreign peer"));
                }
            }
            conn_total += peers.len();
        }
        if conn_total != self.peers.len() {
            return Err("connection peer count != peer count".into());
        }

        if self.swarm_by_hash.len() != self.swarms.len()
            || self.peer_by_id.len() != self.peers.len()
        {
            return Err("index table size mismatch".into());
        }
        self.check_buckets()
    }

    /// Peer groups: every live peer has groups; a swarm has buckets from `BUCKETS_FROM`
    /// members and none below `BUCKETS_BELOW`; each slot is in exactly its group's list at
    /// every level, and `bpos` points back to it.
    fn check_buckets(&self) -> Result<(), String> {
        let Some(settings) = self.settings.peer_groups else {
            if !self.peer_groups.is_empty() || self.swarms.iter().any(|(_, s)| s.groups.is_some()) {
                return Err("peer group state while peer groups are off".into());
            }
            return Ok(());
        };
        let levels = settings.levels as usize;
        if let Some((p, _)) =
            (self.peers.iter()).find(|&(p, _)| (p + 1) * levels > self.peer_groups.len())
        {
            return Err(format!("peer {p} has no groups"));
        }
        for (_, swarm) in &self.swarms {
            let len = swarm.slots.len();
            let Some(groups) = swarm.groups.as_deref() else {
                return Err(format!("swarm {:?} has no groups", swarm.info_hash));
            };
            let groups_match = groups.slots.len() == len * levels
                && swarm.slots.iter().enumerate().all(|(pos, slot)| {
                    let peer = self.members[slot.member as usize].peer as usize;
                    groups.slots[pos * levels..][..levels]
                        == self.peer_groups[peer * levels..][..levels]
                });
            if !groups_match {
                return Err(format!("swarm {:?}: slot groups", swarm.info_hash));
            }
            let Some(buckets) = &groups.buckets else {
                if len >= BUCKETS_FROM {
                    return Err(format!(
                        "swarm {:?} of {len} has no buckets",
                        swarm.info_hash
                    ));
                }
                continue;
            };
            if len < BUCKETS_BELOW || buckets.levels.len() != levels {
                return Err(format!("swarm {:?} has wrong buckets", swarm.info_hash));
            }
            for (l, level) in buckets.levels.iter().enumerate() {
                if level.bpos.len() != len {
                    return Err(format!(
                        "swarm {:?} level {l}: bpos length",
                        swarm.info_hash
                    ));
                }
                let mut bucketed = 0;
                for pos in 0..len {
                    let group = groups.slots[pos * levels + l];
                    let i = level.bpos[pos];
                    let ok = if group == 0 {
                        i == NOT_BUCKETED
                    } else {
                        bucketed += 1;
                        level.map.get(&group).and_then(|list| list.get(i as usize))
                            == Some(&(pos as u32))
                    };
                    if !ok {
                        return Err(format!("swarm {:?} level {l} slot {pos}", swarm.info_hash));
                    }
                }
                let listed: usize = level.map.values().map(|list| list.len()).sum();
                if listed != bucketed || level.map.values().any(|list| list.is_empty()) {
                    return Err(format!(
                        "swarm {:?} level {l}: stray entries",
                        swarm.info_hash
                    ));
                }
            }
        }
        Ok(())
    }
}
