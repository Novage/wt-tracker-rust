//! Peer groups (spec §5.2): group buckets of large swarms, and offers to the announcer's own
//! groups first.

mod common;

use std::collections::HashSet;

use common::{Recorder, announce_grouped, stop};
use wt_core::{
    ConnId, FILL, Groups, MAX_GROUP_LEVELS, NO_GROUPS, PeerGroupSettings, RANDOM_SHARE, Settings,
    Shard,
};

fn shard(levels: u8, random_permille: u16) -> Shard {
    let settings = Settings {
        peer_groups: Some(PeerGroupSettings {
            levels,
            random_permille,
        }),
        ..Settings::default()
    };
    Shard::new(settings, 7)
}

/// Level 0: `conn / network`, level 1: `conn / site` (ids start at 1).
fn groups(conn: u64, network: u64, site: u64) -> Groups {
    let mut g = NO_GROUPS;
    g[0] = (conn / network) as u32 + 1;
    g[1] = (conn / site) as u32 + 1;
    g
}

fn receivers(out: &Recorder) -> Vec<u64> {
    out.offers().iter().map(|(ConnId(c), _)| *c).collect()
}

#[test]
fn buckets_follow_joins_leaves_and_disconnects() {
    let mut shard = shard(3, 250);
    let mut out = Recorder::default();
    let mut rng = fastrand::Rng::with_seed(1);
    let mut joined: HashSet<u64> = HashSet::new();
    let (mut max, mut min_after_max) = (0, usize::MAX);
    for step in 0..8000 {
        let conn = rng.u64(..400);
        // Grow for the first half, then shrink.
        let join = rng.f64() < if step < 4000 { 0.7 } else { 0.05 };
        let mut g = groups(conn, 4, 30);
        g[2] = if conn.is_multiple_of(3) { 0 } else { 9 };
        if join {
            announce_grouped(&mut shard, &mut out, conn, "h", &format!("p{conn}"), g);
            joined.insert(conn);
        } else if rng.bool() {
            stop(&mut shard, &mut out, conn, "h", &format!("p{conn}"));
            joined.remove(&conn);
        } else {
            shard.disconnect(ConnId(conn), &mut out);
            joined.remove(&conn);
        }
        out.take();
        shard.check_invariants().unwrap();
        max = max.max(joined.len());
        if max >= 128 {
            min_after_max = min_after_max.min(joined.len());
        }
    }
    assert!(max >= 200, "the swarm reached {max}");
    assert!(min_after_max < 64, "the swarm shrank to {min_after_max}");
}

/// 200 peers, networks of 10, sites of 50; no random share. Large swarm (buckets) and small
/// swarm (slot scan) choose the same way.
#[test]
fn offers_go_to_the_own_network_then_the_own_site() {
    for (peers, network, site) in [(200u64, 10, 50), (25, 5, 15)] {
        let mut shard = shard(2, 0);
        let mut out = Recorder::default();
        for conn in 0..peers {
            announce_grouped(
                &mut shard,
                &mut out,
                conn,
                "h",
                &format!("p{conn}"),
                groups(conn, network, site),
            );
        }
        shard.check_invariants().unwrap();
        let before = shard.offer_counters();
        out.take();

        // Conn 0 re-announces with 10 offers.
        announce_grouped(&mut shard, &mut out, 0, "h", "p0", groups(0, network, site));
        let to = receivers(&out);
        assert_eq!(to.len(), 10, "{peers} peers");
        assert_eq!(to.iter().collect::<HashSet<_>>().len(), 10, "distinct");
        assert!(!to.contains(&0), "never to self");
        let own_network = to.iter().filter(|&&c| c < network).count();
        let own_site = to.iter().filter(|&&c| c < site).count();
        assert_eq!(own_network as u64, network - 1, "{peers} peers: {to:?}");
        assert_eq!(
            own_site, 10,
            "{peers} peers: the rest from the site: {to:?}"
        );

        let after = shard.offer_counters();
        assert_eq!(after[0] - before[0], network - 1);
        assert_eq!(after[1] - before[1], 11 - network);
        assert_eq!(after[RANDOM_SHARE] - before[RANDOM_SHARE], 0);
        assert_eq!(after[FILL] - before[FILL], 0);
    }
}

/// A peer without groups (or in a group of its own) still gets `n` offers out, from the fill.
#[test]
fn without_a_group_the_fill_sends_every_offer() {
    let mut shard = shard(2, 0);
    let mut out = Recorder::default();
    for conn in 0..50 {
        announce_grouped(
            &mut shard,
            &mut out,
            conn,
            "h",
            &format!("p{conn}"),
            groups(conn, 1, 1),
        );
    }
    out.take();
    let before = shard.offer_counters();
    announce_grouped(&mut shard, &mut out, 99, "h", "lonely", NO_GROUPS);
    let to = receivers(&out);
    assert_eq!(to.iter().collect::<HashSet<_>>().len(), 10);
    assert_eq!(shard.offer_counters()[FILL] - before[FILL], 10);
    assert_eq!(
        shard.offer_counters()[..MAX_GROUP_LEVELS],
        before[..MAX_GROUP_LEVELS]
    );
}

/// 25% random share of 10 offers: 2.5 per announce on average, the rest from the own groups.
#[test]
fn the_random_share_is_kept() {
    let mut shard = shard(1, 250);
    let mut out = Recorder::default();
    for conn in 0..200 {
        announce_grouped(
            &mut shard,
            &mut out,
            conn,
            "h",
            &format!("p{conn}"),
            groups(conn, 50, 200),
        );
    }
    let before = shard.offer_counters();
    for _ in 0..2000 {
        announce_grouped(&mut shard, &mut out, 0, "h", "p0", groups(0, 50, 200));
    }
    let after = shard.offer_counters();
    let random = (after[RANDOM_SHARE] - before[RANDOM_SHARE]) as f64 / 20_000.0;
    let own = (after[0] - before[0]) as f64 / 20_000.0;
    assert!((random - 0.25).abs() < 0.02, "random share {random}");
    assert!((own - 0.75).abs() < 0.02, "own network {own}");
}
