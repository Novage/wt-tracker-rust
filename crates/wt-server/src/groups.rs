//! Peer groups (spec §13.9): a connection's group id at every configured level, from its IP
//! address. Built-in levels mask the address; file levels look it up in CSV range tables
//! (company sites, ASN, country, ...). Built once at start and shared read-only by the workers;
//! a connection is looked up once, when it is accepted.

use std::collections::HashMap;
use std::hash::BuildHasher;
use std::net::IpAddr;
use std::path::Path;

use foldhash::fast::RandomState;
use wt_core::{Groups, MAX_GROUP_LEVELS, NO_GROUPS};

use crate::config::PeerGroupsConfig;

/// The name in `peerGroups.files` that places the provider-block level.
pub const PROVIDER_BLOCK: &str = "providerBlock";

/// One configured level.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LevelKind {
    /// IPv4 address, IPv6 /64.
    Network,
    /// IPv4 /24, IPv6 /48.
    Site,
    /// IPv4 /16, IPv6 /32.
    ProviderBlock,
    /// A CSV range table.
    File(String),
}

impl LevelKind {
    /// The level's name in metrics: the setting, or the file name.
    pub fn name(&self) -> String {
        match self {
            LevelKind::Network => "sameNetwork".into(),
            LevelKind::Site => "sameSite".into(),
            LevelKind::ProviderBlock => "sameProviderBlock".into(),
            LevelKind::File(path) => Path::new(path)
                .file_name()
                .map_or_else(|| path.clone(), |n| n.to_string_lossy().into_owned()),
        }
    }
}

/// The levels of a configuration, finest first (spec §13.9): `sameNetwork`, `sameSite`, the
/// provider block (when on and not placed in `files`), then `files` in order.
pub fn levels(config: &PeerGroupsConfig) -> Result<Vec<LevelKind>, String> {
    let listed = config.files.iter().filter(|f| *f == PROVIDER_BLOCK).count();
    if listed > 1 {
        return Err(format!(
            "peerGroups.files: '{PROVIDER_BLOCK}' more than once"
        ));
    }
    let has_files = config.files.iter().any(|f| f != PROVIDER_BLOCK);
    let block = match (config.same_provider_block, listed == 1) {
        (Some(false), true) => {
            return Err(format!(
                "peerGroups: sameProviderBlock is false but files lists '{PROVIDER_BLOCK}'"
            ));
        }
        (Some(on), false) => on,
        (None, false) => !has_files,
        (_, true) => false, // placed by `files`
    };
    let mut levels = Vec::new();
    if config.same_network {
        levels.push(LevelKind::Network);
    }
    if config.same_site {
        levels.push(LevelKind::Site);
    }
    if block {
        levels.push(LevelKind::ProviderBlock);
    }
    for file in &config.files {
        levels.push(if file == PROVIDER_BLOCK {
            LevelKind::ProviderBlock
        } else {
            LevelKind::File(file.clone())
        });
    }
    if levels.is_empty() {
        return Err("peerGroups: no levels".into());
    }
    if levels.len() > MAX_GROUP_LEVELS {
        return Err(format!("peerGroups: more than {MAX_GROUP_LEVELS} levels"));
    }
    // Names label the metrics: two levels with one name would export duplicate series.
    let names: Vec<String> = (["random", "fill"].map(String::from).into_iter())
        .chain(levels.iter().map(LevelKind::name))
        .collect();
    if let Some(name) =
        (1..names.len()).find_map(|i| names[..i].contains(&names[i]).then_some(&names[i]))
    {
        return Err(format!(
            "peerGroups.files: level name '{name}' used twice or reserved (random, fill)"
        ));
    }
    Ok(levels)
}

enum Level {
    /// A built-in level: the address without its last `v4` (IPv4) or `v6` (IPv6) bits.
    Mask {
        v4: u32,
        v6: u32,
    },
    Table(Table),
}

/// The group ids of every configured level for an IP address.
pub(crate) struct PeerGroups {
    levels: Vec<Level>,
    /// Level names, for metrics.
    pub names: Vec<String>,
    /// Built-in levels hash the masked address; one state for every worker.
    hasher: RandomState,
}

impl PeerGroups {
    /// Resolves the levels and loads the files.
    pub fn load(config: &PeerGroupsConfig) -> Result<Self, String> {
        let kinds = levels(config)?;
        let mut levels = Vec::new();
        for kind in &kinds {
            levels.push(match kind {
                LevelKind::Network => Level::Mask { v4: 0, v6: 64 },
                LevelKind::Site => Level::Mask { v4: 8, v6: 80 },
                LevelKind::ProviderBlock => Level::Mask { v4: 16, v6: 96 },
                LevelKind::File(path) => {
                    let text = std::fs::read_to_string(path)
                        .map_err(|e| format!("peerGroups: {path}: {e}"))?;
                    Level::Table(
                        Table::parse(&text).map_err(|e| format!("peerGroups: {path}:{e}"))?,
                    )
                }
            });
        }
        Ok(Self {
            levels,
            names: kinds.iter().map(LevelKind::name).collect(),
            hasher: RandomState::default(),
        })
    }

    /// The groups of a connection from `ip` (an IPv4-mapped IPv6 address counts as IPv4).
    pub fn lookup(&self, ip: IpAddr) -> Groups {
        let ip = ip.to_canonical();
        let mut groups = NO_GROUPS;
        for (l, (level, group)) in self.levels.iter().zip(&mut groups).enumerate() {
            *group = match (level, ip) {
                (Level::Table(table), ip) => table.lookup(ip),
                (&Level::Mask { v4, .. }, IpAddr::V4(a)) => {
                    self.id(l, 4, (u32::from(a) >> v4).into())
                }
                (&Level::Mask { v6, .. }, IpAddr::V6(a)) => self.id(l, 6, u128::from(a) >> v6),
            };
        }
        groups
    }

    /// A built-in level's id for a masked address: a hash, never 0. Two groups can share an
    /// id only by a hash collision, which merges them for offer selection and nothing else.
    fn id(&self, level: usize, family: u8, prefix: u128) -> u32 {
        let h = self.hasher.hash_one((level, family, prefix));
        ((h ^ (h >> 32)) as u32).max(1)
    }
}

/// Disjoint, sorted address ranges with a label id each (1.. by first appearance).
struct Table {
    v4: Vec<(u32, u32, u32)>,
    v6: Vec<(u128, u128, u32)>,
}

impl Table {
    /// Parses a CSV range table (spec §13.9). Errors are `line: message`.
    fn parse(text: &str) -> Result<Self, String> {
        let mut labels: HashMap<&str, u32> = HashMap::new();
        let (mut v4, mut v6) = (Vec::new(), Vec::new());
        // Spreadsheets save "CSV UTF-8" with a byte order mark.
        let text = text.strip_prefix('\u{feff}').unwrap_or(text);
        for (i, line) in text.lines().enumerate() {
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let (start, end, label) = parse_line(line).map_err(|e| format!("{}: {e}", i + 1))?;
            let next = labels.len() as u32 + 1;
            let id = *labels.entry(label).or_insert(next);
            match (start, end) {
                (IpAddr::V4(s), IpAddr::V4(e)) => {
                    v4.push((u128::from(u32::from(s)), u128::from(u32::from(e)), id))
                }
                (IpAddr::V6(s), IpAddr::V6(e)) => v6.push((u128::from(s), u128::from(e), id)),
                _ => return Err(format!("{}: start and end of different families", i + 1)),
            }
        }
        Ok(Self {
            v4: flatten(v4)
                .into_iter()
                .map(|(s, e, id)| (s as u32, e as u32, id))
                .collect(),
            v6: flatten(v6),
        })
    }

    fn lookup(&self, ip: IpAddr) -> u32 {
        fn find<T: Ord + Copy>(ranges: &[(T, T, u32)], ip: T) -> u32 {
            let i = ranges.partition_point(|&(start, _, _)| start <= ip);
            match i.checked_sub(1).map(|i| ranges[i]) {
                Some((_, end, id)) if ip <= end => id,
                _ => 0,
            }
        }
        match ip {
            IpAddr::V4(v4) => find(&self.v4, u32::from(v4)),
            IpAddr::V6(v6) => find(&self.v6, u128::from(v6)),
        }
    }
}

/// One table line: `network,label` (CIDR or one address) or `start,end,label`; `,` or tab
/// separated; further columns ignored; the label may be in double quotes.
fn parse_line(line: &str) -> Result<(IpAddr, IpAddr, &str), String> {
    let mut fields = line.split([',', '\t']).map(str::trim);
    let first = fields.next().unwrap_or("");
    let second = fields.next().ok_or("no label")?;
    let (start, end, label) = match second.parse::<IpAddr>() {
        Ok(end) => {
            let start = first
                .parse()
                .map_err(|_| format!("bad address '{first}'"))?;
            (start, end, fields.next().ok_or("no label")?)
        }
        Err(_) => {
            let (start, end) = cidr(first)?;
            (start, end, second)
        }
    };
    let label = match label.strip_prefix('"') {
        // Fields are split at every separator: a quoted label must not contain one.
        Some(quoted) => quoted
            .strip_suffix('"')
            .ok_or("unclosed quote in label (a label cannot contain ',' or tab)")?,
        None => label,
    };
    if label.is_empty() {
        return Err("empty label".into());
    }
    // Lookups are by canonical address: an IPv4-mapped range is an IPv4 range.
    let (start, end) = (start.to_canonical(), end.to_canonical());
    // Different families are reported by the caller.
    if start.is_ipv4() == end.is_ipv4() && start > end {
        return Err(format!("range start after end in '{line}'"));
    }
    Ok((start, end, label))
}

/// First and last address of `a.b.c.d/n`, `x::/n` or a single address.
fn cidr(text: &str) -> Result<(IpAddr, IpAddr), String> {
    let bad = || format!("bad network '{text}'");
    let (addr, len) = match text.split_once('/') {
        Some((addr, len)) => (addr, Some(len.parse::<u32>().map_err(|_| bad())?)),
        None => (text, None),
    };
    match addr.parse::<IpAddr>().map_err(|_| bad())? {
        IpAddr::V4(a) => {
            let len = len.unwrap_or(32);
            if len > 32 {
                return Err(bad());
            }
            let host = u32::MAX.checked_shr(len).unwrap_or(0);
            let a = u32::from(a);
            Ok((
                IpAddr::V4((a & !host).into()),
                IpAddr::V4((a | host).into()),
            ))
        }
        IpAddr::V6(a) => {
            let len = len.unwrap_or(128);
            if len > 128 {
                return Err(bad());
            }
            let host = u128::MAX.checked_shr(len).unwrap_or(0);
            let a = u128::from(a);
            Ok((
                IpAddr::V6((a & !host).into()),
                IpAddr::V6((a | host).into()),
            ))
        }
    }
}

/// Overlapping ranges → disjoint sorted ranges. A nested range wins inside its outer one (the
/// most specific network); of two partly overlapping ranges, the later-starting one wins the
/// overlap; of two equal ranges, the later line. Adjacent ranges of one label merge.
fn flatten(mut ranges: Vec<(u128, u128, u32)>) -> Vec<(u128, u128, u32)> {
    ranges.sort_by_key(|&(start, end, _)| (start, std::cmp::Reverse(end)));
    let mut flat = Flat::default();
    for (start, end, id) in ranges {
        flat.close_before(Some(start));
        if let (Some(&(_, outer)), Some(pos)) = (flat.open.last(), flat.pos)
            && pos < start
        {
            flat.emit(pos, start - 1, outer);
        }
        flat.pos = Some(flat.pos.map_or(start, |pos| pos.max(start)));
        flat.open.push((end, id));
    }
    flat.close_before(None);
    flat.out
}

/// State of [`flatten`]'s sweep.
#[derive(Default)]
struct Flat {
    out: Vec<(u128, u128, u32)>,
    /// First address not emitted yet; `None`: before the first range, or past the end of the
    /// address space.
    pos: Option<u128>,
    /// Open ranges `(end, id)`, innermost last.
    open: Vec<(u128, u32)>,
}

impl Flat {
    /// Emits and closes the open ranges that end before `limit` (`None`: all).
    fn close_before(&mut self, limit: Option<u128>) {
        while let Some(&(end, id)) = self.open.last() {
            if limit.is_some_and(|limit| end >= limit) {
                break;
            }
            if let Some(pos) = self.pos
                && pos <= end
            {
                self.emit(pos, end, id);
                self.pos = end.checked_add(1);
            }
            self.open.pop();
        }
    }

    fn emit(&mut self, start: u128, end: u128, id: u32) {
        match self.out.last_mut() {
            Some(last) if last.2 == id && last.1.checked_add(1) == Some(start) => last.1 = end,
            _ => self.out.push((start, end, id)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(json: &str) -> PeerGroupsConfig {
        serde_json::from_str(json).unwrap()
    }

    fn names(json: &str) -> Result<Vec<String>, String> {
        Ok(levels(&config(json))?.iter().map(LevelKind::name).collect())
    }

    #[test]
    fn levels_follow_the_defaults_and_the_files_order() {
        assert_eq!(
            names(r#"{"enabled":true}"#).unwrap(),
            ["sameNetwork", "sameSite", "sameProviderBlock"]
        );
        // With files the provider block is off unless set or listed.
        assert_eq!(
            names(r#"{"files":["/x/asn.csv"]}"#).unwrap(),
            ["sameNetwork", "sameSite", "asn.csv"]
        );
        assert_eq!(
            names(r#"{"files":["/x/asn.csv"],"sameProviderBlock":true}"#).unwrap(),
            ["sameNetwork", "sameSite", "sameProviderBlock", "asn.csv"]
        );
        assert_eq!(
            names(r#"{"files":["sites.csv","providerBlock","asn.csv"],"sameNetwork":false}"#)
                .unwrap(),
            ["sameSite", "sites.csv", "sameProviderBlock", "asn.csv"]
        );
        assert_eq!(
            names(r#"{"sameProviderBlock":false}"#).unwrap(),
            ["sameNetwork", "sameSite"]
        );
        for bad in [
            r#"{"files":["providerBlock","providerBlock"]}"#,
            r#"{"files":["providerBlock"],"sameProviderBlock":false}"#,
            r#"{"files":["/a/asn.csv","/b/asn.csv"]}"#,
            r#"{"files":["/a/fill"]}"#,
            r#"{"sameNetwork":false,"sameSite":false,"sameProviderBlock":false}"#,
            r#"{"files":["1","2","3","4","5","6","7"]}"#,
        ] {
            assert!(names(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn tables_take_cidr_ranges_and_extra_columns() {
        let table = Table::parse(
            "\u{feff}# comment (after a byte order mark)\n\
             \n\
             10.0.0.0/8,hq\n\
             10.12.0.0/16 , kyiv\n\
             10.12.4.7,desk\n\
             192.0.2.0,192.0.2.127,\"lab\",ignored\n\
             198.51.100.0\t198.51.100.255\t64500\tSome ISP\n\
             2001:db8::/32,kyiv\n\
             2001:db8:1234::/48,lviv\n",
        )
        .unwrap();
        let at = |ip: &str| table.lookup(ip.parse().unwrap());
        let (hq, kyiv, desk, lab, isp, lviv) = (1, 2, 3, 4, 5, 6);
        assert_eq!(at("10.1.2.3"), hq);
        assert_eq!(at("10.12.0.0"), kyiv);
        assert_eq!(at("10.12.4.6"), kyiv);
        assert_eq!(at("10.12.4.7"), desk);
        assert_eq!(at("10.12.4.8"), kyiv);
        assert_eq!(at("10.12.255.255"), kyiv);
        assert_eq!(at("10.13.0.0"), hq);
        assert_eq!(at("10.255.255.255"), hq);
        assert_eq!(at("11.0.0.0"), 0);
        assert_eq!(at("192.0.2.127"), lab);
        assert_eq!(at("192.0.2.128"), 0);
        assert_eq!(at("198.51.100.9"), isp);
        assert_eq!(at("2001:db8:1::1"), kyiv);
        assert_eq!(at("2001:db8:1234:5600::1"), lviv);
        assert_eq!(at("2001:db9::1"), 0);
        assert_eq!(at("9.255.255.255"), 0);
    }

    #[test]
    fn whole_address_spaces_and_partial_overlaps() {
        let table = Table::parse("0.0.0.0/0,all\n255.255.255.255,top\n::/0,all6\n").unwrap();
        assert_eq!(table.lookup("1.2.3.4".parse().unwrap()), 1);
        assert_eq!(table.lookup("255.255.255.254".parse().unwrap()), 1);
        assert_eq!(table.lookup("255.255.255.255".parse().unwrap()), 2);
        assert_eq!(table.lookup("ffff::1".parse().unwrap()), 3);
        // Partial overlap: the later-starting range wins the overlap.
        let table = Table::parse("1.0.0.0,1.0.0.20,a\n1.0.0.10,1.0.0.30,b\n").unwrap();
        let at = |ip: &str| table.lookup(ip.parse().unwrap());
        assert_eq!(
            (
                at("1.0.0.9"),
                at("1.0.0.10"),
                at("1.0.0.25"),
                at("1.0.0.31")
            ),
            (1, 2, 2, 0)
        );
    }

    #[test]
    fn the_example_file_loads() {
        let table = Table::parse(include_str!("../../../examples/peer-groups/sites.csv")).unwrap();
        let at = |ip: &str| table.lookup(ip.parse().unwrap());
        assert_eq!(at("10.2.40.9"), 4, "lviv-warehouse inside lviv-office");
        assert_eq!(at("10.2.41.9"), 3);
        assert_eq!(at("2001:db8:100::1"), 2, "kyiv-office, IPv6");
    }

    #[test]
    fn ipv4_mapped_ranges_match_ipv4_clients() {
        let table = Table::parse(
            "::ffff:10.9.0.0/112,mapped\n\
             ::ffff:10.20.0.1,::ffff:10.20.0.9,range\n\
             10.20.0.5,::ffff:10.20.0.5,mixed\n",
        )
        .unwrap();
        let at = |ip: &str| table.lookup(ip.parse().unwrap());
        assert_eq!((at("10.9.1.1"), at("10.10.0.0")), (1, 0));
        assert_eq!(
            (at("10.20.0.4"), at("10.20.0.5"), at("10.20.0.6")),
            (2, 3, 2)
        );
        let err = Table::parse("::ffff:10.0.0.9,10.0.0.1,lab\n")
            .err()
            .unwrap();
        assert!(err.starts_with("1: range start after end"), "{err}");
    }

    #[test]
    fn bad_lines_name_their_line() {
        for (text, line) in [
            ("10.0.0.0/8\n", "1: no label"),
            ("# x\n10.0.0.0/33,a\n", "2: bad network"),
            ("10.0.0.9,10.0.0.1,a\n", "1: range start after end"),
            ("10.0.0.1,::1,a\n", "1: start and end of different families"),
            ("nope,a\n", "1: bad network"),
            ("10.0.0.0/8,\"\"\n", "1: empty label"),
            ("10.0.0.0/8,\"Kyiv, HQ\"\n", "1: unclosed quote in label"),
        ] {
            let err = Table::parse(text).err().unwrap();
            assert!(err.starts_with(line), "{text:?}: {err}");
        }
    }

    #[test]
    fn built_in_levels_mask_the_address() {
        let groups = PeerGroups::load(&config(r#"{"enabled":true}"#)).unwrap();
        let g = |ip: &str| groups.lookup(ip.parse().unwrap());
        let a = g("198.51.100.23");
        assert!(a[..3].iter().all(|&id| id != 0) && a[3..].iter().all(|&id| id == 0));
        assert_eq!(g("198.51.100.23"), a, "same IP");
        let same24 = g("198.51.100.140");
        assert_eq!(
            (same24[0] == a[0], same24[1], same24[2]),
            (false, a[1], a[2])
        );
        let same16 = g("198.51.7.1");
        assert_eq!((same16[1] == a[1], same16[2]), (false, a[2]));
        assert_ne!(g("198.52.0.1")[2], a[2]);
        // IPv4-mapped IPv6 is the IPv4 address.
        assert_eq!(g("::ffff:198.51.100.23"), a);
        // IPv6: /64, /48, /32.
        let v6 = g("2001:db8:1234:5600:a1b2::1");
        assert_eq!(g("2001:db8:1234:5600:9f::7"), v6);
        let same48 = g("2001:db8:1234:56ff::3");
        assert_eq!(
            (same48[0] == v6[0], same48[1], same48[2]),
            (false, v6[1], v6[2])
        );
        let same32 = g("2001:db8:9999::5");
        assert_eq!((same32[1] == v6[1], same32[2]), (false, v6[2]));
    }
}
