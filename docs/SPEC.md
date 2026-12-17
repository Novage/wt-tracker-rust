# wt-tracker-rust — specification

Rust port of [wt-tracker](../../wt-tracker) (Node.js + uWebSockets.js WebTorrent tracker).
This file describes the **implemented** behaviour. Planned work is listed only in §12.

| Area | Status |
|---|---|
| Tracker math (`crates/wt-core`) | implemented |
| Benchmarks vs JS (`crates/wt-bench`, `bench/`) | implemented |
| Protocol layer (`crates/wt-proto`, JSON ↔ `Request`) | implemented |
| Server (`crates/wt-server`: WebSocket, TLS, sharding across cores) | implemented (prototype) |
| Load generator (`crates/wt-loadgen`, `loadtest/run.sh`) | implemented |

---

## 1. Goals

- Multi-core: one single-threaded shard per core, no locks on the hot path.
- Fast: zero-copy message handling, a WebSocket stack on par with uWebSockets.
- Behaviour compatible with the JS `FastTracker` (`../wt-tracker/src/fast-tracker.ts`), with the
  deliberate differences listed in §8.

## 2. Architecture

- **`wt-core`** is sans-IO: no async, sockets, threads or clocks. A `Shard` owns a set of swarms.
  Requests come in through `Shard::handle(now, conn, Request, &mut Outbox)`; everything to send
  goes out synchronously through the `Outbox` trait. The caller supplies time (`now`, seconds,
  monotonic) and connection ids.
- **Payload-agnostic:** `Request<'a, O>` and `Outbox<O>` are generic over the offer/answer payload
  `O`. The core never inspects it, only passes references through. The protocol layer will use
  `Bytes` slices of the received frame, so SDPs are never copied or re-escaped.
- **Sharding:** the server runs N shards (one per worker). Each info_hash belongs to one shard,
  found in a global directory (`content` placement: the swarms of one piece of content share a
  shard and connections move to it) or by `hash(info_hash) % N` (`hash` placement) (§13.3).
  Every request carries `info_hash`, so answers route without a global peer table.

| Crate / dir | Purpose |
|---|---|
| `crates/wt-core` | `Shard`, `Key`, `Request`, `Outbox`, `Settings` |
| `crates/wt-proto` | wire protocol: `handle`, parser backends, `Encoder` (§7) |
| `crates/wt-server` | the server, binary `wt-tracker` (§13); `src/ws/` own WebSocket framing (`codec`), permessage-deflate (`deflate`) and connection driver (`driver`); `placement` info_hash directory, worker loads and placement choices (§13.3); `stats` / `metrics` / `reasons` / `logging` (§13.5, §13.7, §13.8); `groups` peer groups: levels, CSV range tables, lookup (§13.9); `auth` basic auth and `process` `/proc` readers for the metrics listener (§13.7); `echo` + `examples/ws-echo.rs` echo server for conformance testing |
| `crates/wt-loadgen`, `loadtest/run.sh` | load generator (tokio-tungstenite, or its own client `src/client.rs` for permessage-deflate and wire bytes), wire smoke check, JS vs Rust load test (§14) |
| `loadtest/autobahn.sh` | Autobahn testsuite (docker) against `ws-echo`, ws and wss, incl. compression (§9) |
| `loadtest/aquatic.sh`, `loadtest/aquatic/` | load test against aquatic_ws in a Linux container (§14) |
| `.github/workflows/ci.yml` | CI: the finish checklist and short fuzzing on pull requests and `main`, Autobahn on `main`, nightly long fuzzing (§9) |
| `fuzz/` | cargo-fuzz targets (separate workspace, nightly); target logic in `wt-server::fuzz` / `wt-proto::fuzz` (feature `fuzzing`); seed corpus from `fuzz/make-seeds.py` (§9) |
| `README.md`, `CHANGELOG.md`, `SECURITY.md`, `LICENSE`, `NOTICE` | overview, changes, vulnerability reporting, Apache-2.0 |
| `rust-toolchain.toml` | Rust 1.98.1 (also `rust-version = "1.98"` in `Cargo.toml`) |
| `crates/wt-core/tests` | ported JS tests, behaviour tests, model-based proptest, peer groups |
| `crates/wt-bench` | `wt-bench` (timing + scaling), `wt-bench-mem` (memory) |
| `crates/wt-difftest`, `difftest/run.ts` | wire-level differential test: same random frame traces through the JS tracker and Rust `wt-proto` + `Shard` |
| `bench/fixtures/offer.sdp` | realistic 1.3 KB WebRTC data-channel offer used by the protocol benchmarks |
| `bench/js` | JS twins of every scenario, run against `../wt-tracker/src/fast-tracker.ts` |
| `bench/run.sh`, `bench/compare.ts` | run both sides and regenerate §11 |
| `docs/SPEC.md` | this specification |
| `docs/install-oracle-ampere-a1.md` | install guide for Oracle Cloud Ampere A1 with certbot (ports, stateless security rules, systemd, renewal by reload) |
| `examples/peer-groups/` | example peer groups level file (company site map, §13.9) |
| `monitoring/` | monitoring kit on `/metrics` alone: Grafana dashboard (`grafana-dashboard.json`), Prometheus alert rules (`alerts.yaml`), setup guide for Grafana Cloud's free tier or Prometheus (§13.7) |
| `AGENTS.md` | agent-neutral working rules (spec upkeep, checklist); `CLAUDE.md` imports it |
| `.agents/skills/` | shared agent skills; `.claude/skills` symlinks here |
| `scripts/check-spec.sh` | fails when code changed without a `docs/SPEC.md` change |

## 3. Concepts and data model

| Concept | Identity | Notes |
|---|---|---|
| Connection | `ConnId(u64)`, opaque, from the I/O layer | carries **any number of peers** |
| Peer | `peer_id: Key` | belongs to exactly one connection |
| Swarm | `info_hash: Key` | exists only while it has members |
| Membership | (peer, swarm) | a peer can be in **any number of swarms**; holds `last_seen`, `completed` |

So one web client (one connection) may announce several peer_ids, and each peer_id may be in
several swarms at once.

**Key:** the unescaped bytes of `info_hash` / `peer_id`, stored inline (no heap):
`MAX_KEY_LEN = 40` bytes, which covers 20-character binary strings even when every character
is ≥ 0x80 (2 bytes in UTF-8). Longer keys are rejected (§5.8).

**Storage** (indices are `u32`):

```text
swarms:  Slab<Swarm  { slots: Vec<Slot{conn, member}>, completed, cursor, info_hash,
                       groups: Option<Box<SwarmGroups { slots: Vec<u32>,
                                                        buckets: Option<Buckets> }>> }>
peers:   Slab<Peer   { conn, members: SmallVec<[{swarm, member}; 2]>, peer_id }>
members: Slab<Member { peer, swarm, pos, last_seen, completed }>
swarm_by_hash, peer_by_id: hashbrown::HashTable<u32>     // keys read from the slabs
conn_peers: HashMap<ConnId, SmallVec<[u32; 2]>>
hasher: foldhash, randomly seeded (HashDoS-resistant); rng: fastrand, seeded per shard
peer_groups: Vec<u32>                     // `levels` per peer index; peer groups on only
offers_by_level: [u64; MAX_GROUP_LEVELS + 2]
```

- `Swarm.slots` caches each member's connection, so offer fan-out reads one contiguous array.
- `Member.pos` is the member's index in `Swarm.slots`. Removal is a swap-remove that fixes the
  moved member's `pos` in O(1).
- **Peer groups** (`Settings::peer_groups`, off by default; §5.2): `Groups = [u32; 8]`
  (`MAX_GROUP_LEVELS = 8`), one group id per level, `0` = no group at that level. A peer takes
  the groups of the announce that creates it and keeps their first `levels` ids
  (`peer_groups[p * levels..]`). Each swarm keeps its slots' group ids in `groups.slots`
  (`levels` per slot, in slot order, swap-removed with `slots`: 4 B per level per membership);
  `groups` is boxed, so that it adds only 8 B to a swarm while off. A swarm of
  `BUCKETS_FROM = 128` members or more also has `Buckets` (in `groups.buckets`): per level a
  `HashMap<group, SmallVec<[slot pos; 2]>>` (foldhash) and `bpos` (per slot position, its index
  in its group's list; `u32::MAX` for group 0). A push appends to the list; a slot swap-remove
  is mirrored in the lists and `bpos` in O(levels). Buckets are dropped when a removal leaves
  fewer than `BUCKETS_BELOW = 64` members (hysteresis). Off: none of this state exists.

## 4. Invariants

These must hold after every public call. `Shard::check_invariants()` verifies them, and the
tests call it after every step.

1. No swarm is empty, and every swarm is indexed by its `info_hash`.
2. For every slot at position `i` of swarm `s`, its member has `swarm == s`, `pos == i`, and its
   peer's `conn` equals the slot's `conn`.
3. `swarm.completed` equals the number of members with `completed == true`.
4. No peer is without memberships. Every peer is indexed by its `peer_id`, and a peer is in a
   given swarm at most once.
5. Every peer's membership list matches the members table (`member.peer`, `member.swarm`).
6. `conn_peers[c]` lists exactly the peers whose `conn == c`, and is never empty.
7. Totals agree: Σ slots = Σ peer memberships = members; the index table sizes equal the slab
   sizes.
8. Peer groups off: no `peer_groups` and no swarm `groups`. On: every peer has groups; every
   swarm has `groups`, and `groups.slots` has `levels` ids per slot, equal to the slot's peer's groups; a swarm of
   ≥ `BUCKETS_FROM` members has buckets with `levels` levels and one below `BUCKETS_BELOW` has
   none; in buckets, each slot with a group ≠ 0 is in exactly its group's list at every level,
   `bpos` points back to it, and no list is empty or holds other entries.

## 5. Behaviour

### 5.1 Announce (`Request::Announce`)

Input: `info_hash`, `peer_id`, `event` (`None` | `Started` | `Completed`), `left_zero`,
`numwant: Option<u32>`, `offers: Option<&[O]>`, `groups: &Groups` (the connection's peer groups,
`NO_GROUPS` when off; used only when a peer is created, steps 2 and 3).

1. Both keys must be ≤ `MAX_KEY_LEN`, otherwise `Err(KeyTooLong)` with no state change.
2. If `peer_id` is known on a **different** connection, that peer is removed entirely (all its
   swarms, `peer_removed` emitted) and recreated on the new connection.
3. Get or create the swarm. Then one of:
   - new peer: create it plus its membership;
   - known peer, new swarm: add a membership;
   - known membership: refresh `last_seen = now`.
4. `completed = (event == Completed) || left_zero`. When true, the membership becomes completed
   and is counted once. Completed **never reverts**.
5. Emit `announce_reply(conn, info_hash, interval = announce_interval, complete, incomplete)`,
   where `incomplete = members − complete`.
6. Fan out offers (§5.2).

### 5.2 Offer fan-out

- Skip if the swarm has ≤ 1 member, `offers` is `None`, or `numwant` is `None`.
- `n = min(members − 1, offers.len(), max_offers, numwant)`. The announcer never receives its own
  offer. Offers `0..n` go to `n` **distinct** receivers in order. Each receiver gets
  `offer(to_conn, from_peer_id, info_hash, &offers[i])`.
- If `n == members − 1`, every other member gets one offer, in swarm order.
- Otherwise the receivers are chosen by `Settings::offer_selection`:

| Strategy | Receivers | RNG per announce | Neighbour co-selection¹ |
|---|---|---|---|
| `RandomSample` **(default)** | uniformly random set of `n` distinct others (Floyd's algorithm) | `n` | ≈ 0.20 (uniform) |
| `RandomWindow` (JS behaviour) | contiguous window from a random start, wrapping, skipping self | 1 | ≈ 0.83 |
| `RoundRobin` | contiguous window from a per-swarm cursor that continues where the last announce stopped | 0 | ≈ 0.82 |

¹ P(two adjacent swarm entries both receive offers | either does), with 10 receivers out of 29
others; measured by `random_sample_does_not_cluster_neighbours`. Adjacent entries are roughly
peers that joined at the same time. All three strategies give every peer the same chance of
receiving offers. Only `RandomSample` makes the receivers of one announce independent of each
other.

**Peer groups** (`Settings::peer_groups = Some { levels, random_permille }`): replaces
`offer_selection` when `0 < n < members − 1` (with `n == members − 1` every other member gets an
offer as above, counted as fill). The `n` distinct receivers are chosen in this order:

1. **Random share:** `q = ⌊n × random_permille / 1000⌋`, plus 1 with probability
   `(n × random_permille mod 1000) / 1000` (one RNG draw); `q` uniformly random others.
2. **Levels**, finest first (`0..levels`; a level where the announcer's group is 0 is skipped):
   uniformly random others in the announcer's group at that level, not chosen yet, up to the
   number still missing. Candidates come from the bucket list, or, in a swarm without buckets,
   from a scan of `groups.slots`.
3. **Fill:** uniformly random others not chosen yet, up to `n`.

Sampling (`pick`): candidate sets of ≤ 16 are filtered (self and chosen removed) and sampled by a
partial Fisher–Yates; larger sets by rejection sampling (at most `8k + 32` draws for `k`
receivers), then, only if still short, in order from a random start. Offers `0..n` go to the
receivers in the order chosen. `offers_by_level` counts receivers per level, random share and
fill (`Shard::offer_counters()`; `wt_offers_by_level_total`, §13.7). Peer groups off: the
behaviour and RNG use are exactly as without the feature.

### 5.3 Answer (`Request::Answer { info_hash, peer_id, to_peer_id, answer }`)

Delivered (`answer(target.conn, answer)`) only if the swarm `info_hash` exists, the sender
`peer_id` is a peer of the requesting connection and a member of that swarm, and `to_peer_id` is
a member of that swarm too. Otherwise it is dropped (`answer_dropped()`, counted as
`wt_dropped_answers_total`), never an error, so the connection stays open: an answer racing a
disconnect, a stop or a quality switch is normal. Each check is a hash lookup and a scan of the
peer's few memberships (§8: JS delivers to any known `to_peer_id` and fails on an unknown one).

### 5.4 Stop (`Request::Stop { info_hash, peer_id }`)

If the swarm, the peer and their membership all exist and the peer belongs to the requesting
connection, the membership is removed. A peer left without memberships is removed
(`peer_removed`). Anything else is a silent no-op: an unknown swarm or peer, and a stop from
another connection (a client cannot remove other viewers, whose peer_ids it learns from offers;
a late stop from a connection the peer_id left is ignored too; §8).

### 5.5 Scrape (`Request::Scrape { info_hashes }`)

`info_hashes: &[&[u8]]` produces one entry per requested hash, in order, with zeros for unknown
hashes. There is no scrape of all swarms (a scrape without `info_hash` gets no reply,
§7.1, §8). Each entry is `scrape_entry(conn, info_hash, complete,
incomplete, downloaded = complete)`, and the reply always ends with `scrape_end(conn)`, even when
it is empty.

### 5.6 Disconnect (`Shard::disconnect(conn)`)

Removes every peer of the connection, with one `peer_removed` per peer. An unknown connection is
a no-op.

### 5.7 Expiry (`Shard::expire(now) -> usize`)

Removes every membership with `now − last_seen > 2 × announce_interval` (strictly greater,
saturating), then every peer left without memberships (`peer_removed`). Returns the number of
memberships removed. The caller decides when to run it; the JS tracker sweeps every
`announce_interval`.

### 5.8 Errors (`TrackerError`)

| Error | When | State change |
|---|---|---|
| `KeyTooLong` | announce with `info_hash` or `peer_id` > `MAX_KEY_LEN` | none |

Answer, stop and scrape never fail. Malformed JSON and missing fields will be rejected by the protocol
layer before reaching the core.

### 5.9 Outbox events

`announce_reply`, `offer`, `answer`, `answer_dropped` (§5.3), `scrape_entry`, `scrape_end`,
`peer_removed`. All are
called synchronously during the call that causes them, with borrowed arguments: copy or
serialize before returning. `peer_removed` is emitted for disconnect, a stop of the last swarm,
expiry, and a connection change. It corresponds to JS `onRemovePeer`.

## 6. Settings

| Field | Default | Meaning |
|---|---|---|
| `max_offers` | 20 | max offers forwarded per announce |
| `announce_interval` | 20 | seconds; sent in replies; expiry timeout is 2× this |
| `offer_selection` | `RandomSample` | §5.2 |
| `peer_groups` | `None` | `Some(PeerGroupSettings { levels: 1..=8, random_permille: 0..=1000 })` turns peer groups on (§3, §5.2) |

`Shard::new(settings, seed)`: `seed` seeds the offer RNG (deterministic tests).

## 7. Wire protocol (`crates/wt-proto`)

`wt_proto::handle(shard, now, conn, frame, &mut Encoder) -> Result<(), ProtoError>` parses one
WebSocket text frame, applies it to the shard and appends the outgoing messages to the encoder
(`handle_with::<B>` picks the parser backend, §7.4). **Every `Err` means: close the connection
and call `Shard::disconnect(conn)`**, as the JS server does (`ws.close()` → `onClose` →
`disconnect`). A rejected frame changes no state.

### 7.1 Incoming frames

The frame must be valid UTF-8 and a JSON object (whitespace around it is allowed, anything else
after it is not). Member names may use escapes. Duplicate members: the last one wins, like
`JSON.parse` (exception: two `to_peer_id` members in an answer → `BadField`). Unknown members are
ignored but still validated (answers forward them).

| Field / case | Rule (same as the JS tracker) | Result |
|---|---|---|
| `action` | `"scrape"` → scrape; `"announce"` → by `event`; missing, not a string, or another value | `UnknownAction` |
| `event` | absent, `"paused"` or `"update"` → none (a periodic announce, handled like the reference `bittorrent-tracker`: the peer is added if unknown, `left` 0 completes it, its offers go out; with an `answer` it is an answer; `"paused"`: BEP 21 partial seed, sent by libtorrent and Transmission on every announce; `"update"`: the reference tracker's name for event 0 of BEP 15, sent literally by some third-party clients); `"started"`, `"completed"`; `"stopped"` → stop; any other value, including `"Update"`, `"pause"` and `null` (the reference tracker also maps `null`, `""` and `"empty"` to `update`; both our trackers reject them, as no client was seen sending them) | `UnknownEvent` |
| answer | `event` none (row above) and `answer` present with **any** value (even `null`) | answer |
| announce `info_hash`, `peer_id` | must be strings (`BadField`); decoded > 40 bytes → `KeyTooLong`; lone surrogate → `BadField` | `Announce` |
| `numwant` | a number with an integral value (`Number.isInteger`: `10`, `10.0`, `1e1`, `1e300`) → `Some(clamp(n, 0, u32::MAX))` (negative → 0 offers); anything else (`2.5`, `"10"`, `null`, absent) → `None` | |
| `left` | a number equal to 0 (`0`, `-0`, `0.0`) → `left_zero`; `"0"` is not | |
| `offers` | absent → `None`; an array whose items are objects with `offer` an object or array (JS `typeof "object"`, not `null`) → one `Payload::Offer { offer_id, sdp }` per item (raw values, `None` if absent); anything else | `BadField("offers")` |
| answer `to_peer_id` | a string ≤ 40 bytes (`BadField` / `KeyTooLong`); the key must be spelled literally (escaped spelling → `BadField`) | |
| answer `peer_id` | must be a string; decoded (the sender, §5.3; an id that cannot be a key matches nothing: dropped) | `BadField` |
| answer `info_hash` | must be a string (the swarm, §5.3); decoded, also for shard routing (an id that cannot be a key: dropped) | `BadField` |
| answer body | the frame with the `to_peer_id` member (and one adjacent comma) cut out: `Payload::Answer { head, tail }`, two slices, no copy | |
| stop `peer_id` | must be a string | `BadField` |
| stop ids that cannot match (non-string `info_hash`, > 40 bytes, lone surrogate) | no-op | `Ok` |
| scrape `info_hash` | absent → ignored: no reply, no error, the connection stays open (§8); string → that one; array → its string elements in order (others skipped); any other value → none (`"files":{}`) | `Scrape` |

### 7.2 Outgoing messages

Byte-identical to `JSON.stringify` of the JS tracker's message objects:

| Message | Layout |
|---|---|
| announce reply | `{"action":"announce","interval":N,"info_hash":S,"complete":N,"incomplete":N}` |
| offer | `{"action":"announce","info_hash":S,"offer_id":RAW,"peer_id":S,"offer":{"type":"offer","sdp":RAW}}`; `offer_id` / `sdp` omitted when absent; other offer fields dropped |
| answer | `head` + `tail`: the received answer without `to_peer_id`, all other members in order |
| scrape | `{"action":"scrape","files":{S:{"complete":N,"incomplete":N,"downloaded":N},…}}`; a repeated hash keeps its first entry |

- `S` (ids, hashes) is written like `JSON.stringify`: `"` and `\` escaped, `\b \t \n \f \r`, other
  characters below 0x20 as `\u00xx` (lowercase), everything else raw UTF-8.
- `RAW` values (`sdp`, `offer_id`, the answer body) are copied verbatim from the received frame:
  never decoded or re-encoded. They equal JS output byte for byte when the input is canonical
  (`JSON.stringify` output, which is what browsers send); otherwise they are semantically equal.

### 7.3 Errors (`ProtoError`)

| Variant | When |
|---|---|
| `InvalidJson` | not UTF-8, not JSON, or data after the object |
| `NotAnObject` | valid JSON whose top level is not an object (including `null`) |
| `UnknownAction` / `UnknownEvent` | §7.1 |
| `BadField(name)` | a field with the wrong type or an unsupported form (§7.1) |
| `KeyTooLong` | announce `info_hash` / `peer_id` or answer `to_peer_id` > 40 bytes |
| `Tracker(TrackerError)` | rejected by the core (§5.8); unreachable from frames (keys are checked when parsing) |

### 7.4 Parser backends, encoder and allocation

| Backend | How | Allocation per message (steady state) | Default |
|---|---|---|---|
| `SerdeJson` | `serde_json` borrowed visitors + `&RawValue`; UTF-8 of the whole frame validated first (skipped values are forwarded) | **zero** (tested) | yes |
| `Sonic` (cargo feature `sonic`) | `sonic-rs` validating lazy object/array iterators (its serde path copies every escaped string, i.e. every SDP) | zero-copy, but ~26 small allocations per 10-offer announce (member keys), none ≥ 256 bytes (tested) | no |

- Ids are unescaped directly into the inline `Key`; offers are kept in `SmallVec<[Payload; 20]>`;
  only scrape hashes with escapes allocate (`Cow`).
- `handle_with::<B>` = `B::parse` + `apply(shard, now, conn, &NO_GROUPS, &Message, out)`;
  `apply(shard, now, conn, groups: &Groups, &Message, out)` takes the connection's peer groups
  (§13.9). `Message::route_info_hash()`
  gives the `info_hash` that picks the shard (`None` for scrapes, unmatchable stops, answers
  without a usable string `info_hash`).
- `OwnedMessage::new(frame: Bytes, &message)` makes a parsed message `Send` without copying (the
  frame plus offsets); `.message()` gives it back.
- `Encoder`: one byte buffer plus a message index. `messages()` yields `(ConnId, &[u8])` in emission
  order, `removed()` the `peer_removed` events, `bytes()` the total size; `clear()` keeps capacity;
  `take()` moves all messages out as a `Batch` (one `Bytes` buffer, each message a slice of it).
  A batch stays allocated while any of its messages waits in a connection queue, so it keeps at
  most twice its size: a batch that fills less than half of the buffer is copied into an
  exact-size `Bytes` and the buffer is reused (an empty batch allocates nothing); a larger one
  is moved out without a copy, and the next buffer gets the old capacity, at most 64 KiB
  (`KEEP_CAPACITY`).
  Integers via `itoa`. `counters()`: messages and JSON bytes produced since the encoder was
  created, per kind (`announce_replies`, `offers`, `answers`, `scrapes`; `Count { messages,
  bytes }`), not reset by `clear()` / `take()`.

## 8. Differences from the JS `FastTracker`

| Topic | JS | Rust | Why |
|---|---|---|---|
| Partial offer fan-out | random window | `RandomSample` by default; window and round-robin available | no clustering of receivers; costs about 30 ns per announce |
| Peer groups (`peerGroups`, §13.9) | none | optional, off by default: offers to the announcer's own network / site / file-defined groups first, with a random share | local peering for company networks and ISPs; off = the same behaviour as before |
| Key length | any string | ≤ 40 bytes, else `KeyTooLong` | inline keys, no allocation |
| Time | `performance.now()` ms, internal `setInterval` sweep | caller passes `now` seconds and calls `expire` | sans-IO, deterministic |
| Malformed `offers` | error only when an offer is actually sent (swarm > 1, integer `numwant`), after the reply and possibly some offers went out | `BadField("offers")` before anything happens, whenever offers are malformed | all-or-nothing; affects only malformed clients |
| Scrape with repeated hashes | one entry (object keys) | core reports each; the encoder keeps the first | same on the wire |
| Scrape without `info_hash` | reply with every swarm | ignored: no reply, no error (as aquatic_ws) | the reply was larger than `maxBackpressure` (1 MiB) in production and dropped anyway; building it stopped a worker for seconds and lists every info_hash to anyone; clients always send `info_hash` |
| Raw `sdp` / `offer_id` / answer body | re-serialized canonically | forwarded verbatim | zero-copy; byte-identical for canonical input, semantically equal otherwise |
| Invalid UTF-8 | replaced with U+FFFD | `InvalidJson` | text frames must be UTF-8 |
| Lone surrogate (`\ud800`) | accepted | `SerdeJson`: `BadField` in ids, forwarded verbatim elsewhere; `Sonic`: `InvalidJson` anywhere | no UTF-8 encoding exists |
| Two `to_peer_id` members in an answer | both removed | `BadField("to_peer_id")` | a cut would forward the other copy |
| `to_peer_id` key spelled with escapes | removed | `BadField("to_peer_id")` | never produced by `JSON.stringify` |
| Integer-like member names (`"1"`) | reordered first when re-serialized | order preserved | JS object key order quirk |
| Frame `null` | **uncaught `TypeError`** in the message handler (`null.action`) — a crash path | `NotAnObject` → close | JS bug |
| permessage-deflate, `compression: 1` (both defaults) | `permessage-deflate; client_no_context_takeover; server_no_context_takeover`, client messages inflated, replies never compressed (`send(msg, false, false)`) | the same (header compared by the smoke check) | parity |
| `compression` > 1 (dedicated compressor) | per-connection compressor | treated as 1 (warning at startup) | no per-connection zlib state |
| Offer with `server_max_window_bits=N` | accepted without echoing it (RFC 7692 §7.1.2.1 requires the echo) | `; server_max_window_bits=N` echoed | RFC |
| `x-webkit-deflate-frame` (old Safari) | negotiated | not negotiated | obsolete |
| Compressed outgoing messages | never | messages ≥ 1 KiB (offers) when negotiated; `compressOutgoingMinSize: 0` = never | ~25% less egress at no measurable CPU on production traffic (§12) |
| Inflated message > `maxPayloadLength` / corrupt | connection closed | close 1009 / 1007 | |
| Answer without a string `info_hash` | single tracker: delivered; multi-worker: error | `BadField("info_hash")` → close | the swarm is needed to check the answer (§5.3) |
| `/stats.json` | `torrentsCount`, `peersCount`, `servers`, `memory` (`process.memoryUsage()`), `peersCountPerInfoHashPerTracker` | a small summary (§13.5), `?infoHash=` for one swarm; counters in `/metrics` (§13.7) | the per-info-hash list cost ~500 KB and a copy of every swarm per request in production |
| Logging | `debug` module (`DEBUG=wt-tracker:*`), off by default | logfmt events on stderr, `logLevel` (§13.8) | runtime errors, rejections and closes were silent |
| Message rejected on another worker | (single tracker) | close 1008, like a local rejection | |
| Slow receivers | uWS buffers up to its backpressure limit | messages beyond `maxBackpressure` (1 MiB) per connection are dropped | bounded memory |
| Peer identity | global per tracker (per worker in multi-worker) | per shard | sharding |
| Stop from another connection | removes the peer | no-op (§5.4) | hardening: peer_ids are public (offers carry them), so any client could remove other viewers |
| SIGTERM / SIGINT | process exits at once, connections dropped | graceful shutdown: close 1001, up to `shutdownTimeout` (§13.6) | deployments (docker stop, systemd) |
| Answer outside the rules of §5.3 (target or sender not in the answer's swarm, a sender of another connection, unknown target) | delivered to any known `to_peer_id`; unknown target → `TrackerError` → close | dropped, connection kept, `wt_dropped_answers_total` | hardening: no forged senders or answers into other swarms; dropping, not closing, because an answer can race a disconnect or a quality switch |

## 9. Testing requirements

- `cargo test --workspace`, `cargo clippy --workspace --all-targets -- -D warnings`,
  `cargo fmt --all --check` and `scripts/check-spec.sh` must pass. CI
  (`.github/workflows/ci.yml`, Ubuntu, toolchain from `rust-toolchain.toml`) runs them on every
  pull request and push to `main`: job `check` (fmt, clippy, tests), job `spec`
  (`check-spec.sh` against the pull request's base or the previous `main`; label
  `spec-unchanged-ok` sets `SPEC_UNCHANGED_OK=1`), job `difftest` (`node difftest/run.ts`, Node
  26, against `Novage/wt-tracker` checked out at `WT_TRACKER_REF` next to this repository, after
  `npm ci`), job `fuzz` (below), and on pushes to `main`, nightly and manual runs job `autobahn`
  (`loadtest/autobahn.sh`, reports uploaded as an artifact). Nightly (03:00 UTC, schedule) runs
  every job. Benchmarks and load tests are not run in CI (they need an idle machine).
- **Fuzzing** (`fuzz/`, cargo-fuzz / libFuzzer, nightly Rust): every target must not panic for
  any input, and checks invariants that hold for every input:
  - `ws_frames`: a client byte stream (deflate on / off, payload limit and read chunk size from
    the first byte) through `parse_frame`, `Fragments` and `inflate`, fed in chunks like the
    driver: consumed lengths and payload ranges within the buffer, frames and messages ≤ the
    limit, control frames final and ≤ 125 bytes, `Incomplete` totals beyond the buffer, RSV1
    only with deflate, inflated ≤ the limit;
  - `deflate_roundtrip`: `deflate` then `inflate` returns the message, every window size;
  - `http_upgrade`: `parse_head`, `upgrade_response` with and without compression,
    `path_matches`, `negotiate`: a well-formed `101` (every header line `Name: value`, no CR /
    LF in values, so echoed request values cannot inject headers), the extension header only
    when negotiated, outgoing windows 9..15 or none; the parsed `Authorization` through
    `auth::Credentials::check` (passes only if it decodes to the configured credentials);
  - `protocol`: frames (`0xFF`-separated, connection and kind from the first byte) parsed and
    applied to a shard with disconnects and expiry, both directly and through
    `OwnedMessage::copy_from` on a second shard with the same seed: `check_invariants` after
    every step, identical output on both paths, every outgoing message valid JSON for a known
    connection (checked with `serde::de::IgnoredAny`: a `serde_json::Value` with the `raw_value`
    feature rejects the valid key `"$serde_json::private::RawValue"`, which a client can send as
    an info_hash; CI crash 2026-10-05, now a unit test and the seed `reserved-key`).

  CI job `fuzz`: each target 60 s on pull requests and pushes, 20 min nightly (`-timeout=10`,
  `-rss_limit_mb=4096`), the corpus found so far restored from the Actions cache, crash inputs
  uploaded as artifacts. Seeds (`fuzz/corpus/<target>/seed-*`, committed, written by
  `fuzz/make-seeds.py`) cover every frame kind, compressed and fragmented messages, an upgrade
  with all handled headers, and a swarm with offers, answer, scrape, stop, disconnect and expiry.
  `cargo test` also runs every target on stable over the seeds plus 2000 mutations of them
  (`wt-server` and `wt-proto` unit tests). Last local run (M1, 2026-10-02, nightly 1.101,
  cargo-fuzz 0.13.2): 60 s per target, 1.19 M inputs in all, no crash, timeout or failed check;
  coverage (edges) `ws_frames` 774, `deflate_roundtrip` 684, `http_upgrade` 932, `protocol`
  2527, still growing when the time ran out.
- `tests/announce.rs` and `tests/simulation.rs` port the JS tests and must keep passing.
- `tests/behaviour.rs` must have at least one test per rule in §5 and per strategy in §5.2.
- `tests/model.rs` compares random operation sequences against a naive model, for **every**
  `OfferSelection` variant. New operations or semantics must be added to the model. It models
  answers (§5.3) and stop ownership (§5.4); `model.proptest-regressions` keeps the shrunk
  counterexamples of a run without those checks (a stop and an answer from another connection),
  replayed before new cases. `shard_matches_model_peer_groups` runs it with peer groups on (2
  levels; the model checks counts, distinct receivers and never self).
- `tests/simulation.rs` also runs with peer groups on (3 levels, 250‰).
- `tests/peer_groups.rs` (§5.2): buckets built and dropped through joins, stops and disconnects
  of up to 400 peers (invariants after every step; swarm ≥ 200 then < 64), offers to the own
  network then the own site with and without buckets (counters per level), a peer without
  groups served by the fill, the random share kept within ±2% over 2000 announces.
- Every public behaviour change must go through `check_invariants()` in tests.
- `crates/wt-proto/tests` (each runs against **every** compiled-in backend; `cargo test
  --workspace` enables `sonic` through `wt-bench`):
  - `parse.rs`: one test per rule of §7.1, plus errors, duplicates, whitespace and the answer cut
    at first / middle / last position;
  - `encode.rs`: golden bytes for every message of §7.2, captured from node `JSON.stringify`;
  - `alloc.rs`: the allocation guarantees of §7.4 (counting allocator);
  - `roundtrip.rs` (proptest): arbitrary Unicode ids, sent canonically or fully `\u`-escaped,
    decode to the same `Key` and re-encode exactly like `serde_json::to_string` (=
    `JSON.stringify`).
- **Differential test vs JS** (`node difftest/run.ts [traces] [ops] [first-seed]`, needs
  `../wt-tracker`), at the wire level. It generates seeded random traces of **raw JSON frames**
  over 1–6 connections, 1–10 peer_ids (non-ASCII and control characters, several per
  connection, ~8% connection moves) and 1–4 swarms: announces with every `event` / `left` /
  `numwant` form of §7.1, 0–12 offers (`offer_id` string / number / `null` / absent, `sdp` with
  CRLF, quotes, backslashes, U+2028, emoji, control characters, absent; array `offer`; extra
  members), answers (`answer` object / `null` / number, extra members, any member order,
  unknown targets, without `info_hash`, ~10% from another connection than the sender's), stops, scrapes (one / array with non-strings / number; not without `info_hash`, a §8
  difference), error frames
  that both sides reject without a state change (an unknown event is `"nope"`), announces with
  `"paused"` / `"update"` (periodic announces on both sides), disconnects, clock advances and expiry, with
  shuffled member order and ~6% non-canonical frames (whitespace, escaped spellings, duplicate
  members). JS runs each frame like `uws-tracker` (`JSON.parse` → `FastTracker` with fake clock,
  captured sweep and seeded `Math.random` → `JSON.stringify`; a `SyntaxError` / `TrackerError`
  closes the connection → `disconnect`; the deliberate answer rules of §5.3 are applied before
  `FastTracker` sees an answer: no string `info_hash` → error, otherwise dropped unless sender and
  target are members of the swarm and the sender is the connection's); Rust runs `wt-difftest` (`wt_proto::handle_with` +
  `Shard`, an error → `disconnect`) for **every** parser backend × `OfferSelection`. After every
  op it checks:
  - **equality JS ↔ Rust**: error flag, removed peers (as a set), full state (swarm → sorted
    peer_ids + completed count; peer_id → connection), and **sent bytes**: every non-offer
    message per connection and every offer message as a multiset of texts, byte for byte
    (compared after `JSON.parse` for non-canonical frames);
  - **the spec, on each side independently**: §5.1 reply; §5.2 offer count
    `n = min(others, offers, max_offers, numwant)` with exactly the first `n` payloads, receivers
    a sub-multiset of the other members' connections (all of them when `n == others`); §5.3 /
    §7.2 answers delivered exactly when §5.3 allows them (from the previous state), with the body
    (the frame minus `to_peer_id`), dropped otherwise, an error without `info_hash`; §5.5 scrape files;
    removed peers = peers that left the state or changed connection; expected errors; Rust
    `check_invariants()`.

- `crates/wt-server/tests/server.rs` (in-process server, real sockets): offers and answers across
  workers and shards (byte-exact), scrape merged across shards in request order, disconnect
  cleanup across shards, bad / oversized / invalid-UTF-8 frames close and remove peers, binary,
  fragmented and pipelined (same packet as the handshake) frames, an answer without `info_hash` rejected with 1 and 2 workers,
  idle timeout with pings, HTTP routes and ws path, origin rules, `maxConnections`, wss with a
  generated certificate, backpressure drops; `ConnId` packing unit test. Tests that need swarms
  spread over shards use `placement: "hash"`.
- `tests/placement.rs` (4 workers, `content` placement, shards from `/stats.json?infoHash=`,
  counters from `/metrics`): one
  swarm on one shard with every request local; video + audio of a connection on one shard with
  an offer / answer; a quality switch (new hash, stop of the old) on the same shard; a connection
  whose first message is a scrape is not moved and forwards; a ping before and messages after
  the first announce in the same packet move with the connection (pong and replies in order);
  moving wss connections keep their TLS session (several messages per TLS write, 57 KB offers
  afterwards); 50 concurrent first announces of new content bind one shard; an emptied swarm's
  binding is released at the expiry tick and can bind again. Moves are forced by a crowd of
  pinned idle connections (new content avoids the crowded worker), so they happen however the
  OS spreads accepts. The wss test's crowd is on another listener, so it uses `reusePort` (on
  Linux the kernel spreads its connections over the workers). `placement.rs` unit tests: claim / release semantics, 8 threads claiming
  1000 hashes concurrently (one owner each), the placement choices, busy averaging.
- WebSocket framing: `ws/codec.rs` unit tests (RFC 6455 example frame, every length boundary at
  every split point, protocol errors and close codes, fragment reassembly and misuse, unmasking)
  and a property test with tungstenite as the oracle: random messages (incl. the 125/126 and
  65535/65536 boundaries) as masked, randomly fragmented frames with pings in between, fed in
  random chunks, must decode to the same messages. `tests/native.rs`: a frame written one byte
  at a time, 200 frames in one write, a 60 KB message over TLS records, the client's Finished and
  HTTP request in one TLS flight, and session resumption: after one full handshake a client
  resumes on every reconnect, even after 300 other clients' full handshakes (more than rustls'
  default 256-entry session cache holds, which alone would force a full handshake again); a
  ~12 KiB first TLS record (a request head over the 8 KiB limit) sent as 9,000 bytes, then the
  rest 300 ms later, is rejected and closed while the worker keeps serving `/metrics` (the
  production stall: the old reader never closed it).
- **Autobahn testsuite** (`loadtest/autobahn.sh`, docker image `crossbario/autobahn-testsuite`,
  fuzzing client against the `ws-echo` example over ws and wss, including the permessage-deflate
  cases 12.* / 13.*; the echo server negotiates compression and compresses every reply): no case
  may be FAILED. The cases run per server in groups (1–7, 9–10, 12.1–12.2, 12.3, 12.4, 12.5, 13.1–13.2, 13.3,
  13.4, 13.5–13.7), one wstest process each; a group whose run lost a
  connection through Docker Desktop's `host.docker.internal` (wstest then skips the rest of the
  run), or whose container ended with an error (its status, log tail, `free -m` and the kernel's
  out-of-memory lines from `dmesg` are printed; wstest runs unbuffered, so a killed run still
  leaves its log), is run again, up to 3 attempts. Reports in `target/autobahn/reports-<server>-<group>`,
  merged into `target/autobahn/merged.json`. Last result (M1, 2026-10-02):
  517 cases each over ws and wss — 503 OK, 11 NON-STRICT (3.2, 3.3, 4.1.3, 4.1.4, 4.2.3, 4.2.4,
  5.15, 6.4.1–6.4.4: invalid UTF-8 detected when a fragmented message completes, not at the
  first bad fragment; a ping queued before an invalid frame is still answered), 3 INFORMATIONAL,
  0 FAILED.
- permessage-deflate: `ws/deflate.rs` unit tests (negotiation table: Chrome / Firefox offers,
  `server_max_window_bits` echo, 8 → no outgoing compression, unknown / repeated / bad
  parameters declined, the next offer tried, x-webkit declined; RFC 7692 §7.2.3 example frames;
  inflate limit → 1009, corrupt → 1007, the inflater reset after errors; deflate round trip for
  every window size, checked with miniz_oxide) and a property test: random messages compressed
  by miniz_oxide (final-block streams, every level) inflate to the original and fail above the
  limit. `codec.rs`: RSV1 only when negotiated and only on a first data frame (not on
  continuation or control frames; RSV2 / RSV3 never). `tests/compression.rs` (blocking raw
  client, plain and rustls): the negotiated header, compressed single and fragmented announces,
  uncompressed replies by default, no extension without an offer or for an unacceptable one;
  `compression: 0` → RSV1 frame → 1002; inflated > `maxPayloadLength` → 1009, corrupt → 1007,
  invalid UTF-8 after inflating → 1007; `compressOutgoingMinSize` compresses only messages that
  long and only for clients that negotiated; a 40 KB compressed message in 4 fragments over TLS;
  connections that move at their first compressed announce keep compression; with the default
  (1024) an offer ≥ 1 KiB arrives compressed while short replies do not, and `/metrics`
  counts the received and sent messages and bytes, the deflated and inflated bytes and
  socket bytes (a connection moved at its first message is counted once).
  `wt-proto/tests/encode.rs`: `Encoder::counters` per kind, kept across `clear` / `take`.
- `tests/shutdown.rs` (its tests run one at a time, through a static `tokio::sync::Mutex`: each
  binds `127.0.0.1:0`, and a port freed by one test's shutdown could go to another test's new
  listener): a graceful shutdown closes every connection with 1001 and returns once
  they are closed, then nothing accepts on its port (a connect fails, or is a TCP self-connect:
  the freed port can become the client's own source port); a zero timeout returns at once with a client that
  never answers; the `wt-tracker` binary (Unix) closes with 1001, logs `event=stopped` and exits
  0 on SIGTERM (its address is read from the `event=listening` log line); on SIGHUP it logs
  `tls_reloaded` (with the new `not_after`) after the certificate files changed, its wss:// listener
  then serves the new certificate to a new client (a fresh client config: a resumed session
  reports the first certificate), `tls_unchanged` otherwise, keeps running and keeps its
  connections; a SIGHUP while it is blocked reading its
  configuration from a FIFO does not kill it and becomes a `reload_requested` after `started`
  (the test waits until the child has opened the FIFO, proven by a non-blocking open for
  writing succeeding, and keeps it open so the child is still reading: no fixed delay). A
  panicking binary test kills its child (`KillOnPanic`), so a failure cannot hang the run.
- TLS reload (`tests/native.rs`): `Server::reload_tls` swaps certificate A for B (new
  connections get B, a connection opened before keeps working, a ticket from A still resumes);
  new files are served only after a reload; B's key with a new certificate is rejected (on
  every reload) and B kept; the fixed files then load, and the same files again are
  unchanged; `wt_tls_reloads_total` (ok and error) and `wt_tls_certificate_expiry_seconds`.
  Unit tests (`tls.rs`): `notAfter` from UTCTime and GeneralizedTime; a swap, an unchanged
  reload, a rejected key reported on each reload, the counters; a client that prefers
  X25519MLKEM768 gets X25519. `logging.rs`: civil dates both
  ways.
- `crates/wt-server/src/groups.rs` unit tests (§13.9): level order and defaults (provider block
  on / off by files, explicit value, `providerBlock` position, errors), CSV tables (CIDR, single
  address, start–end, tab, quotes, extra columns, nested and partly overlapping ranges, whole
  address spaces, IPv6), bad lines with their line number, built-in levels (IPv4 / IPv6 masks,
  IPv4-mapped IPv6). `config.rs`: `peerGroups` off by default, the settings mapping, invalid
  `randomShare` / files.
- `tests/observability.rs` (§13.7): `/swarms` (top 3 of 6 swarms over 4 shards by peers,
  `total`, `missing` empty, `top=0` / default = all, `top=x` → 400, not on the public listener,
  its hex matching `?infoHash=`); connections counted by reason (`client_close`, `rejected`
  with `invalid_json`, `too_big`, `eof`, `bad_request`, `idle_timeout`); answers to an unknown
  peer spread over 4 shards (`hash`, some dropped by a remote shard) are counted in
  `wt_dropped_answers_total` and the connections stay open, while an answer without `info_hash`
  closes with 1008 (`bad_field`); no metrics listener unless configured; basic auth on the
  metrics listener (no header, a wrong password or user, another scheme → 401 with
  `WWW-Authenticate` on `/metrics`, `/swarms` and `/stats.json`; the right one → 200; its
  `/stats.json` has the public keys); an HTTPS metrics listener (plain HTTP gets no HTTP
  response, 401 without auth, its certificate reloaded by `Server::reload_tls` and shown in
  `wt_tls_certificate_expiry_seconds`) whose `/metrics` exports every `wt_*` / `process_*` name
  used by `monitoring/grafana-dashboard.json` and `monitoring/alerts.yaml` (the Linux-only
  series checked on Linux); `/origins` (connections and announced per origin over 2 workers,
  `""` without `Origin`, a 616-byte origin shortened, `top=1` with `total`, `top=x` → 400, not
  on the public listener, closed connections no longer counted, `missing` empty) and a
  connection moved at its first announce (4 workers, `content`) counted once; peer groups
  (§13.9: a CSV file level, `randomShare: 0`, 2 workers with `hash` placement, 6 swarms of 12
  loopback clients): every offer counted at `sameNetwork`, none at the other levels, `random` or
  `fill`, the file level labelled by its file name; the swarms on the other worker check that
  remote requests carry the connection's groups. `tests/suite`: a
  WebSocket waits while two silent TCP clients hold both places of `maxPendingConnections: 2`
  and is upgraded when one leaves (`wt_accept_waits_total` ≥ 1); the
  exact
  `/stats.json` keys, `?infoHash=` (unknown swarm, malformed → 400), `/metrics` only on its own
  listener, `wt_http_requests_total`; a partial seed announcing `"paused"` from its first
  announce on is added as incomplete, its offer is delivered and its connection stays open
  (`wt-proto/tests/parse.rs`: `"paused"` and `"update"` → no event; `"Update"`, `"pause"`,
  `"Paused"` stay `UnknownEvent`). Unit tests: logfmt quoting, RFC 3339 timestamps, the rate
  limit, label uniqueness, metric text escaping, info_hash hex and query parsing, the merge and
  order of `/origins` across workers and its `top` against a full sort, the `missing` workers of
  a gather; `conn.rs` (origins up to 512 bytes kept, a 267-byte valid origin exactly, longer ones
  shortened at a character boundary); `auth.rs`
  (right credentials in any scheme case pass; a wrong user or password, no `:`, empty, another
  scheme, bad base64 or no header fail); `config.rs` (the metrics pairs, empty and `:` values,
  the clear-text warning); `process.rs` (`stat`, `limits` and `netstat` parsing; on Linux, this
  process's files). The test
  helper `start()` adds a metrics listener on 127.0.0.1 (any port) unless the config has
  `metrics`. `wt-proto/tests/owned.rs`:
  `OwnedMessage` round trip (also across threads) and `Encoder::take`; a unit test in
  `encode.rs`: a 4 MiB batch is moved out and the next buffer has 64 KiB of capacity; a
  100-byte batch is copied out and the buffer reused.

  Offer receivers are not compared exactly: both sides choose them randomly, and the swarm order
  may legitimately differ after multi-peer removals (disconnect, expiry). The deliberate
  differences of §8 are not generated (covered by unit tests). Failing traces are saved to
  `difftest/failures/` and the run exits non-zero. Behaviour changes that intentionally diverge
  from JS must update both this harness and §8.

## 10. Benchmarks

Run `bench/run.sh`. It builds and runs `wt-bench`, `wt-bench-mem` and `bench/js/bench.ts` (JS
tracker from `../wt-tracker`, override with `WT_TRACKER_DIR`), then regenerates §11. Every
scenario exists in both Rust and JS with identical parameters, ids (`p`/`h` + 19-digit index)
and message counting. The tables check that both sides emit the same message counts.

| Scenario | Shape | Op |
|---|---|---|
| `join_one_swarm` | 100k peers (1 conn each) join 1 swarm | announce |
| `join_many_swarms` | 1M peers join 100k swarms (`i % 100k`) | announce |
| `multi_peer_join` | 100k conns × 3 peer_ids × 2 swarms (of 10k) = 600k memberships | announce |
| `reannounce` | every membership of `multi_peer_join` re-announces with 10 offers | announce |
| `reannounce_one_swarm` | every peer of `join_one_swarm` re-announces with 10 offers | announce |
| `*_window`, `*_round_robin` | the same, with the other `OfferSelection` (Rust only) | announce |
| `*_grouped` | the same with peer groups on (Rust only; 3 levels, random share 250‰; groups by connection: 4 per network, 64 per site, 1024 per provider block); the message counts must equal the JS twin's | announce |
| `answer` | 1M answers between pseudo-random members of one swarm, each from the sender's connection (`answer_pair`: target `t`, swarm `mp_swarm(t, 0)`, sender `t + MP_SWARMS`), all delivered | answer |
| `stop_all` | stop every membership of `multi_peer_join` | stop |
| `disconnect_all` | disconnect all 100k conns of `multi_peer_join` | disconnect |
| `expire_sweep` | `multi_peer_join` at t=0, even peers refreshed at t=30, sweep at t=45 | per membership scanned |
| memory | live heap after building `multi_peer_join` / `join_many_swarms`; `multi_peer_join_grouped`: `multi_peer_join` with peer groups on, as `*_grouped` (vs JS `multi_peer_join`) | bytes per membership |
| scaling | re-announce on 1/2/4/8 threads. Strong: one state split by `swarm % N`. Weak: a full copy per thread. | aggregate announces/s |
| `proto_parse_announce` | parse one of 1000 distinct ~14 KB announce frames (10 offers × 1.3 KB SDP from `bench/fixtures/offer.sdp`); JS: `StringDecoder` + `JSON.parse` like uws-tracker | parse |
| `proto_encode_announce` | encode reply + 10 offers from a parsed announce; JS: FastTracker's reused objects + `JSON.stringify` | encode |
| `pipeline_reannounce` | `multi_peer_join` state; frame → parse → shard → serialized messages (1000 distinct frames) | message |
| `pipeline_answer` | answer with a 1.3 KB SDP between members of one swarm (`answer_pair`), from the sender's connection, full pipeline | message |
| `*_serde_json`, `*_sonic` | Rust protocol scenarios per parser backend; compared with the JS twin | |

Protocol frames are built identically on both sides (ASCII), so the parsed / sent byte counts
must match ("Same messages" includes bytes). Caveats: core scenarios exclude JSON on both
sides. JS benefits from cached string hashes on pre-made ids in core scenarios; in production
every message brings fresh strings. Rust heap figures include `Vec` growth slack; on macOS, RSS
overstates because freed pages are retained.

## 11. Performance results

<!-- perf-tables:begin -->
- Generated by `bench/run.sh` on 2026-10-24. Do not edit by hand.
- Rust: {"arch":"aarch64","os":"macos","parallelism":8}
- JS: {"node":"v26.3.0","cpu":"Apple M1","parallelism":8}
- Median of 5 runs after 2 warmups. 10 offers per announce, numwant 10. Core scenarios count messages without serializing; `proto_*` / `pipeline_*` include JSON parsing and serialization (1.3 KB SDP per offer, ~14 KB per announce frame) and compare output bytes.
- Rust scenarios without a suffix use the default `RandomSample`; `_window` / `_round_robin` use the other strategies (JS always uses a random window). `_serde_json` / `_sonic` are the two `wt-proto` parser backends; JS uses `StringDecoder` + `JSON.parse` / `JSON.stringify` like uws-tracker.

### Time per operation

| Scenario | Ops/run | JS ns/op | Rust ns/op | Speedup | Same messages |
|---|---:|---:|---:|---:|:-:|
| join_one_swarm | 100,000 | 460.7 | 117.3 | 3.9× | yes |
| join_many_swarms | 1,000,000 | 721.3 | 210.7 | 3.4× | yes |
| multi_peer_join | 600,000 | 804.4 | 152.3 | 5.3× | yes |
| reannounce | 600,000 | 828.6 | 123.2 | 6.7× | yes |
| answer | 1,000,000 | 506.0 | 147.9 | 3.4× | yes |
| reannounce_one_swarm | 100,000 | 312.2 | 73.1 | 4.3× | yes |
| reannounce_window (vs JS reannounce) | 600,000 | 828.6 | 88.6 | 9.4× | n/a |
| reannounce_one_swarm_window (vs JS reannounce_one_swarm) | 100,000 | 312.2 | 49.0 | 6.4× | n/a |
| reannounce_round_robin (vs JS reannounce) | 600,000 | 828.6 | 77.0 | 10.8× | n/a |
| reannounce_one_swarm_round_robin (vs JS reannounce_one_swarm) | 100,000 | 312.2 | 45.7 | 6.8× | n/a |
| stop_all | 600,000 | 232.8 | 92.5 | 2.5× | yes |
| disconnect_all | 100,000 | 767.0 | 243.9 | 3.1× | yes |
| expire_sweep | 600,000 | 97.3 | 24.0 | 4.1× | yes |
| proto_parse_announce_serde_json (vs JS proto_parse_announce) | 20,000 | 16639.3 | 6908.9 | 2.4× | yes |
| proto_parse_announce_sonic (vs JS proto_parse_announce) | 20,000 | 16639.3 | 32502.3 | 0.5× | yes |
| proto_encode_announce | 20,000 | 7560.6 | 999.5 | 7.6× | yes |
| pipeline_reannounce_serde_json (vs JS pipeline_reannounce) | 20,000 | 27006.2 | 8152.1 | 3.3× | yes |
| pipeline_reannounce_sonic (vs JS pipeline_reannounce) | 20,000 | 27006.2 | 33801.9 | 0.8× | yes |
| pipeline_answer_serde_json (vs JS pipeline_answer) | 20,000 | 3132.1 | 921.2 | 3.4× | yes |
| pipeline_answer_sonic (vs JS pipeline_answer) | 20,000 | 3132.1 | 1150.4 | 2.7× | yes |

### Memory per membership (peer-in-swarm)

| State | Memberships | JS heapUsed B | Rust heap B (incl. Vec slack) | Rust RSS B |
|---|---:|---:|---:|---:|
| multi_peer_join | 600,000 | 156.7 | 152.5 | 92.8 |
| join_many_swarms | 1,000,000 | 233.6 | 233.9 | 282.2 |

### Multi-core scaling (re-announce, M announces/s)

Strong: one 600k-membership state split across N shards by `swarm % N`. Weak: every shard holds a full copy.

| Threads | JS strong | Rust strong | Rust/JS | JS weak | Rust weak |
|---:|---:|---:|---:|---:|---:|
| 1 | 1.80 (1.0×) | 7.71 (1.0×) | 4.3× | 1.70 (1.0×) | 8.19 (1.0×) |
| 2 | 2.08 (1.2×) | 9.76 (1.3×) | 4.7× | 2.49 (1.5×) | 9.78 (1.2×) |
| 4 | 3.40 (1.9×) | 17.18 (2.2×) | 5.1× | 3.60 (2.1×) | 14.82 (1.8×) |
| 8 | 4.40 (2.4×) | 32.17 (4.2×) | 7.3× | 4.80 (2.8×) | 19.76 (2.4×) |

### Load test (end to end, `loadtest/run.sh`)

- {"cpu":"Apple M1","cores":8,"os":"darwin 27.0.0","node":"v26.3.0"}; client and server on the same machine.
- 100 swarms, 10 offers per announce (1.3 KB SDP), every offer answered, 15 s steady phase. Servers with `compression: 0` except in the deflate profile (the tungstenite client does not offer permessage-deflate anyway). `js-workers` = JS multi-worker tracker, `rust-1` / `rust-n` = 1 / all-core workers, `rust-n-hash` = all-core workers with `placement: "hash"`. Profile media: 2 swarms per connection (video + audio), video quality switch every 10 s among 4. Profile deflate: like light, but clients offer permessage-deflate and compress everything they send; servers with `compression: 1` (Rust compressing outgoing messages ≥ 1 KiB, the default; `rust-n-in`: `compressOutgoingMinSize: 0`, inflating only, like JS; `rust-n-off`: `compression: 0`, the uncompressed baseline). Wire = bytes on the client sockets (own client, deflate profile only). Local % = requests applied on the connection's own worker (Rust).
- Wire smoke check (same messages from JS and Rust): **yes**.

| Profile / target | Conns (connected) | Announce every | Errors | Msgs/s (in + out) | Server CPU (cores) | CPU µs / msg | RSS MiB (idle) | RSS KiB / conn (above idle) | RTT p50 / p99 ms | Local % | Wire KiB/s server out / in |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| light js ws | 3000 (3000) | 5 s | 0 | 19,213 | 0.41 | 21.4 | 103.8 (92.2) | 35.4 (4.0) | 0.50 / 1.90 | – | – |
| light js wss | 3000 (3000) | 5 s | 0 | 19,209 | 0.45 | 23.5 | 116.0 (93.8) | 39.6 (7.6) | 0.56 / 1.86 | – | – |
| light js-workers ws | 3000 (2996) | 5 s | 4 | 19,180 | 0.84 | 43.7 | 467.6 (252.4) | 159.8 (73.6) | 0.54 / 18.50 | – | – |
| light js-workers wss | 3000 (3000) | 5 s | 0 | 19,204 | 0.65 | 33.9 | 210.7 (320.9) | 71.9 (0.0) | 0.52 / 2.86 | – | – |
| light rust-1 ws | 3000 (3000) | 5 s | 0 | 19,207 | 0.20 | 10.4 | 17.0 (3.3) | 5.8 (4.7) | 0.24 / 1.51 | 100.0 | – |
| light rust-1 wss | 3000 (3000) | 5 s | 0 | 19,207 | 0.24 | 12.6 | 25.5 (3.3) | 8.7 (7.5) | 0.24 / 1.31 | 100.0 | – |
| light rust-n ws | 3000 (3000) | 5 s | 0 | 19,206 | 0.23 | 11.7 | 18.5 (3.8) | 6.3 (5.0) | 0.22 / 1.04 | 100.0 | – |
| light rust-n wss | 3000 (3000) | 5 s | 0 | 19,206 | 0.27 | 14.2 | 36.3 (3.8) | 12.4 (11.1) | 0.24 / 1.14 | 100.0 | – |
| light rust-n-hash ws | 3000 (3000) | 5 s | 0 | 19,210 | 0.36 | 18.7 | 18.9 (3.8) | 6.5 (5.2) | 0.35 / 1.36 | 14.3 | – |
| light rust-n-hash wss | 3000 (3000) | 5 s | 0 | 19,210 | 0.39 | 20.1 | 37.5 (3.8) | 12.8 (11.5) | 0.37 / 1.44 | 12.8 | – |
| heavy js ws | 4000 (4000) | 1 s | 5 | 128,054 | 0.71 | 5.5 | 107.6 (94.2) | 27.5 (3.4) | 0.58 / 1.71 | – | – |
| heavy js-workers ws | 4000 (3940) | 1 s | 60 | 126,498 | 1.23 | 9.7 | 401.3 (183.8) | 104.3 (56.5) | 345.34 / 722.43 | – | – |
| heavy rust-1 ws | 4000 (4000) | 1 s | 0 | 128,048 | 0.46 | 3.6 | 24.7 (3.3) | 6.3 (5.5) | 0.27 / 1.61 | 100.0 | – |
| heavy rust-n ws | 4000 (4000) | 1 s | 0 | 128,054 | 0.62 | 4.8 | 26.3 (3.8) | 6.7 (5.8) | 0.29 / 1.75 | 100.0 | – |
| heavy rust-n-hash ws | 4000 (4000) | 1 s | 0 | 128,076 | 1.30 | 10.1 | 26.3 (3.8) | 6.7 (5.8) | 0.47 / 1.98 | 13.6 | – |
| media js ws | 3000 (3000) | 5 s | 0 | 46,630 | 0.48 | 10.3 | 105.5 (92.9) | 36.0 (4.3) | 0.66 / 2.15 | – | – |
| media js-workers ws | 3000 (2937) | 5 s | 63 | 45,606 | 0.86 | 18.8 | 502.3 (222.2) | 175.1 (97.7) | 0.60 / 1.90 | – | – |
| media rust-1 ws | 3000 (3000) | 5 s | 0 | 46,621 | 0.39 | 8.3 | 22.3 (3.4) | 7.6 (6.5) | 0.38 / 2.46 | 100.0 | – |
| media rust-n ws | 3000 (3000) | 5 s | 0 | 46,620 | 0.46 | 9.9 | 20.2 (3.8) | 6.9 (5.6) | 0.35 / 1.96 | 100.0 | – |
| media rust-n-hash ws | 3000 (3000) | 5 s | 0 | 46,632 | 0.96 | 20.6 | 22.4 (3.8) | 7.6 (6.3) | 0.50 / 2.10 | 13.4 | – |
| deflate js ws | 3000 (3000) | 5 s | 0 | 19,209 | 0.43 | 22.3 | 105.2 (93.7) | 35.9 (3.9) | 0.52 / 1.50 | – | 18,091 / 4,674 |
| deflate rust-1 ws | 3000 (3000) | 5 s | 0 | 19,210 | 0.45 | 23.2 | 18.4 (3.3) | 6.3 (5.1) | 0.27 / 0.95 | 100.0 | 10,419 / 4,675 |
| deflate rust-n ws | 3000 (3000) | 5 s | 0 | 19,208 | 0.50 | 26.2 | 21.6 (3.9) | 7.4 (6.0) | 0.28 / 0.99 | 100.0 | 10,418 / 4,674 |
| deflate rust-n-in ws | 3000 (3000) | 5 s | 0 | 19,209 | 0.34 | 17.7 | 18.9 (3.8) | 6.4 (5.1) | 0.34 / 1.15 | 100.0 | 18,092 / 4,674 |
| deflate rust-n-off ws | 3000 (3000) | 5 s | 0 | 19,214 | 0.25 | 13.1 | 18.3 (3.9) | 6.3 (4.9) | 0.27 / 1.30 | 100.0 | 18,096 / 17,808 |

### Load test vs aquatic_ws (Linux container, `loadtest/aquatic.sh`)

- {"where":"Docker Desktop Linux VM","cores":8,"kernel":"Linux 7.0.14-linuxkit aarch64","aquatic_rev":"a2ddc4b323c5aaf844ce32b655b0ffc8c4836cde"}; server and load generator in one container, sharing its CPUs. Same profiles and load generator as above.
- `aquatic-1` = 1 socket + 1 swarm worker (2 threads), `aquatic-n` = all cores split ¾ socket / ¼ swarm workers (io_uring, glommio, async-tungstenite, mimalloc); `rust-1` / `rust-n` = 1 / all-core workers (`rust-n` with `reusePort`, `content` placement).

| Profile / target | Conns (connected) | Announce every | Errors | Msgs/s (in + out) | Server CPU (cores) | CPU µs / msg | RSS MiB (idle) | RSS KiB / conn (above idle) | RTT p50 / p99 ms | Local % | Wire KiB/s server out / in |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| light aquatic-1 ws | 3000 (3000) | 5 s | 0 | 25,198 | 0.66 | 26.2 | 266.9 (45.5) | 91.1 (75.6) | 0.69 / 1.68 | – | – |
| light aquatic-1 wss | 3000 (3000) | 5 s | 0 | 25,203 | 0.66 | 26.3 | 293.8 (46.5) | 100.3 (84.4) | 0.70 / 1.73 | – | – |
| light aquatic-n ws | 3000 (3000) | 5 s | 0 | 25,203 | 1.96 | 77.7 | 394.0 (162.1) | 134.5 (79.2) | 0.68 / 3.83 | – | – |
| light aquatic-n wss | 3000 (3000) | 5 s | 0 | 25,200 | 1.96 | 77.9 | 415.2 (161.1) | 141.7 (86.8) | 0.64 / 7.73 | – | – |
| light rust-1 ws | 3000 (3000) | 5 s | 0 | 19,200 | 0.30 | 15.9 | 14.5 (2.8) | 4.9 (4.0) | 0.30 / 1.11 | 100.0 | – |
| light rust-1 wss | 3000 (3000) | 5 s | 0 | 19,201 | 0.36 | 18.9 | 45.3 (3.4) | 15.5 (14.3) | 0.37 / 1.22 | 100.0 | – |
| light rust-n ws | 3000 (3000) | 5 s | 0 | 19,201 | 0.36 | 18.5 | 17.4 (3.1) | 5.9 (4.9) | 0.33 / 1.17 | 100.0 | – |
| light rust-n wss | 3000 (3000) | 5 s | 0 | 19,203 | 0.41 | 21.2 | 34.5 (3.7) | 11.8 (10.5) | 0.35 / 1.26 | 100.0 | – |
| heavy aquatic-1 ws | 4000 (4000) | 1 s | 0 | 110,184 | 1.34 | 12.1 | 443.9 (45.5) | 113.6 (102.0) | 155.78 / 7634.94 | – | – |
| heavy aquatic-n ws | 4000 (4000) | 1 s | 0 | 167,445 | 5.08 | 30.4 | 463.7 (160.1) | 118.7 (77.7) | 0.82 / 24.64 | – | – |
| heavy rust-1 ws | 4000 (4000) | 1 s | 0 | 127,999 | 0.59 | 4.6 | 20.5 (2.9) | 5.2 (4.5) | 0.26 / 1.65 | 100.0 | – |
| heavy rust-n ws | 4000 (4000) | 1 s | 0 | 128,009 | 1.02 | 8.0 | 24.5 (3.1) | 6.3 (5.5) | 0.28 / 0.94 | 100.0 | – |
| media aquatic-1 ws | 3000 (3000) | 5 s | 0 | 60,048 | 0.84 | 14.0 | 281.2 (45.5) | 96.0 (80.5) | 0.62 / 1.65 | – | – |
| media aquatic-n ws | 3000 (3000) | 5 s | 0 | 61,146 | 2.76 | 45.2 | 414.5 (158.1) | 141.5 (87.5) | 0.48 / 7.60 | – | – |
| media rust-1 ws | 3000 (3000) | 5 s | 0 | 46,608 | 0.46 | 10.0 | 18.9 (2.8) | 6.5 (5.5) | 0.32 / 0.90 | 100.0 | – |
| media rust-n ws | 3000 (3000) | 5 s | 0 | 46,615 | 0.64 | 13.8 | 23.4 (3.1) | 8.0 (6.9) | 0.36 / 18.24 | 100.0 | – |
<!-- perf-tables:end -->

## 12. Open items

- **Memory:** about 150 B per membership, the same as JS. Shrinking the key to 24 bytes
  saved only 12%. Remaining costs are the per-connection map and slab/`Vec` growth slack.
- **Peer groups (done, off by default, §5.2, §13.9):** offers first to peers on the same
  network / site / file-defined group (company site map, ASN, country), with a random share
  against islands. First measurement (M1, machine not idle): `reannounce` 344 vs 121 ns,
  `reannounce_one_swarm` 154 vs 74 ns, 198 vs 153 B per membership; a first design with buckets
  from 32 members and a `Vec` per group cost 1079 ns and 457 B (bucket maps and one allocation
  per group in every small swarm). Planned: reload the CSV files on SIGHUP (today: at start
  only); network-health matching from client reports (not in the protocol today).
- **Parsing speed (protocol, next):** parsing is ~80% of the Rust pipeline (§11). Next step: a
  custom structural scanner (SIMD search for `"` / `\` plus control-character check, `memchr`
  or `std::simd`) behind the `Backend` trait.
- `sonic-rs` backend: ~5× slower than `serde_json` on aarch64 (M1; Ampere A1 is also NEON) for
  these string-heavy frames. Re-measure on x86 (AVX2); remove the backend if it stays slower.
- Optional: skip the UTF-8 check when the WebSocket layer already validated the text frame
  (costs ~0.5 µs per 14 KB).
- **Multi-core efficiency (done: `content` placement, §13.3):** with hash routing most offers
  and answers crossed workers (`rust-n` ~2.7× the CPU of `rust-1` at 128k msgs/s). Clients
  (p2p-media-loader: one WebSocket per tracker per player, shared by the video and audio streams
  and every quality; the old quality kept ~30 s after a switch) mostly use the swarms of one
  piece of content per connection. Swarms now follow the content and connections move once, at
  their first announce. Load test (M1, 8 workers, machine not idle, §11): requests 100% local in
  every profile (vs 11–17% with `hash`); CPU per message heavy 5.1 µs (`hash` 10.6, one worker
  4.0), media 10.1 µs (`hash` 17.1, one worker 7.8), light ws 12.8 µs (`hash` 23.0); RTT p50
  0.29 vs 0.49 ms (heavy); 0 errors. The remaining gap to one worker is not analysed yet (likely per-worker
  wake-ups with the load spread over 8 threads). An
  early variant also spilled new hashes from a worker above 1.25 × the mean request rate: it
  split contents (~90% local) for no gain while no worker was saturated; spilling now needs a
  saturated worker (§13.3), and new content is balanced by connection count (request rates lag
  behind a ramp).
- **aquatic_ws comparison (done, `loadtest/aquatic.sh`, §11):** in a Linux container (Docker
  Desktop VM on M1, 8 CPUs shared with the load generator), for the same useful traffic (the same
  announces, offers and answers delivered): `rust-n` uses 4.3–5.4× less CPU than `aquatic-n`
  (heavy: 1.0 vs 5.1 cores) and `rust-1` 1.8–2.2× less than `aquatic-1`; `aquatic-1` saturates in
  the heavy profile (74% of offers delivered, RTT p50 156 ms) while `rust-1` carries it on 0.6
  cores. Memory per connection above idle 4–7 KiB (ws) / 10–14 KiB (wss) vs 75–102 KiB
  (async-tungstenite buffers per connection), plus aquatic's fixed 45 / 160 MiB at idle; RTT p50
  0.26–0.37 vs 0.48–0.82 ms. aquatic also replies to every announce that carries an answer (the
  JS tracker and this server send nothing), so it sends ~10× more announce replies; its CPU µs /
  msg includes them. Where aquatic's CPU goes with many workers (every request crosses from a
  socket to a swarm worker and back) is not analysed.
- **permessage-deflate (done, §13.2):** `compression: 1` now negotiates like the JS tracker
  (header compared by the smoke check). Deflate profile (M1, §11; clients compress everything
  they send, like browsers): inflating client messages costs about 1 µs / msg (`rust-n` 12.4 vs
  11.4 µs with `compression: 0`; JS 14.9) and cuts client → server bytes 3.8× (4.7 vs 17.8
  MiB/s); outgoing compression of messages ≥ 1 KiB (`rust-n-out`) cuts server → client bytes by
  42% (10.4 vs 18.1 MiB/s) for +60% CPU (19.8 µs / msg, 0.38 vs 0.24 cores). Only announces are
  large; answers and replies stay under 1 KiB. Autobahn now includes 12.* / 13.*: 517 cases per
  server, 0 FAILED. Open: dedicated (context takeover) compression is not offered; a smaller
  outgoing threshold or a faster level was not measured.
- **Production canary (done, tracker.novage.com.ua, 2026-10-02):** Oracle Cloud Ampere A1,
  2 cores (Neoverse-N1), 11 GiB, Ubuntu 24.04; real p2p-media-loader peers on wss:// port 443
  (Let's Encrypt certificate via systemd `LoadCredential`), `workers: 2`, `reusePort`,
  `maxOffers: 10`, `announceInterval: 180`, `idleTimeout: 190`, `compression: 1`. Sampled every
  minute (`/proc`, `ss`, `/proc/net/dev`, `/stats.json`):
  - Rust vs aquatic_ws (its config corrected for 2 cores: 2 socket + 1 swarm worker), 30 min
    each, at ~42k connections: CPU 0.35 vs 1.46 cores (load 0.3–0.5 vs 1.5–2.2), RSS 590 MiB
    (14 KiB / connection, all tracker state) vs 1,896 MiB (46 KiB); Rust tracked 55.7k peers /
    31.5k torrents, aquatic 51.1k / 28.9k; inbound 2.3–2.6 vs 5.3 MB/s (aquatic does not
    negotiate permessage-deflate, so browsers send uncompressed); aquatic sent ~190 error
    responses / s (cause not logged). Outbound 3.1–3.9 vs 2.8 MB/s: not attributable from
    windows 30 min apart (more peers served, aquatic's rejected announces); `traffic` counters
    added to `/stats.json` for that.
  - Outgoing compression ≥ 1 KiB, back to back at ~45k connections: outbound 3.58 → 2.61 MB/s
    (−27%; −20 to −25% per peer while evening traffic declined), CPU 0.339 → 0.327 cores (no
    measurable cost, unlike the +60% of the local load test; fewer bytes to encrypt is a likely
    reason, not verified), inbound −13% (fewer ACKs). At that rate egress is ~6.8 instead of
    ~9.3 TB / month (Oracle free tier: 10 TB). Made the default (`compressOutgoingMinSize`
    1024).
  - RSS per connection rose from 11.4 to 14.1 KiB during the ramp, then stayed flat (568–570 MiB
    at ~44k connections for 10 min): tracker state and caches, no sign of a leak.
  - Restarting the service under load takes ~4 s (graceful 1001 to all connections). Switching
    between Rust and aquatic took 4–5.5 min each way: orphaned connections of the stopped
    listener (FIN-WAIT, LAST-ACK) keep its socket options, and a listener without
    `SO_REUSEADDR` (aquatic), or one of another user, cannot bind the port until they drain.
- **TLS handshakes in production egress (2026-10-04, noon, ~42k peers):** ~120 new
  connections / s (a connection lasts ~6 min on average), each full handshake sending ~3.7 KB
  (certificate chain): ~0.45 of 1.79 MB/s interface egress (~25%). rustls' default 256-entry
  session cache covered ~2 s of handshakes, so reconnects rarely resumed; stateless session
  tickets (§13.2) now let them resume. Expected: up to ~20% less egress if browsers resume;
  to be measured in production.
- **Placement, open (research):** creation-time balance cannot foresee popularity — a piece of
  content that outgrows one core stays on it (only its new hashes spill); fixing that needs
  moving live swarms or connections. Swarm-creation races in a mass reconnect (after a restart)
  can split a content until its swarms empty. Clients that put unrelated torrents on one socket
  (webtorrent / bittorrent-tracker) still cross workers. Accepts: on macOS all workers share
  one listening socket and one worker may accept most connections (they move afterwards, but
  that worker does every TLS handshake). **Tried and reverted (ADR-001, 2026-12-02 to
  2026-12-09):** new connections of a saturated owner's content stayed on, or moved to, a less
  busy worker and sent their requests to the owner's shard. In production the owner then
  queued those requests in its inbox: `worker_not_responding` on the owner at every peak
  (13 / 93 / 205 a day on 2026-12-05 / 06 / 08; none on 2026-11-28/29 with a worker at 99%),
  54.8k failed TLS handshakes per minute in the first peak (12–21k before) and about +20% CPU
  per peer; at the real peaks both workers were at 98% anyway, so there was no idle core to use.
  On 2026-12-08 the server collapsed (overload protection below). Spreading the connections of
  one content does not pay while the owner must still apply every request.
- **Overload protection (done, §13.2):** on 2026-12-08 at a match start (19:45–20:13 UTC) both
  cores reached 98%; TLS handshakes failed and were retried, so TCP connections grew to 248k
  for 127k WebSockets (~120k in their handshake), tracker RSS 3.0 → 5.1 GB, kernel socket
  memory 0.15 → 0.85 GB, free memory 7.6 → 0.5 GB, and the kernel's OOM killer killed the
  tracker. Accepts are now limited by `maxPendingConnections`, so overload waits in the
  kernel's accept queue instead of in memory. Still open: the CPU limit itself (cheaper TLS
  handshakes: next item; fewer compressed messages).
- **Cheaper TLS handshakes (done, §13.2, deployed 2026-12-14):** in the production profile
  (2026-12-02, 67k peers) TLS handshake crypto was ~10% of CPU, mostly ring's generic X25519.
  TLS now uses aws-lc-rs (assembly X25519 and P-256 on aarch64), with the same key exchange
  groups. To measure: CPU per 100k peers at the next match peaks (0.87–1.15 cores before).
- **WebSocket library comparison (M1, done):** fastwebsockets and sockudo-ws both kept
  per-connection buffers sized to the largest frame: 63–92 KiB (fastwebsockets) and 113–193 KiB
  (sockudo-ws: 64 KiB read + 16 KiB write buffer per connection) per connection vs JS 18–36 KiB,
  at the same CPU per message (3.9–4.4 µs at 128k msgs/s on one worker); sockudo-ws also reset
  ~1.8% of connections during the ramp. The own framing with shared per-worker buffers (§13.2)
  brought memory to 15–22 KiB per connection and CPU per message to ≤ fastwebsockets, passes
  the same suites and Autobahn, and replaced both.
- A single busy worker accepts new connections more slowly during a 1000/s ramp; on macOS
  (listen backlog 128) a few connects were refused in one manual run. Consider prioritising
  the accept loop or `reusePort` on Linux.
- TLS / large tests on Linux and Ampere A1 with a separate client machine; `reusePort`.
- **Observability (done, §13.5, §13.7, §13.8):** logfmt events on stderr (`logLevel`),
  connections counted by close reason and messages by reject reason, Prometheus `/metrics` and
  the largest swarms (`/swarms`) on an optional private listener, `/stats.json` reduced to a
  summary plus `?infoHash=`. A message
  rejected by another worker's shard now closes with 1008 (was 1000). Open: per-listener close
  counts, histograms (connection duration, RTT), a sampled debug log of messages.
- **Certificate reload (done, §13.2, §13.6):** SIGHUP swaps the certificate of a running
  server (the files are not watched: a watcher with retry and report rules was removed for its
  complexity; renewal tools send SIGHUP, and `wt_tls_certificate_expiry_seconds` shows a
  missed one); renewals (about every 60 days) no longer restart it and drop
  every connection. Next for deploys: a zero-downtime binary upgrade (the new process takes over
  the listening sockets while the old one drains).
- **Fuzzing, longer (planned):** the targets are libFuzzer / OSS-Fuzz compatible; longer runs
  than the nightly 20 min per target, e.g. through OSS-Fuzz.
- **Hardening (done, §5.3, §5.4):** a stop from another connection is a no-op; answers are
  delivered only between members of their swarm from a peer of the sending connection (else
  dropped and counted); an answer needs a string `info_hash`.
- **Monitoring without an agent (done, §13.7):** the metrics listener can use HTTPS (reloaded
  with the other certificates) and basic auth, and serves `/stats.json` too, so a hosted
  scraper (Grafana Cloud's Metrics Endpoint needs an HTTPS URL) can read it from the internet;
  `/metrics` adds process CPU, file descriptors, CPU per worker thread and kernel listen-queue
  overflows (Linux). `monitoring/` has a Grafana dashboard, alert rules and a setup guide built
  on `/metrics` alone. `/origins` lists the open connections per website (`Origin`), to see
  which sites use the tracker. Open: publish the dashboard on grafana.com.
- **Autobahn: wstest out of memory over ws:// (open, CI):** since 2026-11-03 the Autobahn job
  fails on some runners: over ws:// the wstest client (not `ws-echo`) is killed by the kernel at
  about 15.5 GB, always at the same cases (12.4.10, 13.3.15 / 13.4.15: 1000 compressed messages
  of 128 KiB), while over wss:// the same cases pass in about 3 s. It depends on the runner
  machine: the same code and runner image passed and failed on the same day (2026-11-11), and the
  retries inside a job (same machine) fail the same way. A manual debug workflow (removed in the
  same week) found nothing wrong with `ws-echo`: 12.4.10 alone passed with 187 MiB in the client,
  the whole 12.* group (90 cases OK) with about 2 GiB. Now: 12.* and 13.* run in smaller groups
  (§9), and the CI log shows the runner's CPU model (`lscpu`), to see whether failures follow one
  machine type.
- **`"event":"update"` (done, §7.1):** from 2026-11-07, production rejected 40–90 announces per
  hour as unknown events; the `event_value` / `origin` log fields (§13.8) showed `"update"` from a
  `file://` app. It is now a periodic announce in both trackers, as in the reference tracker.
- **Scrape-all memory spike (done, §7.1, §7.3, §8):** in production (2026-10-24 02:28 UTC) one
  `{"action":"scrape"}` made worker 0 build a 2.88 MB reply (dropped by `maxBackpressure`),
  checking each key against all earlier ones, and RSS rose from 3.2 to 6.9 GiB for a minute:
  after the scrape every batch buffer had its capacity, and batches stay allocated while their
  messages wait in queues. A scrape without `info_hash` is now ignored, and a batch from
  `Encoder::take` keeps at most twice its size (before, after one batch over 32 KiB every
  batch kept 64 KiB, so a slow reader could hold ~64× its `maxBackpressure` budget). Probably also the 6.8 GiB spike at the 2026-10-21
  shutdown (a scrape-all came at 04:42 that day). Repeated scrape hashes are found with a hash
  set (a 64 KiB frame of ~11k short hashes: 156 ms → 3 ms on M1).

## 13. Server (`crates/wt-server`, binary `wt-tracker`)

`wt-tracker [config.json]` reads the given file, else `./config.json` if it exists, else uses
defaults (like the JS tracker). `wt_server::start(Config) -> Server` runs it in-process
(tests); dropping the `Server` stops it.

### 13.1 Configuration (JS format)

| Field | Default | Notes |
|---|---|---|
| `servers[].server.host` / `.port` | `0.0.0.0` / `8000` | one listener per item; port 0 = any (`Server::local_addrs`) |
| `servers[].server.key_file_name` + `cert_file_name` | — | PEM; both set → wss:// (rustls, aws-lc-rs, TLS 1.2 + 1.3, key exchange X25519 / P-256 / P-384, ALPN `http/1.1`, session tickets) |
| `servers[].server.passphrase`, `dh_params_file_name`, `ca_file_name`, `ssl_ciphers`, `ssl_prefer_low_memory_usage` | — | accepted, **ignored with a startup warning** |
| `servers[].websockets.path` | `/*` | `/*` any path, `/a/*` prefix, else exact (query ignored) |
| `servers[].websockets.maxPayloadLength` | 65536 | larger message → close |
| `servers[].websockets.idleTimeout` | 240 s | no frame received for this long → close; pings every `idleTimeout / 2`; 0 = off |
| `servers[].websockets.compression` | 1 | permessage-deflate (§13.2): 0 = off; 1 = negotiated like uWebSockets' shared compressor; other values → 1 with a startup warning |
| `servers[].websockets.compressOutgoingMinSize` (new) | 1024 | with permessage-deflate negotiated, outgoing messages at least this long are compressed; 0 = never (like JS) |
| `servers[].websockets.maxConnections` | 0 (off) | upgrade denied (TCP close) when open WebSockets `> maxConnections` (same off-by-one as JS) |
| `tracker.maxOffers` / `announceInterval` | 20 / 20 | §6; expiry runs every `announceInterval` |
| `tracker.offerSelection` | `sample` | `sample` / `window` / `round_robin` (§5.2) |
| `websocketsAccess.allowOrigins` / `denyOrigins` / `denyEmptyOrigin` | — | both lists set → config error; denied → TCP close |
| `workers` (new) | available parallelism | 1–64; one shard each |
| `placement` (new) | `content` | `content`: info_hash directory, swarms follow the content, connections move at their first announce; `hash`: `foldhash(info_hash) % workers`, no moves (§13.3). Unknown value → config error |
| `reusePort` (new) | false | Linux only: one `SO_REUSEPORT` socket per worker; otherwise one shared socket |
| `maxBackpressure` (new) | 1 MiB | per-connection queued bytes; further messages to it are dropped (`wt_dropped_messages_total`) |
| `indexHtml` (new) | `./index.html` if present | served at `GET /` |
| `shutdownTimeout` (new) | 5 | seconds a graceful shutdown waits for connections to close (§13.6) |
| `maxPendingConnections` (new) | 16384 | connections accepted but not yet upgraded (TLS handshake, HTTP head), for the whole server, split evenly over the workers (`ceil(n / workers)` each); a worker with its share in use does not accept until one finishes its handshake (§13.2); `0` = no limit |
| `tlsReloadInterval` (removed) | — | an earlier file watcher; ignored with a startup warning (certificates reload on SIGHUP only) |
| `peerGroups` (new) | off | `{"enabled": false, "sameNetwork": true, "sameSite": true, "sameProviderBlock": null, "files": [], "randomShare": 0.25}`: offers to the announcer's own groups first (§13.9). Checked only when `enabled`: `randomShare` 0–1, at most 8 levels, at least 1, `"providerBlock"` in `files` at most once and not with `sameProviderBlock: false`, no two levels with one name (two files with one file name) and no file named `random` or `fill` → config error; a file that cannot be read or has a bad line → error at startup |
| `logLevel` (new) | `info` | `error` / `warn` / `info` / `debug` (§13.8); unknown value → config error |
| `metrics` (new) | — (off) | `{"host", "port", "cert_file_name", "key_file_name", "username", "password"}` (defaults `127.0.0.1`, 9100, none): listener for `GET /metrics`, `GET /swarms` and `GET /stats.json` (§13.7), accepted by worker 0; port 0 = any (`Server::metrics_addr`). `cert_file_name` + `key_file_name`: HTTPS (else plain HTTP); `username` + `password`: HTTP basic auth on every route (else none). Each pair must be set together, the username and password must not be empty and the username must not contain `:` → config error; basic auth without TLS → `config_warning` (§13.8) |

Unknown fields are ignored. Invalid config (wrong types, both origin lists, half a key pair,
`workers` out of range, unknown `offerSelection`, `placement` or `logLevel`) → error at startup.

### 13.2 Connections and HTTP

- **Pending limit:** a worker accepts a TCP connection only with a free place of its share of
  `maxPendingConnections` (a tokio `Semaphore`; the accept loop waits for a place *before*
  `accept()`, so further connections wait in the kernel's accept queue, `listen(4096)`, and
  beyond it clients retry). The place is held until the request head is routed (upgrade,
  HTTP response, denial) or the connection fails or times out. All of a worker's listeners
  share its places (an idle listener's accept loop holds one while it waits); the metrics
  listener is not limited. Production, 2026-12-08, before this: both cores at 98%, ~120k
  connections in their handshake at once, 5.1 GB tracker RSS + 0.85 GB socket memory, OOM kill.
  Sizing: on production, ordinary load keeps ~1,100 places per worker in use, because clients
  that fail the TLS handshake or never send a request head hold theirs up to the 10 s timeout;
  a first default of 2048 (1,024 per worker) was always full and let each worker start only
  ~200 handshakes per second (2026-12-09), so the default is 16384.
- TCP (`TCP_NODELAY`) → optional TLS handshake → one HTTP/1.1 request head (≤ 8 KiB; TLS +
  head within 10 s). The 8 KiB bound is on plaintext: over TLS each read may take ciphertext up
  to one full record (`MAX_TLS_RECORD`, 5 + 16 KiB + 2 KiB) beyond what is pending, so a record
  larger than the bound always completes; and every pass of the head loop counts against the
  task's tokio budget (`consume_budget`), because `readable()` on a ready socket does not yield.
  (Before, a client whose first record exceeded 8 KiB and arrived in parts left the reader
  waiting on a readable socket it no longer read: the worker spun at 100% CPU without yielding,
  its timeouts and connections stalled and its inbox grew until the OOM kill.)
- `GET` with `Upgrade: websocket` on a matching path → `maxConnections` and origin checks (fail
  → TCP close; the `Origin` of an upgraded connection is kept for `/origins`, §13.7) → `101` with `Sec-WebSocket-Accept` (requested `Sec-WebSocket-Protocol` echoed,
  like uws-tracker) and, if negotiated, `Sec-WebSocket-Extensions` (below). Bytes sent right
  after the head are kept.
- Otherwise: `GET /` → `index.html` (200) or `404 Not Found`; `GET /stats.json` (§13.5); anything
  else → `404 Not Found`. HTTP responses close the connection. `/metrics` and `/swarms` are served
  only on the metrics listener (§13.7), which serves `/stats.json` too.
- WebSocket (`src/ws`): own RFC 6455 server framing, one task per connection, driven by socket
  readiness (`ready` + `try_read` / `try_write_vectored`):
  - **Shared buffers per worker thread:** every connection reads into one buffer of its worker
    (≥ 256 KiB, grown to `maxPayloadLength` + 14), where frames are parsed and unmasked in place;
    a connection keeps bytes only for an incomplete frame (freed when it completes) and a
    reassembly buffer only while a fragmented message is in progress. An idle connection holds
    no buffers.
  - **TLS** (wss) uses rustls' unbuffered API on the same shared buffers (TLS ciphertext in, a
    shared plaintext / ciphertext scratch out); a connection keeps an incomplete TLS record and
    unsent ciphertext only while they exist. The HTTP request head is read through it.
    **Session resumption:** stateless session tickets (rustls aws-lc-rs `Ticketer`: RFC 5077
    AES-256-CBC + HMAC-SHA256, ~20–36 B longer than ring's AEAD tickets; keys rotated every 6 h,
    shared by all workers, no server-side session state; one ticket per handshake,
    `send_tls13_tickets = 1`). A reconnecting client resumes without the certificate exchange
    (~3.5 KB less sent per reconnect with a Let's Encrypt ECDSA chain, no signature). Tickets do
    not survive a restart (new keys).
    **Crypto:** aws-lc-rs (`tls::provider()`), its default cipher suites and signature
    algorithms; key exchange groups X25519, P-256, P-384 in this order, as with ring. The
    post-quantum hybrid X25519MLKEM768 is not offered (the server would send ~1.1 KB more and do
    ML-KEM in every full handshake), so a client that prefers it (Chrome) gets X25519 (tested).
    **Certificate reload without a restart:** rustls takes the certificate from a resolver
    (`tls::CertStore`, `ResolvesServerCert`) on every full handshake, so the `ServerConfig` and
    its ticket keys stay and tickets issued before a reload still resume. A reload reads both
    PEM files again and swaps the served chain and key; `CertifiedKey::from_der` must accept the
    key and find it matching the leaf certificate (`keys_match`), else the previous certificate
    stays (a half-replaced pair, a bad file). A reload happens only on request: SIGHUP (§13.6;
    `Server::request_tls_reload`, not waiting) or `Server::reload_tls` (waits for the
    results); the files are not watched, so a renewal tool must request it (certbot: a deploy
    hook running `systemctl reload`). Every reload reads both files and logs exactly one line
    per listener (§13.8): reloaded, unchanged (the files hold the certificate already served)
    or failed; reloaded and failed are counted (`wt_tls_reloads_total`, §13.7). All reloads run on one thread, `wt-tls` (`tls::Reloader`,
    started only if a listener has TLS; ends with the `Server`), off the workers, so file reads
    never stall connections and newer files are always installed last (the comparison with the served certificate and
    the swap happen under one write lock; the order of reloads comes from the single thread). If the thread is gone
    (a panic), a reload request logs `tls_reload_failed listener=*`. Open connections keep their
    session. An HTTPS metrics listener (§13.7) has its own `CertStore` and is reloaded with the
    wss:// listeners (the same request, thread and log lines, `listener` = its `host:port`). `notAfter` of the leaf is read from its DER (`validity`, UTCTime or
    GeneralizedTime) for the log and `/metrics`.
  - **Writes:** queued messages are sent with one vectored write per wake-up (frame headers +
    the shared encoder slices, no copy); TLS encrypts up to 64 KiB of frames per batch.
  - Text and binary messages are both parsed (§7); fragmented messages are reassembled.
  - **permessage-deflate** (`compression` ≥ 1, `ws/deflate.rs`): the first acceptable
    `permessage-deflate` offer of all `Sec-WebSocket-Extensions` lines is accepted
    (parameters `server_no_context_takeover`, `client_no_context_takeover`,
    `server_max_window_bits=8..15`, `client_max_window_bits[=8..15]`; an unknown, repeated or
    invalid parameter declines that offer). Response: `permessage-deflate;
    client_no_context_takeover; server_no_context_takeover`, plus
    `; server_max_window_bits=N` if offered. No context takeover either way, so every message is
    compressed on its own and a connection keeps no zlib state (2 bytes: negotiated, outgoing
    window; kept when it moves). RSV1 marks a compressed message on its first frame; the
    reassembled payload (≤ `maxPayloadLength` compressed) is inflated (`00 00 ff ff`
    appended, fed separately) by one raw inflater per worker thread (flate2 with zlib-rs, reset
    per message) into a buffer of the worker (freed above 256 KiB), at most `maxPayloadLength`
    bytes; then UTF-8 checked and handled like any message. Outgoing messages are compressed
    when at least `compressOutgoingMinSize` bytes long (default 1024: offers; announce replies
    and answers are shorter; 0 = never, like JS), for connections
    whose window is ≥ 9 (`server_max_window_bits=8` cannot be produced by zlib): one raw
    deflater per worker thread and window size (level 1, reset per message, sync flush, the
    trailing `00 00 ff ff` removed) into a new buffer per message, RSV1 set. Control frames are
    never compressed.
  - **Rules / close codes:** RSV2 / RSV3, RSV1 without permessage-deflate or on a control or
    continuation frame, unmasked client frames, unknown opcodes, fragmented or > 125-byte control
    frames, stray continuations → 1002; message (compressed or inflated) > `maxPayloadLength` →
    1009; corrupt compressed data → 1007;
    invalid UTF-8 in a text message or close reason → 1007; a message rejected by the tracker
    (§7.3), by the local shard or by another worker's → 1008; a received close frame is answered with its code (1000 without one); idle
    timeout (no frame for `idleTimeout`, pings every `idleTimeout / 2`) or a close from the server
    side → 1000. Pings are answered with pongs, in order, before queued data. The close frame is
    written within 1 s, then TLS `close_notify` and TCP shutdown; the connection's peers are
    removed (§13.3).
  - The local shard path parses straight from the shared buffer and applies the message without
    any copy; a message for another worker is copied once (`OwnedMessage::copy_from`).
  - All per-connection state is owned and `Send`: a connection can be **detached** after a
    message (`Endpoint::message` → `Flow::Detach`) and resumed on another worker
    (`driver::resume`): the socket is deregistered (`into_std`) and re-registered there, with
    its rustls session, pending TLS bytes, the unparsed rest of its input and queued control
    frames (pongs); idle timing continues.
- Earlier transports (fastwebsockets, sockudo-ws) were removed after the comparison in §12.

### 13.3 Workers, sharding and placement

- N workers: a thread each, with a current-thread tokio runtime, its own `Shard` (seeded per
  worker), its connections and an inbox channel. Every worker accepts on every listener.
- `ConnId` = worker (8 bits) | generation (24 bits) | slot (32 bits); messages for a closed
  connection or a reused slot are dropped.
- **Owner of an info_hash** (`placement`, 1 worker → always the local shard):
  - `hash`: shard `foldhash(info_hash) % N` (seed shared by all workers);
  - `content` (default): a global directory `info_hash → worker` (`papaya` lock-free map,
    foldhash). **Invariant:** a swarm for `h` exists on shard `w` ⇒ `directory[h] = w`, so an
    info_hash is never split over shards. Kept by: *bind before create* — an announce for an
    unknown `h` claims it (insert-if-absent; a concurrent claimant gets the winner), and a
    shard that receives a forwarded announce for a swarm it does not have claims `h` itself
    first or, if another worker owns it, forwards it there (and tells the connection's worker
    that this shard may hold its peers, `Track`); *release only when empty* — at every expiry
    tick (`announceInterval`) each worker releases its entries without a swarm in its shard
    (remove-if-still-own). Both run on the owner's thread.
- **Placement of new info_hashes** (`content`): loads are per worker, published by the worker
  itself: open WebSocket connections (exact) and busy time of its runtime (tokio
  `worker_total_busy_duration`, sampled every 100 ms, moving average with weight 0.3, permille).
  Two distinct random workers are drawn (power of two choices):
  - **new content** (the first message of a connection is an announce of an unknown `h`): the
    one with fewer connections, if it has fewer than 0.8 × the connections of the accepting
    worker; otherwise the accepting worker;
  - **new hash of a placed connection** (audio, a new quality): the connection's worker, unless
    it is ≥ 80% busy and the less busy pick is at least 20 points less busy (spill; splits the
    content, so only when the worker is saturated).
- **Moving at the first message** (`content`): a connection's first message decides. An
  announce whose `h` is owned by (or newly placed on) another worker → nothing is applied, the
  connection is detached (§13.2) with that message and sent to the owner (`Adopt` event). The
  owner registers a new `ConnId`, applies the message, then resumes the connection (input that
  arrived with it is processed after it, in order). The old slot is freed without a disconnect:
  no shard holds the old id. Any other first message (scrape, stop, answer, a local announce)
  keeps the connection on its accepting worker. After its first message a connection never
  moves.
- A frame is parsed once by the worker that owns the connection, then routed:
  - announce / stop / answer / scrape of one hash → the owner's shard (`content`: an unknown
    `h` on stop / answer / scrape → the local shard; no swarm exists anywhere, same outcome);
    local shard → applied directly; otherwise sent as an `OwnedMessage` (one copy of the frame
    + offsets, no re-parse);
  - a stop whose ids cannot match → nothing; an answer whose `info_hash` cannot be a key → the
    local shard, which drops it (§5.3);
  - scrape of several hashes → gathered (§13.4); without `info_hash` → nothing (§8).
- The owning shard's output is encoded once per batch (`Encoder::take`): each message is a slice
  of one buffer, delivered to its connection's queue (local) or batched per destination worker
  (one channel send per destination per scheduler tick).
- A rejected message on a remote shard closes the connection with 1008 on its own worker (`Close`
  event); the rejecting worker counts it (§13.7).
- Each connection remembers which shards it announced to; on close every one of them gets a
  disconnect, through the same FIFO as its requests. (A request forwarded again because its
  binding changed in flight can race a close; the peer then expires after
  `2 × announceInterval`.)

### 13.4 Scrape and stats across shards

Scrape of several hashes is scattered to the shards owning them and gathered (`content`: hashes
not in the directory are asked nowhere and reported 0 / 0); entries are encoded in request order
with the first occurrence kept (§7.2). A scrape without `info_hash` is not routed (no reply, §8).
`/stats.json` and `/metrics` gather counts (swarms, summed peers) and counters of every worker
through its inbox (`Event::Stats`; `?infoHash=`: `Event::Swarm`, one swarm's peers), waiting at
most 1 s for each: a worker that does not answer is reported as down (`wt_worker_up 0`, its counts
missing from the sums) and logged (`worker_not_responding`), so a stuck worker cannot block the
endpoints. No swarm list is copied.

### 13.5 `/stats.json`

`{"torrentsCount", "peersCount", "servers":[{"server":"host:port","webSocketsCount"}],
"memory":{"rss"}, "workers", "uptimeSeconds"}`: swarms of all shards; peers summed over the swarms
(a peer in two swarms counts twice); open WebSockets per listener; resident set size in bytes
(`/proc/self/status`, else `ps`; `null` if unavailable); seconds since start. Every counter is in
`/metrics` (§13.7).

`GET /stats.json?infoHash=<hex>` (2 to 80 hex digits, any case): one swarm,
`{"infoHash":"<lowercase hex>", "peers", "workers":[{"worker", "peers"}], "missing":[...]}` with
the workers whose shard has it (normally one; `[]` and 0 if none) and the workers that did not
answer within 1 s (`missing`, as in §13.7; their peers are not counted). The hex encodes the
info_hash as clients send it, a "binary" string with one character per byte, so a byte ≥ 0x80 is
the key's two UTF-8 bytes. Malformed hex → `400 Bad Request`. The list of swarms is on the
private listener (`/swarms`, §13.7).

### 13.6 Shutdown

- The binary handles SIGINT and, on Unix, SIGTERM: the first signal starts a graceful shutdown
  (`Server::shutdown_gracefully(shutdownTimeout)`), a second one exits at once (exit code 1).
  After a graceful shutdown the exit code is 0.
- SIGHUP (Unix, before a shutdown) reloads the certificates of every wss:// listener
  (§13.2, `Server::request_tls_reload`: handed to the reload thread without waiting, so a slow
  file system cannot delay a following SIGTERM) and the server keeps running (e.g. systemd
  `ExecReload=/bin/kill -HUP $MAINPID`, run by a certbot deploy hook). Its handler is installed
  first thing in `main`, before the configuration is read: a SIGHUP during startup (whose default
  action would end the process, a clean exit for systemd's `Restart=on-failure`) is kept and
  handled as a reload once the server runs.
- Graceful shutdown: every worker stops accepting (its listening sockets are closed, so new
  connects are refused), and every WebSocket gets a close frame with **1001** (Going Away) after
  the messages already queued for it, then TLS `close_notify` and TCP shutdown (each within the
  1 s close timeout of §13.2); its peers are removed. A connection that upgrades or moves to a
  worker during the shutdown is closed the same way at once. A worker stops when it has no
  WebSocket left or at the deadline (`shutdownTimeout` seconds; 0 = do not wait); connections
  still open then (and HTTP requests in progress) are dropped.
- `Server::shutdown` / dropping the `Server`: stop at once (in-process use, tests).

### 13.7 `/metrics`, `/swarms` and `/origins`

The `metrics` listener (off without the setting, §13.1) serves `GET /metrics`, `GET /swarms`,
`GET /origins` and `GET /stats.json` (the public response, §13.5, from `stats::response`);
anything else → 404.
Every response closes the connection; it is not counted in `wt_http_requests_total`.

- **HTTPS** with `cert_file_name` + `key_file_name`: the rustls config of the wss:// listeners
  (same versions, ALPN `http/1.1`, session tickets), its own `CertStore` reloaded with theirs
  (§13.2). TLS handshake and request head within 10 s; a failed handshake → debug
  `tls_handshake_failed` (`listener`, `peer`, `error`) and close, without an HTTP response.
- **Basic auth** with `username` + `password`, on every route: an `Authorization` header with
  scheme `Basic` (any case) whose base64 decodes to `username:password` passes; anything else (no
  header, another scheme, bad base64, other credentials) → `401 Unauthorized` with
  `WWW-Authenticate: Basic realm="wt-tracker", charset="UTF-8"`, a debug `unauthorized` event
  (`peer`, `path`) and close. The expected and given credentials are compared as SHA-1 digests
  in constant time (`auth::Credentials`), so timing shows neither content nor length.

`GET /swarms?top=N` (default 100; 0 = all; not a number → 400): the largest swarms of all
workers, `{"swarms":[{"infoHash":"<hex as in §13.5>", "peers", "worker"}], "total":<swarms of
the workers that answered>, "missing":[<workers that did not answer within 1 s>]}`, most peers
first, equal counts by hex (which swarms make the cut among equal counts
at the limit is arbitrary). Each worker returns only its own `top` (an `Event::Swarms` gather as in
§13.4, copying just those keys). It shows what viewers watch, hence the private listener.

`GET /origins?top=N` (default 100; 0 = all; not a number → 400): the open WebSocket connections
per request `Origin` header of all workers, `{"origins":[{"origin", "connections",
"announced"}], "total":<distinct origins>, "connections":<all counted>, "missing":[<workers that
did not answer within 1 s>]}`, most connections first, equal counts by origin (the requesting
worker merges all workers' counts, selects the first `top` in linear time and sorts only those:
clients choose `Origin`, so there can be one per connection). Every connection keeps its `Origin`
(`ConnEntry.origin`, set at `Worker::register`): the header value after trimming, decoded as UTF-8
(invalid bytes replaced by U+FFFD, `http::parse_head`); `""` = no header; up to 512 bytes as is,
which every valid origin fits (`https://` + a 253-byte host + `:65535` = 267 bytes, ASCII); a
longer value as its first 64 bytes, cut at a character boundary, + `… (<length> bytes)` (the
decoded length): it still names the site, and its space cannot occur in a real origin, so it
cannot collide with one. A connection that moves to another worker (§13.3) takes its origin along
(`conn::Adopt.origin`) and is counted once, on the worker that holds it (while it moves, between
the old worker's `remove` and the new worker's `register`, it is counted on neither: a snapshot
can miss the few connections moving at that moment). Each worker answers an `Event::Origins`
gather (as in §13.4, 1 s timeout) by one pass over its open (not closing) connections; a worker
that does not answer contributes nothing and is listed in `missing` (empty normally), so a
partial result is visible. `announced`: the connections that announced at least once
(`shard_mask` ≠ 0, never cleared). It is not a peer count: one connection can hold many peers (a
WebTorrent client uses one WebSocket per tracker for all its torrents), and a connection whose
peers stopped or expired still counts as announced. Origins are not `/metrics` series (an open
set).

`/metrics`: Prometheus text format 0.0.4 (`text/plain; version=0.0.4`). Per-worker series
carry `worker="N"`; counters are totals since start, kept per worker in plain cells (no atomics on
the hot path) and gathered as in §13.4. Families:

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `wt_build_info` | gauge | `version` | 1 |
| `process_start_time_seconds`, `process_resident_memory_bytes` | gauge | – | start time (Unix seconds), RSS (if available) |
| `process_cpu_seconds_total` | counter | – | user + system CPU of the process (`/proc/self/stat`; Linux) |
| `process_open_fds`, `process_max_fds` | gauge | – | entries of `/proc/self/fd`; soft `Max open files` of `/proc/self/limits` (none if unlimited) (Linux) |
| `wt_worker_cpu_seconds_total` | counter | worker | user + system CPU of the worker thread (`/proc/self/task/<tid>/stat`; Linux): each worker stores its thread id (`/proc/thread-self`) in `Shared.worker_tids` at start and worker 0 reads every file, so a stuck worker's CPU shows although its `wt_worker_up` is 0 |
| `wt_tcp_listen_overflows_total` | counter | – | `TcpExt ListenOverflows` of `/proc/net/netstat` (Linux; the network namespace, all listeners and processes): connections dropped because an accept queue was full |
| `wt_worker_up` | gauge | worker | 1 if the worker answered within 1 s |
| `wt_torrents`, `wt_peers` | gauge | worker | swarms, peers summed over swarms |
| `wt_connections` | gauge | worker | open WebSocket connections (placement loads) |
| `wt_worker_busy_ratio` | gauge | worker | runtime busy share, moving average (`content`, > 1 worker) |
| `wt_listener_connections` | gauge | `listener` | open WebSockets per listener (`host:port`) |
| `wt_received_messages_total`, `wt_received_bytes_total` | counter | worker, `kind` | `announce`, `answer`, `stop`, `scrape`, `invalid` (not parsed); JSON bytes after inflating, counted once by the handling worker |
| `wt_sent_messages_total`, `wt_sent_bytes_total` | counter | worker, `kind` | `announce_reply`, `offer`, `answer`, `scrape`; JSON bytes before framing and compression, counted by the producing shard |
| `wt_rejected_messages_total` | counter | worker, `reason` | `invalid_json`, `not_an_object`, `unknown_action`, `unknown_event`, `bad_field`, `key_too_long` (from `ProtoError` / `TrackerError`; counted by the rejecting worker) |
| `wt_dropped_answers_total` | counter | worker | answers not delivered (§5.3), counted by the shard that dropped them |
| `wt_closed_connections_total` | counter | worker, `reason` | WebSocket: `client_close` (close frame from the client), `idle_timeout`, `protocol_error` (1002), `too_big` (1009), `invalid_data` (1007), `rejected` (1008), `server_close` (1000 from the server), `shutdown` (1001), `eof`, `socket_error`; before the upgrade: `tls_handshake` (failed or > 10 s), `bad_request` (no valid head within 10 s), `max_connections`, `origin_denied`, `bad_upgrade` (e.g. no `Sec-WebSocket-Key`). Counted by the worker holding the connection when it ends; HTTP requests are in `wt_http_requests_total` |
| `wt_http_requests_total` | counter | worker, `route` | `stats`, `index`, `not_found` |
| `wt_socket_bytes_total` | counter | worker, `direction` | `in`, `out`: socket bytes, TLS and the HTTP upgrade included |
| `wt_deflate_messages_total`, `wt_inflate_messages_total` | counter | worker | outgoing messages compressed, incoming compressed messages |
| `wt_deflate_bytes_total`, `wt_inflate_bytes_total` | counter | worker, `stage` | `before`, `after` compression / inflating |
| `wt_routed_requests_total` | counter | worker, `target` | `local` / `remote`: requests of the worker's connections applied to its own shard / sent to another (scrape gathers not counted) |
| `wt_moved_connections_total` | counter | worker | connections that moved to the worker (§13.3) |
| `wt_pending_connections` | gauge | worker | places of `maxPendingConnections` in use: connections accepted but not yet upgraded, plus one for each accept loop waiting in `accept()` (so ≥ 1 per listener when idle; 0 without a limit; §13.2) |
| `wt_accept_waits_total` | counter | worker | times the worker stopped accepting because its share of `maxPendingConnections` was in use (§13.2) |
| `wt_expired_peers_total` | counter | worker | peers removed by expiry |
| `wt_offers_by_level_total` | counter | worker, `level` | peer groups on only (§13.9): receivers chosen at each level (`sameNetwork`, `sameSite`, `sameProviderBlock`, or the file name of a file level, in level order), by the random share (`random`) and by the fill (`fill`, also when every other member gets an offer); counted by the shard that sent the offers |
| `wt_dropped_messages_total` | counter | – | messages dropped by `maxBackpressure` |
| `wt_directory_entries` | gauge | – | info_hashes bound in the directory (`content`) |
| `wt_tls_reloads_total` | counter | `listener`, `result` | certificate reloads of a TLS listener (wss:// or the HTTPS metrics listener) on request (SIGHUP or `Server::reload_tls`): `ok` (a new certificate served), `error` (kept the old one); unchanged reloads are not counted |
| `wt_tls_certificate_expiry_seconds` | gauge | `listener` | `notAfter` of the certificate a TLS listener serves (Unix seconds; no sample if it could not be parsed) |

Series marked Linux are read from `/proc` per scrape (CPU times in `USER_HZ` = 100 ticks per
second); elsewhere, or if a file cannot be read, the family is left out. `monitoring/` (§2) is
built on these series only, so a scrape of `/metrics` (job `wt-tracker`) is all it needs: the
Grafana dashboard (data source and `job` variables; rates over `$__rate_interval`, so any scrape
interval works) and the alert rules (for scrapes every minute or faster) `TrackerDown`
(`absent_over_time(wt_build_info[5m])`), `WorkerNotAnswering`, `WorkerCpuBusy` (> 0.9 of a core
over 3 min), `TrackerRestarted`, `MemoryHigh` (> 3 GB), `FileDescriptorsNearLimit` (> 80%),
`ListenOverflows` (> 10 per minute), `EgressPace` (24 h average of
`wt_socket_bytes_total{direction="out"}` > 3.5 MB/s) and `CertificateExpiring` (< 14 days).

### 13.8 Logging

One logfmt line per event on stderr: `ts=<RFC 3339 UTC, ms> level=<level> event=<name>
key=value…` (`ts` omitted when `JOURNAL_STREAM` is set: journald stamps lines). Values with a
space, `=`, `"`, `\` or a control character, or empty, are quoted with `\"`, `\\`, `\n`, `\r`,
`\t`, `\u{…}` escapes. `logLevel` filters (a disabled event costs one relaxed atomic load). Hot-path
events marked *limited* are written at most once per 10 s per event per worker thread; the next
line written carries `suppressed=N`. Library warnings and errors (rustls, via the `log` crate)
become `event=library target=… message=…`.

| Level | Events |
|---|---|
| error | `config_read_failed`, `config_invalid`, `start_failed` (exit 1); `accept_failed` (*limited*, e.g. EMFILE; `listener`, `error`; the accept loop then waits 10 ms); `tls_reload_failed` (`listener`, `error`; `listener=*` if the reload thread stopped) |
| warn | `config_warning` (ignored JS options; removed `tlsReloadInterval`; metrics basic auth without TLS); `worker_not_responding` (*limited*); `stopped_without_waiting` (second signal) |
| info | `listening` (`addr`, per listener), `metrics_listening`, `started` (`version`, `workers`, `placement`); `shutting_down`, `stopped`; `reload_requested` (SIGHUP), `tls_reloaded` (`listener`, `not_after` or `unknown`), `tls_unchanged` (`listener`: the files hold the certificate already served); `rejected_message` (*limited*; `reason`, `error`, `origin`: the connection's `Origin`, empty without one or when another worker's shard rejected it; for `unknown_event` also `event_value`: the `event` member as JSON text, cut to 40 characters; `worker`) |
| debug | `accept_aborted` (`listener`, `error`: the client ended the connection before it was accepted, ECONNABORTED / ECONNRESET; the next accept follows at once); `connection_closed` (`reason` as in §13.7, `peer`, `duration_s`, `worker`) for every connection, upgraded or not; `upgrade_denied` (`reason`, `peer`); `tls_handshake_failed` (`peer`, `error`; on the metrics listener also `listener`); `unauthorized` (metrics listener: `peer`, `path`); `not_found` (`peer`, `path`) |

Until the configured level is set (`logging::init`, called by the binary after reading the
configuration) the level is `warn`: configuration errors are written, and in-process use
(`wt_server::start` in tests) logs only warnings and errors. Log lines that cannot be written
(stderr closed) are dropped; logging never stops the tracker.

### 13.9 Peer groups

`peerGroups.enabled: true` gives each connection a group id at every level from its IP address
(the TCP peer address; an IPv4-mapped IPv6 address counts as IPv4), when it is accepted. The ids
go with every request of the connection, also to another worker's shard
(`Event::Request { conn, message: Box<(Groups, OwnedMessage)> }`) and with a moved connection, and a peer takes them
when it is created (§5.1). The shard prefers receivers in the announcer's groups (§5.2).

| Level | IPv4 | IPv6 | Default |
|---|---|---|---|
| `sameNetwork` | the address | /64 | on |
| `sameSite` | /24 | /48 | on |
| `sameProviderBlock` | /16 | /32 | `null`: on without `files`, off with them; `true` / `false` wins |
| each item of `files` | the label of the file's range that contains the address | same | as listed |

Order, finest first: `sameNetwork`, `sameSite`, `sameProviderBlock` (when on and not in
`files`), then `files` in list order. The name `"providerBlock"` in `files` places the
provider-block level at that position (and turns it on). At most 8 levels; metrics name a file
level by its file name, so two files with one file name, or a file named `random` or `fill`,
are a config error. The address is the TCP peer's: behind a proxy every connection has the
proxy's address and one group. Built-in levels: `foldhash` (one seed per server) of (level, family,
masked address) → `u32`, 0 mapped to 1; two groups merge only on a hash collision. File levels:
binary search in sorted disjoint ranges; no matching range → group 0 (the level is skipped for
this connection).

Trade-offs (the reason for `randomShare`): (1) behind carrier-grade NAT many unrelated
subscribers share one IPv4 address, so `sameNetwork` sends their offers to each other first,
and such pairs connect only if the NAT hairpins (mobile networks: consider `sameNetwork: false`);
(2) an attacker with many connections in the victims' /24 (or /16 with the provider block)
gets up to `1 − randomShare` of their offers instead of a uniform share; only the random share
limits this.

**CSV files** (read once at start; UTF-8, a leading byte order mark skipped): one entry per
line; blank lines and lines starting with `#` skipped (a header row is a bad line: remove it or
start it with `#`); fields separated by `,` or tab and trimmed; `network,label` (CIDR or a single
address) or `start,end,label` (both addresses of one family, start ≤ end; DB-IP Lite layout); in both
forms an IPv4-mapped IPv6 end (`::ffff:a.b.c.d`) counts as IPv4, as for connections, before the
family and order checks (`::ffff:10.9.0.0/112` is an IPv4 range; a range whose ends then differ
in family, e.g. `::ffff:0:0/95`, is an error; a mapped network needs a prefix of /96 or more:
`::ffff:10.9.0.0/16` is the IPv6 range `::/16` and matches no IPv4 client). IPv4 clients match only IPv4 ranges: the mapped
part of a range like `::/0` matches no client;
further columns ignored (so iptoasn `ip2asn` TSV and DB-IP ASN / country Lite CSV load as they
are: the label is the third column, e.g. the ASN or the country); a label in double quotes loses
them (it cannot contain `,` or tab: fields are split at every separator, so that is an error);
an empty label is an error. Each distinct label is one group (ids 1… by first
appearance). Overlaps: a range inside another wins inside it (the most specific network); of
two partly overlapping ranges, the later-starting one wins the overlap; of equal ranges, the
later line. A bad line fails the start with `peerGroups: <file>:<line>: <message>`.

Example: `examples/peer-groups/sites.csv`, a company site map (a unit test loads it). Public
data for wider levels: iptoasn.com (`ip2asn-combined.tsv`, ASN), DB-IP Lite (ASN, country;
CC BY 4.0).

## 14. Load test (`crates/wt-loadgen`, `loadtest/run.sh`)

- `wt-loadgen load`: N clients (tokio multi-thread, tokio-tungstenite or with `--deflate` the own
  client, rustls with `--ca`), one
  connection and one peer_id each, watching one of `--swarms` contents. Each content has
  `--streams` streams (default 1; e.g. 2 = video + audio) and stream 0 has `--qualities`
  qualities (default 1); every (content, stream, quality) is its own swarm. A client announces
  `started` in its streams with `--offers` offers (SDP from `bench/fixtures/offer.sdp`),
  re-announces them every `--interval` s (spread over the interval), and answers every offer it
  receives (in the offer's swarm). With `--switch S` > 0 and several qualities it switches stream
  0 to the next quality every S s (spread): `started` in the new swarm, `stopped` in the old one
  `--overlap` s later (default 5; skipped if it switched back meanwhile). Connects are paced evenly at
  `--ramp` per second (bursts overflow small listen backlogs, e.g. macOS `somaxconn` = 128).
  After the ramp, a `--duration` s steady phase measures messages/s, announce → reply RTT
  (HdrHistogram), and the server's CPU seconds and RSS (`/proc` or `ps`, `--server-pid`).
  Connection failures and early closes are reported by reason (error text, or the server's close
  code). `--deflate`: the own client (`src/client.rs`: handshake, masked frames out, frames in,
  RSV1 inflate / deflate without context takeover, plain or rustls) offers Chrome's
  `permessage-deflate; client_max_window_bits` and, when negotiated, compresses every message it
  sends (zlib default level, like browsers); it counts bytes on the wire (TLS included):
  `wire_in_bytes` / `wire_out_bytes` per second and `deflate_negotiated` connections in the
  report (tungstenite rejects RSV1 frames, so it cannot be used for this).
- `wt-loadgen smoke`: a deterministic script over 3 clients (announces with full fan-out, an
  answer, a second swarm, scrapes, a stop, an invalid frame); the received messages per client,
  sorted; then a permessage-deflate step (own client with Chrome's offer): the server's
  `Sec-WebSocket-Extensions` and its replies to a compressed announce and scrape.
- `wt-loadgen gen-cert DIR`: self-signed `cert.pem` / `key.pem` for `localhost` (rcgen).
- `loadtest/run.sh`: for the profiles light (`LIGHT_CONNS`=3000, re-announce every 5 s, ws and
  wss), heavy (`HEAVY_CONNS`=4000, every 1 s, ws) and media (`MEDIA_CONNS`=3000, video + audio,
  4 qualities, switch every 10 s, overlap 5 s, every 5 s, ws), runs the JS tracker
  (`run-tracker.ts`), the JS multi-worker tracker (`run-worker-tracker.ts`), Rust with 1 worker,
  with all cores (`content` placement) and with all cores and `placement: "hash"`
  (`rust-n-hash`), each in a fresh process with the same config (`compression: 0`,
  `announceInterval: 120`, a metrics listener on 127.0.0.1:18190, ignored by JS). After each run
  it keeps the Rust server's `placement` counters (`localRequests`, `remoteRequests`,
  `movedConnections` summed from `/metrics` with awk): the Local % column. Profile deflate (`DEFLATE_CONNS`=3000, every 5 s, ws, `--deflate`)
  runs its own targets: `js`, `rust-1`, `rust-n` with `compression: 1` (Rust compressing outgoing
  messages ≥ 1 KiB, the default), `rust-n-in` (`compressOutgoingMinSize: 0`: inflating only, like
  JS) and `rust-n-off` (`compression: 0`: the uncompressed baseline with the same client); the
  Wire column. Then the smoke script against JS and Rust
  (both `compression: 1`), compared exactly, the deflate step included.
  Writes `bench/results/load.json` and regenerates the load table of §11.
- `loadtest/aquatic.sh`: the same profiles against [aquatic_ws](https://github.com/greatest-ape/aquatic)
  (Linux only: glommio / io_uring), pinned by `AQUATIC_REV`. `loadtest/aquatic/Dockerfile` builds
  aquatic_ws (default features: mimalloc, prometheus) and this workspace's `wt-tracker` and
  `wt-loadgen` from source (Debian trixie); `loadtest/aquatic/run.sh` runs inside one container
  (`seccomp=unconfined`, unlimited memlock for io_uring, nofile 65536), server and load generator
  sharing its CPUs: targets `aquatic-1` (1 socket + 1 swarm worker), `aquatic-n` (N threads:
  N − ⌊N/4⌋ socket, ⌊N/4⌋ swarm workers), `rust-1`, `rust-n` (N workers, `reusePort`). aquatic config:
  its defaults (`aquatic_ws -p`) with address, workers, TLS and `peer_announce_interval = 120`
  changed; `wt-tracker` with a metrics listener (placement counters as in `run.sh`). Server CPU and
  RSS from `/proc` (RSS from `VmRSS`). Writes `bench/results/aquatic.json`
  and a second load table in §11. No wire smoke check (aquatic's replies differ from JS).
