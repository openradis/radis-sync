# radis-sync

> Stateless invalidation fan-out for fleets of RADIS edges.

`radis-sync` is the last component of the RADIS v0 architecture, and the
smallest one on purpose. It answers exactly one question a single
`radis-edge` cannot answer for itself: *"I have several edges, and one
invalidation needs to reach every one of them."*

## Building before the crates are published

`radis-http` is an ordinary crates.io version dependency in this standalone
mirror. Until v0.1 is published, point Cargo at a sibling `radis` checkout
without changing the committed manifest:

```sh
cargo test \
  --config 'patch.crates-io.radis-http.path="/path/to/radis/crates/radis-http"'
```

Phase C replaces this development override with the published graph,
commits the final `Cargo.lock`, and enables the locked CI jobs.

```
Producer                     radis-sync                    each Edge
   │  POST .../invalidate        │                              │
   │  Authorization: Bearer <sync token>                        │
   │  Cache-Group-Invalidation: "article:42", "homepage"        │
   │  RADIS-Invalidation-Origin: "https://shop.example"         │
   ├─────────────────────────────▶                              │
   │                              │  authenticate (before parse) │
   │                              │  parse_cache_group_invalidation
   │                              │  cache_group_invalidation_value (re-canonicalize)
   │                              │  parse + normalize RADIS-Invalidation-Origin,
   │                              │  authorize against [auth].invalidate_origins
   │                              │  fan out, concurrently, one POST per edge,
   │                              │  each with its OWN bearer token, forwarding
   │                              │  RADIS-Invalidation-Origin UNCHANGED ───────▶
   │                              │◀──── exactly 204 / anything else / timeout ─┤
   │                              │  wait for all                               │
   │◀───── 204 (all accepted) or 503 (names the failures), Retry-After: 1 ──────┤
```

`RADIS-Invalidation-Origin` (spec §5.2.1) names the URI origin the groups
belong to, and sync forwards it byte-for-byte to every edge — never
substituting sync's own address or an edge's (spec §5.3.1). Sync also
authorizes it: a request naming an origin outside
`[auth].invalidate_origins` (below) gets `403`, and nothing is forwarded.
The entire field value has a fixed 1,024-byte operational limit, independent
of `[limits].max_header_bytes`, which bounds the group-list field.

**The law:** one accepted invalidation → every configured edge accepts it →
before sync acknowledges it.

**The principle: durability at the source, idempotency through the path.**
Sync holds no state — no queue, no disk, no database, no background task —
because durability already lives in the producer's transactional outbox
(exactly the shape [`fullstack-postgres/src/relay.rs`](https://github.com/openradis/radis/blob/main/examples/fullstack-postgres/src/relay.rs) builds), and
a duplicate invalidation preserves the profile's logical idempotence
(spec §3.3.6). Repetition still consumes requests and resources and can
invalidate content refilled between attempts. Sync's job is
narrower than it might look: turn "the producer says this happened" into
"every configured edge has now heard it," synchronously, in one request,
and hold nothing in between.

### Constitution

Every hardening bound this crate adds (below) is required to hold these
five rules, without exception:

1. **No retries.** One attempt per edge per request. The producer's own
   transactional outbox owns retrying.
2. **No queue.** A request sync cannot serve right now is refused right
   now (a retryable `503`), never buffered for later.
3. **No durable state.** No disk, no database, nothing that survives a
   restart — sync can disappear and come back with nothing to reconcile.
4. **No quorum acknowledgment.** `204` means *every* configured edge
   accepted, always — there is no "enough" short of all of them.
5. **All configured edges are required.** No optional edge, no priority,
   no region weighting.

Overload is answered with a retryable `503` specifically so the
producer's own outbox retains durability — sync never has to hold, queue,
or remember a request it could not immediately act on.

## The contract

Sync exposes the identical out-of-band invalidation endpoint the delivery
profile defines ([delivery profile §5](https://github.com/openradis/radis-spec/blob/main/spec/delivery-profile.md#5-out-of-band-invalidation)), and also *calls* that same
endpoint on every configured edge — a consumer and a producer of one
contract, at once. Auth precedes parsing, exactly as it does at the edge
([`radis-edge/src/wellknown.rs`](https://github.com/openradis/radis-edge/blob/main/src/wellknown.rs)):
an unauthenticated caller learns
nothing about whether its header would have parsed.

| Condition | Status |
| --- | --- |
| No credential | `401`, `WWW-Authenticate: Bearer` |
| Wrong credential | `401`, `WWW-Authenticate: Bearer error="invalid_token"` |
| Malformed `Cache-Group-Invalidation` | `400` — no edge contacted |
| `Cache-Group-Invalidation` over the configured byte/member bound | `400` — no edge contacted (a client-request defect, not overload) |
| Missing, malformed, repeated, or over-1,024-byte `RADIS-Invalidation-Origin` | `400` — no edge contacted; no fallback to any default origin (spec §5.2.1, §5.3) |
| `RADIS-Invalidation-Origin` names an origin outside `[auth].invalidate_origins` | `403` — no edge contacted (spec §5.2.2) |
| Event-admission budget saturated (`[fanout].max_concurrent_events`) | `503`, `Retry-After: 1`, distinct plain-text body — **no edge contacted** |
| Every configured edge answered exactly `204` | `204` |
| Any edge answered anything other than exactly `204` (including another `2xx` like `200`/`202`), timed out, or was unreachable | `503`, `Retry-After: 1`, plain-text body naming the failed edges (operator diagnostics, non-normative) — **distinct body from the admission `503` above** |
| Wrong HTTP method on the invalidate path | `405`, `Allow` |
| Any other path | `404` |
| `GET /healthz` | `200`, unauthenticated, no JSON contract |

`GET /healthz` is deliberately **not** `radis-edge`'s
`GET /.well-known/radis/status`: that path is the edge's own contract (a
cache reporting stored-response counters). Sync has no cache and nothing to
report in that shape; imitating the edge's status endpoint would
misrepresent what kind of thing sync is.

There are no retries inside sync. One attempt per edge per request. The
producer's own transactional outbox owns retrying — that is the entire
reason sync is allowed to hold no state of its own.

### Edge acceptance is exactly `204`, never "any `2xx`"

The delivery profile's §5.3.1 attaches the invalidation fence to exactly
`204 No Content`; a fan-out relay's own `204` is defined as "every
required edge answered exactly `204`." Sync therefore does not accept a
`200` or a `202` from an edge as success, even though both are `2xx` — a
misconfigured edge, or an intermediary proxy quietly rewriting the status,
must show up as a failed edge in the `503` body, not slip through as
acceptance. The Postgres outbox relay follows the same exact-`204`
contract when deciding whether to mark an intent delivered.

### The two `503`s, and why bounding admission is not a queue

Both `503`s carry `Retry-After: 1` and tell the producer's outbox to retain
the event and retry. A partial failure can leave some edges invalidated;
it does not roll them back. The responses differ in *why* they occur and
in what they cost sync to produce:

- **Admission `503`** ("too many invalidation events already in flight"):
  fires before any edge is touched, the instant the configured
  `max_concurrent_events` budget is already full. Cost: one semaphore
  check.
- **Partial-failure `503`** ("invalidation not accepted by all configured
  edges (`N`/`M` failed): ..."): fires only after every edge has genuinely
  been attempted, and names which ones failed.

Bounding admission this way is deliberately *narrower* than a queue: a
request that finds the budget full is refused immediately — nothing waits
for a slot to free, nothing is buffered, nothing is retried on sync's
behalf. This keeps the [Constitution](#constitution) intact: sync still
holds no durable state, still makes no retry decisions of its own, and
still requires every configured edge to accept before it answers `204`.
The bound only decides, up front, whether an event is admitted to attempt
that at all — it does not change what "accepted" means once it is.

## Configuration

Static TOML, given with `--config PATH`. Restart sync to change anything —
there is no live-reload and no admin API:

```toml
[listen]
address = "0.0.0.0:8090"

[auth]
token_env = "RADIS_SYNC_TOKEN"
invalidate_origins = ["https://shop.example", "https://admin.shop.example"]

[[edge]]
name = "paris"
url = "https://edge-paris.example/.well-known/radis/invalidate"
token_env = "PARIS_RADIS_TOKEN"

[[edge]]
name = "tokyo"
url = "https://edge-tokyo.example/.well-known/radis/invalidate"
token_env = "TOKYO_RADIS_TOKEN"

[fanout]
timeout_ms = 10000              # optional, default shown
max_concurrent_events = 32      # optional, default shown
max_edge_concurrency = 64       # optional, default shown

[limits]
max_header_bytes = 65536        # optional, default shown (64 KiB)
max_header_members = 4096       # optional, default shown
```

Tokens are never written in the file — only the *name* of the environment
variable that holds them. Sync's own listener speaks plain HTTP, so its
inbound bearer token crosses the network in clear text: bind it to loopback
or a private network, or put a TLS-terminating front layer in front of it;
never expose it directly. Startup validates, fails fast, and says exactly
what is wrong:

- a named environment variable is missing, or set but empty;
- sync's own inbound token has leading/trailing whitespace (which the
  request-side comparison trims) or cannot be represented in an HTTP
  `Authorization` field;
- `[auth].invalidate_origins` is absent or empty, or any entry is not a
  serializable URI origin (`scheme://host[:port]`, nothing else) — spec
  §5.2.2 requires sync to reject rather than assume what a principal is
  authorized for, and sync fans out under its own per-edge credentials, so
  an empty allowlist would make it a confused deputy rather than a
  permissive default;
- zero `[[edge]]` tables are configured;
- two `[[edge]]` tables share a `name`;
- an edge `url` does not parse as a URL, or its scheme is not `http`/`https`
  (a real parse, not a `starts_with` prefix check — see SYNC-01 below);
- an edge `url` does not name exactly `/.well-known/radis/invalidate`, or
  contains a query or fragment; an unrelated resource's `204` cannot stand
  in for the invalidation endpoint;
- an edge's resolved token cannot be represented as an HTTP header value;
- an edge URL embeds username/password userinfo — credentials belong only in
  the environment variable named by `token_env`, and operator output strips
  URL userinfo defensively even for programmatically constructed config;
- `[listen].address` is not a `host:port` socket address;
- `[fanout].timeout_ms` is `0`, or exceeds the 300,000 ms (5 minute)
  maximum;
- any of the four bounds below is `0`, or either concurrency bound exceeds
  Tokio's maximum semaphore capacity;
- the file contains a key this crate does not recognize, anywhere
  (`#[serde(deny_unknown_fields)]` on every table — a typo'd key such as
  `mx_concurrent_events` is a startup error, not a silently-ignored no-op).

The startup banner prints every edge's name and URL — never a token.

Source embedders use `AppState::try_new` and `build_router`. State construction
owns the HTTP client, disables redirects, and rechecks endpoint addresses,
nonempty targets and concurrency bounds even for a manually built `Config`.
The raw-client `fan_out` helper is crate-private: passing a caller's client
could otherwise follow a redirect and mistake another resource's `204` for
acceptance. This is a pre-release API restriction; `EdgeTarget` remains public
for constructing `Config`. Address validation does not prove peer conformance.
If a request is cancelled, unfinished fan-out tasks are aborted, but an edge
that already received its invalidation may have applied it. Cancellation and
partial failure do not roll back other edges.

**All configured edges are required.** There is no quorum, no optional
edge, no priority, no region weighting in v0. An operator who wants to
drop a dead edge removes it from the file and restarts.

### `[fanout]` and `[limits]`: bounding admission, not queueing it

| Key | Default | What it bounds |
| --- | --- | --- |
| `[fanout].timeout_ms` | `10000` (max `300000`) | How long sync waits for one edge's own attempt before treating it as failed. |
| `[fanout].max_concurrent_events` | `32` | How many invalidation events may be fanning out at once, system-wide. A new event that finds this budget full is refused immediately with a `503` — **no edge is contacted for it**. Not a queue: nothing waits for a slot. |
| `[fanout].max_edge_concurrency` | `64` | Per event, how many of its edge POSTs may be in flight simultaneously. Every configured edge is *still* contacted for every event — this only staggers a fleet larger than the cap into waves instead of one burst. |
| `[limits].max_header_bytes` | `65536` (64 KiB) | Ceiling on the combined `Cache-Group-Invalidation` value (every repeated field line combined). The delivery profile's compliance floor is 32 groups × 32 octets — about 1 KiB — so the default is roughly 64× that floor. Over the bound is a `400` (a client-request defect), never a `503`, and no edge is contacted. |
| `[limits].max_header_members` | `4096` | Ceiling on the number of groups named by one value — 128× the 32-group compliance floor. Same `400`, no-edge-contacted treatment as the byte bound. |

Both `[fanout]` bounds limit the tasks and connections created by an
authenticated producer burst. Without those bounds, a measured burst opened
connections with no admission control at all (10 concurrent events × 1,000
edges produced over 10,000 peak file descriptors). Both `[limits]` bounds
exist because one oversized `Cache-Group-Invalidation` value, copied once
per edge instead of shared, was found to amplify into hundreds of
megabytes of duplicate bytes at fleet scale. Sync now builds that
value once per event as a single shared, refcounted `HeaderValue` and
clones the (cheap) handle per edge task rather than the byte content —
see [`src/fanout.rs`](src/fanout.rs)'s module docs.

### End-to-end event size

The limits above bound this process, not every downstream hop. Set the producer's
serialized event budget to fit sync **and** the tightest edge/front-proxy limit.
Sync forwards one combined `Cache-Group-Invalidation` field: multiple incoming
lines cannot evade a downstream single-field limit. Reserve room for the field
name, framing, origin, authorization and other headers. The reference edge's
NGINX recipe uses an 8 KiB per-field buffer; HAProxy budgets the entire header
block from `tune.bufsize - tune.maxrewrite`, not a whole buffer for this one field.
Verify the actual deployed configuration before selecting larger batch sizes.
A downstream size refusal can become sync's 503. Preserve pending intent, repair
the budget or perform explicitly tracked chunking, and resend; it is not proof
that no edge applied the event or permission to discard it.

### Worst-case latency of one accepted event

`max_edge_concurrency` staggers a fleet larger than the cap into waves
instead of one burst — every edge is still contacted, just not all at
once. That staggering has a direct, documented cost in wall-clock time: one
accepted (or failed) event can legitimately take up to

```text
⌈edge_count / max_edge_concurrency⌉ × timeout_ms
```

in the worst case — every edge in every wave stalling all the way to its
own per-edge deadline — before sync answers at all. With the defaults
(`max_edge_concurrency = 64`, `timeout_ms = 10000`), a fleet of 640 edges
is served in 10 waves, so one event can take up to 100 seconds in that
worst case. This is the designed bound, not an accident: it is exactly how
long that event's `max_concurrent_events` admission permit (above) is held,
so it is also the bound on how long any *one* of the `max_concurrent_events`
concurrently-admitted events can stay latent, not merely the whole fleet's
average case. Operators sizing a large edge fleet, a tight
`[fanout].timeout_ms`, or a producer-side request timeout that calls sync
synchronously should size against this product, not against `timeout_ms`
alone. See [`src/fanout.rs`](src/fanout.rs)'s module docs for the same bound
stated against the code that produces it.

## Running it

```sh
cargo run -p radis-sync -- --config sync.toml
```

`SIGINT` (`Ctrl-C`) and `SIGTERM` (what a normal orchestrator — Kubernetes,
systemd, `docker stop` — sends) are both treated identically: sync stops
accepting new connections but lets any fan-out already in flight finish
before exiting. This matters because an in-flight fan-out is real,
in-progress work against real edges — killing it mid-flight on a routine
deploy would strand a producer request that had already left the outbox
without ever learning whether the edges accepted it, forcing an outbox
retry that a graceful drain would have made unnecessary.

## What radis-sync is not

Restated because it is easy to over-build this component quietly, one
convenience at a time, until it is a different project:

`radis-sync` is **not**: edge discovery, DNS, Anycast, TLS management,
certificate distribution, configuration distribution, cache warming,
content replication, health routing, global origin admission, a
distributed queue, a waiting room, a deployment manager, a Kubernetes
operator, a dashboard, user management, billing, service discovery, Raft,
consensus, Redis, or a database.

It knows exactly one thing: *"I received an authenticated invalidation.
These are the configured consumers. They all need to accept it."* User
traffic never passes through it. It can disappear for an hour without
websites disappearing — the producer's outbox holds the pending intent and
retries when sync comes back.

```
                    ┌─────────────┐
                    │ Application │
                    └──────┬──────┘
                           │  one authenticated POST
                           ▼
                   ┌───────────────┐
                   │  RADIS Sync   │   stateless — nothing survives a restart
                   └───┬───────┬───┘   but nothing needs to
              ┌────────┘       └────────┐
              ▼                         ▼
      ┌───────────────┐        ┌───────────────┐
      │  edge (AWS)    │        │  edge (Fly.io) │   ...one fan-out target
      └───────────────┘        └───────────────┘   per configured edge,
                                                     every one operator-owned,
                                                     on whatever provider
                                                     the operator picked
```

```
commit (app data + invalidation intent, one transaction)
   │
   ▼
producer's transactional outbox                     ← durability lives HERE
   │
   ├── sync is reachable ──▶ POST /.well-known/radis/invalidate ──▶ 204 ──▶ outbox row marked delivered
   │
   └── sync is down ──▶ outbox row stays pending ──▶ sync comes back
                              │
                              └──▶ outbox retries the SAME event ──▶ 204
                                        (every edge now has it; an edge
                                         that already had it applies it
                                         again — logically idempotent, but
                                         it can invalidate a refill made
                                         between attempts — spec §3.3.6)
```

## Tests

`tests/fanout.rs` drives a real, in-process sync server against real,
in-process fake edge servers (small axum servers on real sockets) — no
mocked HTTP client anywhere. The centerpiece,
`fan_out_invariant_has_anti_vacuity_teeth`, is deliberately not just a
status-code check: it asserts each surviving edge received its *own*
distinct bearer token and the *canonical* re-serialized field value, so a
trivially-broken implementation that never actually called an edge could
not pass by accident. Companion tests cover a hung edge past its timeout, a
connection-refused edge, authentication strictly preceding parsing,
genuine concurrency (a two-party barrier a sequential fan-out cannot
clear), method/path dispatch, non-canonical input being re-emitted
canonically, and repeated field lines being combined into one event.

Hardening-specific tests in the same file cover: a saturated
`max_concurrent_events` budget answering a distinct 503 with no edge
contacted, and releasing once the holding event finishes
(`saturated_event_admission_yields_a_distinct_503_and_frees_up_after_release`);
a `max_edge_concurrency` cap that is barrier-observably respected — a
shared atomic tracker proves peak concurrency never exceeds the cap — while
every edge in a larger fleet is still eventually contacted
(`per_event_edge_concurrency_is_capped_but_every_edge_is_still_contacted`);
an over-byte-bound and an over-member-bound `Cache-Group-Invalidation`
value each answering `400` with no edge contacted
(`a_combined_header_over_the_byte_bound_is_a_400_with_no_edge_contacted`,
`a_combined_header_over_the_member_bound_is_a_400_with_no_edge_contacted`);
and a multi-edge, large-but-legal-field dispatch proving every edge
observes byte-for-byte the same canonical value, which the
shared-`HeaderValue` fan-out mechanism (`src/fanout.rs`) makes possible
without a per-edge string copy
(`a_large_but_legal_field_reaches_every_edge_via_the_shared_canonical_value`
— kept to a modest edge count deliberately, to avoid adding ephemeral-port
churn to the wider parallel test run; the 100-edge/large-field
scale is instead addressed structurally, per that test's own doc comment).

`src/config.rs` carries its own unit tests for every startup validation
rule, including: `timeout_ms` of `0` or above the maximum, each of the four
`[fanout]`/`[limits]` bounds at `0`, an edge URL that only *looks* like
`http://` by prefix but is not a valid URL (the SYNC-01 regression a naive
`starts_with` check would have missed), an uppercase-scheme URL being
accepted (a real parse normalizes case; a prefix check would not), an
absent or explicitly empty `[auth].invalidate_origins` and a malformed
entry each being a specific startup error, allowlist entries being
normalized (`invalidate_origins_entries_are_normalized`), and an
unrecognized key at the top level, inside `[fanout]`, or inside an
`[[edge]]` table each being a specific startup error
(`deny_unknown_fields`).

`RADIS-Invalidation-Origin` (spec §5.2.1) gets its own section of
`tests/fanout.rs`: a missing or malformed value is `400` with no edge
contacted, an origin outside `[auth].invalidate_origins` is `403` with no
edge contacted, two field lines are rejected as ambiguous exactly like
`Authorization`, and — the relay obligation spec §5.3.1 makes a MUST — the
edge sees the *exact bytes the producer sent*, never sync's own address and
never a re-canonicalized copy
(`radis_invalidation_origin_is_forwarded_unchanged_never_re_canonicalized`,
`the_relay_chain_names_the_producers_origin_at_the_edge_not_syncs_own_address`).
`naming_one_of_two_allowlisted_origins_forwards_exactly_that_one` is the
two-origin discrimination law's sync-side pin: an allowlist naming two
origins must still forward exactly the one a request actually named.

```sh
cargo test -p radis-sync
```
