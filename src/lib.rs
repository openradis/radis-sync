//! `radis-sync`: stateless invalidation fan-out for a fleet of RADIS edges.
//!
//! **Law:** one accepted invalidation → every configured edge accepts it →
//! before sync acknowledges it. **Principle:** durability at the source,
//! idempotency through the path. Sync holds no state of its own — no
//! queue, no disk, no database, no background task — because durability
//! already lives in the producer's transactional outbox
//! (`examples/fullstack-postgres/src/relay.rs` is that outbox's delivery
//! side). Repeating an invalidation is logically idempotent (spec §3.3.6),
//! but costs another delivery and can invalidate intervening refills. Sync's
//! only job is to turn "the producer says this happened" into "every
//! configured edge has now heard it," synchronously, in one request.
//!
//! # The contract
//!
//! Sync exposes the exact same out-of-band invalidation endpoint the
//! delivery profile defines for a cache (spec §5), and also *calls* that
//! same endpoint on every configured edge — it is a consumer and a
//! producer of the identical contract, at once:
//!
//! ```text
//! Producer                     radis-sync                    each Edge
//!    │  POST .../invalidate        │                              │
//!    │  Authorization: Bearer <sync token>                        │
//!    │  Cache-Group-Invalidation: "article:42", "homepage"        │
//!    │  RADIS-Invalidation-Origin: "https://shop.example"         │
//!    ├─────────────────────────────▶                              │
//!    │                              │  authenticate (before parse)│
//!    │                              │  parse_cache_group_invalidation
//!    │                              │  cache_group_invalidation_value (re-canonicalize)
//!    │                              │  parse + normalize RADIS-Invalidation-Origin,
//!    │                              │  authorize against [auth].invalidate_origins
//!    │                              │  fan out, concurrently, one POST per edge,
//!    │                              │  each with its OWN bearer token, forwarding
//!    │                              │  RADIS-Invalidation-Origin UNCHANGED ───────▶
//!    │                              │◀──── exactly 204 / anything else / timeout ─┤
//!    │                              │  wait for all                               │
//!    │◀───── 204 (all accepted) or 503 (names the failures), Retry-After: 1 ──────┤
//! ```
//!
//! | Condition | Status |
//! | --- | --- |
//! | No credential | `401`, `WWW-Authenticate: Bearer` |
//! | Wrong credential | `401`, `WWW-Authenticate: Bearer error="invalid_token"` |
//! | Malformed `Cache-Group-Invalidation` | `400` (no edge contacted) |
//! | `Cache-Group-Invalidation` over the configured byte/member bound (RES-05) | `400` (no edge contacted) — a client-request defect, not overload |
//! | Missing or malformed `RADIS-Invalidation-Origin` | `400` (no edge contacted) — no fallback to any default origin (spec §5.2.1, §5.3) |
//! | `RADIS-Invalidation-Origin` names an origin outside `[auth].invalidate_origins` | `403` (no edge contacted) — spec §5.2.2 |
//! | Event-admission budget saturated (RES-04, `[fanout].max_concurrent_events`) | `503`, `Retry-After: 1`, distinct plain-text body — **no edge contacted** |
//! | Every configured edge answered exactly `204` | `204` |
//! | Any edge answered anything other than exactly `204` (including another `2xx` like `200`/`202`), timed out, or was unreachable | `503`, `Retry-After: 1`, plain-text body naming the failed edges — **distinct from the admission 503 above** |
//! | Wrong HTTP method on the invalidate path | `405`, `Allow` |
//! | Any other path | `404` |
//! | `GET /healthz` | `200`, unauthenticated, no JSON contract |
//!
//! # Sync is a relay: `RADIS-Invalidation-Origin` rides through unchanged
//!
//! Spec §5.2.1 has an out-of-band invalidation name its own scope, because
//! a fan-out relay like sync sits between the producer and the storing
//! edge and is addressed at its *own* authority, never the application's.
//! Sync therefore does two things with this field that it does not do with
//! `Cache-Group-Invalidation`: it never substitutes sync's own origin (sync
//! has none) or any edge's, and it forwards the *exact bytes it received*
//! rather than a re-canonicalized form (spec §5.3.1's relay-composition
//! rule is a MUST) — the internal fan-out takes the raw
//! [`axum::http::HeaderValue`] straight from the inbound request for this
//! reason, unlike the `Cache-Group-Invalidation` value it re-emits through
//! `radis_http::cache_group_invalidation_value` first. Sync still parses
//! and normalizes its own copy of the value — to authorize it against
//! `[auth].invalidate_origins` — but that normalized copy is used only for
//! the authorization decision, never sent anywhere.
//!
//! The two `503`s look alike (same status, same `Retry-After: 1`) because
//! both tell a producer's outbox to retain the event and retry. A partial
//! failure can leave some edges invalidated; it does not roll them back.
//! They differ in *why*, and in what they cost sync: the admission `503`
//! fires before any edge is touched, at the cost of a
//! semaphore check; the partial-failure `503` fires after every edge has
//! genuinely been attempted. Bounding admission this way is not a queue —
//! nothing waits for a slot, a saturated request is refused immediately —
//! it is strictly narrower than that, on purpose (constitution: no
//! retries, no queue, no durable state, no quorum).
//!
//! `GET /healthz` is deliberately *not* `GET /.well-known/radis/status` —
//! that path is `radis-edge`'s own contract (a cache reporting stored
//! response counters); sync has no cache and nothing to report in that
//! shape, and imitating the edge's status endpoint would misrepresent what
//! kind of thing sync is.
//!
//! # Layout
//!
//! - [`config`] — the static TOML file: listen address, sync's own auth
//!   token, and the fleet of edges. Boring and restart-to-change on
//!   purpose; see that module's docs.
//! - [`auth`] — the pure authentication decision (mirrors
//!   `edge/radis-edge/src/wellknown.rs`).
//! - [`fanout`] — the concurrent fan-out and the all-or-nothing decision.
//! - This module wires the three together into an [`axum::Router`] via
//!   [`build_router`]; the HTTP method/path table above beyond what is
//!   listed as sync's own decision logic (405/404) comes directly from
//!   axum's own routing, not from hand-rolled dispatch.

#![forbid(unsafe_code)]
#![deny(missing_docs)]

pub mod auth;
pub mod config;
pub mod display;
pub mod fanout;
pub mod origin;

use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::extract::State;
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use tokio::sync::Semaphore;

use fanout::{EdgeTarget, FanoutOutcome, fan_out};

/// `POST /.well-known/radis/invalidate` — the delivery profile's
/// out-of-band invalidation endpoint (spec §5.1), reused verbatim: sync
/// exposes it to producers and calls it on every edge.
pub const INVALIDATE_PATH: &str = "/.well-known/radis/invalidate";

/// `GET /healthz` — operator liveness only. Not part of the delivery
/// profile, and deliberately not `radis-edge`'s
/// `GET /.well-known/radis/status`: sync has no cache to report on.
pub const HEALTHZ_PATH: &str = "/healthz";

/// Everything one running sync process needs to answer a request. Cheap to
/// clone: the expensive parts live behind an [`Arc`].
#[derive(Clone)]
pub struct AppState(Arc<Inner>);

struct Inner {
    auth_token: String,
    /// Normalized allowlist of origins a request authenticated with
    /// `auth_token` may name via `RADIS-Invalidation-Origin` (spec §5.2.2).
    /// Sync is itself a consumer of the out-of-band endpoint — and, since it
    /// fans out to every configured edge under sync's *own* per-edge
    /// credentials, a confused deputy if this is empty or absent, which is
    /// why [`config::Config::load`] requires it to be non-empty.
    invalidate_origins: Vec<String>,
    edges: Vec<EdgeTarget>,
    client: reqwest::Client,
    fanout_timeout: Duration,
    max_edge_concurrency: usize,
    max_header_bytes: usize,
    max_header_members: usize,
    /// Bounds how many invalidation events are fanning out at once
    /// (RES-04). Not a queue: [`invalidate`] uses `try_acquire`, so a
    /// saturated budget is refused immediately rather than waited on.
    event_admission: Semaphore,
}

impl AppState {
    /// Build the running state for a [`config::Config`], failing instead of
    /// panicking if either concurrency bound is unusable, the edge list is
    /// empty, the inbound credential is unusable, or an edge URL does not
    /// address the invalidation endpoint.
    ///
    /// [`config::Config::load`] already rejects both a `0` and an
    /// above-[`Semaphore::MAX_PERMITS`] value in file-loaded configuration,
    /// so a caller who only ever builds a `Config` through `load` (as
    /// [`main`](../radis_sync/index.html) does) will never see this
    /// function return `Err`. It exists for callers who build a
    /// [`config::Config`] by hand instead — legitimate, since every one of
    /// its fields is public precisely so tests and embedders can do this
    /// without a TOML file at all (see that struct's docs) — where nothing
    /// upstream has validated the config yet (SYNC-PUBLIC-API: this
    /// used to panic inside `Semaphore::new` instead of returning an
    /// error).
    ///
    /// # Errors
    ///
    /// A specific message naming which of `max_concurrent_events` or
    /// `max_edge_concurrency` is `0` or exceeds
    /// [`Semaphore::MAX_PERMITS`], an empty edge list, or an invalid endpoint
    /// URL, or an empty, whitespace-padded or non-header inbound credential.
    /// Credential errors never quote the credential. Endpoint URLs must be
    /// HTTP(S), without userinfo, and name exactly
    /// [`INVALIDATE_PATH`] without a query or fragment. These checks cannot
    /// establish that a remote peer implements the profile.
    ///
    /// # Panics
    ///
    /// If a `reqwest::Client` cannot be constructed at all (an unavailable
    /// TLS backend, for example) — this is an environment failure, not a
    /// configuration one, and there is nothing sensible to fall back to.
    pub fn try_new(mut config: config::Config) -> Result<Self, String> {
        config::validate_inbound_token(&config.auth_token)
            .map_err(|e| format!("auth_token {e}"))?;
        if config.invalidate_origins.is_empty() {
            return Err("invalidate_origins must not be empty".into());
        }
        config.invalidate_origins = config
            .invalidate_origins
            .iter()
            .map(|value| {
                origin::parse_uri_origin(value)
                    .ok_or_else(|| "invalidate_origins contains an invalid URI origin".to_string())
            })
            .collect::<Result<Vec<_>, _>>()?;
        if config.max_concurrent_events == 0
            || config.max_concurrent_events > Semaphore::MAX_PERMITS
        {
            return Err(format!(
                "max_concurrent_events must be between 1 and {} (Tokio's semaphore permit \
                 ceiling), got {}",
                Semaphore::MAX_PERMITS,
                config.max_concurrent_events
            ));
        }
        if config.max_edge_concurrency == 0 || config.max_edge_concurrency > Semaphore::MAX_PERMITS
        {
            return Err(format!(
                "max_edge_concurrency must be between 1 and {} (Tokio's semaphore permit \
                 ceiling), got {}",
                Semaphore::MAX_PERMITS,
                config.max_edge_concurrency
            ));
        }

        if config.edges.is_empty() {
            return Err("no edges configured: at least one edge must acknowledge".to_owned());
        }
        for edge in &config.edges {
            config::validate_endpoint(&edge.url)
                .map_err(|e| format!("edge {:?}: {e}", edge.name))?;
        }

        let client = reqwest::Client::builder()
            // A burst may need several simultaneous connections to one
            // host, but retaining every one of them after the burst makes
            // the idle pool scale with producer concurrency × edge count.
            // One warm connection per host preserves reuse while bounding
            // the retained post-burst socket set.
            .pool_max_idle_per_host(1)
            // Spec §5.3.1 attaches the invalidation fence to exactly `204`
            // from the endpoint sync itself addressed — not to whatever a
            // followed redirect eventually answers. `reqwest`'s default
            // policy follows up to 10 redirects transparently, which would
            // let a `302`/`303` from a misrouted or compromised edge lead
            // to a `204` from somewhere else entirely, and `fan_out` would
            // never see anything but the final `204` to disbelieve.
            // Disabling redirects means a `3xx` comes back to
            // `deliver_one` as itself — some status other than exactly
            // `204` — which its existing "anything but 204 is a failure"
            // check already handles correctly. Mirrors
            // `tools/radis-check/src/client.rs`'s identical refusal to let
            // a client library's convenience behavior sit between a
            // conformance decision and the bytes that were actually sent.
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .expect("a default reqwest client can be constructed");
        Ok(Self(Arc::new(Inner {
            auth_token: config.auth_token,
            invalidate_origins: config.invalidate_origins,
            edges: config.edges,
            client,
            fanout_timeout: config.fanout_timeout,
            max_edge_concurrency: config.max_edge_concurrency,
            max_header_bytes: config.max_header_bytes,
            max_header_members: config.max_header_members,
            event_admission: Semaphore::new(config.max_concurrent_events),
        })))
    }
}

/// Build the axum router for one sync process.
///
/// Split from [`AppState::try_new`] so tests can point [`config::Config`]
/// at in-process fake edges and drive the whole HTTP surface — including
/// axum's own 404/405 handling — without a config file or a real edge
/// anywhere.
pub fn build_router(state: AppState) -> Router {
    Router::new()
        .route(INVALIDATE_PATH, post(invalidate))
        .route(HEALTHZ_PATH, get(healthz))
        .with_state(state)
}

/// `GET /healthz`: liveness only. No auth, no body contract — an operator
/// probe, not part of the delivery profile.
async fn healthz() -> &'static str {
    "ok"
}

/// `RADIS-Invalidation-Origin`, this profile's own field (spec §5.2.1).
const RADIS_INVALIDATION_ORIGIN: &str = "radis-invalidation-origin";

/// Read a field that must never be combined across repeated lines: `Some`
/// only when `name` appears exactly once in `headers`, `None` if it is
/// absent *or* repeated.
///
/// `Authorization` and `RADIS-Invalidation-Origin` are both single Structured
/// Fields *Items*, not RFC 9110 §5.3 list-valued fields (unlike
/// `Cache-Group-Invalidation`, which repeated field lines are legitimately
/// combined for) — two or more lines is not "the value, twice," it is
/// ambiguous, and a front proxy that forwarded a different line than the one
/// it authenticated (or authorized) would otherwise create a
/// credential-confusion or scope-confusion boundary. Mirrors
/// `edge/radis-edge/src/headers.rs::single_field` exactly.
fn single_header_value<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    let mut values = headers.get_all(name).iter();
    match (values.next(), values.next()) {
        (Some(value), None) => value.to_str().ok(),
        (None, _) | (Some(_), Some(_)) => None,
    }
}

/// `POST /.well-known/radis/invalidate`: authenticate, parse, canonicalize,
/// fan out, answer. Order matters and is the entire contract (spec §5.3's
/// "Authentication precedes parsing", and §5.2.1/§5.2.2's field-then-origin
/// ordering, both mirrored exactly): an unauthenticated caller must learn
/// nothing about whether either header would have parsed, and a malformed
/// or unauthorized-origin request must never reach a single edge.
async fn invalidate(State(state): State<AppState>, headers: HeaderMap) -> Response {
    let authorization = single_header_value(&headers, header::AUTHORIZATION.as_str());
    if let auth::AuthDecision::Unauthorized(challenge) =
        auth::authenticate(&state.0.auth_token, authorization)
    {
        let mut response = StatusCode::UNAUTHORIZED.into_response();
        response.headers_mut().insert(
            header::WWW_AUTHENTICATE,
            HeaderValue::from_static(challenge),
        );
        return response;
    }

    let values = headers.get_all("cache-group-invalidation");
    let mut values = values.iter();
    let Some(first) = values.next() else {
        return (
            StatusCode::BAD_REQUEST,
            "missing Cache-Group-Invalidation header",
        )
            .into_response();
    };

    let Ok(first) = first.to_str() else {
        return (
            StatusCode::BAD_REQUEST,
            "malformed Cache-Group-Invalidation header",
        )
            .into_response();
    };

    // RFC 9110 §5.3 requires repeated field lines for a list-valued
    // field to be combined in arrival order before the field grammar is
    // parsed. Keep the common single-line path borrowed and allocation-free.
    //
    // RES-05: `running_len` tracks exactly what `combined`'s length would
    // be after each prospective append — `2 + value.len()` is precisely
    // what the `push_str(", ")` + `push_str(value)` below would add — so
    // the bound below is checked *before* `reserve`/`push_str` ever touch
    // an oversized value, not after. An oversized field must cost sync a
    // length check, not the allocation and copy that check exists to
    // avoid; checking only after combining (as this used to) already paid
    // that cost for every oversized request (SYNC-RES05-ALLOC).
    let mut combined = None;
    let mut running_len = first.len();
    for value in values {
        let Ok(value) = value.to_str() else {
            return (
                StatusCode::BAD_REQUEST,
                "malformed Cache-Group-Invalidation header",
            )
                .into_response();
        };
        running_len += 2 + value.len();
        if running_len > state.0.max_header_bytes {
            return (
                StatusCode::BAD_REQUEST,
                format!(
                    "Cache-Group-Invalidation is {} bytes, exceeding the configured maximum of \
                     {} bytes\n",
                    running_len, state.0.max_header_bytes
                ),
            )
                .into_response();
        }
        let combined = combined.get_or_insert_with(|| first.to_owned());
        combined.reserve(2 + value.len());
        combined.push_str(", ");
        combined.push_str(value);
    }
    let raw = combined.as_deref().unwrap_or(first);

    // The loop above already rejected any value whose combination would
    // cross the bound; this covers what the loop cannot — a single,
    // unrepeated field line (no iterations at all) that is itself already
    // oversized.
    if raw.len() > state.0.max_header_bytes {
        return (
            StatusCode::BAD_REQUEST,
            format!(
                "Cache-Group-Invalidation is {} bytes, exceeding the configured maximum of {} \
                 bytes\n",
                raw.len(),
                state.0.max_header_bytes
            ),
        )
            .into_response();
    }

    let groups = match radis_http::parse_cache_group_invalidation(raw) {
        Ok(groups) => groups,
        Err(_parse_error) => {
            return (
                StatusCode::BAD_REQUEST,
                "malformed Cache-Group-Invalidation header",
            )
                .into_response();
        }
    };

    // RES-05, the member-count half of the same bound: a value packed with
    // many tiny members can stay under the byte bound while still forcing
    // a large amount of downstream per-member work (this crate's own
    // re-emission, and every edge's own processing). Same verdict: `400`,
    // no edge contacted.
    if groups.len() > state.0.max_header_members {
        return (
            StatusCode::BAD_REQUEST,
            format!(
                "Cache-Group-Invalidation names {} groups, exceeding the configured maximum of \
                 {}\n",
                groups.len(),
                state.0.max_header_members
            ),
        )
            .into_response();
    }

    // §5.2.1: the event names its own scope. Sync is a relay — it must not
    // substitute any origin of its own — so a missing or malformed value is
    // a 400 with no fallback, exactly as an edge's own endpoint requires.
    let Some(raw_origin) = single_header_value(&headers, RADIS_INVALIDATION_ORIGIN) else {
        return (
            StatusCode::BAD_REQUEST,
            "missing RADIS-Invalidation-Origin header\n",
        )
            .into_response();
    };
    let Some(normalized_origin) = origin::parse_invalidation_origin_field(raw_origin) else {
        return (
            StatusCode::BAD_REQUEST,
            "malformed RADIS-Invalidation-Origin header\n",
        )
            .into_response();
    };
    // §5.2.2: sync is itself a consumer of this endpoint, and — because it
    // fans out under its own per-edge credentials — a confused deputy if it
    // does not check this: without it, any caller holding sync's own token
    // could fan out an invalidation for an origin it names but was never
    // authorized for, to every edge, using sync's own credentials.
    if !state
        .0
        .invalidate_origins
        .iter()
        .any(|o| o == &normalized_origin)
    {
        return StatusCode::FORBIDDEN.into_response();
    }
    // Forwarded unchanged (spec §5.3.1): the exact bytes the producer sent,
    // not the normalized copy above (which exists only to make the
    // authorization decision) and never a substitute origin of sync's own.
    let origin_value = headers
        .get(RADIS_INVALIDATION_ORIGIN)
        .expect("single_header_value already proved this field is present exactly once")
        .clone();

    // RES-04: admission is bounded, not queued. A saturated event budget is
    // answered immediately with a retryable 503 and no edge is ever
    // contacted — distinct from the partial-failure 503 below. The permit
    // is acquired only now, after every check above that costs sync
    // nothing per-edge: an unauthenticated, malformed, or oversized request
    // must never consume fan-out capacity meant for real work. Held until
    // this handler returns, so the slot frees only once this event's
    // fan-out has actually finished.
    let _event_permit = match state.0.event_admission.try_acquire() {
        Ok(permit) => permit,
        Err(_saturated) => {
            let mut response = (
                StatusCode::SERVICE_UNAVAILABLE,
                "too many invalidation events already in flight; retry\n",
            )
                .into_response();
            response
                .headers_mut()
                .insert(header::RETRY_AFTER, HeaderValue::from_static("1"));
            return response;
        }
    };

    // Re-emit through the codec rather than forwarding the producer's raw
    // header text: this is the one place sync is a producer of the
    // profile, and dogfooding radis-http here means every edge only ever
    // has to understand one canonical spelling, regardless of how much
    // whitespace the original request used (spec §3.3.1 rule 2/4).
    let canonical = radis_http::cache_group_invalidation_value(&groups)
        .expect("parse_cache_group_invalidation never returns an empty group list");
    // Built once per event as a single Bytes-backed `HeaderValue` (RES-05):
    // `fan_out` clones this handle — a refcount bump — once per spawned
    // edge task, rather than this handler making one `String` copy per
    // edge itself.
    let canonical = HeaderValue::try_from(canonical)
        .expect("radis-http's own canonical re-emission is always a legal header value");

    // `state.0.max_edge_concurrency` was already validated against
    // `Semaphore::MAX_PERMITS` by `AppState::try_new` — the only way to
    // reach this handler at all — so the internal `fan_out` bound check
    // cannot fail here.
    let outcome = fan_out(
        &state.0.client,
        &state.0.edges,
        &canonical,
        &origin_value,
        state.0.fanout_timeout,
        state.0.max_edge_concurrency,
    )
    .await
    .expect("AppState::try_new validates max_edge_concurrency at construction");

    match outcome {
        FanoutOutcome::Accepted => StatusCode::NO_CONTENT.into_response(),
        FanoutOutcome::Failed(names) => {
            // Edge names are operator-supplied config, not attacker input,
            // but they still land verbatim in a response body an operator
            // (or a log scraper) reads — sanitize display without touching
            // what was actually sent to any edge (SYNC-PUBLIC-API).
            let names_display = names
                .iter()
                .map(|name| display::sanitize_for_display(name, display::MAX_NAME_DISPLAY_LEN))
                .collect::<Vec<_>>()
                .join(", ");
            let body = format!(
                "invalidation not accepted by all configured edges ({}/{} failed): {}\n",
                names.len(),
                state.0.edges.len(),
                names_display
            );
            let mut response = (StatusCode::SERVICE_UNAVAILABLE, body).into_response();
            response
                .headers_mut()
                .insert(header::RETRY_AFTER, HeaderValue::from_static("1"));
            response
        }
    }
}
