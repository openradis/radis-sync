//! Shared scaffolding for `tests/fanout.rs`: real, in-process fake edge
//! servers (small axum servers, bound to `127.0.0.1:0`, recording what they
//! actually received) and a real, in-process sync server. Nothing in this
//! suite mocks the HTTP layer — every assertion is about bytes that
//! actually crossed a real socket, because that is the only way "sync
//! fanned out concurrently, with the right token, to the right edges" is
//! actually proven rather than assumed.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axum::Router;
use axum::extract::State;
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use tokio::net::TcpListener;
use tokio::sync::{Mutex, Notify};

use radis_sync::config::{
    Config, DEFAULT_MAX_CONCURRENT_EVENTS, DEFAULT_MAX_EDGE_CONCURRENCY, DEFAULT_MAX_HEADER_BYTES,
    DEFAULT_MAX_HEADER_MEMBERS,
};
use radis_sync::fanout::EdgeTarget;
use radis_sync::{AppState, build_router};

/// How many requests have been observed simultaneously "inside" a
/// [`Behavior::TrackedHold`] edge, and the highest such count seen so far —
/// the barrier-observable signal RES-04's per-event concurrency cap test
/// needs: proof that no more than the configured cap were ever in flight
/// at once, without any timing assumption beyond "the hold outlasts the
/// scheduling jitter of spawning a few tasks."
#[derive(Default)]
pub struct ConcurrencyTracker {
    current: AtomicUsize,
    peak: AtomicUsize,
}

impl ConcurrencyTracker {
    pub fn new() -> Self {
        Self::default()
    }

    /// The highest number of [`Behavior::TrackedHold`] requests observed
    /// "inside" at the same instant, across every edge sharing this
    /// tracker.
    pub fn peak(&self) -> usize {
        self.peak.load(Ordering::SeqCst)
    }

    fn enter(&self) {
        let now = self.current.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak.fetch_max(now, Ordering::SeqCst);
    }

    fn exit(&self) {
        self.current.fetch_sub(1, Ordering::SeqCst);
    }
}

/// What a fake edge answers on its next request. `Accept`/`Reject` are
/// mutable at runtime via [`FakeEdge::set_behavior`], so a single test can
/// model "this edge is down, then it is repaired" without rebinding any
/// socket.
#[derive(Clone)]
pub enum Behavior {
    /// Answer `204 No Content`.
    Accept,
    /// Answer with this status code — used both for `503` ("edge rejected
    /// it") and for any other non-`204` status a test wants to model, such
    /// as a `200`/`202` a loosely-checked relay might have wrongly
    /// accepted (sync must not: acceptance is exactly `204`).
    Reject(u16),
    /// Never answer at all. Combined with a short `fanout_timeout` this
    /// models an edge that is up but wedged.
    Hang,
    /// Wait until `notify_one()` is called on the shared [`Notify`] before
    /// answering `204`. Unlike `Hang`, a test can release it on demand —
    /// used to prove an in-flight event genuinely holds its RES-04
    /// admission permit until it completes.
    ReleaseOn(Arc<Notify>),
    /// Record entry/exit in the shared [`ConcurrencyTracker`], sleep for
    /// `Duration`, then answer `204`. Used to observe the RES-04 per-event
    /// edge-concurrency cap: with enough of these behind a low cap, the
    /// tracker's peak must never exceed it.
    TrackedHold(Arc<ConcurrencyTracker>, Duration),
    /// Answer with this redirect status and `Location` header, pointing
    /// wherever the test likes — typically a second fake edge that would
    /// itself answer `204`. Models a misrouted or compromised edge:
    /// `fan_out`'s client must not follow this, since a followed `302`/
    /// `303` landing on a `204` is not the `204` spec §5.3.1 attaches the
    /// fence to.
    Redirect(u16, String),
}

/// What one fake edge has actually observed, so far, across every request
/// it has received.
#[derive(Default)]
pub struct Recorded {
    count: AtomicUsize,
    last_authorization: Mutex<Option<String>>,
    last_value: Mutex<Option<String>>,
    last_origin: Mutex<Option<String>>,
}

impl Recorded {
    /// How many requests this edge has received in total.
    pub fn count(&self) -> usize {
        self.count.load(Ordering::SeqCst)
    }

    /// The `Authorization` header value of the most recent request, if any
    /// request has arrived yet.
    pub async fn last_authorization(&self) -> Option<String> {
        self.last_authorization.lock().await.clone()
    }

    /// The `Cache-Group-Invalidation` header value of the most recent
    /// request, if any request has arrived yet.
    pub async fn last_value(&self) -> Option<String> {
        self.last_value.lock().await.clone()
    }

    /// The `RADIS-Invalidation-Origin` header value of the most recent
    /// request, if any request has arrived yet. Recorded exactly as
    /// received — this is what proves (or disproves) spec §5.3.1's "forward
    /// unchanged" relay obligation: sync must never re-serialize this field
    /// the way it does `Cache-Group-Invalidation`.
    pub async fn last_origin(&self) -> Option<String> {
        self.last_origin.lock().await.clone()
    }
}

struct HandlerState {
    behavior: Arc<Mutex<Behavior>>,
    recorded: Arc<Recorded>,
    /// Set only for a barrier-gated edge: it waits here, releasing only
    /// once every co-gated edge has also arrived, before answering. Proves
    /// fan-out is concurrent: a sequential caller would never let a second
    /// gated edge's request begin while still waiting on the first.
    barrier: Option<Arc<tokio::sync::Barrier>>,
}

impl Clone for HandlerState {
    fn clone(&self) -> Self {
        Self {
            behavior: self.behavior.clone(),
            recorded: self.recorded.clone(),
            barrier: self.barrier.clone(),
        }
    }
}

async fn handle(State(state): State<HandlerState>, headers: HeaderMap) -> Response {
    state.recorded.count.fetch_add(1, Ordering::SeqCst);
    *state.recorded.last_authorization.lock().await = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    *state.recorded.last_value.lock().await = headers
        .get("cache-group-invalidation")
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    *state.recorded.last_origin.lock().await = headers
        .get("radis-invalidation-origin")
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);

    if let Some(barrier) = &state.barrier {
        barrier.wait().await;
    }

    let behavior = state.behavior.lock().await.clone();
    match behavior {
        Behavior::Accept => StatusCode::NO_CONTENT.into_response(),
        Behavior::Reject(code) => StatusCode::from_u16(code)
            .expect("valid status code")
            .into_response(),
        Behavior::Hang => std::future::pending().await,
        Behavior::ReleaseOn(notify) => {
            notify.notified().await;
            StatusCode::NO_CONTENT.into_response()
        }
        Behavior::TrackedHold(tracker, hold_for) => {
            tracker.enter();
            tokio::time::sleep(hold_for).await;
            tracker.exit();
            StatusCode::NO_CONTENT.into_response()
        }
        Behavior::Redirect(code, location) => {
            let mut response = StatusCode::from_u16(code)
                .expect("valid redirect status code")
                .into_response();
            response.headers_mut().insert(
                header::LOCATION,
                HeaderValue::try_from(location).expect("valid Location header value"),
            );
            response
        }
    }
}

/// A live fake edge, listening on a real port, that stays up for the whole
/// test unless dropped.
pub struct FakeEdge {
    addr: SocketAddr,
    behavior: Arc<Mutex<Behavior>>,
    /// What this edge has observed.
    pub recorded: Arc<Recorded>,
    handle: tokio::task::JoinHandle<()>,
}

impl FakeEdge {
    /// This edge's out-of-band invalidation URL, ready to drop into an
    /// [`EdgeTarget`].
    pub fn url(&self) -> String {
        format!("http://{}/.well-known/radis/invalidate", self.addr)
    }

    /// Change what this edge answers on its *next* request onward. Used to
    /// model repair: a failing edge coming back healthy without ever
    /// touching its socket or its URL.
    pub async fn set_behavior(&self, behavior: Behavior) {
        *self.behavior.lock().await = behavior;
    }
}

impl Drop for FakeEdge {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

/// Start a fake edge with the given initial behavior.
pub async fn spawn_fake_edge(behavior: Behavior) -> FakeEdge {
    spawn_fake_edge_inner(behavior, None).await
}

/// Start a fake edge that waits at `barrier` before answering — see
/// [`Behavior`]'s barrier note.
pub async fn spawn_gated_fake_edge(barrier: Arc<tokio::sync::Barrier>) -> FakeEdge {
    spawn_fake_edge_inner(Behavior::Accept, Some(barrier)).await
}

/// Start a fake edge that holds every request open until the returned
/// [`Notify`] is released (see [`Behavior::ReleaseOn`]).
pub async fn spawn_releasable_fake_edge() -> (FakeEdge, Arc<Notify>) {
    let notify = Arc::new(Notify::new());
    let edge = spawn_fake_edge_inner(Behavior::ReleaseOn(notify.clone()), None).await;
    (edge, notify)
}

async fn spawn_fake_edge_inner(
    behavior: Behavior,
    barrier: Option<Arc<tokio::sync::Barrier>>,
) -> FakeEdge {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("local_addr");

    let behavior = Arc::new(Mutex::new(behavior));
    let recorded = Arc::new(Recorded::default());
    let state = HandlerState {
        behavior: behavior.clone(),
        recorded: recorded.clone(),
        barrier,
    };

    let app = Router::new()
        .route("/.well-known/radis/invalidate", post(handle))
        .with_state(state);

    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    FakeEdge {
        addr,
        behavior,
        recorded,
        handle,
    }
}

/// Bind a port, then immediately drop the listener: nothing is listening at
/// the returned address afterward, so a connection to it fails with
/// "connection refused" deterministically — no host/port ever reused, no
/// timing assumption.
pub async fn dead_address() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    listener.local_addr().expect("local_addr")
    // `listener` is dropped here, on scope exit.
}

/// A running sync server, in-process, on a real port.
pub struct SyncServer {
    pub base: String,
    handle: tokio::task::JoinHandle<()>,
}

impl Drop for SyncServer {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

/// Start a sync server for `config`.
pub async fn spawn_sync(config: Config) -> SyncServer {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("local_addr");
    let app =
        build_router(AppState::try_new(config).expect("test_config always builds a valid Config"));
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    SyncServer {
        base: format!("http://{addr}"),
        handle,
    }
}

/// A [`Config`] with the given edges, sync's own token fixed to
/// `"sync-secret"`, a generous default timeout, and the crate's own
/// documented defaults for every RES-04/RES-05 bound — override the
/// relevant field on the result for tests that need a tighter one.
pub fn test_config(edges: Vec<EdgeTarget>) -> Config {
    Config {
        listen: "127.0.0.1:0".parse().unwrap(),
        auth_token: SYNC_TOKEN.to_owned(),
        invalidate_origins: vec![TEST_ORIGIN.to_owned()],
        edges,
        fanout_timeout: Duration::from_secs(5),
        max_concurrent_events: DEFAULT_MAX_CONCURRENT_EVENTS,
        max_edge_concurrency: DEFAULT_MAX_EDGE_CONCURRENCY,
        max_header_bytes: DEFAULT_MAX_HEADER_BYTES,
        max_header_members: DEFAULT_MAX_HEADER_MEMBERS,
    }
}

/// Sync's own bearer token in every test that uses [`test_config`].
pub const SYNC_TOKEN: &str = "sync-secret";

/// The sole origin [`test_config`] authorizes `SYNC_TOKEN` to invalidate
/// for. The fanout test suite's `invalidate_request` helper names it by
/// default, via [`TEST_ORIGIN_HEADER`]; tests exercising a second, distinct
/// origin build their own `test_config` with a wider allowlist.
pub const TEST_ORIGIN: &str = "https://shop.example";

/// [`TEST_ORIGIN`], already wrapped as the `sf-string` wire form
/// `RADIS-Invalidation-Origin` expects.
pub const TEST_ORIGIN_HEADER: &str = "\"https://shop.example\"";

/// An `EdgeTarget` for a spawned [`FakeEdge`], with its own bearer token.
pub fn target(name: &str, edge: &FakeEdge, token: &str) -> EdgeTarget {
    EdgeTarget {
        name: name.to_owned(),
        url: reqwest::Url::parse(&edge.url()).expect("fake edge url() is always a valid URL"),
        authorization: HeaderValue::try_from(format!("Bearer {token}"))
            .expect("test token is a valid header value"),
    }
}
