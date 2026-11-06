//! End-to-end tests: a real sync server, in front of real (in-process) fake
//! edge servers, driven entirely over HTTP. No mocked client, no mocked
//! HTTP layer anywhere — every assertion here is about bytes that actually
//! crossed a socket, because "did the OTHER edges really receive this
//! exact request, with their OWN token, while the failing one did not
//! acknowledge" is not a claim a mock can prove.
//!
//! This file is the centerpiece of the crate's test suite: sync's entire
//! reason to exist is the fan-out invariant in
//! [`fan_out_invariant_has_anti_vacuity_teeth`], and every other test here
//! either isolates one slice of that invariant (timeout, auth ordering,
//! concurrency, method/path dispatch, canonicalization) or validates the
//! configuration that invariant depends on (`src/config.rs`'s own unit
//! tests, colocated there since they need no server at all).

mod support;

use std::sync::Arc;
use std::time::Duration;

use support::{
    Behavior, ConcurrencyTracker, SYNC_TOKEN, TEST_ORIGIN_HEADER, dead_address, spawn_fake_edge,
    spawn_gated_fake_edge, spawn_releasable_fake_edge, spawn_sync, target, test_config,
};

fn client() -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap()
}

/// Build the request sync expects: valid auth, a `Cache-Group-Invalidation`
/// header, a `RADIS-Invalidation-Origin` header naming [`TEST_ORIGIN`] (the
/// origin every [`test_config`] authorizes `SYNC_TOKEN` for), ignoring the
/// body (spec §5.2).
fn invalidate_request(
    c: &reqwest::Client,
    base: &str,
    bearer: &str,
    groups_header: &str,
) -> reqwest::RequestBuilder {
    c.post(format!("{base}{}", radis_sync::INVALIDATE_PATH))
        .header("authorization", format!("Bearer {bearer}"))
        .header("cache-group-invalidation", groups_header)
        .header("radis-invalidation-origin", TEST_ORIGIN_HEADER)
}

/// Drive sync over a raw HTTP/1.1 socket so repeated field lines cannot be
/// normalized by a client library before they reach the server.
///
/// `origin_lines` is deliberately its own parameter, not folded into a
/// fixed default: `RADIS-Invalidation-Origin` is a singleton field exactly
/// like `Authorization` (delivery profile §5.2.1 defines it as one
/// `sf-string`, not a `List`), and this raw-socket path is also how this
/// suite proves *that* — a real client library would refuse to send two
/// header lines with the same name in a way this suite could not observe.
async fn raw_invalidation_request(
    base: &str,
    authorization_lines: &[&str],
    field_lines: &[&str],
    origin_lines: &[&str],
) -> String {
    let address = base
        .strip_prefix("http://")
        .expect("test sync base is an http URL")
        .to_owned();
    let field_lines = field_lines
        .iter()
        .map(|value| format!("Cache-Group-Invalidation: {value}\r\n"))
        .collect::<String>();
    let authorization_lines = authorization_lines
        .iter()
        .map(|value| format!("Authorization: {value}\r\n"))
        .collect::<String>();
    let origin_lines = origin_lines
        .iter()
        .map(|value| format!("RADIS-Invalidation-Origin: {value}\r\n"))
        .collect::<String>();

    tokio::task::spawn_blocking(move || {
        use std::io::{Read, Write};

        let mut stream = std::net::TcpStream::connect(&address).expect("connect to test sync");
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .expect("set read timeout");
        write!(
            stream,
            "POST {} HTTP/1.1\r\n\
             Host: {address}\r\n\
             {authorization_lines}\
             {field_lines}\
             {origin_lines}\
             Content-Length: 0\r\n\
             Connection: close\r\n\
             \r\n",
            radis_sync::INVALIDATE_PATH,
        )
        .expect("write raw invalidation request");

        let mut response = String::new();
        stream
            .read_to_string(&mut response)
            .expect("read raw invalidation response");
        response
    })
    .await
    .expect("raw HTTP client task completes")
}

// ── 1. The fan-out invariant, with anti-vacuity ─────────────────────────
//
// "Anti-vacuity" here means: it is not enough that sync returns 503 and
// 204 at the right times. This test also proves the healthy edges each
// received the request with their OWN distinct token and the canonical
// field value — a trivially-broken implementation that, say, never called
// any edge at all could still get the status codes right by accident.
// Asserting the recorded per-edge state is what rules that out.
#[tokio::test]
async fn fan_out_invariant_has_anti_vacuity_teeth() {
    let edge_a = spawn_fake_edge(Behavior::Accept).await;
    let edge_b = spawn_fake_edge(Behavior::Accept).await;
    let edge_c = spawn_fake_edge(Behavior::Reject(503)).await; // starts unhealthy

    let config = test_config(vec![
        target("alpha", &edge_a, "tok-alpha"),
        target("bravo", &edge_b, "tok-bravo"),
        target("charlie", &edge_c, "tok-charlie"),
    ]);
    let sync = spawn_sync(config).await;
    let c = client();

    // ── first attempt: charlie is down, sync must not acknowledge ──────
    let resp = invalidate_request(&c, &sync.base, SYNC_TOKEN, "\"article:42\"")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 503);
    assert_eq!(
        resp.headers().get("retry-after").unwrap(),
        "1",
        "a 503 must carry Retry-After: 1"
    );
    let body = resp.text().await.unwrap();
    assert!(
        body.contains("charlie"),
        "503 body must name the failed edge, got {body:?}"
    );
    assert!(
        !body.contains("alpha") && !body.contains("bravo"),
        "503 body must not blame the healthy edges, got {body:?}"
    );

    // The two healthy edges each got exactly one request, with their OWN
    // token and the canonical field value — not each other's token, not a
    // raw/uncanonicalized echo of the producer's header.
    assert_eq!(edge_a.recorded.count(), 1);
    assert_eq!(
        edge_a.recorded.last_authorization().await.as_deref(),
        Some("Bearer tok-alpha")
    );
    assert_eq!(
        edge_a.recorded.last_value().await.as_deref(),
        Some("\"article:42\"")
    );
    assert_eq!(edge_b.recorded.count(), 1);
    assert_eq!(
        edge_b.recorded.last_authorization().await.as_deref(),
        Some("Bearer tok-bravo")
    );
    // Charlie was contacted too — it rejected, it was not skipped.
    assert_eq!(edge_c.recorded.count(), 1);
    assert_eq!(
        edge_c.recorded.last_authorization().await.as_deref(),
        Some("Bearer tok-charlie")
    );

    // ── repair charlie, retry the SAME event ────────────────────────────
    edge_c.set_behavior(Behavior::Accept).await;
    let resp = invalidate_request(&c, &sync.base, SYNC_TOKEN, "\"article:42\"")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 204);
    assert_eq!(
        resp.headers().get("content-length").map(|v| v.as_bytes()),
        None::<&[u8]>
    );

    // All three have now received the event; alpha and bravo received it
    // TWICE (the retry re-delivers to everyone, per the "no state" design —
    // sync does not remember who already had it) and that duplicate is
    // harmless and simply visible in the counts.
    assert_eq!(edge_a.recorded.count(), 2);
    assert_eq!(edge_b.recorded.count(), 2);
    assert_eq!(edge_c.recorded.count(), 2);
}

// ── 1b. Connection-refused counts as failure too (a distinct code path
// from a 5xx response: no bytes come back at all). ───────────────────────
#[tokio::test]
async fn an_unreachable_edge_is_named_in_the_503() {
    let edge_a = spawn_fake_edge(Behavior::Accept).await;
    let dead = dead_address().await; // bound, then dropped: refuses connections

    let mut config = test_config(vec![target("alpha", &edge_a, "tok-alpha")]);
    config.edges.push(radis_sync::fanout::EdgeTarget {
        name: "unreachable".to_owned(),
        url: reqwest::Url::parse(&format!("http://{dead}/.well-known/radis/invalidate")).unwrap(),
        authorization: axum::http::HeaderValue::try_from("Bearer does-not-matter").unwrap(),
    });
    let sync = spawn_sync(config).await;
    let c = client();

    let resp = invalidate_request(&c, &sync.base, SYNC_TOKEN, "\"article:1\"")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 503);
    let body = resp.text().await.unwrap();
    assert!(body.contains("unreachable"), "got {body:?}");
    assert_eq!(
        edge_a.recorded.count(),
        1,
        "the reachable edge still got its POST"
    );
}

// ── 1c. A `2xx` that is not exactly `204` is a failure, not acceptance ──
//
// Spec §5.3.1 attaches the invalidation fence to exactly `204 No Content`.
// A misconfigured edge, or a proxy in front of one, that answers `200` or
// `202` has not necessarily applied the invalidation the way the profile
// requires — sync must not paper over that with an `is_success()`-style
// check. This is the fan-out side of the same class of bug audit finding
// COR-02 fixed in the Postgres outbox relay's delivery-confirmation logic.
#[tokio::test]
async fn an_edge_answering_200_instead_of_204_is_named_in_the_503() {
    let edge_200 = spawn_fake_edge(Behavior::Reject(200)).await; // 2xx, but not 204
    let edge_204 = spawn_fake_edge(Behavior::Accept).await;

    let config = test_config(vec![
        target("loose", &edge_200, "tok-loose"),
        target("strict", &edge_204, "tok-strict"),
    ]);
    let sync = spawn_sync(config).await;
    let c = client();

    let resp = invalidate_request(&c, &sync.base, SYNC_TOKEN, "\"article:1\"")
        .send()
        .await
        .unwrap();
    assert_eq!(
        resp.status(),
        503,
        "a 200 from one edge must not be treated as acceptance"
    );
    let body = resp.text().await.unwrap();
    assert!(
        body.contains("loose"),
        "the 503 body must name the edge that answered 200, not 204: {body:?}"
    );
    assert!(
        !body.contains("strict"),
        "the edge that answered exactly 204 must not be blamed: {body:?}"
    );

    // Anti-vacuity: both edges were genuinely contacted — the 503 is not
    // simply "sync never called the 200-edge at all."
    assert_eq!(edge_200.recorded.count(), 1, "the 200-edge was contacted");
    assert_eq!(edge_204.recorded.count(), 1, "the 204-edge was contacted");
}

// ── 1d. A followed redirect must never manufacture a fence ──────────────
//
// Spec §5.3.1 attaches the invalidation fence to exactly `204` from the
// edge sync itself addressed. `reqwest`'s default client follows up to 10
// redirects transparently, which — before this test's fix — let a
// misrouted or compromised edge answer `302`/`303` pointing at some other
// endpoint that answers `204`, and sync would report that as acceptance
// despite never having gotten a `204` from the edge it actually configured.
// This is exactly the failure the fence exists to rule out: a caller
// believing an invalidation fence exists when the endpoint it addressed
// never said so.
#[tokio::test]
async fn a_redirect_from_an_edge_is_a_failure_and_the_redirect_target_is_never_contacted() {
    for redirect_status in [301, 302, 303, 307, 308] {
        // The decoy answers `204` to *any* method: any followed redirect
        // is conventionally re-sent as `GET`, not `POST`, so a decoy that
        // only understood `POST` (like a normal `FakeEdge`) would still
        // answer non-204 to a followed redirect and this test would pass
        // for the wrong reason — proving nothing about whether the
        // redirect was actually followed. Answering `204` unconditionally
        // means the only thing standing between "an unrelated endpoint's
        // 204" and "sync believes the invalidation was fenced" is whether
        // `fan_out`'s client follows the redirect at all.
        let decoy_hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let decoy_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind decoy");
        let decoy_addr = decoy_listener.local_addr().expect("decoy address");
        let decoy_hits_for_route = Arc::clone(&decoy_hits);
        let decoy_app = axum::Router::new().route(
            "/.well-known/radis/invalidate",
            axum::routing::any(move || {
                let hits = Arc::clone(&decoy_hits_for_route);
                async move {
                    hits.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    axum::http::StatusCode::NO_CONTENT
                }
            }),
        );
        let decoy_server = tokio::spawn(async move {
            let _ = axum::serve(decoy_listener, decoy_app).await;
        });
        let decoy_url = format!("http://{decoy_addr}/.well-known/radis/invalidate");

        let misrouting = spawn_fake_edge(Behavior::Redirect(redirect_status, decoy_url)).await;

        let config = test_config(vec![target("misrouting", &misrouting, "tok-m")]);
        let sync = spawn_sync(config).await;
        let c = client();

        let resp = invalidate_request(&c, &sync.base, SYNC_TOKEN, "\"article:1\"")
            .send()
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            503,
            "a {redirect_status} from an edge must not be treated as acceptance, even when the \
             redirect target would itself answer 204"
        );
        let body = resp.text().await.unwrap();
        assert!(
            body.contains("misrouting"),
            "the 503 body must name the redirecting edge: {body:?}"
        );

        assert_eq!(
            misrouting.recorded.count(),
            1,
            "the redirecting edge was contacted exactly once"
        );
        assert_eq!(
            decoy_hits.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "the redirect target must never be contacted — following it is exactly the bug \
             this test pins"
        );

        decoy_server.abort();
        let _ = decoy_server.await;
    }
}

// ── 2. Partial failure never acknowledges: the timeout case ─────────────
#[tokio::test]
async fn a_gated_edge_that_never_answers_yields_503_not_204() {
    let edge_a = spawn_fake_edge(Behavior::Accept).await;
    let edge_b = spawn_fake_edge(Behavior::Accept).await;
    let edge_hung = spawn_fake_edge(Behavior::Hang).await;

    let mut config = test_config(vec![
        target("alpha", &edge_a, "tok-a"),
        target("bravo", &edge_b, "tok-b"),
        target("wedged", &edge_hung, "tok-w"),
    ]);
    config.fanout_timeout = Duration::from_millis(300);
    let sync = spawn_sync(config).await;
    let c = client();

    let started = std::time::Instant::now();
    let resp = invalidate_request(&c, &sync.base, SYNC_TOKEN, "\"article:9\"")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 503);
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "sync must answer once its own per-edge timeout elapses, not wait indefinitely"
    );
    let body = resp.text().await.unwrap();
    assert!(body.contains("wedged"), "got {body:?}");

    assert_eq!(
        edge_a.recorded.count(),
        1,
        "other edges still got their POSTs"
    );
    assert_eq!(
        edge_b.recorded.count(),
        1,
        "other edges still got their POSTs"
    );
}

// ── 3. Auth precedes parsing ─────────────────────────────────────────────
#[tokio::test]
async fn authentication_is_checked_before_the_field_is_parsed() {
    let edge_a = spawn_fake_edge(Behavior::Accept).await;
    let config = test_config(vec![target("alpha", &edge_a, "tok-a")]);
    let sync = spawn_sync(config).await;
    let c = client();

    // No credential at all, AND a malformed field: must be 401, and the
    // malformed field must never be evaluated (no 400 leaking through).
    let resp = c
        .post(format!("{}{}", sync.base, radis_sync::INVALIDATE_PATH))
        .header("cache-group-invalidation", "not-a-valid-sf-list")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 401);
    assert!(
        resp.headers().get("www-authenticate").is_some(),
        "401 should challenge with WWW-Authenticate"
    );

    // Wrong token, well-formed field: still 401, never 400.
    let resp = invalidate_request(&c, &sync.base, "not-the-right-token", "\"article:1\"")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 401);

    // Valid token, malformed field: NOW it is a 400.
    let resp = invalidate_request(&c, &sync.base, SYNC_TOKEN, "bare-token-not-quoted")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 400);

    // Authorization is a singleton field. A valid line followed by another
    // credential is ambiguous across intermediaries and must not let the
    // first line authenticate the request.
    let valid_authorization = format!("Bearer {SYNC_TOKEN}");
    let raw = raw_invalidation_request(
        &sync.base,
        &[&valid_authorization, "Bearer attacker-controlled"],
        &["\"article:1\""],
        &[TEST_ORIGIN_HEADER],
    )
    .await;
    assert!(raw.starts_with("HTTP/1.1 401"), "raw response was {raw:?}");

    assert_eq!(
        edge_a.recorded.count(),
        0,
        "no request in this test should ever have reached an edge"
    );
}

// ── 4. Concurrency is real ───────────────────────────────────────────────
//
// Both edges only answer once BOTH have arrived (a two-party barrier). A
// sequential fan-out would send edge one's request, await its response —
// which never comes, because edge two's request has not been sent yet —
// and time out. A concurrent fan-out sends both immediately, the barrier
// releases, and the outer deadline below is met comfortably.
#[tokio::test]
async fn fan_out_sends_every_edge_its_request_concurrently() {
    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    let edge_x = spawn_gated_fake_edge(barrier.clone()).await;
    let edge_y = spawn_gated_fake_edge(barrier).await;

    let config = test_config(vec![
        target("x", &edge_x, "tok-x"),
        target("y", &edge_y, "tok-y"),
    ]);
    let sync = spawn_sync(config).await;
    let c = client();

    let attempt = invalidate_request(&c, &sync.base, SYNC_TOKEN, "\"article:1\"").send();
    let resp = tokio::time::timeout(Duration::from_secs(3), attempt)
        .await
        .expect("a concurrent fan-out clears a two-party barrier well within 3s; a sequential one would deadlock here")
        .unwrap();

    assert_eq!(resp.status(), 204);
    assert_eq!(edge_x.recorded.count(), 1);
    assert_eq!(edge_y.recorded.count(), 1);
}

// ── 5. Method and path dispatch ──────────────────────────────────────────
#[tokio::test]
async fn method_and_path_dispatch() {
    let edge_a = spawn_fake_edge(Behavior::Accept).await;
    let config = test_config(vec![target("alpha", &edge_a, "tok-a")]);
    let sync = spawn_sync(config).await;
    let c = client();

    // GET on the invalidate path: 405 + Allow.
    let resp = c
        .get(format!("{}{}", sync.base, radis_sync::INVALIDATE_PATH))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 405);
    let allow = resp
        .headers()
        .get("allow")
        .expect("405 must carry Allow")
        .to_str()
        .unwrap()
        .to_owned();
    assert!(
        allow.contains("POST"),
        "Allow should list POST, got {allow:?}"
    );

    // An unknown path: 404.
    let resp = c
        .get(format!("{}/not/a/real/path", sync.base))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 404);

    // /healthz: 200, no auth required.
    let resp = c
        .get(format!("{}{}", sync.base, radis_sync::HEALTHZ_PATH))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    assert_eq!(
        edge_a.recorded.count(),
        0,
        "none of the above should reach an edge"
    );
}

// ── 6. Canonicalization: edges see radis-http's canonical re-emission ───
#[tokio::test]
async fn edges_receive_the_canonical_reserialization_not_the_producers_raw_header() {
    let edge_a = spawn_fake_edge(Behavior::Accept).await;
    let config = test_config(vec![target("alpha", &edge_a, "tok-a")]);
    let sync = spawn_sync(config).await;
    let c = client();

    // Valid, but deliberately non-canonical: extra spaces around the comma.
    let noisy = "\"article:42\"    ,     \"articles:index\"";
    let resp = invalidate_request(&c, &sync.base, SYNC_TOKEN, noisy)
        .send()
        .await
        .unwrap();
    assert_eq!(
        resp.status(),
        204,
        "OWS around the separator must still parse (spec §3.3.1 rule 2)"
    );

    assert_eq!(
        edge_a.recorded.last_value().await.as_deref(),
        Some("\"article:42\", \"articles:index\""),
        "the edge must see radis-http's canonical form: comma, single space"
    );
}

// ── 7. Repeated list field lines are one invalidation event ──────────────
#[tokio::test]
async fn repeated_invalidation_field_lines_are_combined_before_fan_out() {
    let edge_a = spawn_fake_edge(Behavior::Accept).await;
    let edge_b = spawn_fake_edge(Behavior::Accept).await;
    let config = test_config(vec![
        target("alpha", &edge_a, "tok-alpha"),
        target("bravo", &edge_b, "tok-bravo"),
    ]);
    let sync = spawn_sync(config).await;

    let authorization = format!("Bearer {SYNC_TOKEN}");
    let response = raw_invalidation_request(
        &sync.base,
        &[&authorization],
        &["\"article:42\"", "\"articles:index\""],
        &[TEST_ORIGIN_HEADER],
    )
    .await;

    assert!(
        response.starts_with("HTTP/1.1 204"),
        "all repeated field-line members reached every edge: {response:?}"
    );
    for (edge, token) in [(&edge_a, "tok-alpha"), (&edge_b, "tok-bravo")] {
        let expected_authorization = format!("Bearer {token}");
        assert_eq!(edge.recorded.count(), 1, "each edge received one event");
        assert_eq!(
            edge.recorded.last_authorization().await.as_deref(),
            Some(expected_authorization.as_str())
        );
        assert_eq!(
            edge.recorded.last_value().await.as_deref(),
            Some("\"article:42\", \"articles:index\""),
            "both field lines were combined and canonically re-emitted"
        );
    }
}

// ── 8. RES-04: event-admission bound ─────────────────────────────────────
//
// This is a distinct bound from the per-edge concurrency cap below: it
// limits how many *events* are fanning out at once, system-wide, and a
// saturated budget is refused immediately — never queued, never waited on
// — with a 503 that contacts no edge at all. That 503 must also be
// distinguishable from the partial-failure 503 the rest of this suite
// already covers.
#[tokio::test]
async fn saturated_event_admission_yields_a_distinct_503_and_frees_up_after_release() {
    let (held_edge, release) = spawn_releasable_fake_edge().await;
    let mut config = test_config(vec![target("held", &held_edge, "tok-held")]);
    config.max_concurrent_events = 1;
    config.fanout_timeout = Duration::from_secs(10);
    let sync = spawn_sync(config).await;
    let c = client();

    // Start one event and let it occupy the only admission slot: the edge
    // holds until `release` is notified, so this request will not resolve
    // on its own.
    let base = sync.base.clone();
    let holder = tokio::spawn({
        let c = client();
        async move {
            invalidate_request(&c, &base, SYNC_TOKEN, "\"article:1\"")
                .send()
                .await
        }
    });

    // Wait until the held event has actually reached the edge — proof its
    // admission permit is acquired and the fan-out is genuinely in flight,
    // not just "the request was sent."
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    while held_edge.recorded.count() == 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "the held event never reached the edge"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    // A second, distinct event now finds the single admission slot
    // occupied: 503, Retry-After: 1, and — the anti-vacuity check — the
    // held edge is never contacted a second time for it.
    let resp = invalidate_request(&c, &sync.base, SYNC_TOKEN, "\"article:2\"")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 503);
    assert_eq!(resp.headers().get("retry-after").unwrap(), "1");
    let body = resp.text().await.unwrap();
    assert!(
        !body.contains("held") && !body.contains('/'),
        "the admission 503 body must be the distinct plain-text overload body, not the \
         partial-failure body that names edges: {body:?}"
    );
    assert_eq!(
        held_edge.recorded.count(),
        1,
        "a refused-at-admission event must never reach an edge"
    );

    // Release the held event: it completes, successfully, on its own.
    release.notify_one();
    let held_response = holder.await.unwrap().unwrap();
    assert_eq!(held_response.status(), 204);

    // The slot is free again: a third event proceeds normally.
    held_edge.set_behavior(Behavior::Accept).await;
    let resp = invalidate_request(&c, &sync.base, SYNC_TOKEN, "\"article:3\"")
        .send()
        .await
        .unwrap();
    assert_eq!(
        resp.status(),
        204,
        "the admission slot must be released once the holding event finished"
    );
}

// ── 9. RES-04: per-event edge-concurrency cap ────────────────────────────
//
// A single event's fan-out to a fleet larger than `max_edge_concurrency`
// must still reach every edge — it just cannot have more than the cap in
// flight at once. `ConcurrencyTracker` makes "at once" barrier-observable
// instead of inferred from timing.
#[tokio::test]
async fn per_event_edge_concurrency_is_capped_but_every_edge_is_still_contacted() {
    let tracker = Arc::new(ConcurrencyTracker::new());
    const EDGE_COUNT: usize = 5;
    const CAP: usize = 2;

    let mut edges = Vec::new();
    let mut targets = Vec::new();
    for i in 0..EDGE_COUNT {
        let edge = spawn_fake_edge(Behavior::TrackedHold(
            tracker.clone(),
            Duration::from_millis(150),
        ))
        .await;
        targets.push(target(&format!("edge-{i}"), &edge, &format!("tok-{i}")));
        edges.push(edge);
    }

    let mut config = test_config(targets);
    config.max_edge_concurrency = CAP;
    config.fanout_timeout = Duration::from_secs(5);
    let sync = spawn_sync(config).await;
    let c = client();

    let resp = invalidate_request(&c, &sync.base, SYNC_TOKEN, "\"article:1\"")
        .send()
        .await
        .unwrap();

    assert_eq!(
        resp.status(),
        204,
        "the cap only throttles concurrency; every edge still accepts and the verdict is still \
         all-or-nothing"
    );
    assert!(
        tracker.peak() <= CAP,
        "observed peak concurrency {} exceeds the configured cap of {CAP}",
        tracker.peak()
    );
    assert_eq!(
        tracker.peak(),
        CAP,
        "with {EDGE_COUNT} edges racing a cap of {CAP}, the cap should actually be reached, not \
         just respected — otherwise this test could pass by accident even from a fully \
         sequential (bug: cap never used) implementation"
    );
    for edge in &edges {
        assert_eq!(
            edge.recorded.count(),
            1,
            "every configured edge must eventually be contacted exactly once, cap or no cap"
        );
    }
}

// ── 10. RES-05: header amplification bounds ──────────────────────────────
#[tokio::test]
async fn a_combined_header_over_the_byte_bound_is_a_400_with_no_edge_contacted() {
    let edge_a = spawn_fake_edge(Behavior::Accept).await;
    let mut config = test_config(vec![target("alpha", &edge_a, "tok-a")]);
    config.max_header_bytes = 40;
    let sync = spawn_sync(config).await;
    let c = client();

    // Well-formed, but its combined length is well over the 40-byte bound.
    let oversized = "\"article:this-group-name-is-deliberately-long-enough-to-exceed-the-bound\"";
    assert!(oversized.len() > 40);

    let resp = invalidate_request(&c, &sync.base, SYNC_TOKEN, oversized)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 400);
    let body = resp.text().await.unwrap();
    assert!(
        body.contains("40") && body.to_lowercase().contains("byte"),
        "400 body should explain the byte bound: {body:?}"
    );
    assert_eq!(
        edge_a.recorded.count(),
        0,
        "an over-limit field is a client-request defect (400), never overload (503), and no \
         edge is contacted for it"
    );
}

// Distinct from the single-line oversized case above: this exercises the
// *combination* loop itself (RFC 9110 §5.3 line-joining), which the
// single-line case never touches at all (there is nothing to combine).
// Before RES-05's allocate-before-bound fix, that loop pushed every
// repeated field line into one `String` and checked its length only
// afterward, so a many-line request like this one paid for the full
// allocation and copy of an oversized value before ever being rejected —
// and, since the old code reported `raw.len()` only after finishing that
// full concatenation, its 400 body named the *entire* combined size, not
// the size at the moment the bound was first crossed. This test pins both:
// the 400 itself (which an unfixed implementation also produces, just
// expensively), and the reported byte count actually being close to the
// bound rather than the sum of all the lines — the one observable
// difference between "checked as it went" and "allocated it all, then
// checked."
#[tokio::test]
async fn a_combined_header_from_many_lines_far_over_the_byte_bound_is_a_400_with_no_edge_contacted()
{
    let edge_a = spawn_fake_edge(Behavior::Accept).await;
    let mut config = test_config(vec![target("alpha", &edge_a, "tok-a")]);
    config.max_header_bytes = 100;
    let sync = spawn_sync(config).await;

    // 30 identical 60-byte field lines (a quoted run of `g`s), joined by
    // the mandated `", "`: the bound is already crossed by the second line
    // (running length 60 + 62 = 122), but the full combination of all 30
    // would be 60 + 29×62 = 1858 bytes — more than 15× the bound, and a
    // world away from the ~122 an early-bailing check reports. Kept well
    // under a plausible header-count/size limit a test HTTP server might
    // itself enforce, unlike a much larger line count.
    let value = format!("\"{}\"", "g".repeat(58));
    assert_eq!(value.len(), 60);
    let lines: Vec<&str> = vec![value.as_str(); 30];
    let bearer = format!("Bearer {SYNC_TOKEN}");
    let response =
        raw_invalidation_request(&sync.base, &[&bearer], &lines, &[TEST_ORIGIN_HEADER]).await;

    assert!(
        response.starts_with("HTTP/1.1 400"),
        "a many-line combination far over the byte bound must be rejected: {response:?}"
    );
    assert!(
        response.contains("100") && response.to_lowercase().contains("byte"),
        "400 body should explain the byte bound: {response:?}"
    );
    let reported: u64 = response
        .split("Cache-Group-Invalidation is ")
        .nth(1)
        .and_then(|rest| rest.split(' ').next())
        .and_then(|n| n.parse().ok())
        .unwrap_or_else(|| panic!("400 body should report a byte count: {response:?}"));
    assert!(
        reported < 500,
        "the reported byte count ({reported}) must reflect the length at the moment the bound \
         was crossed, not the full 1858-byte combination of all 30 lines — a much larger \
         reported count would mean the whole oversized value was allocated and copied before \
         being rejected"
    );
    assert_eq!(
        edge_a.recorded.count(),
        0,
        "an over-limit combined field must never reach an edge"
    );
}

#[tokio::test]
async fn a_combined_header_over_the_member_bound_is_a_400_with_no_edge_contacted() {
    let edge_a = spawn_fake_edge(Behavior::Accept).await;
    let mut config = test_config(vec![target("alpha", &edge_a, "tok-a")]);
    config.max_header_members = 2;
    let sync = spawn_sync(config).await;
    let c = client();

    let three_members = "\"g1\", \"g2\", \"g3\"";

    let resp = invalidate_request(&c, &sync.base, SYNC_TOKEN, three_members)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 400);
    let body = resp.text().await.unwrap();
    assert!(
        body.contains('2') && body.to_lowercase().contains("group"),
        "400 body should explain the member bound: {body:?}"
    );
    assert_eq!(
        edge_a.recorded.count(),
        0,
        "an over-limit field is a client-request defect (400), never overload (503), and no \
         edge is contacted for it"
    );
}

// ── 11. RES-05: one shared canonical value reaches every edge identically ─
//
// Not a heap-profiling before/after (that needs external tooling this
// suite does not have — cargo's default test harness runs every test in
// this binary concurrently, each spawning its own real sockets, so this
// value is deliberately kept well short of the audit's own 100-edge repro
// to avoid adding ephemeral-port churn/flakiness to the wider parallel
// suite; see `fanout.rs`'s module docs for the structural half of this
// claim instead — the type is a `HeaderValue`, clones are refcount bumps,
// verified independently of scale). What this test *does* check at real,
// if modest, scale: a large-but-still-legal field, dispatched to every
// edge, and every edge must see byte-for-byte the same value — only
// possible because `fan_out` shares one `HeaderValue` handle rather than
// reconstructing the field per edge.
#[tokio::test]
async fn a_large_but_legal_field_reaches_every_edge_via_the_shared_canonical_value() {
    const EDGE_COUNT: usize = 24;
    const GROUP_COUNT: usize = 2_000;

    let mut edges = Vec::with_capacity(EDGE_COUNT);
    let mut targets = Vec::with_capacity(EDGE_COUNT);
    for i in 0..EDGE_COUNT {
        let edge = spawn_fake_edge(Behavior::Accept).await;
        targets.push(target(&format!("edge-{i}"), &edge, &format!("tok-{i}")));
        edges.push(edge);
    }

    // Already in radis-http's canonical spelling (quoted, ", "-separated),
    // so the edges' observed value can be compared against it directly.
    let raw = (0..GROUP_COUNT)
        .map(|i| format!("\"g{i:04}\""))
        .collect::<Vec<_>>()
        .join(", ");
    assert!(
        raw.len() < 64 * 1024,
        "fixture must stay within the default max_header_bytes: {} bytes",
        raw.len()
    );

    let config = test_config(targets);
    let sync = spawn_sync(config).await;
    let c = client();

    let resp = invalidate_request(&c, &sync.base, SYNC_TOKEN, &raw)
        .send()
        .await
        .unwrap();
    assert_eq!(
        resp.status(),
        204,
        "a large-but-legal field must still clear every edge"
    );

    for edge in &edges {
        assert_eq!(edge.recorded.count(), 1);
        assert_eq!(
            edge.recorded.last_value().await.as_deref(),
            Some(raw.as_str()),
            "every one of {EDGE_COUNT} edges must see byte-for-byte the same canonical value"
        );
    }
}

// ── 12. RADIS-Invalidation-Origin: relay obligations (spec §5.2.1/§5.2.2/§5.3.1) ─
//
// Sync is a consumer of the out-of-band endpoint (so §5.2.1/§5.2.2 bind it
// directly: name a scope, get authorized for it) *and* a producer of it
// against every configured edge (so §5.3.1's "forward unchanged" binds it
// too). This section is the two-origin discrimination law's sync-side home:
// naming an origin outside `[auth].invalidate_origins` must be rejected
// before any edge is touched, and naming one inside it must reach every
// edge byte-for-byte as sent, never re-derived from sync's own address or
// re-canonicalized the way `Cache-Group-Invalidation` is.

#[tokio::test]
async fn a_missing_radis_invalidation_origin_header_is_a_bad_request_with_no_edge_contacted() {
    let edge_a = spawn_fake_edge(Behavior::Accept).await;
    let config = test_config(vec![target("alpha", &edge_a, "tok-a")]);
    let sync = spawn_sync(config).await;
    let c = client();

    let resp = c
        .post(format!("{}{}", sync.base, radis_sync::INVALIDATE_PATH))
        .header("authorization", format!("Bearer {SYNC_TOKEN}"))
        .header("cache-group-invalidation", "\"article:1\"")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 400);
    let body = resp.text().await.unwrap();
    assert!(
        body.to_lowercase().contains("radis-invalidation-origin"),
        "400 body should name the missing field: {body:?}"
    );
    assert_eq!(
        edge_a.recorded.count(),
        0,
        "a missing scope has no correct interpretation; no edge may be contacted"
    );
}

#[tokio::test]
async fn a_malformed_radis_invalidation_origin_header_is_a_bad_request_with_no_edge_contacted() {
    let edge_a = spawn_fake_edge(Behavior::Accept).await;
    let config = test_config(vec![target("alpha", &edge_a, "tok-a")]);
    let sync = spawn_sync(config).await;
    let c = client();

    for malformed in [
        "not-a-quoted-string",
        "\"no-scheme-or-authority\"",
        "\"https://has.a/path\"",
        "\"https://a\", \"https://b\"",
    ] {
        let resp = c
            .post(format!("{}{}", sync.base, radis_sync::INVALIDATE_PATH))
            .header("authorization", format!("Bearer {SYNC_TOKEN}"))
            .header("cache-group-invalidation", "\"article:1\"")
            .header("radis-invalidation-origin", malformed)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 400, "{malformed:?} must be a 400");
    }
    assert_eq!(
        edge_a.recorded.count(),
        0,
        "no malformed-origin request may reach an edge"
    );
}

#[tokio::test]
async fn an_origin_outside_the_allowlist_is_forbidden_with_no_edge_contacted() {
    // §5.2.2: naming the origin removes the accident that used to do this
    // work implicitly (the transport address). Sync's own allowlist is what
    // replaces it, and it must be checked even though the request is
    // otherwise perfectly well-formed and correctly authenticated.
    let edge_a = spawn_fake_edge(Behavior::Accept).await;
    let config = test_config(vec![target("alpha", &edge_a, "tok-a")]); // allows only TEST_ORIGIN
    let sync = spawn_sync(config).await;
    let c = client();

    let resp = c
        .post(format!("{}{}", sync.base, radis_sync::INVALIDATE_PATH))
        .header("authorization", format!("Bearer {SYNC_TOKEN}"))
        .header("cache-group-invalidation", "\"article:1\"")
        .header(
            "radis-invalidation-origin",
            "\"https://not-on-the-allowlist.example\"",
        )
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 403);
    assert_eq!(
        edge_a.recorded.count(),
        0,
        "an unauthorized origin must never be forwarded, even though the request was otherwise \
         well-formed and correctly authenticated"
    );
}

#[tokio::test]
async fn two_radis_invalidation_origin_field_lines_are_a_bad_request() {
    // Mirrors `Authorization`'s own singleton discipline: `sf-string` is an
    // Item, not a List, so two lines is ambiguous, not "the same scope,
    // twice" — even when the two lines are identical.
    let edge_a = spawn_fake_edge(Behavior::Accept).await;
    let config = test_config(vec![target("alpha", &edge_a, "tok-a")]);
    let sync = spawn_sync(config).await;
    let bearer = format!("Bearer {SYNC_TOKEN}");

    let response = raw_invalidation_request(
        &sync.base,
        &[&bearer],
        &["\"article:1\""],
        &[TEST_ORIGIN_HEADER, TEST_ORIGIN_HEADER],
    )
    .await;
    assert!(
        response.starts_with("HTTP/1.1 400"),
        "two identical RADIS-Invalidation-Origin lines must still be rejected as ambiguous: \
         {response:?}"
    );
    assert_eq!(edge_a.recorded.count(), 0);
}

#[tokio::test]
async fn radis_invalidation_origin_is_forwarded_unchanged_never_re_canonicalized() {
    // The core of spec §5.3.1's relay-composition rule, and the test that
    // would have caught the defect this task fixes: sync must forward the
    // exact bytes the producer sent, not a normalized copy, and certainly
    // not sync's own address or an edge's. A deliberately non-canonical
    // spelling (mixed case, explicit default port) proves this — if sync
    // forwarded its own normalized copy instead, the edge would observe the
    // canonical lowercase/no-port form, not this one.
    let edge_a = spawn_fake_edge(Behavior::Accept).await;
    let mut config = test_config(vec![target("alpha", &edge_a, "tok-a")]);
    config.invalidate_origins = vec!["https://shop.example".to_string()]; // normalized allowlist entry
    let sync = spawn_sync(config).await;
    let c = client();

    let noncanonical = "\"https://Shop.Example:443\"";
    let resp = c
        .post(format!("{}{}", sync.base, radis_sync::INVALIDATE_PATH))
        .header("authorization", format!("Bearer {SYNC_TOKEN}"))
        .header("cache-group-invalidation", "\"article:1\"")
        .header("radis-invalidation-origin", noncanonical)
        .send()
        .await
        .unwrap();
    assert_eq!(
        resp.status(),
        204,
        "the non-canonical spelling still normalizes to the allowlisted origin"
    );
    assert_eq!(
        edge_a.recorded.last_origin().await.as_deref(),
        Some(noncanonical),
        "the edge must see the exact bytes the producer sent, not sync's normalized copy"
    );
}

#[tokio::test]
async fn the_relay_chain_names_the_producers_origin_at_the_edge_not_syncs_own_address() {
    // End-to-end: a producer posts to sync naming `TEST_ORIGIN`; sync's own
    // address (127.0.0.1:<ephemeral>) is a completely different origin, and
    // must play no part in what the edge receives.
    let edge_a = spawn_fake_edge(Behavior::Accept).await;
    let config = test_config(vec![target("alpha", &edge_a, "tok-a")]);
    let sync = spawn_sync(config).await;
    let c = client();

    let resp = invalidate_request(&c, &sync.base, SYNC_TOKEN, "\"article:1\"")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 204);
    assert_eq!(
        edge_a.recorded.last_origin().await.as_deref(),
        Some(TEST_ORIGIN_HEADER),
        "the edge must see the producer's named origin, not sync's own listen address"
    );
    assert_ne!(
        edge_a.recorded.last_origin().await.as_deref(),
        Some(format!("\"{}\"", sync.base).as_str()),
        "sanity: sync's own address must not equal the origin actually forwarded"
    );
}

#[tokio::test]
async fn every_edge_in_a_fanout_receives_the_identical_unmodified_origin_value() {
    let edge_a = spawn_fake_edge(Behavior::Accept).await;
    let edge_b = spawn_fake_edge(Behavior::Accept).await;
    let config = test_config(vec![
        target("alpha", &edge_a, "tok-alpha"),
        target("bravo", &edge_b, "tok-bravo"),
    ]);
    let sync = spawn_sync(config).await;
    let c = client();

    let resp = invalidate_request(&c, &sync.base, SYNC_TOKEN, "\"article:1\"")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 204);
    for edge in [&edge_a, &edge_b] {
        assert_eq!(
            edge.recorded.last_origin().await.as_deref(),
            Some(TEST_ORIGIN_HEADER),
            "every edge in the fan-out must see the identical origin value"
        );
    }
}

#[tokio::test]
async fn naming_one_of_two_allowlisted_origins_forwards_exactly_that_one() {
    // The two-origin discrimination law, sync's version: an allowlist
    // naming two origins does not mean "any invalidation reaches the edge
    // with whichever origin sync feels like" — the edge must see exactly
    // the one the producer named, never the other, however similar the two
    // requests otherwise are.
    let edge_a = spawn_fake_edge(Behavior::Accept).await;
    let mut config = test_config(vec![target("alpha", &edge_a, "tok-a")]);
    config.invalidate_origins = vec![
        "https://shop.example".to_string(),
        "https://admin.shop.example".to_string(),
    ];
    let sync = spawn_sync(config).await;
    let c = client();

    let resp = c
        .post(format!("{}{}", sync.base, radis_sync::INVALIDATE_PATH))
        .header("authorization", format!("Bearer {SYNC_TOKEN}"))
        .header("cache-group-invalidation", "\"article:1\"")
        .header(
            "radis-invalidation-origin",
            "\"https://admin.shop.example\"",
        )
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 204);
    assert_eq!(
        edge_a.recorded.last_origin().await.as_deref(),
        Some("\"https://admin.shop.example\""),
        "the edge must see the origin actually named, not the allowlist's other entry"
    );
}

/// Regression: spec §5.3 makes "not a serializable URI origin" a
/// `400`, and radis-http's own `UriOrigin::parse` docs say fragments are
/// rejected. `http::Uri` silently drops a fragment, so check the relay.
#[tokio::test]
async fn a_fragment_bearing_origin_is_a_bad_request_with_no_edge_contacted() {
    let edge_a = spawn_fake_edge(Behavior::Accept).await;
    let config = test_config(vec![target("alpha", &edge_a, "tok-a")]);
    let sync = spawn_sync(config).await;
    let c = client();

    // Positive control: the same origin without a fragment is accepted.
    let ok = invalidate_request(&c, &sync.base, SYNC_TOKEN, "\"article:1\"")
        .send()
        .await
        .unwrap();
    assert_eq!(ok.status(), 204);

    for malformed in [
        "\"https://shop.example#frag\"",
        "\"https://shop.example/#\"",
    ] {
        let resp = c
            .post(format!("{}{}", sync.base, radis_sync::INVALIDATE_PATH))
            .header("authorization", format!("Bearer {SYNC_TOKEN}"))
            .header("cache-group-invalidation", "\"article:1\"")
            .header("radis-invalidation-origin", malformed)
            .send()
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            400,
            "{malformed} was accepted; the edge received {:?}",
            edge_a.recorded.last_origin().await
        );
    }
    assert_eq!(
        edge_a.recorded.count(),
        1,
        "only the control may reach the edge"
    );
}

/// Regression: sync never reads the request body. Check framing
/// survives that: a pipelined second request after a small body is parsed
/// as its own request, and a large declared-but-unsent body neither hangs
/// the exchange nor keeps the connection alive.
#[tokio::test]
async fn inbound_body_framing_is_preserved_without_reading_it() {
    let edge_a = spawn_fake_edge(Behavior::Accept).await;
    let config = test_config(vec![target("alpha", &edge_a, "tok-a")]);
    let sync = spawn_sync(config).await;
    let address = sync.base.strip_prefix("http://").unwrap().to_owned();
    let invalidate = |body_headers: &str| {
        format!(
            "POST {} HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer {SYNC_TOKEN}\r\n\
             Cache-Group-Invalidation: \"article:1\"\r\n\
             RADIS-Invalidation-Origin: {TEST_ORIGIN_HEADER}\r\n{body_headers}",
            radis_sync::INVALIDATE_PATH
        )
    };
    // (1) small body + pipelined GET /healthz whose request line could be
    // mistaken for body bytes (or vice versa) by a framing bug.
    let pipelined = format!(
        "{}Content-Length: 5\r\n\r\nhelloGET /healthz HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n",
        invalidate("")
    );
    // (2) a 10 MB declared body of which only 1 KiB is ever sent.
    let truncated = format!(
        "{}Content-Length: 10485760\r\n\r\n{}",
        invalidate(""),
        "x".repeat(1024)
    );
    let (one, two) = tokio::task::spawn_blocking(move || {
        use std::io::{Read, Write};
        let exchange = |raw: String| {
            let mut stream = std::net::TcpStream::connect(&address).unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            stream.write_all(raw.as_bytes()).unwrap();
            let mut out = Vec::new();
            let result = stream.read_to_end(&mut out);
            (String::from_utf8_lossy(&out).into_owned(), result.is_ok())
        };
        (exchange(pipelined), exchange(truncated))
    })
    .await
    .unwrap();
    eprintln!(
        "pipelined: {:?}",
        one.0
            .lines()
            .filter(|l| l.starts_with("HTTP/"))
            .collect::<Vec<_>>()
    );
    eprintln!(
        "truncated: {:?} closed_cleanly={}",
        two.0.lines().next(),
        two.1
    );
    assert!(one.0.starts_with("HTTP/1.1 204"), "{:?}", one.0);
    assert_eq!(one.0.matches("HTTP/1.1 ").count(), 2, "{:?}", one.0);
    assert!(one.0.contains("HTTP/1.1 200 OK"), "{:?}", one.0);
    assert!(two.0.starts_with("HTTP/1.1 204"), "{:?}", two.0);
    assert!(
        two.1,
        "the server must close (not hang) when the body is never sent"
    );
    assert_eq!(edge_a.recorded.count(), 2);
}

#[tokio::test]
async fn direct_constructor_normalizes_origins_and_rejects_invalid_configuration() {
    let edge = spawn_fake_edge(Behavior::Accept).await;
    let mut config = test_config(vec![target("alpha", &edge, "tok-a")]);
    config.invalidate_origins = vec!["HTTPS://SHOP.EXAMPLE:443".into()];
    let sync = spawn_sync(config.clone()).await;
    let response = client()
        .post(format!("{}{}", sync.base, radis_sync::INVALIDATE_PATH))
        .bearer_auth(SYNC_TOKEN)
        .header("cache-group-invalidation", "\"article:1\"")
        .header("radis-invalidation-origin", TEST_ORIGIN_HEADER)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 204);
    assert_eq!(edge.recorded.count(), 1);
    for invalid in [vec![], vec!["https://shop.example/path".into()]] {
        config.invalidate_origins = invalid;
        assert!(radis_sync::AppState::try_new(config.clone()).is_err());
    }
}
