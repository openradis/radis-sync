//! Concurrent fan-out to every configured edge, and the all-or-nothing
//! decision sync exists to make.
//!
//! «One accepted invalidation → every configured edge accepts it → before
//! sync acknowledges it.» This module is that sentence: `fan_out` sends
//! one POST per edge, concurrently, with no retries — the producer's own
//! transactional outbox owns retrying (see the crate's top-level docs) —
//! and waits for all of them before answering. Success requires every
//! edge; there is no quorum, no priority, no optional edge (README,
//! "Constitution"). This is a rule for the acknowledgment, not an atomic
//! transaction: an unsuccessful fan-out does not undo accepted edge calls.
//!
//! Two bounds apply on top of that, both admission control rather than
//! anything queue-shaped (RES-04):
//!
//! - the *caller* of `fan_out` (the crate's own `invalidate` handler)
//!   limits how many events are fanning out at once, by refusing new ones
//!   outright;
//! - `fan_out` itself limits how many of *one event's* edge calls run
//!   simultaneously via `max_edge_concurrency` — every edge is still
//!   contacted, just not all at once when the fleet outnumbers the cap.
//!
//! The `value` passed in is a single [`HeaderValue`], built once by the
//! caller from the canonical re-emission (RES-05): its `Clone` is a
//! refcounted `Bytes` bump, not a fresh string, so cloning it once per
//! spawned edge task — as this module does — never re-copies the field
//! text no matter how many edges are configured.
//!
//! ## Worst-case duration of one accepted event
//!
//! Waves, not one shot: when the fleet outnumbers `max_edge_concurrency`,
//! `fan_out` serves it in `⌈edges.len() / max_edge_concurrency⌉` waves,
//! each bounded by `timeout`. An accepted event can therefore legitimately
//! take up to `⌈edges.len() / max_edge_concurrency⌉ × timeout` wall-clock
//! time in the worst case — every edge in every wave stalling all the way
//! to its deadline — before the caller's own `invalidate` handler answers
//! at all. This is the designed bound, not a leak: it is exactly how long
//! the caller's event-admission permit (RES-04, `max_concurrent_events`) is
//! held for that one event, so the crate's own worst-case latency and its
//! worst-case *concurrent* latency (`max_concurrent_events` events, each
//! latent that long, at once) are both a direct function of configuration,
//! never unbounded. See the crate README's "Worst-case latency of one
//! accepted event" for the operator-facing version of this same bound.

use std::sync::Arc;
use std::time::Duration;

use axum::http::{HeaderValue, StatusCode, header};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;

/// One configured edge: a name for diagnostics, its out-of-band
/// invalidation URL (delivery-profile §5.1), and the `Authorization` header
/// value sync presents to it. All three come from the static TOML config
/// (`config::Config`) — never guessed, never discovered — and the URL and
/// header value are parsed/validated exactly once, at startup (SYNC-01),
/// not re-parsed on every delivery attempt.
#[derive(Clone)]
pub struct EdgeTarget {
    /// Operator-chosen name, unique among the configured edges. Used only
    /// for diagnostics: logs, the startup banner, and the 503 body naming
    /// which edges did not accept an invalidation.
    pub name: String,
    /// Full URL of the edge's out-of-band invalidation endpoint, e.g.
    /// `https://edge-paris.example/.well-known/radis/invalidate`, parsed
    /// once at config load time.
    pub url: reqwest::Url,
    /// The pre-built `Authorization: Bearer <token>` header value this edge
    /// has authorized sync to present, validated once at config load time
    /// so a token that cannot be represented as an HTTP header value is a
    /// startup error, not a per-delivery one.
    pub authorization: HeaderValue,
}

impl std::fmt::Debug for EdgeTarget {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EdgeTarget")
            .field("name", &self.name)
            .field("authorization", &"[REDACTED]")
            .finish_non_exhaustive()
    }
}

/// The one outcome `fan_out` ever produces.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum FanoutOutcome {
    /// Every configured edge answered with exactly `204 No Content`. Sync
    /// should answer its own caller `204`.
    Accepted,
    /// At least one edge did not accept the invalidation — anything other
    /// than exactly `204` (including a `200` or `202`), a timeout, or an
    /// unreachable host are all the same outcome from sync's point of
    /// view: it did not confirm delivery. Spec §5.3.1 attaches the
    /// invalidation fence to exactly `204 No Content`; a relay is
    /// therefore not entitled to treat any other `2xx` as acceptance — a
    /// misconfigured edge or intermediary proxy answering `200`/`202`
    /// must be named as a failure here, the same way a bare 2xx-is-enough
    /// check let a Postgres outbox relay wrongly mark deliveries done
    /// (audit COR-02). Names the edges that failed, sorted, for operator
    /// diagnostics. This list is non-normative: nothing in the delivery
    /// profile defines its shape, and no caller should parse it as
    /// anything but a human-readable hint (spec §5.3, "does not require
    /// the response to enumerate which caches...").
    Failed(Vec<String>),
}

/// POST `value` — already the canonical `Cache-Group-Invalidation` wire
/// value (spec §3.3.2), as a single shared [`HeaderValue`] — and `origin` —
/// the raw, unmodified `RADIS-Invalidation-Origin` value the producer sent
/// (spec §5.2.1) — to every edge in `edges`, concurrently, and wait for all
/// of them before returning.
///
/// `origin` is forwarded byte-for-byte, never re-serialized: spec §5.3.1
/// requires a relay to forward this field unchanged and never substitute
/// its own origin or an edge's, because the relay is a transport for
/// somebody else's event and rewriting the scope would make each hop's
/// `204` a promise about a different namespace than the one the producer
/// asked about. This is the one asymmetry with `value` above, which *is*
/// re-canonicalized before it ever reaches this function — see the crate's
/// top-level docs, "Sync is a relay: `RADIS-Invalidation-Origin` rides
/// through unchanged".
///
/// Concurrency is real, not simulated: each edge's request is a separate
/// spawned task, so N edges take roughly as long as the slowest one, not
/// the sum — bounded by `max_edge_concurrency` (RES-04): at most that many
/// of the spawned tasks are actually making their HTTP call at once, via a
/// semaphore scoped to this one call. Every edge is still contacted
/// exactly once; a fleet larger than the cap is simply served in waves
/// instead of all at once. `timeout` bounds each edge's own attempt;
/// exactly `204 No Content` within that window is the only thing this
/// function calls acceptance (spec §5.3.1) — any other status, including
/// another `2xx` like `200` or `202`, is a failed edge. There is exactly
/// one attempt per edge — no retry loop lives here, on purpose (see the
/// crate's top-level "durability at the source" doc).
///
/// See the module docs' "Worst-case duration of one accepted event" for the
/// wave-count × `timeout` bound this staggering implies.
///
/// # Errors
///
/// If `max_edge_concurrency` is above [`Semaphore::MAX_PERMITS`] — Tokio's
/// own ceiling on how many permits a semaphore may ever hold.
/// [`crate::AppState::try_new`] rejects that value before this internal
/// helper is called; this check is defense in depth. No edge is contacted
/// when it fails. `0` is not an
/// error here — it is clamped up to `1` — because a zero-concurrency
/// fan-out is merely unhelpful, not unrepresentable as a semaphore.
///
/// This helper is deliberately not a public embedding API: an arbitrary
/// caller-supplied client can follow redirects and turn a different
/// resource's `204` into false acceptance. Embedders use
/// [`crate::AppState::try_new`] and [`crate::build_router`], which own the
/// no-redirect client and admission checks. Dropping this future aborts its
/// unfinished tasks through `JoinSet`; requests already received by an edge
/// can still have taken effect, so cancellation cannot imply rollback.
pub(crate) async fn fan_out(
    client: &reqwest::Client,
    edges: &[EdgeTarget],
    value: &HeaderValue,
    origin: &HeaderValue,
    timeout: Duration,
    max_edge_concurrency: usize,
) -> Result<FanoutOutcome, String> {
    if max_edge_concurrency > Semaphore::MAX_PERMITS {
        return Err(format!(
            "max_edge_concurrency {max_edge_concurrency} exceeds Tokio's maximum semaphore \
             capacity of {}",
            Semaphore::MAX_PERMITS
        ));
    }
    let limit = Arc::new(Semaphore::new(max_edge_concurrency.max(1)));
    let mut set = JoinSet::new();
    for edge in edges {
        let client = client.clone();
        let edge = edge.clone();
        // A `HeaderValue` clone is a refcounted `Bytes` bump (RES-05), not
        // a fresh allocation — this is the "share one canonical value"
        // mechanism, not one `String` copy per spawned task.
        let value = value.clone();
        let origin = origin.clone();
        let limit = Arc::clone(&limit);
        set.spawn(async move {
            let _permit = limit
                .acquire_owned()
                .await
                .expect("fan-out semaphore is never closed");
            let accepted = deliver_one(&client, &edge, &value, &origin, timeout).await;
            (edge.name, accepted)
        });
    }

    let mut failed = Vec::new();
    while let Some(joined) = set.join_next().await {
        match joined {
            Ok((_, true)) => {}
            Ok((name, false)) => failed.push(name),
            Err(_panicked) => {
                // A panicking delivery task is still a failed delivery from
                // the caller's point of view, not a reason to crash sync
                // itself or to leave the fan-out waiting forever.
                failed.push("<unknown edge: delivery task panicked>".to_owned());
            }
        }
    }

    if failed.is_empty() {
        Ok(FanoutOutcome::Accepted)
    } else {
        // Sorted so the 503 body (and this function's tests) do not depend
        // on which task happened to finish first.
        failed.sort();
        Ok(FanoutOutcome::Failed(failed))
    }
}

/// One attempt, one edge. `Ok` (the request was sent and something
/// answered) does not imply acceptance — the boolean does.
///
/// Acceptance is exactly `204 No Content`, never "any `2xx`" (spec
/// §5.3.1): a `200` or `202` — a misconfigured edge, or an intermediary
/// proxy quietly rewriting the status — is a failed delivery here, not a
/// success. This mirrors COR-02's fix in the Postgres outbox relay, which
/// made the identical exactly-204 correction on the consumer side of this
/// same contract.
async fn deliver_one(
    client: &reqwest::Client,
    edge: &EdgeTarget,
    value: &HeaderValue,
    origin: &HeaderValue,
    timeout: Duration,
) -> bool {
    let attempt = client
        .post(edge.url.clone())
        .header("cache-group-invalidation", value.clone())
        .header("radis-invalidation-origin", origin.clone())
        .header(header::AUTHORIZATION, edge.authorization.clone())
        .timeout(timeout)
        .send()
        .await;

    match attempt {
        Ok(response) => response.status() == StatusCode::NO_CONTENT,
        // Connection refused, DNS failure, or the per-request timeout above
        // firing — reqwest reports all three as a transport-level `Err`.
        Err(_transport_or_timeout) => false,
    }
}

// `fan_out`'s success path is exercised end-to-end, against real bound
// sockets, by tests/fanout.rs — that is the only place a "did every edge
// really get this exact request" assertion means anything (see that
// file's module docs for why this crate refuses to mock the HTTP layer for
// these tests). The `max_edge_concurrency` validation added by
// SYNC-PUBLIC-API returns before any socket is touched, so it is covered
// here instead, with no server needed at all.
#[cfg(test)]
mod tests {
    use super::*;

    /// Defense in depth for internal callers: a `max_edge_concurrency`
    /// above Tokio's semaphore ceiling must be an `Err` rather than a
    /// panic inside `Semaphore::new`. Since the check runs before the
    /// edge list is ever touched — must not require a reachable edge (or
    /// any edge at all) to observe.
    #[tokio::test]
    async fn max_edge_concurrency_above_the_semaphore_ceiling_is_an_error_not_a_panic() {
        let client = reqwest::Client::new();
        let value = HeaderValue::from_static("\"a\"");
        let origin = HeaderValue::from_static("\"https://shop.example\"");
        let result = fan_out(
            &client,
            &[], // no edges configured: the bound is checked first regardless
            &value,
            &origin,
            Duration::from_millis(1),
            Semaphore::MAX_PERMITS + 1,
        )
        .await;
        let err = result.expect_err("above the ceiling must be rejected");
        assert!(err.contains("max_edge_concurrency"), "{err}");
        assert!(err.contains("semaphore"), "{err}");
    }

    /// The ceiling itself is still accepted — this is an inclusive bound,
    /// matching `config::Config::load`'s own `Semaphore::MAX_PERMITS` check.
    #[tokio::test]
    async fn max_edge_concurrency_at_the_semaphore_ceiling_is_accepted() {
        let client = reqwest::Client::new();
        let value = HeaderValue::from_static("\"a\"");
        let origin = HeaderValue::from_static("\"https://shop.example\"");
        let result = fan_out(
            &client,
            &[],
            &value,
            &origin,
            Duration::from_millis(1),
            Semaphore::MAX_PERMITS,
        )
        .await;
        assert_eq!(result, Ok(FanoutOutcome::Accepted));
    }
}
