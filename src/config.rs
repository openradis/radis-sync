//! Static TOML configuration: listen address, sync's own auth token, the
//! fleet of edges to fan out to, and the fan-out/limit bounds that keep an
//! authenticated burst from turning into unbounded fan-out (RES-04) or
//! unbounded per-event amplification (RES-05).
//!
//! ```toml
//! [listen]
//! address = "0.0.0.0:8090"
//!
//! [auth]
//! token_env = "RADIS_SYNC_TOKEN"
//! invalidate_origins = ["https://shop.example", "https://admin.shop.example"]
//!
//! [[edge]]
//! name = "paris"
//! url = "https://edge-paris.example/.well-known/radis/invalidate"
//! token_env = "PARIS_RADIS_TOKEN"
//!
//! [fanout]
//! timeout_ms = 10000              # optional, defaults to 10000
//! max_concurrent_events = 32      # optional, defaults to 32
//! max_edge_concurrency = 64       # optional, defaults to 64
//!
//! [limits]
//! max_header_bytes = 65536        # optional, defaults to 65536 (64 KiB)
//! max_header_members = 4096       # optional, defaults to 4096
//! ```
//!
//! Tokens are never written inline — only the *name* of the environment
//! variable that holds them, so a config file is safe to commit and
//! secrets stay wherever the deployment already keeps them. Changing a
//! token, an edge, or the listen address means editing the file and
//! restarting sync: there is no live-reload, no admin API, and no partial
//! config (README, "Configuration — static, boring, restart-to-change").
//!
//! Startup fails fast, with a specific message, on any of: a named
//! environment variable that is missing or empty, zero configured edges, a
//! duplicate edge name, an edge URL that does not parse, whose scheme is not
//! `http`/`https`, which embeds username/password userinfo, or which does not
//! name the exact invalidation path without a query or fragment, a token that
//! cannot be represented as an HTTP header value (or an inbound token with
//! leading/trailing whitespace),
//! `timeout_ms` of `0` or above [`MAX_TIMEOUT_MS`], a fan-out/limit bound of
//! `0`, a concurrency bound above [`Semaphore::MAX_PERMITS`], an empty or
//! malformed `[auth].invalidate_origins`, or any unrecognized key anywhere in
//! the file (`#[serde(deny_unknown_fields)]` on every table: a typo'd key is
//! a startup error, not a silently-ignored no-op).
//!
//! `[auth].invalidate_origins` is the allowlist delivery-profile §5.2.2
//! requires: the set of URI origins a caller authenticated with `auth`'s
//! token may name via `RADIS-Invalidation-Origin` (§5.2.1) on the endpoint
//! this process exposes to producers. It is **required and must be
//! non-empty** — sync is a fan-out relay that presents its own per-edge
//! credentials downstream, so without this check any caller holding sync's
//! one inbound token could invalidate for any origin it cared to name, on
//! every configured edge, using credentials it never held; see the crate's
//! top-level docs' condition table for the exact status this produces.

use std::fs;
use std::net::SocketAddr;
use std::path::Path;
use std::time::Duration;

use axum::http::HeaderValue;
use serde::Deserialize;
use tokio::sync::Semaphore;

use crate::fanout::EdgeTarget;
use crate::origin;

/// Per-edge fan-out attempt timeout, applied when `[fanout].timeout_ms` is
/// absent from the config file.
pub const DEFAULT_TIMEOUT_MS: u64 = 10_000;

/// Ceiling on `[fanout].timeout_ms`: five minutes. A per-edge attempt that
/// has not answered by then is not "a high timeout" — it is sync holding a
/// connection, and (since RES-04) an event-admission or per-edge-concurrency
/// slot, far longer than any reasonable orchestrator's own request budget.
/// Rejecting it at startup catches the likely typo (seconds where
/// milliseconds were meant) instead of letting an operator wedge the fleet.
pub const MAX_TIMEOUT_MS: u64 = 300_000;

/// Default cap on invalidation events fanning out at once
/// (`[fanout].max_concurrent_events`, RES-04).
///
/// This is an admission bound, not a queue: once it is saturated, a new
/// event is refused immediately with a retryable `503` (the crate's own
/// `invalidate` handler does this) rather than waiting for a slot to free
/// — the constitution forbids sync from holding any request in a queue. 32
/// is chosen so a legitimate producer burst (a deploy invalidating many groups
/// back-to-back, or a few producers overlapping) clears comfortably below
/// it in normal operation, while still bounding worst-case concurrent
/// fan-out to `max_concurrent_events × edges × max_edge_concurrency`
/// in-flight edge connections instead of `producer_burst × edges`
/// unbounded (the exact shape RES-04 measured: 10 × 1,000 produced 10,020
/// peak file descriptors with no bound at all).
pub const DEFAULT_MAX_CONCURRENT_EVENTS: usize = 32;

/// Default per-event cap on simultaneous edge calls
/// (`[fanout].max_edge_concurrency`, RES-04).
///
/// Every configured edge is *still* contacted for every event — this only
/// bounds how many of those POSTs are in flight *at once* when the fleet is
/// larger than the cap, so one event against a large fleet cannot open
/// hundreds of simultaneous sockets. 64 comfortably covers realistic
/// edge-fleet sizes (a handful to a few dozen PoPs) without throttling them
/// in the common case, while still capping the worst case for fleets larger
/// than that.
pub const DEFAULT_MAX_EDGE_CONCURRENCY: usize = 64;

/// Default ceiling on the combined `Cache-Group-Invalidation` field, across
/// every repeated field line, in bytes (`[limits].max_header_bytes`,
/// RES-05).
///
/// The delivery profile's compliance floor is 32 groups of up to 32 octets
/// each — at most about 1 KiB of quoted-string content plus separators. 64
/// KiB is comfortably above that floor (roughly 64×) for legitimate bulk
/// invalidations, while still bounding the amplification RES-05 measured:
/// one oversized field, copied per edge instead of shared, produced
/// hundreds of megabytes of duplicate bytes at fleet scale (75,000
/// groups/375 KB × 100 edges reached ~122 MiB from the canonical string
/// alone). Over this bound is a client-request defect, not overload: it is
/// answered `400`, never `503`, and no edge is contacted.
pub const DEFAULT_MAX_HEADER_BYTES: usize = 64 * 1024;

/// Default ceiling on the number of groups named by one
/// `Cache-Group-Invalidation` value (`[limits].max_header_members`,
/// RES-05).
///
/// 4,096 is 128× the 32-group compliance floor: generous for legitimate
/// bulk invalidation while still bounding downstream per-member work (this
/// crate's own parse/re-emit, and each edge's own per-group processing) to
/// a known worst case instead of "as many members as fit in
/// `max_header_bytes`."
pub const DEFAULT_MAX_HEADER_MEMBERS: usize = 4_096;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawConfig {
    listen: RawListen,
    auth: RawAuth,
    #[serde(rename = "edge", default)]
    edges: Vec<RawEdge>,
    #[serde(default)]
    fanout: RawFanout,
    #[serde(default)]
    limits: RawLimits,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawListen {
    address: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawAuth {
    token_env: String,
    #[serde(default)]
    invalidate_origins: Vec<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawEdge {
    name: String,
    url: String,
    token_env: String,
}

#[derive(Debug, Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct RawFanout {
    timeout_ms: Option<u64>,
    max_concurrent_events: Option<usize>,
    max_edge_concurrency: Option<usize>,
}

#[derive(Debug, Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct RawLimits {
    max_header_bytes: Option<usize>,
    max_header_members: Option<usize>,
}

/// Validated, ready-to-run configuration. Every field is public: building
/// one by hand (as the test suite does, for fake in-process edges) is a
/// legitimate way to get a [`crate::AppState`] without a TOML file at all —
/// [`Config::load`] is the *validating* constructor, not the only one. A
/// hand-built `Config` skips every check this module documents below,
/// including the two concurrency bounds ([`Semaphore::MAX_PERMITS`]) —
/// [`crate::AppState::try_new`] re-checks those bounds, requires at least one
/// edge, validates every endpoint and checks the inbound credential. Other
/// file-loading checks remain the caller's responsibility: for example,
/// duplicate diagnostic names are not re-checked by `try_new`.
#[derive(Clone)]
pub struct Config {
    /// Address to listen on for producer traffic.
    pub listen: SocketAddr,
    /// Sync's own bearer token: what a producer authenticates with when it
    /// calls sync's `/.well-known/radis/invalidate` (mirroring
    /// delivery-profile §5.4, with sync playing the consumer role here).
    pub auth_token: String,
    /// Normalized allowlist of origins a request authenticated with
    /// `auth_token` may name via `RADIS-Invalidation-Origin` (spec §5.2.2).
    /// Always non-empty: [`Config::load`] rejects an empty or absent
    /// `[auth].invalidate_origins`.
    pub invalidate_origins: Vec<String>,
    /// Every configured edge. All are required: v0's constitution has no
    /// quorum, no optional edges, no priorities (README).
    pub edges: Vec<EdgeTarget>,
    /// Per-edge fan-out attempt timeout.
    pub fanout_timeout: Duration,
    /// Cap on invalidation events fanning out at once. See
    /// [`DEFAULT_MAX_CONCURRENT_EVENTS`].
    pub max_concurrent_events: usize,
    /// Per-event cap on simultaneous edge calls. See
    /// [`DEFAULT_MAX_EDGE_CONCURRENCY`].
    pub max_edge_concurrency: usize,
    /// Ceiling on the combined `Cache-Group-Invalidation` field, in bytes.
    /// See [`DEFAULT_MAX_HEADER_BYTES`].
    pub max_header_bytes: usize,
    /// Ceiling on the number of groups named by one
    /// `Cache-Group-Invalidation` value. See [`DEFAULT_MAX_HEADER_MEMBERS`].
    pub max_header_members: usize,
}

impl std::fmt::Debug for Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Config")
            .field("listen", &self.listen)
            .field("auth_token", &"[REDACTED]")
            .field("edges", &self.edges)
            .finish_non_exhaustive()
    }
}

impl Config {
    /// Load and validate configuration from the TOML file at `path`,
    /// reading token environment variables from the real process
    /// environment.
    ///
    /// # Errors
    ///
    /// A specific, human-readable message: the file could not be read, the
    /// TOML could not be parsed, or a validation rule failed — see
    /// [`from_str_with_env`](Self::from_str_with_env).
    pub fn load(path: &Path) -> Result<Self, String> {
        let contents = fs::read_to_string(path)
            .map_err(|e| format!("could not read config file {}: {e}", path.display()))?;
        Self::from_str_with_env(&contents, |name| std::env::var(name).ok())
    }

    /// Parse and validate `contents`, resolving each named environment
    /// variable through `env` instead of the real process environment.
    ///
    /// Split out from [`load`](Self::load) specifically so validation can
    /// be tested with an in-memory map: the real process environment is
    /// global, shared by every test binary in the process, and mutating it
    /// is both `unsafe` (as of `std::env::set_var`) and a source of exactly
    /// the cross-test flakiness this crate's suite is required not to have.
    ///
    /// # Errors
    ///
    /// - the TOML does not parse, or contains an unrecognized key in any
    ///   table (`#[serde(deny_unknown_fields)]`),
    /// - `[listen].address` is not a `host:port` socket address,
    /// - `[auth].token_env`, or any `[[edge]].token_env`, names a variable
    ///   `env` reports as absent or empty; the inbound token additionally
    ///   cannot have leading/trailing whitespace or contain bytes illegal in
    ///   an HTTP header value,
    /// - `[auth].invalidate_origins` is absent or empty, or any entry is not
    ///   a serializable URI origin (`scheme://host[:port]`, nothing else),
    /// - no `[[edge]]` table is present at all,
    /// - two `[[edge]]` tables share a `name`,
    /// - an edge's `url` does not parse as a URL, its scheme is not
    ///   `http`/`https`, it embeds username/password userinfo, or it is not
    ///   the exact invalidation path without a query or fragment,
    /// - an edge's resolved token cannot be represented as an HTTP header
    ///   value,
    /// - `[fanout].timeout_ms` is `0` or exceeds [`MAX_TIMEOUT_MS`],
    /// - `[fanout].max_concurrent_events`, `[fanout].max_edge_concurrency`,
    ///   `[limits].max_header_bytes`, or `[limits].max_header_members` is
    ///   `0`, or either concurrency bound exceeds
    ///   [`Semaphore::MAX_PERMITS`].
    pub fn from_str_with_env(
        contents: &str,
        env: impl Fn(&str) -> Option<String>,
    ) -> Result<Self, String> {
        let raw: RawConfig = toml::from_str(contents).map_err(|e| {
            // toml's Display quotes the offending source line, which can hold
            // URL userinfo that the validation below never echoes.
            let at = e
                .span()
                .map(|span| {
                    let line = contents[..span.start].matches('\n').count() + 1;
                    format!(" at line {line}")
                })
                .unwrap_or_default();
            format!("invalid config TOML{at}: {}", e.message())
        })?;

        let listen = raw.listen.address.parse::<SocketAddr>().map_err(|e| {
            format!(
                "[listen] address {:?} is not a host:port socket address: {e}",
                raw.listen.address
            )
        })?;

        let auth_token = resolve_token(&raw.auth.token_env, &env)
            .map_err(|e| format!("[auth] token_env: {e}"))?;
        validate_inbound_token(&auth_token).map_err(|e| {
            format!(
                "[auth] the value read from environment variable {:?} {e}",
                raw.auth.token_env
            )
        })?;

        // §5.2.2: a consumer that cannot determine what a principal is
        // authorized for MUST reject rather than assume. Sync's endpoint is
        // always exposed once it starts at all (there is no unauthenticated
        // mode to fall back to, unlike radis-edge's optional --auth-token),
        // so unlike radis-edge's allowlist this one is unconditionally
        // required, not conditioned on some other flag being set.
        if raw.auth.invalidate_origins.is_empty() {
            return Err(
                "[auth] invalidate_origins must not be empty: name at least one URI origin \
                 the configured token may invalidate for (delivery profile §5.2.2) — sync fans \
                 out under its own per-edge credentials, so without this it cannot tell what a \
                 caller is authorized for and must reject rather than assume"
                    .to_owned(),
            );
        }
        let mut invalidate_origins = Vec::with_capacity(raw.auth.invalidate_origins.len());
        for raw_origin in &raw.auth.invalidate_origins {
            let normalized = origin::parse_uri_origin(raw_origin).ok_or_else(|| {
                format!(
                    "[auth] invalidate_origins entry {raw_origin:?} is not a serializable URI \
                     origin (expected `scheme://host[:port]`, nothing else)"
                )
            })?;
            invalidate_origins.push(normalized);
        }

        if raw.edges.is_empty() {
            return Err(
                "no edges configured: add at least one [[edge]] table (v0 requires every \
                 configured edge to accept before sync acknowledges, so there must be at least \
                 one)"
                    .to_owned(),
            );
        }

        let mut seen_names = std::collections::HashSet::with_capacity(raw.edges.len());
        let mut edges = Vec::with_capacity(raw.edges.len());
        for edge in raw.edges {
            if !seen_names.insert(edge.name.clone()) {
                return Err(format!(
                    "duplicate edge name {:?}: every [[edge]].name must be unique",
                    edge.name
                ));
            }

            // A real parse, not a `starts_with` prefix check (SYNC-01): a
            // prefix check accepts strings like "http://a bad host/x" that
            // are not usable URLs at all, and would reject a merely
            // differently-cased scheme like "HTTPS://...". Parsing once
            // here, and storing the parsed `Url`, also means each delivery
            // attempt in `fanout::deliver_one` never re-parses it.
            let url = reqwest::Url::parse(&edge.url)
                .map_err(|e| format!("edge {:?}: url is not a valid URL: {e}", edge.name))?;
            validate_endpoint(&url).map_err(|e| format!("edge {:?}: {e}", edge.name))?;

            let token = resolve_token(&edge.token_env, &env)
                .map_err(|e| format!("edge {:?}: token_env: {e}", edge.name))?;
            // Pre-validated once at startup (SYNC-01), not re-built on
            // every delivery: an invalid header value (a token with a
            // stray control byte, say) fails fast here instead of showing
            // up as an inexplicable per-delivery failure later.
            let authorization = HeaderValue::try_from(format!("Bearer {token}")).map_err(|e| {
                format!(
                    "edge {:?}: the value read from environment variable {:?} cannot be used as \
                     an HTTP header (bearer tokens must be visible ASCII with no control \
                     characters): {e}",
                    edge.name, edge.token_env
                )
            })?;

            edges.push(EdgeTarget {
                name: edge.name,
                url,
                authorization,
            });
        }

        let timeout_ms = raw.fanout.timeout_ms.unwrap_or(DEFAULT_TIMEOUT_MS);
        if timeout_ms == 0 {
            return Err(
                "[fanout] timeout_ms must not be 0 (every edge attempt needs a deadline)"
                    .to_owned(),
            );
        }
        if timeout_ms > MAX_TIMEOUT_MS {
            return Err(format!(
                "[fanout] timeout_ms {timeout_ms} exceeds the maximum of {MAX_TIMEOUT_MS} ms \
                 (5 minutes)"
            ));
        }
        let fanout_timeout = Duration::from_millis(timeout_ms);

        let max_concurrent_events = raw
            .fanout
            .max_concurrent_events
            .unwrap_or(DEFAULT_MAX_CONCURRENT_EVENTS);
        if max_concurrent_events == 0 {
            return Err("[fanout] max_concurrent_events must be at least 1".to_owned());
        }
        if max_concurrent_events > Semaphore::MAX_PERMITS {
            return Err(format!(
                "[fanout] max_concurrent_events {max_concurrent_events} exceeds Tokio's maximum \
                 semaphore capacity of {}",
                Semaphore::MAX_PERMITS
            ));
        }

        let max_edge_concurrency = raw
            .fanout
            .max_edge_concurrency
            .unwrap_or(DEFAULT_MAX_EDGE_CONCURRENCY);
        if max_edge_concurrency == 0 {
            return Err("[fanout] max_edge_concurrency must be at least 1".to_owned());
        }
        if max_edge_concurrency > Semaphore::MAX_PERMITS {
            return Err(format!(
                "[fanout] max_edge_concurrency {max_edge_concurrency} exceeds Tokio's maximum \
                 semaphore capacity of {}",
                Semaphore::MAX_PERMITS
            ));
        }

        let max_header_bytes = raw
            .limits
            .max_header_bytes
            .unwrap_or(DEFAULT_MAX_HEADER_BYTES);
        if max_header_bytes == 0 {
            return Err("[limits] max_header_bytes must be at least 1".to_owned());
        }

        let max_header_members = raw
            .limits
            .max_header_members
            .unwrap_or(DEFAULT_MAX_HEADER_MEMBERS);
        if max_header_members == 0 {
            return Err("[limits] max_header_members must be at least 1".to_owned());
        }

        Ok(Config {
            listen,
            auth_token,
            invalidate_origins,
            edges,
            fanout_timeout,
            max_concurrent_events,
            max_edge_concurrency,
            max_header_bytes,
            max_header_members,
        })
    }
}

/// Catch misaddressed acknowledgments before sending any invalidation. This
/// checks the configured address, not whether the remote peer implements the
/// profile. Never rewrite a destination or print URL credentials in errors.
pub(crate) fn validate_endpoint(url: &reqwest::Url) -> Result<(), &'static str> {
    if !matches!(url.scheme(), "http" | "https") || url.host_str().is_none() {
        return Err("url must be an absolute http or https URL with a host");
    }
    if !url.username().is_empty() || url.password().is_some() {
        return Err(
            "url must not contain username/password userinfo; configure the bearer credential through token_env",
        );
    }
    if url.path() != crate::INVALIDATE_PATH || url.query().is_some() || url.fragment().is_some() {
        return Err("url must use /.well-known/radis/invalidate without a query or fragment");
    }
    Ok(())
}

fn resolve_token(env_var: &str, env: &impl Fn(&str) -> Option<String>) -> Result<String, String> {
    match env(env_var) {
        Some(value) if !value.is_empty() => Ok(value),
        Some(_) => Err(format!(
            "environment variable {env_var} is set but empty (secrets are never read from the \
             config file itself)"
        )),
        None => Err(format!("environment variable {env_var} is not set")),
    }
}

/// Validate sync's inbound bearer credential without ever including it in
/// an error. `authenticate` trims the presented credential before comparing
/// it, so accepting a configured token with leading or trailing whitespace
/// would create a service that starts successfully but can never authenticate
/// any request. Building the complete value also proves it can occur in an
/// HTTP `Authorization` field at all.
pub(crate) fn validate_inbound_token(token: &str) -> Result<(), &'static str> {
    if token.is_empty() {
        return Err("must not be empty");
    }
    if token.trim() != token {
        return Err("must not have leading or trailing whitespace");
    }
    if !token.is_ascii() || token.bytes().any(|byte| byte.is_ascii_control()) {
        return Err("cannot be used as an HTTP bearer credential: only visible ASCII is supported");
    }
    HeaderValue::try_from(format!("Bearer {token}"))
        .map(|_| ())
        .map_err(|_| "cannot be used as an HTTP bearer credential")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn env_with(pairs: &'static [(&'static str, &'static str)]) -> impl Fn(&str) -> Option<String> {
        move |name| {
            pairs
                .iter()
                .find(|(k, _)| *k == name)
                .map(|(_, v)| (*v).to_owned())
        }
    }

    const VALID: &str = r#"
        [listen]
        address = "0.0.0.0:8090"

        [auth]
        token_env = "SYNC_TOKEN"
        invalidate_origins = ["https://shop.example"]

        [[edge]]
        name = "paris"
        url = "https://edge-paris.example/.well-known/radis/invalidate"
        token_env = "PARIS_TOKEN"

        [[edge]]
        name = "tokyo"
        url = "http://127.0.0.1:9091/.well-known/radis/invalidate"
        token_env = "TOKYO_TOKEN"
    "#;

    fn valid_env() -> impl Fn(&str) -> Option<String> {
        env_with(&[
            ("SYNC_TOKEN", "sync-secret"),
            ("PARIS_TOKEN", "paris-secret"),
            ("TOKYO_TOKEN", "tokyo-secret"),
        ])
    }

    /// Regression: a TOML syntax error on an
    /// edge line, and whether it echoes URL userinfo that the validation path
    /// (`edge_url_userinfo_is_rejected_without_exposing_it`) never prints.
    #[test]
    fn a_toml_error_never_echoes_url_userinfo() {
        let bad = VALID.replace(
            "url = \"https://edge-paris.example/.well-known/radis/invalidate\"",
            "url = \"https://alice:URL-PASSWORD-CANARY@edge-paris.example/.well-known/radis/invalidate\" junk",
        );
        let err = Config::from_str_with_env(&bad, valid_env()).unwrap_err();
        assert!(err.contains("invalid config TOML"), "{err}");
        assert!(!err.contains("CANARY"), "{err}");
    }

    #[test]
    fn a_well_formed_config_with_every_env_var_set_loads() {
        let config = Config::from_str_with_env(VALID, valid_env()).expect("valid config");
        for token in ["sync-secret", "paris-secret", "tokyo-secret"] {
            assert!(!format!("{config:?}").contains(token));
            assert!(!format!("{:?}", config.edges).contains(token));
        }
        assert_eq!(config.auth_token, "sync-secret");
        assert_eq!(config.invalidate_origins, ["https://shop.example"]);
        assert_eq!(config.edges.len(), 2);
        assert_eq!(config.edges[0].name, "paris");
        assert_eq!(
            config.edges[0].authorization,
            HeaderValue::try_from("Bearer paris-secret").unwrap()
        );
        assert_eq!(
            config.edges[0].url.as_str(),
            "https://edge-paris.example/.well-known/radis/invalidate"
        );
        assert_eq!(
            config.fanout_timeout,
            Duration::from_millis(DEFAULT_TIMEOUT_MS)
        );
        assert_eq!(config.max_concurrent_events, DEFAULT_MAX_CONCURRENT_EVENTS);
        assert_eq!(config.max_edge_concurrency, DEFAULT_MAX_EDGE_CONCURRENCY);
        assert_eq!(config.max_header_bytes, DEFAULT_MAX_HEADER_BYTES);
        assert_eq!(config.max_header_members, DEFAULT_MAX_HEADER_MEMBERS);
    }

    #[test]
    fn fanout_timeout_ms_overrides_the_default() {
        let with_override = format!("{VALID}\n[fanout]\ntimeout_ms = 250\n");
        let config = Config::from_str_with_env(&with_override, valid_env()).expect("valid config");
        assert_eq!(config.fanout_timeout, Duration::from_millis(250));
    }

    #[test]
    fn fanout_bounds_and_header_limits_can_all_be_overridden() {
        let with_overrides = format!(
            "{VALID}\n\
             [fanout]\n\
             timeout_ms = 500\n\
             max_concurrent_events = 4\n\
             max_edge_concurrency = 3\n\
             \n\
             [limits]\n\
             max_header_bytes = 2048\n\
             max_header_members = 16\n"
        );
        let config = Config::from_str_with_env(&with_overrides, valid_env()).expect("valid config");
        assert_eq!(config.fanout_timeout, Duration::from_millis(500));
        assert_eq!(config.max_concurrent_events, 4);
        assert_eq!(config.max_edge_concurrency, 3);
        assert_eq!(config.max_header_bytes, 2048);
        assert_eq!(config.max_header_members, 16);
    }

    #[test]
    fn timeout_ms_of_zero_is_a_specific_startup_error() {
        let bad = format!("{VALID}\n[fanout]\ntimeout_ms = 0\n");
        let err = Config::from_str_with_env(&bad, valid_env()).unwrap_err();
        assert!(err.contains("timeout_ms"), "{err}");
        assert!(err.contains('0'), "{err}");
    }

    #[test]
    fn timeout_ms_above_the_maximum_is_a_specific_startup_error() {
        let bad = format!("{VALID}\n[fanout]\ntimeout_ms = 999999999\n");
        let err = Config::from_str_with_env(&bad, valid_env()).unwrap_err();
        assert!(err.contains("timeout_ms"), "{err}");
        assert!(err.contains("maximum"), "{err}");
    }

    #[test]
    fn zero_max_concurrent_events_is_a_specific_startup_error() {
        let bad = format!("{VALID}\n[fanout]\nmax_concurrent_events = 0\n");
        let err = Config::from_str_with_env(&bad, valid_env()).unwrap_err();
        assert!(err.contains("max_concurrent_events"), "{err}");
    }

    #[test]
    fn zero_max_edge_concurrency_is_a_specific_startup_error() {
        let bad = format!("{VALID}\n[fanout]\nmax_edge_concurrency = 0\n");
        let err = Config::from_str_with_env(&bad, valid_env()).unwrap_err();
        assert!(err.contains("max_edge_concurrency"), "{err}");
    }

    #[test]
    fn semaphore_capacity_is_the_inclusive_concurrency_ceiling() {
        let at_boundary = format!(
            "{VALID}\n[fanout]\nmax_concurrent_events = {max}\nmax_edge_concurrency = {max}\n",
            max = Semaphore::MAX_PERMITS
        );
        let config = Config::from_str_with_env(&at_boundary, valid_env())
            .expect("Tokio's maximum semaphore capacity is valid");
        assert_eq!(config.max_concurrent_events, Semaphore::MAX_PERMITS);
        assert_eq!(config.max_edge_concurrency, Semaphore::MAX_PERMITS);
    }

    #[test]
    fn max_concurrent_events_above_semaphore_capacity_is_a_startup_error() {
        let too_many = Semaphore::MAX_PERMITS + 1;
        let bad = format!("{VALID}\n[fanout]\nmax_concurrent_events = {too_many}\n");
        let err = Config::from_str_with_env(&bad, valid_env()).unwrap_err();
        assert!(err.contains("max_concurrent_events"), "{err}");
        assert!(err.contains("semaphore capacity"), "{err}");
    }

    #[test]
    fn max_edge_concurrency_above_semaphore_capacity_is_a_startup_error() {
        let too_many = Semaphore::MAX_PERMITS + 1;
        let bad = format!("{VALID}\n[fanout]\nmax_edge_concurrency = {too_many}\n");
        let err = Config::from_str_with_env(&bad, valid_env()).unwrap_err();
        assert!(err.contains("max_edge_concurrency"), "{err}");
        assert!(err.contains("semaphore capacity"), "{err}");
    }

    #[test]
    fn zero_max_header_bytes_is_a_specific_startup_error() {
        let bad = format!("{VALID}\n[limits]\nmax_header_bytes = 0\n");
        let err = Config::from_str_with_env(&bad, valid_env()).unwrap_err();
        assert!(err.contains("max_header_bytes"), "{err}");
    }

    #[test]
    fn zero_max_header_members_is_a_specific_startup_error() {
        let bad = format!("{VALID}\n[limits]\nmax_header_members = 0\n");
        let err = Config::from_str_with_env(&bad, valid_env()).unwrap_err();
        assert!(err.contains("max_header_members"), "{err}");
    }

    #[test]
    fn a_missing_env_var_is_a_specific_startup_error() {
        let env = env_with(&[("PARIS_TOKEN", "p"), ("TOKYO_TOKEN", "t")]); // SYNC_TOKEN absent
        let err = Config::from_str_with_env(VALID, env).unwrap_err();
        assert!(
            err.contains("SYNC_TOKEN"),
            "error should name the variable: {err}"
        );
        assert!(
            err.contains("not set"),
            "error should say it is unset: {err}"
        );
    }

    #[test]
    fn an_empty_env_var_is_distinguished_from_a_missing_one() {
        let env = env_with(&[
            ("SYNC_TOKEN", ""),
            ("PARIS_TOKEN", "p"),
            ("TOKYO_TOKEN", "t"),
        ]);
        let err = Config::from_str_with_env(VALID, env).unwrap_err();
        assert!(err.contains("SYNC_TOKEN"));
        assert!(err.contains("empty"), "error should say it is empty: {err}");
    }

    #[test]
    fn inbound_token_with_surrounding_whitespace_is_a_startup_error() {
        for token in [" secret-left", "secret-right ", "\tsecret-tabs\t"] {
            let env = |name: &str| match name {
                "SYNC_TOKEN" => Some(token.to_owned()),
                "PARIS_TOKEN" => Some("p".to_owned()),
                "TOKYO_TOKEN" => Some("t".to_owned()),
                _ => None,
            };
            let err = Config::from_str_with_env(VALID, env).unwrap_err();
            assert!(err.contains("SYNC_TOKEN"), "{err}");
            assert!(err.contains("whitespace"), "{err}");
            assert!(!err.contains(token), "the error must not expose the token");
        }
    }

    #[test]
    fn inbound_token_that_cannot_be_an_http_header_is_a_startup_error() {
        let env = env_with(&[
            ("SYNC_TOKEN", "secret\nsecond-line"),
            ("PARIS_TOKEN", "p"),
            ("TOKYO_TOKEN", "t"),
        ]);
        let err = Config::from_str_with_env(VALID, env).unwrap_err();
        assert!(err.contains("SYNC_TOKEN"), "{err}");
        assert!(err.contains("bearer credential"), "{err}");
        assert!(
            !err.contains("second-line"),
            "the error must not expose the token"
        );
    }

    #[test]
    fn an_absent_invalidate_origins_is_a_specific_startup_error() {
        // §5.2.2: sync is a relay presenting its own per-edge credentials
        // downstream, so it must reject rather than assume when it cannot
        // determine what a caller is authorized for. Missing the key
        // entirely (rather than an explicit empty list) must fail the same
        // way, since `#[serde(default)]` would otherwise silently produce
        // an empty allowlist.
        let no_allowlist = r#"
            [listen]
            address = "0.0.0.0:8090"
            [auth]
            token_env = "SYNC_TOKEN"

            [[edge]]
            name = "paris"
            url = "https://a.example/.well-known/radis/invalidate"
            token_env = "A_TOKEN"
        "#;
        let env = env_with(&[("SYNC_TOKEN", "s"), ("A_TOKEN", "a")]);
        let err = Config::from_str_with_env(no_allowlist, env).unwrap_err();
        assert!(err.contains("invalidate_origins"), "{err}");
        assert!(err.contains("must not be empty"), "{err}");
    }

    #[test]
    fn an_explicitly_empty_invalidate_origins_is_a_specific_startup_error() {
        let empty_allowlist = r#"
            [listen]
            address = "0.0.0.0:8090"
            [auth]
            token_env = "SYNC_TOKEN"
            invalidate_origins = []

            [[edge]]
            name = "paris"
            url = "https://a.example/.well-known/radis/invalidate"
            token_env = "A_TOKEN"
        "#;
        let env = env_with(&[("SYNC_TOKEN", "s"), ("A_TOKEN", "a")]);
        let err = Config::from_str_with_env(empty_allowlist, env).unwrap_err();
        assert!(err.contains("invalidate_origins"), "{err}");
        assert!(err.contains("must not be empty"), "{err}");
    }

    #[test]
    fn a_malformed_invalidate_origins_entry_is_a_specific_startup_error() {
        let bad = r#"
            [listen]
            address = "0.0.0.0:8090"
            [auth]
            token_env = "SYNC_TOKEN"
            invalidate_origins = ["https://shop.example/has-a-path"]

            [[edge]]
            name = "paris"
            url = "https://a.example/.well-known/radis/invalidate"
            token_env = "A_TOKEN"
        "#;
        let env = env_with(&[("SYNC_TOKEN", "s"), ("A_TOKEN", "a")]);
        let err = Config::from_str_with_env(bad, env).unwrap_err();
        assert!(err.contains("invalidate_origins"), "{err}");
        assert!(err.contains("not a serializable URI origin"), "{err}");
    }

    #[test]
    fn invalidate_origins_entries_are_normalized() {
        let with_mixed_case = r#"
            [listen]
            address = "0.0.0.0:8090"
            [auth]
            token_env = "SYNC_TOKEN"
            invalidate_origins = ["https://Shop.Example:443", "http://Other.Example:80"]

            [[edge]]
            name = "paris"
            url = "https://a.example/.well-known/radis/invalidate"
            token_env = "A_TOKEN"
        "#;
        let env = env_with(&[("SYNC_TOKEN", "s"), ("A_TOKEN", "a")]);
        let config = Config::from_str_with_env(with_mixed_case, env).expect("valid config");
        assert_eq!(
            config.invalidate_origins,
            ["https://shop.example", "http://other.example"]
        );
    }

    #[test]
    fn zero_edges_is_a_specific_startup_error() {
        let no_edges = r#"
            [listen]
            address = "0.0.0.0:8090"
            [auth]
            token_env = "SYNC_TOKEN"
            invalidate_origins = ["https://shop.example"]
        "#;
        let env = env_with(&[("SYNC_TOKEN", "s")]);
        let err = Config::from_str_with_env(no_edges, env).unwrap_err();
        assert!(err.contains("no edges configured"), "{err}");
    }

    #[test]
    fn duplicate_edge_names_are_a_specific_startup_error() {
        let dup = r#"
            [listen]
            address = "0.0.0.0:8090"
            [auth]
            token_env = "SYNC_TOKEN"
            invalidate_origins = ["https://shop.example"]

            [[edge]]
            name = "paris"
            url = "https://a.example/.well-known/radis/invalidate"
            token_env = "A_TOKEN"

            [[edge]]
            name = "paris"
            url = "https://b.example/.well-known/radis/invalidate"
            token_env = "B_TOKEN"
        "#;
        let env = env_with(&[("SYNC_TOKEN", "s"), ("A_TOKEN", "a"), ("B_TOKEN", "b")]);
        let err = Config::from_str_with_env(dup, env).unwrap_err();
        assert!(err.contains("duplicate"), "{err}");
        assert!(err.contains("paris"), "{err}");
    }

    #[test]
    fn a_non_http_edge_url_is_a_specific_startup_error() {
        let bad_url = r#"
            [listen]
            address = "0.0.0.0:8090"
            [auth]
            token_env = "SYNC_TOKEN"
            invalidate_origins = ["https://shop.example"]

            [[edge]]
            name = "paris"
            url = "ftp://edge-paris.example/invalidate"
            token_env = "A_TOKEN"
        "#;
        let env = env_with(&[("SYNC_TOKEN", "s"), ("A_TOKEN", "a")]);
        let err = Config::from_str_with_env(bad_url, env).unwrap_err();
        assert!(err.contains("http") || err.contains("https"), "{err}");
    }

    #[test]
    fn edge_url_userinfo_is_rejected_without_exposing_it() {
        for authority in ["alice:URL-PASSWORD-CANARY@", "URL-USERNAME-CANARY@"] {
            let with_userinfo = format!(
                r#"
                    [listen]
                    address = "0.0.0.0:8090"
                    [auth]
                    token_env = "SYNC_TOKEN"
                    invalidate_origins = ["https://shop.example"]

                    [[edge]]
                    name = "paris"
                    url = "https://{authority}edge-paris.example/.well-known/radis/invalidate"
                    token_env = "A_TOKEN"
                "#
            );
            let env = env_with(&[("SYNC_TOKEN", "s"), ("A_TOKEN", "a")]);
            let err = Config::from_str_with_env(&with_userinfo, env).unwrap_err();
            assert!(err.contains("userinfo"), "{err}");
            assert!(
                !err.contains("CANARY"),
                "the error exposed URL userinfo: {err}"
            );
        }
    }

    #[test]
    fn misaddressed_endpoints_are_rejected_by_file_and_embedding_paths() {
        for url in [
            "https://edge-paris.example/",
            "https://edge-paris.example/ordinary-resource",
            "https://edge-paris.example/.well-known/radis/invalidate/",
            "https://edge-paris.example/.well-known/radis/invalidate?scope=other",
            "https://edge-paris.example/.well-known/radis/invalidate#other",
        ] {
            let contents = VALID.replace(
                "https://edge-paris.example/.well-known/radis/invalidate",
                url,
            );
            let err = Config::from_str_with_env(&contents, valid_env()).unwrap_err();
            assert!(err.contains("/.well-known/radis/invalidate"), "{err}");

            let mut config = Config::from_str_with_env(VALID, valid_env()).unwrap();
            config.edges[0].url = reqwest::Url::parse(url).unwrap();
            let err = crate::AppState::try_new(config)
                .err()
                .expect("invalid endpoint");
            assert!(err.contains("/.well-known/radis/invalidate"), "{err}");
        }
    }

    #[test]
    fn embedding_cannot_obtain_an_acknowledgment_with_no_targets() {
        let mut config = Config::from_str_with_env(VALID, valid_env()).unwrap();
        config.edges.clear();
        let err = crate::AppState::try_new(config)
            .err()
            .expect("at least one target");
        assert!(err.contains("no edges configured"), "{err}");
    }

    #[test]
    fn embedding_rejects_unusable_inbound_credentials_without_echoing_them() {
        for token in [
            "",
            " credential-canary",
            "credential-canary\t",
            "credential\ncanary",
            "credential\tcanary",
            "credential-canary-é",
        ] {
            let mut config = Config::from_str_with_env(VALID, valid_env()).unwrap();
            config.auth_token = token.to_owned();
            let err = crate::AppState::try_new(config)
                .err()
                .expect("invalid credential");
            assert!(err.contains("auth_token"), "{err}");
            assert!(
                !err.contains("canary"),
                "credentials must not enter diagnostics"
            );
        }
    }

    #[test]
    fn embedding_rechecks_endpoint_scheme_and_userinfo_without_leaking_secrets() {
        for url in [
            "ftp://edge-paris.example/.well-known/radis/invalidate",
            "https://user:URL-PASSWORD-CANARY@edge-paris.example/.well-known/radis/invalidate",
        ] {
            let mut config = Config::from_str_with_env(VALID, valid_env()).unwrap();
            config.edges[0].url = reqwest::Url::parse(url).unwrap();
            let err = crate::AppState::try_new(config)
                .err()
                .expect("invalid endpoint");
            assert!(!err.contains("CANARY"), "{err}");
        }
    }

    /// SYNC-01 regression: the old check was `starts_with("http://")`, which
    /// happily accepted strings that are not valid URLs at all as long as
    /// they had the right prefix. A real parse must reject this.
    #[test]
    fn an_edge_url_that_only_looks_like_http_by_prefix_is_rejected() {
        let bad_url = r#"
            [listen]
            address = "0.0.0.0:8090"
            [auth]
            token_env = "SYNC_TOKEN"
            invalidate_origins = ["https://shop.example"]

            [[edge]]
            name = "paris"
            url = "http:// not a valid host/invalidate"
            token_env = "A_TOKEN"
        "#;
        let env = env_with(&[("SYNC_TOKEN", "s"), ("A_TOKEN", "a")]);
        let err = Config::from_str_with_env(bad_url, env).unwrap_err();
        assert!(err.contains("not a valid URL"), "{err}");
    }

    /// SYNC-01 regression, the other direction: a real parse normalizes
    /// scheme case, so a differently-cased but still-valid scheme is
    /// accepted where a case-sensitive `starts_with("http://")` would have
    /// wrongly rejected it.
    #[test]
    fn an_edge_url_with_an_uppercase_scheme_is_accepted() {
        let env = env_with(&[("SYNC_TOKEN", "s"), ("A_TOKEN", "a")]);
        let upper = r#"
            [listen]
            address = "0.0.0.0:8090"
            [auth]
            token_env = "SYNC_TOKEN"
            invalidate_origins = ["https://shop.example"]

            [[edge]]
            name = "paris"
            url = "HTTPS://edge-paris.example/.well-known/radis/invalidate"
            token_env = "A_TOKEN"
        "#;
        let config = Config::from_str_with_env(upper, env).expect("uppercase scheme is valid");
        assert_eq!(config.edges[0].url.scheme(), "https");
    }

    #[test]
    fn an_unparseable_listen_address_is_a_specific_startup_error() {
        let bad_listen = r#"
            [listen]
            address = "not-a-socket-address"
            [auth]
            token_env = "SYNC_TOKEN"
            invalidate_origins = ["https://shop.example"]

            [[edge]]
            name = "paris"
            url = "https://a.example/.well-known/radis/invalidate"
            token_env = "A_TOKEN"
        "#;
        let env = env_with(&[("SYNC_TOKEN", "s"), ("A_TOKEN", "a")]);
        let err = Config::from_str_with_env(bad_listen, env).unwrap_err();
        assert!(err.contains("[listen]"), "{err}");
    }

    #[test]
    fn an_unknown_top_level_key_is_a_specific_startup_error() {
        let typo = format!("{VALID}\n[fanuot]\ntimeout_ms = 1\n");
        let err = Config::from_str_with_env(&typo, valid_env()).unwrap_err();
        assert!(err.contains("invalid config TOML"), "{err}");
    }

    #[test]
    fn an_unknown_key_inside_fanout_is_a_specific_startup_error() {
        let typo = format!("{VALID}\n[fanout]\ntimeout_msec = 1\n");
        let err = Config::from_str_with_env(&typo, valid_env()).unwrap_err();
        assert!(err.contains("invalid config TOML"), "{err}");
    }

    #[test]
    fn an_unknown_key_inside_an_edge_table_is_a_specific_startup_error() {
        let typo = r#"
            [listen]
            address = "0.0.0.0:8090"
            [auth]
            token_env = "SYNC_TOKEN"
            invalidate_origins = ["https://shop.example"]

            [[edge]]
            name = "paris"
            url = "https://a.example/.well-known/radis/invalidate"
            token_env = "A_TOKEN"
            weight = 3
        "#;
        let env = env_with(&[("SYNC_TOKEN", "s"), ("A_TOKEN", "a")]);
        let err = Config::from_str_with_env(typo, env).unwrap_err();
        assert!(err.contains("invalid config TOML"), "{err}");
    }
}
