//! `radis-sync` binary entry point: parse `--config`, validate it, and
//! serve until interrupted.
//!
//! ```sh
//! cargo run -p radis-sync -- --config sync.toml
//! ```
//!
//! See the crate docs (`radis_sync`) for the wire contract and
//! `config::Config` for the file's shape.

#![forbid(unsafe_code)]

use std::path::PathBuf;
use std::process::ExitCode;

use clap::Parser;
use radis_sync::config::Config;
use radis_sync::display::{MAX_NAME_DISPLAY_LEN, MAX_URL_DISPLAY_LEN, sanitize_for_display};
use radis_sync::{AppState, HEALTHZ_PATH, INVALIDATE_PATH, build_router};

/// Stateless invalidation fan-out for a fleet of RADIS edges.
#[derive(Parser, Debug)]
#[command(
    name = "radis-sync",
    version,
    about = "Stateless invalidation fan-out for a fleet of RADIS edges: one accepted intent, \
every configured edge acknowledges, or failure"
)]
struct Cli {
    /// Path to the static TOML configuration file. See `config::Config` for
    /// its shape. Restart sync to pick up any change — there is no
    /// live-reload.
    #[arg(long)]
    config: PathBuf,
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();

    let config = match Config::load(&cli.config) {
        Ok(config) => config,
        Err(message) => {
            eprintln!("radis-sync: {message}");
            return ExitCode::FAILURE;
        }
    };

    let listener = match tokio::net::TcpListener::bind(config.listen).await {
        Ok(listener) => listener,
        Err(e) => {
            eprintln!("radis-sync: could not bind {}: {e}", config.listen);
            return ExitCode::FAILURE;
        }
    };

    banner(&config);

    let state = match AppState::try_new(config) {
        Ok(state) => state,
        Err(message) => {
            eprintln!("radis-sync: {message}");
            return ExitCode::FAILURE;
        }
    };
    let app = build_router(state);
    let result = axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await;

    if let Err(e) = result {
        eprintln!("radis-sync: server error: {e}");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}

/// SIGINT and SIGTERM both mean the same thing here: stop accepting new
/// connections and let in-flight fan-outs finish (SYNC-01). Sync has no
/// state to flush and nothing to drain beyond that, so treating a normal
/// orchestrator shutdown (Kubernetes, systemd, `docker stop`, all of which
/// send `SIGTERM`) identically to an interactive `Ctrl-C` is not a
/// simplification — it is the whole graceful-shutdown story. `axum::serve`'s
/// `with_graceful_shutdown` (see [`main`]) is what actually waits for
/// in-flight handlers to finish once this future resolves; this future only
/// decides *when* to stop accepting more.
async fn shutdown_signal() {
    #[cfg(unix)]
    {
        let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("installing a SIGTERM handler must succeed");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = sigterm.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

/// Print what sync is about to do — edge names and URLs, never tokens.
fn banner(config: &Config) {
    println!("radis-sync listening on http://{}", config.listen);
    println!("  invalidate  POST {INVALIDATE_PATH}");
    println!("  healthz     GET  {HEALTHZ_PATH}");
    println!(
        "  invalidate-origins allowlist: {}",
        config.invalidate_origins.join(", ")
    );
    println!(
        "  fan-out     {} edge(s), {} ms per-edge timeout, ALL required:",
        config.edges.len(),
        config.fanout_timeout.as_millis()
    );
    for edge in &config.edges {
        println!(
            "    {:<16} {}",
            sanitize_for_display(&edge.name, MAX_NAME_DISPLAY_LEN),
            safe_url_for_display(&edge.url)
        );
    }
    println!(
        "  bounds      {} concurrent event(s) max, {} concurrent edge call(s) per event max",
        config.max_concurrent_events, config.max_edge_concurrency
    );
    println!(
        "  header caps {} bytes / {} members max (Cache-Group-Invalidation)",
        config.max_header_bytes, config.max_header_members
    );
}

/// Render an edge URL for operator output without ever exposing URL
/// userinfo, and with control characters escaped and length capped
/// (SYNC-PUBLIC-API: an edge URL, including its query string, is
/// operator-supplied text with no character restriction beyond "parses as
/// a URL"). Validated file configuration rejects userinfo before this
/// point, but `Config` is intentionally public and can also be constructed
/// programmatically, so the log boundary remains defensive on its own.
fn safe_url_for_display(url: &reqwest::Url) -> String {
    let mut safe = url.clone();
    let _ = safe.set_username("");
    let _ = safe.set_password(None);
    sanitize_for_display(safe.as_str(), MAX_URL_DISPLAY_LEN)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn banner_url_formatting_never_exposes_userinfo() {
        let url = reqwest::Url::parse(
            "https://URL-USERNAME-CANARY:URL-PASSWORD-CANARY@example.test/invalidate",
        )
        .unwrap();
        let rendered = safe_url_for_display(&url);
        assert_eq!(rendered, "https://example.test/invalidate");
        assert!(!rendered.contains("CANARY"));
    }

    /// SYNC-PUBLIC-API: `Url` itself percent-encodes every C0 control byte
    /// in the query string (WHATWG URL §4's percent-encode sets), so
    /// `safe_url_for_display`'s escaping is defense in depth there; its
    /// length cap is the part actually exercised by a URL, since an
    /// operator-supplied query string (unlike a short edge name) can
    /// legitimately be long even before anything adversarial is involved.
    #[test]
    fn banner_url_formatting_caps_an_overlong_query_string() {
        let url = reqwest::Url::parse(&format!(
            "https://example.test/invalidate?tag={}",
            "a".repeat(1000)
        ))
        .unwrap();
        let rendered = safe_url_for_display(&url);
        assert!(
            rendered.chars().count() <= radis_sync::display::MAX_URL_DISPLAY_LEN + 1,
            "not capped: {} chars",
            rendered.chars().count()
        );
        assert!(rendered.ends_with('…'), "{rendered:?}");
    }
}
