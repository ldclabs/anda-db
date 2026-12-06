//! cf-tokenizer — stateless HTTP adapter over the [`tokenizer`] pipeline.
//! Carries no user identity by contract; nothing is persisted or request-logged.
//!
//! Contract:
//!   POST /tokenize  { "texts": ["..."], "mode": "search" }
//!                   → { "tokens": [["tok", ...], ...] }
//!   GET  /healthz   → "ok"
//! Successful tokenization responses carry `X-Tokenizer-Version`; consumers
//! stamp it into index rows so a version bump triggers a rebuild-from-source
//! path instead of silently mixing token vocabularies.

mod tokenizer;

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::State;
use axum::http::{header::HeaderName, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use tokio::sync::Semaphore;

use crate::tokenizer::{tokenize_for_search, TOKENIZER_VERSION};

/// Per-request cap, defensive only: the worker-side client (tokenize.ts)
/// chunks its batches to fit, so a legitimate oversized snapshot never 400s.
const MAX_TEXTS_PER_BATCH: usize = 256;
/// Maximum echoed byte prefix when reporting an unknown `mode` value.
const MAX_ECHOED_MODE_BYTES: usize = 64;
/// Grace period for in-flight requests to drain on SIGINT/SIGTERM.
const SHUTDOWN_DRAIN_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Deserialize)]
struct TokenizeRequest {
    texts: Vec<String>,
    mode: String,
}

#[derive(Serialize)]
struct TokenizeResponse {
    tokens: Vec<Vec<String>>,
}

#[derive(Serialize)]
struct ErrorResponse {
    error: String,
}

fn version_header() -> (HeaderName, HeaderValue) {
    (
        HeaderName::from_static("x-tokenizer-version"),
        HeaderValue::from_static(TOKENIZER_VERSION),
    )
}

fn bad_request(error: String) -> Response {
    (
        StatusCode::BAD_REQUEST,
        [version_header()],
        Json(ErrorResponse { error }),
    )
        .into_response()
}

fn internal_error(error: String) -> Response {
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        [version_header()],
        Json(ErrorResponse { error }),
    )
        .into_response()
}

fn truncate_mode(mode: &str) -> String {
    if mode.len() <= MAX_ECHOED_MODE_BYTES {
        return mode.to_string();
    }
    let mut end = MAX_ECHOED_MODE_BYTES;
    while end > 0 && !mode.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}…", &mode[..end])
}

async fn healthz() -> Response {
    ([version_header()], "ok").into_response()
}

async fn tokenize(
    State(concurrency): State<Arc<Semaphore>>,
    Json(request): Json<TokenizeRequest>,
) -> Response {
    if request.mode != "search" {
        return bad_request(format!(
            "unsupported mode '{}' (expected 'search')",
            truncate_mode(&request.mode)
        ));
    }
    if request.texts.len() > MAX_TEXTS_PER_BATCH {
        return bad_request(format!("batch too large (max {MAX_TEXTS_PER_BATCH} texts)"));
    }
    let Ok(permit) = concurrency.acquire_owned().await else {
        return internal_error("tokenizer shutting down".to_string());
    };
    // Segmentation is pure CPU — hundreds of ms for a full CJK batch — so it
    // runs on the blocking pool under a bounded concurrency permit.
    let result = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        request
            .texts
            .iter()
            .map(|text| tokenize_for_search(text))
            .collect::<Vec<_>>()
    })
    .await;
    match result {
        Ok(tokens) => ([version_header()], Json(TokenizeResponse { tokens })).into_response(),
        Err(err) => internal_error(format!("tokenization task failed: {err}")),
    }
}

async fn shutdown_signal() {
    let ctrl_c = async {
        tokio::signal::ctrl_c()
            .await
            .expect("failed to install Ctrl+C handler");
    };

    #[cfg(unix)]
    let terminate = async {
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("failed to install SIGTERM handler")
            .recv()
            .await;
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
}

#[tokio::main]
async fn main() {
    tokenizer::warm_up();
    let max_concurrent = std::thread::available_parallelism()
        .map(|n| n.get().saturating_mul(2))
        .unwrap_or(8)
        .clamp(2, 32);
    let concurrency = Arc::new(Semaphore::new(max_concurrent));
    let app = Router::new()
        .route("/healthz", get(healthz))
        .route("/tokenize", post(tokenize))
        .with_state(concurrency);
    let addr = SocketAddr::from(([0, 0, 0, 0], 8080));
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .expect("bind 0.0.0.0:8080");
    println!(
        "cf-tokenizer v{TOKENIZER_VERSION} listening on {addr} (max_concurrent={max_concurrent})"
    );
    let shutdown = Arc::new(tokio::sync::Notify::new());
    tokio::spawn({
        let shutdown = shutdown.clone();
        async move {
            shutdown_signal().await;
            shutdown.notify_waiters();
        }
    });
    let serve = axum::serve(listener, app).with_graceful_shutdown({
        let shutdown = shutdown.clone();
        async move { shutdown.notified().await }
    });
    tokio::select! {
        result = serve => result.expect("serve"),
        _ = async {
            shutdown.notified().await;
            tokio::time::sleep(SHUTDOWN_DRAIN_TIMEOUT).await;
        } => {
            eprintln!("cf-tokenizer shutdown drain deadline exceeded, exiting");
        }
    }
}
