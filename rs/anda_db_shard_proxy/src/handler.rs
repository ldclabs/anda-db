//! Axum router construction and administrative HTTP handlers.
//!
//! The management API lets operators inspect and mutate routing metadata while
//! the proxy fallback forwards normal database traffic to the resolved shard.

use axum::{
    Json, Router,
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    middleware::{self, Next},
    response::IntoResponse,
    routing,
};
use serde::{Deserialize, Serialize};

use crate::proxy::{AppState, proxy_handler, validate_backend_addr};
use crate::router::is_valid_db_name;
use crate::store::{MAX_SHARD_ID, ShardBackend};

// ── Management API request/response types ───────────────────────────────────

/// Minimal JSON response envelope used by management endpoints.
#[derive(Debug, Default, Serialize)]
pub struct RpcResponse<T> {
    /// Successful payload when the operation completed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<T>,

    /// Error message when the operation failed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,

    /// Reserved pagination cursor for future list-style endpoints.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

impl<T> RpcResponse<T> {
    /// Create a successful RPC response.
    pub fn ok(result: T) -> Self {
        Self {
            result: Some(result),
            error: None,
            next_cursor: None,
        }
    }

    /// Create an error RPC response.
    pub fn err(error: impl Into<String>) -> Self {
        Self {
            result: None,
            error: Some(error.into()),
            next_cursor: None,
        }
    }
}

/// Request body for creating a permanent database-to-shard assignment.
#[derive(Deserialize)]
pub struct AssignDbRequest {
    /// Logical database name exposed to clients.
    pub db_name: String,
    /// Shard that should own the database.
    pub shard_id: u32,
}

/// Request body for removing a database-to-shard assignment.
#[derive(Deserialize)]
pub struct UnassignDbRequest {
    /// Database name to remove from the routing table.
    pub db_name: String,
}

/// Request body for creating or updating a shard backend endpoint.
#[derive(Deserialize)]
pub struct UpsertBackendRequest {
    /// Shard whose backend should be updated.
    pub shard_id: u32,
    /// Backend base URL such as `http://10.0.0.12:8080`.
    pub backend_addr: String,
}

/// Rejects a database name the router can never match
/// ([`is_valid_db_name`], `[a-z0-9_]{1,64}`): the assignment would be
/// accepted and NOTIFYed, yet the extractor never produces such a name, so
/// not a single request could ever route to it.
fn validate_db_name(db_name: &str) -> Result<(), (StatusCode, Json<RpcResponse<()>>)> {
    if !is_valid_db_name(db_name) {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(RpcResponse::<()>::err(format!(
                "db_name {db_name:?} must match [a-z0-9_]{{1,64}}"
            ))),
        ));
    }
    Ok(())
}

/// Rejects a shard id the signed `INT` column cannot store, so it cannot be
/// written as a negative value that no reader will route to.
fn validate_shard_id(shard_id: u32) -> Result<(), (StatusCode, Json<RpcResponse<()>>)> {
    if shard_id > MAX_SHARD_ID {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(RpcResponse::<()>::err(format!(
                "shard_id {shard_id} exceeds the maximum {MAX_SHARD_ID}"
            ))),
        ));
    }
    Ok(())
}

/// Request body for deleting a shard backend entry.
#[derive(Deserialize)]
pub struct DeleteBackendRequest {
    /// Shard whose backend entry should be deleted.
    pub shard_id: u32,
}

// ── db_shards handlers ──────────────────────────────────────────────────────

async fn get_db_shard(
    State(state): State<AppState>,
    Path(db_name): Path<String>,
) -> Result<impl IntoResponse, (StatusCode, impl IntoResponse)> {
    match state.store.get_db_shard(&db_name).await {
        Ok(Some(rt)) => Ok(Json(RpcResponse::ok(rt))),
        Ok(None) => Err((
            StatusCode::NOT_FOUND,
            Json(RpcResponse::<()>::err("db shard binding not found")),
        )),
        Err(e) => {
            log::error!("get_db_shard failed for {:?}: {e}", db_name);
            Err((
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(RpcResponse::<()>::err("internal server error")),
            ))
        }
    }
}

async fn assign_db(
    State(state): State<AppState>,
    Json(req): Json<AssignDbRequest>,
) -> Result<impl IntoResponse, (StatusCode, impl IntoResponse)> {
    validate_db_name(&req.db_name)?;
    validate_shard_id(req.shard_id)?;
    state
        .store
        .assign_db(&req.db_name, req.shard_id)
        .await
        .map_err(|e| {
            log::error!("assign_db failed for {:?}: {e}", req.db_name);
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(RpcResponse::<()>::err("internal server error")),
            )
        })?;

    // Assigning to a shard without a backend is allowed (the backend may be
    // registered later) but every request for the database will 404 until
    // then, so surface it.
    if state.store.resolve_by_shard(req.shard_id).await.is_none() {
        log::warn!(
            "db {:?} assigned to shard {} which has no registered backend",
            req.db_name,
            req.shard_id
        );
        return Ok(Json(RpcResponse::ok(
            "db assigned to shard (warning: the shard has no registered backend yet)",
        )));
    }
    Ok(Json(RpcResponse::ok("db assigned to shard")))
}

async fn unassign_db(
    State(state): State<AppState>,
    Json(req): Json<UnassignDbRequest>,
) -> Result<impl IntoResponse, (StatusCode, impl IntoResponse)> {
    // Deliberately not validated like `assign_db`: rows with unroutable
    // names can predate the validation (older builds accepted them, and a
    // DBA can write rows directly), and unassign is the only way to remove
    // them through this API.
    let deleted = state.store.unassign_db(&req.db_name).await.map_err(|e| {
        log::error!("unassign_db failed for {:?}: {e}", req.db_name);
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(RpcResponse::<()>::err("internal server error")),
        )
    })?;
    if deleted {
        Ok(Json(RpcResponse::ok("db unassigned")))
    } else {
        Err((
            StatusCode::NOT_FOUND,
            Json(RpcResponse::<()>::err("db shard binding not found")),
        ))
    }
}

// ── shard_backends handlers ─────────────────────────────────────────────────

async fn list_shard_backends(State(state): State<AppState>) -> Json<Vec<ShardBackend>> {
    Json(state.store.list_shard_backends())
}

async fn upsert_backend(
    State(state): State<AppState>,
    Json(req): Json<UpsertBackendRequest>,
) -> Result<impl IntoResponse, (StatusCode, impl IntoResponse)> {
    validate_shard_id(req.shard_id)?;
    // A malformed or non-http address would take the whole shard down with
    // 500/BAD_GATEWAY on every request; reject it before it reaches the store.
    // The store and the NOTIFY listener validate it again, because rows can
    // also be written outside this endpoint.
    validate_backend_addr(&req.backend_addr)
        .map_err(|e| (StatusCode::BAD_REQUEST, Json(RpcResponse::<()>::err(e))))?;

    let backend = ShardBackend {
        shard_id: req.shard_id,
        backend_addr: req.backend_addr,
    };
    state.store.upsert_backend(&backend).await.map_err(|e| {
        log::error!("upsert_backend failed for shard {}: {e}", req.shard_id);
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(RpcResponse::<()>::err("internal server error")),
        )
    })?;
    Ok(Json(RpcResponse::ok("shard backend upserted")))
}

async fn delete_backend(
    State(state): State<AppState>,
    Json(req): Json<DeleteBackendRequest>,
) -> Result<impl IntoResponse, (StatusCode, impl IntoResponse)> {
    validate_shard_id(req.shard_id)?;
    let deleted = state
        .store
        .delete_backend(req.shard_id)
        .await
        .map_err(|e| {
            log::error!("delete_backend failed for shard {}: {e}", req.shard_id);
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(RpcResponse::<()>::err("internal server error")),
            )
        })?;
    if deleted {
        Ok(Json(RpcResponse::ok("shard backend deleted")))
    } else {
        Err((
            StatusCode::NOT_FOUND,
            Json(RpcResponse::<()>::err("shard backend not found")),
        ))
    }
}

// ── Auth middleware ─────────────────────────────────────────────────────────

async fn auth_middleware(
    State(state): State<AppState>,
    headers: HeaderMap,
    request: axum::http::Request<axum::body::Body>,
    next: Next,
) -> Result<axum::response::Response, StatusCode> {
    if !authorize_api_key(state.api_key.as_deref(), &headers) {
        return Err(StatusCode::UNAUTHORIZED);
    }
    Ok(next.run(request).await)
}

fn authorize_api_key(expected: Option<&str>, headers: &HeaderMap) -> bool {
    let Some(expected) = expected else {
        return true;
    };
    if expected.trim().is_empty() {
        return false;
    }

    headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .is_some_and(|provided| constant_time_eq(provided.as_bytes(), expected.as_bytes()))
}

/// Constant-time comparison over fixed-length SHA3-256 digests so neither key
/// contents nor key length leak through branch timing.
fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    use sha3::{Digest, Sha3_256};

    let da = Sha3_256::digest(a);
    let db = Sha3_256::digest(b);
    let mut diff = 0u8;
    for (&x, &y) in da.iter().zip(db.iter()) {
        diff |= std::hint::black_box(x ^ y);
    }
    std::hint::black_box(diff) == 0 && a.len() == b.len()
}

// ── Router construction ─────────────────────────────────────────────────────

/// Build the full axum router:
///
/// - `/_admin/db_shards`       – db → shard mappings (auth-protected)
/// - `/_admin/shard_backends`  – shard → backend mappings (auth-protected)
/// - `/*`                      – reverse proxy to database shard backends
pub fn build_router(state: AppState) -> Router {
    // Management routes (require auth)
    let admin = Router::new()
        .route("/db_shards/{db_name}", routing::get(get_db_shard))
        .route("/db_shards", routing::put(assign_db))
        .route("/db_shards", routing::delete(unassign_db))
        .route("/shard_backends", routing::get(list_shard_backends))
        .route("/shard_backends", routing::put(upsert_backend))
        .route("/shard_backends", routing::delete(delete_backend))
        .layer(middleware::from_fn_with_state(
            state.clone(),
            auth_middleware,
        ));

    Router::new()
        .nest("/_admin", admin)
        .fallback(proxy_handler)
        .with_state(state)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;

    #[test]
    fn admin_auth_rejects_empty_expected_key_and_missing_header() {
        let headers = HeaderMap::new();
        assert!(!authorize_api_key(Some(""), &headers));
        assert!(!authorize_api_key(Some("secret"), &headers));
        assert!(authorize_api_key(None, &headers));
    }

    #[test]
    fn admin_auth_requires_bearer_token() {
        let mut headers = HeaderMap::new();
        headers.insert("authorization", HeaderValue::from_static("secret"));
        assert!(!authorize_api_key(Some("secret"), &headers));

        headers.insert("authorization", HeaderValue::from_static("Bearer secret"));
        assert!(authorize_api_key(Some("secret"), &headers));
    }

    /// A database name the router can never match would be accepted with
    /// 200 + NOTIFY yet never route a single request, so it is refused at
    /// the API boundary.
    #[test]
    fn admin_api_rejects_db_names_the_router_cannot_match() {
        assert!(validate_db_name("mydb").is_ok());
        assert!(validate_db_name(&"a".repeat(64)).is_ok());
        for db_name in ["My-DB", "", "db name", "db.name", &"a".repeat(65)] {
            let (status, _) = validate_db_name(db_name).unwrap_err();
            assert_eq!(status, StatusCode::BAD_REQUEST, "db_name: {db_name:?}");
        }
    }

    /// A shard id above `i32::MAX` would be stored negative and become
    /// invisible to external tooling, so it is refused at the API boundary.
    #[test]
    fn admin_api_rejects_shard_ids_the_column_cannot_store() {
        assert!(validate_shard_id(0).is_ok());
        assert!(validate_shard_id(MAX_SHARD_ID).is_ok());
        for shard_id in [MAX_SHARD_ID + 1, u32::MAX] {
            let (status, _) = validate_shard_id(shard_id).unwrap_err();
            assert_eq!(status, StatusCode::BAD_REQUEST);
        }
    }
}
