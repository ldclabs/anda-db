//! Reverse-proxy state and request forwarding helpers.
//!
//! This module resolves a request to a shard backend, rewrites the target URI,
//! strips hop-by-hop headers, and forwards the request with a shared Hyper
//! client.

use axum::{
    body::Body,
    extract::{ConnectInfo, State},
    http::{
        HeaderMap, HeaderValue, Request, Response, StatusCode, Uri,
        header::{self, HeaderName},
    },
    response::IntoResponse,
};
use hyper_util::client::legacy::Client;
use ipnet::IpNet;
use std::{
    future::Future,
    net::{IpAddr, SocketAddr},
    sync::Arc,
};
use tokio::sync::Semaphore;
use tokio::time::{Duration, timeout};

use crate::store::{ResolvedRoute, ShardStore};

const KEEP_ALIVE_HEADER: HeaderName = HeaderName::from_static("keep-alive");
const SHARD_ID_HEADER: HeaderName = HeaderName::from_static("shard-id");
const X_FORWARDED_FOR: HeaderName = HeaderName::from_static("x-forwarded-for");
const X_FORWARDED_HOST: HeaderName = HeaderName::from_static("x-forwarded-host");
const X_FORWARDED_PROTO: HeaderName = HeaderName::from_static("x-forwarded-proto");

/// A pluggable extractor that resolves either database name or shard id
/// from an incoming request.
///
/// A default implementation is provided by [`crate::router::PrefixExtractor`].
pub trait DbShardExtractor: Send + Sync {
    /// Extracts either a shard id or database name from a request.
    ///
    /// The first tuple member is a concrete shard id. The second member is a
    /// database name that still needs to be resolved through the shard store.
    /// Implementations should return at most one populated value.
    fn extract(&self, uri: &Uri, headers: &HeaderMap) -> (Option<u32>, Option<String>);
}

/// Shared application state passed to all handlers.
#[derive(Clone)]
pub struct AppState {
    /// Shared routing metadata store.
    pub store: ShardStore,
    /// Hyper client used to forward requests to shard backends.
    pub client: Arc<Client<hyper_util::client::legacy::connect::HttpConnector, Body>>,
    /// Optional bearer token required for management endpoints.
    pub api_key: Arc<Option<String>>,
    /// Custom extractor to read the database name or shard ID from requests.
    /// Defaults to [`crate::router::PrefixExtractor`].
    pub db_name_extractor: Arc<dyn DbShardExtractor>,
    /// Networks whose directly connected peers may supply an existing
    /// `X-Forwarded-*` chain. With an empty list (the default), all incoming
    /// forwarding headers are discarded and rebuilt from the socket peer,
    /// original `Host`, and this proxy's HTTP scheme.
    pub trusted_proxy_cidrs: Arc<[IpNet]>,
    /// Upper bound covering both waiting for a route-resolution permit and
    /// querying PostgreSQL on a cache miss.
    pub route_resolve_timeout: Duration,
    /// Limits concurrent database-name route resolutions so random cold
    /// misses cannot exhaust the PostgreSQL pool or create unbounded queues.
    pub route_resolve_semaphore: Arc<Semaphore>,
    /// Upper bound for a proxied backend request **up to the response
    /// headers**: it covers connecting, sending the request, and waiting for
    /// the backend to start responding. Streaming the response body is not
    /// bounded by this timeout.
    pub proxy_request_timeout: Duration,
    /// Backend serving databases that have no routing row yet (single-shard
    /// deployments and pre-provisioning). It is reached **only** by requests
    /// that carry a valid database name; a request the proxy cannot route to
    /// a named database is rejected instead (see [`proxy_handler`]).
    pub default_backend: Option<ResolvedRoute>,
}

/// Validates a shard backend address: an absolute `http://` URI with a host.
///
/// The proxy's HTTP client is built with `build_http()` (plain HTTP), so an
/// `https://` backend would always fail with `BAD_GATEWAY`; rejecting bad
/// addresses at write time avoids taking a shard down with a typo.
pub fn validate_backend_addr(addr: &str) -> Result<(), String> {
    let uri: Uri = addr
        .parse()
        .map_err(|err| format!("invalid backend_addr {addr:?}: {err}"))?;
    if uri.scheme_str() != Some("http") {
        return Err(format!(
            "backend_addr {addr:?} must use the http scheme (the proxy forwards plain HTTP)"
        ));
    }
    if uri.authority().is_none() {
        return Err(format!("backend_addr {addr:?} must include a host"));
    }
    if uri.query().is_some() || addr.contains('#') {
        return Err("backend_addr must be an HTTP base URL without a query or fragment".into());
    }
    Ok(())
}

/// The catch-all reverse proxy handler.
///
/// 1. Extracts the database name or shard ID from the incoming request.
/// 2. Resolves which backend shard to forward to.
/// 3. Rewrites the request URI and forwards it to the backend.
///
/// A request whose database name cannot be resolved is **rejected**. It must
/// not fall through to [`AppState::default_backend`]: with the default
/// `--path-prefix /`, `POST /` carries no database name at all and is the
/// backend's root scope (`db.list`, `db.create`, `db.open`, `db.close`), so
/// forwarding it would let any tenant that can reach the proxy enumerate,
/// create, or close databases on the shared shard. The same catch-all also
/// used to swallow every malformed or percent-encoded name.
pub async fn proxy_handler(
    State(state): State<AppState>,
    mut req: Request<Body>,
) -> Result<Response<Body>, impl IntoResponse> {
    let original_uri = req.uri().clone();
    let route = match state.db_name_extractor.extract(req.uri(), req.headers()) {
        (Some(id), _) => state.store.resolve_by_shard(id).await,
        (_, Some(name)) => {
            match resolve_with_limits(
                &state.route_resolve_semaphore,
                state.route_resolve_timeout,
                || {
                    state
                        .store
                        .resolve_or_default(&name, state.default_backend.as_ref())
                },
            )
            .await
            {
                Ok(route) => route,
                Err(RouteResolveError::Timeout) => {
                    log::warn!("route resolution timed out for {name:?}");
                    return Err((StatusCode::GATEWAY_TIMEOUT, "route resolution timed out"));
                }
                Err(RouteResolveError::AdmissionClosed) => {
                    log::error!("route resolution admission is closed");
                    return Err((StatusCode::SERVICE_UNAVAILABLE, "routing store unavailable"));
                }
                // A routing-store failure is not "database not found": answer
                // 503 so clients retry instead of assuming the database is
                // gone.
                Err(RouteResolveError::Store(err)) => {
                    log::error!("failed to resolve route for {name:?}: {err}");
                    return Err((StatusCode::SERVICE_UNAVAILABLE, "routing store unavailable"));
                }
            }
        }
        (None, None) => {
            return Err((
                StatusCode::NOT_FOUND,
                "request path carries no routable database name",
            ));
        }
    };

    let route = route.ok_or((StatusCode::NOT_FOUND, "No backend found"))?;
    *req.uri_mut() = build_target_uri(&route.backend_addr, &original_uri)
        .map_err(|_| (StatusCode::INTERNAL_SERVER_ERROR, "invalid backend URI"))?;

    // Capture forwarding metadata before the hop-by-hop cleanup drops Host.
    let client_ip = req
        .extensions()
        .get::<ConnectInfo<SocketAddr>>()
        .map(|info| info.0.ip());
    let original_host = req.headers().get(header::HOST).cloned();
    let trust_forwarded_chain = is_trusted_proxy(client_ip, &state.trusted_proxy_cidrs);

    remove_hop_by_hop_headers(req.headers_mut());
    // add the shard ID header so backends can know which shard the request is for (required)
    req.headers_mut()
        .insert(SHARD_ID_HEADER, route.shard_id.into());
    add_forwarded_headers(
        req.headers_mut(),
        client_ip,
        original_host,
        trust_forwarded_chain,
    );

    let mut resp = timeout(state.proxy_request_timeout, state.client.request(req))
        .await
        .map_err(|_| {
            log::warn!("backend request to {} timed out", route.backend_addr);
            (StatusCode::GATEWAY_TIMEOUT, "backend request timed out")
        })?
        .map_err(|err| {
            log::warn!("backend request to {} failed: {err}", route.backend_addr);
            (StatusCode::BAD_GATEWAY, "backend request failed")
        })?;

    remove_hop_by_hop_headers(resp.headers_mut());
    // add the shard ID header to the response so clients can know which shard they hit (optional but useful for debugging)
    resp.headers_mut()
        .insert(SHARD_ID_HEADER, route.shard_id.into());

    Ok::<_, (StatusCode, &str)>(resp.map(Body::new))
}

fn is_trusted_proxy(peer_ip: Option<IpAddr>, trusted_proxy_cidrs: &[IpNet]) -> bool {
    peer_ip.is_some_and(|ip| {
        trusted_proxy_cidrs
            .iter()
            .any(|network| network.contains(&ip))
    })
}

#[derive(Debug)]
enum RouteResolveError<E> {
    Timeout,
    AdmissionClosed,
    Store(E),
}

/// Run a potentially blocking route resolution behind a shared concurrency
/// limit. The timeout starts before semaphore acquisition so both queueing
/// and PostgreSQL work have a fixed upper bound.
async fn resolve_with_limits<T, E, F, Fut>(
    semaphore: &Semaphore,
    deadline: Duration,
    resolve: F,
) -> Result<T, RouteResolveError<E>>
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = Result<T, E>>,
{
    timeout(deadline, async {
        let _permit = semaphore
            .acquire()
            .await
            .map_err(|_| RouteResolveError::AdmissionClosed)?;
        resolve().await.map_err(RouteResolveError::Store)
    })
    .await
    .map_err(|_| RouteResolveError::Timeout)?
}

/// Build the backend URI by preserving the original path and query string.
fn build_target_uri(backend_addr: &str, request_uri: &Uri) -> Result<Uri, ()> {
    let path_and_query = request_uri
        .path_and_query()
        .map(|pq| pq.as_str())
        .unwrap_or("/");

    format!("{}{}", backend_addr.trim_end_matches('/'), path_and_query)
        .parse::<Uri>()
        .map_err(|_| ())
}

/// Set the standard `X-Forwarded-*` headers so backends keep the client IP,
/// original Host, and scheme for auditing and rate limiting. Existing values
/// are accepted only from an explicitly trusted immediate peer. Direct or
/// otherwise untrusted clients have all three headers discarded and rebuilt.
fn add_forwarded_headers(
    headers: &mut HeaderMap,
    client_ip: Option<IpAddr>,
    original_host: Option<HeaderValue>,
    trust_existing: bool,
) {
    if !trust_existing {
        headers.remove(X_FORWARDED_FOR);
        headers.remove(X_FORWARDED_HOST);
        headers.remove(X_FORWARDED_PROTO);
    }

    if let Some(ip) = client_ip {
        let mut xff = String::new();
        for existing in headers
            .get_all(X_FORWARDED_FOR)
            .iter()
            .filter_map(|v| v.to_str().ok())
            .map(str::trim)
            .filter(|v| !v.is_empty())
        {
            if !xff.is_empty() {
                xff.push_str(", ");
            }
            xff.push_str(existing);
        }
        if !xff.is_empty() {
            xff.push_str(", ");
        }
        use std::fmt::Write as _;
        let _ = write!(xff, "{ip}");
        if let Ok(value) = HeaderValue::from_str(&xff) {
            headers.insert(X_FORWARDED_FOR, value);
        }
    }
    if !headers.contains_key(X_FORWARDED_HOST)
        && let Some(host) = original_host
    {
        headers.insert(X_FORWARDED_HOST, host);
    }
    if !headers.contains_key(X_FORWARDED_PROTO) {
        // The proxy itself only terminates plain HTTP.
        headers.insert(X_FORWARDED_PROTO, HeaderValue::from_static("http"));
    }
}

/// Remove headers named inside the `Connection` header, as required by RFC 9110.
fn remove_connection_listed_headers(headers: &mut HeaderMap) {
    let names: Vec<HeaderName> = headers
        .get_all(header::CONNECTION)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .filter_map(|name| HeaderName::from_bytes(name.trim().as_bytes()).ok())
        .collect();

    for name in names {
        headers.remove(name);
    }
}

/// Remove hop-by-hop headers that must not be forwarded by proxies.
fn remove_hop_by_hop_headers(headers: &mut HeaderMap) {
    remove_connection_listed_headers(headers);

    for name in [
        header::CONNECTION,
        header::HOST,
        KEEP_ALIVE_HEADER,
        header::PROXY_AUTHENTICATE,
        header::PROXY_AUTHORIZATION,
        header::TE,
        header::TRAILER,
        header::TRANSFER_ENCODING,
        header::UPGRADE,
    ] {
        headers.remove(name);
    }

    headers.remove("proxy-connection");
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::router::PrefixExtractor;
    use crate::store::ShardBackend;
    use axum::http::header::HeaderValue;
    use axum::{Router, routing};
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// A backend that records every path it received, so a test can prove
    /// whether the proxy forwarded a request at all.
    struct TestBackend {
        addr: String,
        hits: Arc<AtomicUsize>,
        shutdown: tokio_util::sync::CancellationToken,
    }

    impl Drop for TestBackend {
        fn drop(&mut self) {
            self.shutdown.cancel();
        }
    }

    async fn spawn_backend() -> TestBackend {
        let hits = Arc::new(AtomicUsize::new(0));
        let app = Router::new().fallback(routing::any({
            let hits = hits.clone();
            move || {
                let hits = hits.clone();
                async move {
                    hits.fetch_add(1, Ordering::SeqCst);
                    "backend"
                }
            }
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("http://{}", listener.local_addr().unwrap());
        let shutdown = tokio_util::sync::CancellationToken::new();
        tokio::spawn({
            let shutdown = shutdown.clone();
            async move {
                let _ = axum::serve(listener, app)
                    .with_graceful_shutdown(shutdown.cancelled_owned())
                    .await;
            }
        });
        TestBackend {
            addr,
            hits,
            shutdown,
        }
    }

    fn test_state(store: ShardStore, default_backend: Option<&str>) -> AppState {
        AppState {
            store,
            client: Arc::new(
                hyper_util::client::legacy::Client::builder(hyper_util::rt::TokioExecutor::new())
                    .http2_only(false)
                    .build_http(),
            ),
            api_key: Arc::new(None),
            db_name_extractor: Arc::new(PrefixExtractor::new("/")),
            trusted_proxy_cidrs: Arc::from(Vec::new()),
            route_resolve_timeout: Duration::from_secs(5),
            route_resolve_semaphore: Arc::new(Semaphore::new(8)),
            proxy_request_timeout: Duration::from_secs(5),
            default_backend: default_backend.map(|addr| ResolvedRoute {
                db_name: None,
                shard_id: 0,
                backend_addr: addr.to_string(),
            }),
        }
    }

    async fn proxy_request(state: &AppState, path: &str) -> Response<Body> {
        let req = Request::post(path).body(Body::empty()).unwrap();
        match proxy_handler(State(state.clone()), req).await {
            Ok(resp) => resp,
            Err(err) => err.into_response(),
        }
    }

    /// The default backend must never be reachable without a database name.
    /// `POST /` is the backend's root scope (`db.list`, `db.create`,
    /// `db.open`, `db.close`), and malformed names must not silently share a
    /// backend either.
    #[tokio::test]
    async fn unroutable_requests_are_rejected_instead_of_hitting_the_default_backend() {
        let backend = spawn_backend().await;
        let state = test_state(ShardStore::for_tests(), Some(&backend.addr));

        for path in [
            "/",
            "//mydb",
            "/My-Db/x",
            "/db%20name/x",
            "/db.name/x",
            "/UPPER",
        ] {
            let resp = proxy_request(&state, path).await;
            assert_eq!(
                resp.status(),
                StatusCode::NOT_FOUND,
                "path {path} must not be routed"
            );
        }
        assert_eq!(
            backend.hits.load(Ordering::SeqCst),
            0,
            "no unroutable request may reach a shared backend"
        );
    }

    /// The default backend keeps its legitimate purpose: a valid database
    /// name with no routing row is still served by it.
    #[tokio::test]
    async fn a_valid_database_name_still_reaches_the_default_backend() {
        let backend = spawn_backend().await;
        let store = ShardStore::for_tests();
        // Cached "not assigned" so `resolve` answers without PostgreSQL.
        store.seed_missing_db("mydb").await;
        store.seed_db_shard("assigned", 4).await;
        let state = test_state(store, Some(&backend.addr));

        let resp = proxy_request(&state, "/mydb/query").await;
        assert_eq!(resp.status(), StatusCode::OK);
        let missing_shard = proxy_request(&state, "/assigned/query").await;
        assert_eq!(missing_shard.status(), StatusCode::NOT_FOUND);
        assert_eq!(backend.hits.load(Ordering::SeqCst), 1);
    }

    /// Without a default backend, an assigned database reaches its shard and
    /// an unassigned one is a plain 404, while an unreachable routing store
    /// stays a server error instead of claiming the database is gone.
    #[tokio::test]
    async fn assigned_databases_route_to_their_shard_backend() {
        let backend = spawn_backend().await;
        let store = ShardStore::for_tests();
        store.seed_missing_db("unassigned").await;
        store.seed_db_shard("mydb", 4).await;
        store.seed_backend(ShardBackend {
            shard_id: 4,
            backend_addr: backend.addr.clone(),
        });
        let mut state = test_state(store, None);
        state.route_resolve_timeout = Duration::from_millis(200);

        let resp = proxy_request(&state, "/mydb/query").await;
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(backend.hits.load(Ordering::SeqCst), 1);

        let resp = proxy_request(&state, "/unassigned/query").await;
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);

        // Not in either cache: the lookup must reach PostgreSQL, which this
        // store cannot connect to. That is a routing-store failure, never
        // "database not found".
        let resp = proxy_request(&state, "/uncached/query").await;
        assert!(
            resp.status().is_server_error(),
            "unexpected status: {}",
            resp.status()
        );
        assert_eq!(backend.hits.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn build_target_uri_preserves_path_and_query() {
        let request_uri: Uri = "/v1/mydb/query?a=1&b=2".parse().unwrap();

        let target = build_target_uri("http://127.0.0.1:8080/", &request_uri).unwrap();

        assert_eq!(target, "http://127.0.0.1:8080/v1/mydb/query?a=1&b=2");
    }

    #[test]
    fn remove_hop_by_hop_headers_preserves_forwarded_headers() {
        let mut headers = HeaderMap::new();
        headers.insert(header::HOST, HeaderValue::from_static("proxy.example.com"));
        headers.insert(
            HeaderName::from_static("x-forwarded-host"),
            HeaderValue::from_static("lb.example.com"),
        );
        headers.insert(
            HeaderName::from_static("x-forwarded-proto"),
            HeaderValue::from_static("https"),
        );

        remove_hop_by_hop_headers(&mut headers);

        assert_eq!(
            headers
                .get("x-forwarded-host")
                .and_then(|v| v.to_str().ok()),
            Some("lb.example.com")
        );
        assert_eq!(
            headers
                .get("x-forwarded-proto")
                .and_then(|v| v.to_str().ok()),
            Some("https")
        );
    }

    #[test]
    fn add_forwarded_headers_appends_client_ip_and_sets_missing_headers() {
        let mut headers = HeaderMap::new();
        add_forwarded_headers(
            &mut headers,
            Some("10.1.2.3".parse().unwrap()),
            Some(HeaderValue::from_static("proxy.example.com")),
            false,
        );
        assert_eq!(
            headers.get(X_FORWARDED_FOR).and_then(|v| v.to_str().ok()),
            Some("10.1.2.3")
        );
        assert_eq!(
            headers.get(X_FORWARDED_HOST).and_then(|v| v.to_str().ok()),
            Some("proxy.example.com")
        );
        assert_eq!(
            headers.get(X_FORWARDED_PROTO).and_then(|v| v.to_str().ok()),
            Some("http")
        );
    }

    #[test]
    fn add_forwarded_headers_preserves_values_from_trusted_peer() {
        let mut headers = HeaderMap::new();
        headers.insert(X_FORWARDED_FOR, HeaderValue::from_static("192.0.2.9"));
        headers.insert(X_FORWARDED_HOST, HeaderValue::from_static("lb.example.com"));
        headers.insert(X_FORWARDED_PROTO, HeaderValue::from_static("https"));

        add_forwarded_headers(
            &mut headers,
            Some("10.1.2.3".parse().unwrap()),
            Some(HeaderValue::from_static("proxy.example.com")),
            true,
        );

        assert_eq!(
            headers.get(X_FORWARDED_FOR).and_then(|v| v.to_str().ok()),
            Some("192.0.2.9, 10.1.2.3")
        );
        assert_eq!(
            headers.get(X_FORWARDED_HOST).and_then(|v| v.to_str().ok()),
            Some("lb.example.com")
        );
        assert_eq!(
            headers.get(X_FORWARDED_PROTO).and_then(|v| v.to_str().ok()),
            Some("https")
        );
    }

    #[test]
    fn add_forwarded_headers_replaces_spoofed_values_from_untrusted_peer() {
        let mut headers = HeaderMap::new();
        headers.insert(X_FORWARDED_FOR, HeaderValue::from_static("192.0.2.9"));
        headers.insert(X_FORWARDED_HOST, HeaderValue::from_static("spoof.example"));
        headers.insert(X_FORWARDED_PROTO, HeaderValue::from_static("https"));

        add_forwarded_headers(
            &mut headers,
            Some("203.0.113.7".parse().unwrap()),
            Some(HeaderValue::from_static("api.example.com")),
            false,
        );

        assert_eq!(headers.get(X_FORWARDED_FOR).unwrap(), "203.0.113.7");
        assert_eq!(headers.get(X_FORWARDED_HOST).unwrap(), "api.example.com");
        assert_eq!(headers.get(X_FORWARDED_PROTO).unwrap(), "http");
    }

    #[test]
    fn trusted_proxy_requires_immediate_peer_inside_configured_cidr() {
        let networks: Vec<IpNet> = vec!["10.0.0.0/8".parse().unwrap(), "fd00::/8".parse().unwrap()];

        assert!(is_trusted_proxy(
            Some("10.42.0.9".parse().unwrap()),
            &networks
        ));
        assert!(is_trusted_proxy(
            Some("fd12::1".parse().unwrap()),
            &networks
        ));
        assert!(!is_trusted_proxy(
            Some("192.0.2.9".parse().unwrap()),
            &networks
        ));
        assert!(!is_trusted_proxy(None, &networks));
        assert!(!is_trusted_proxy(Some("10.42.0.9".parse().unwrap()), &[]));
    }

    #[tokio::test]
    async fn route_resolution_timeout_covers_semaphore_queueing() {
        let semaphore = Semaphore::new(1);
        let _held = semaphore.acquire().await.unwrap();

        let result = resolve_with_limits(&semaphore, Duration::from_millis(20), || async {
            Ok::<_, ()>(())
        })
        .await;

        assert!(matches!(result, Err(RouteResolveError::Timeout)));
    }

    #[tokio::test]
    async fn route_resolution_timeout_covers_resolver_work() {
        let semaphore = Semaphore::new(1);

        let result = resolve_with_limits(&semaphore, Duration::from_millis(20), || async {
            std::future::pending::<Result<(), ()>>().await
        })
        .await;

        assert!(matches!(result, Err(RouteResolveError::Timeout)));
        assert_eq!(semaphore.available_permits(), 1);
    }

    #[test]
    fn validate_backend_addr_accepts_http_and_rejects_others() {
        assert!(validate_backend_addr("http://10.0.0.12:8080").is_ok());
        assert!(validate_backend_addr("http://db.internal").is_ok());
        assert!(validate_backend_addr("http://db.internal/base/").is_ok());
        assert!(validate_backend_addr("http://db.internal/base?version=1").is_err());
        assert!(validate_backend_addr("http://db.internal/base#part").is_err());
        assert!(validate_backend_addr("https://db.internal").is_err());
        assert!(validate_backend_addr("db.internal:8080").is_err());
        assert!(validate_backend_addr("not a uri").is_err());
        assert!(validate_backend_addr("/relative/path").is_err());
    }

    #[test]
    fn remove_hop_by_hop_headers_removes_standard_and_connection_listed_headers() {
        let mut headers = HeaderMap::new();
        headers.insert(header::HOST, HeaderValue::from_static("proxy.example.com"));
        headers.insert(
            header::CONNECTION,
            HeaderValue::from_static("keep-alive, x-remove-me"),
        );
        headers.insert(KEEP_ALIVE_HEADER, HeaderValue::from_static("timeout=5"));
        headers.insert(
            HeaderName::from_static("x-remove-me"),
            HeaderValue::from_static("1"),
        );
        headers.insert(
            HeaderName::from_static("x-keep-me"),
            HeaderValue::from_static("ok"),
        );

        remove_hop_by_hop_headers(&mut headers);

        assert!(!headers.contains_key(header::HOST));
        assert!(!headers.contains_key(header::CONNECTION));
        assert!(!headers.contains_key(KEEP_ALIVE_HEADER));
        assert!(!headers.contains_key("x-remove-me"));
        assert_eq!(
            headers.get("x-keep-me").and_then(|v| v.to_str().ok()),
            Some("ok")
        );
    }
}
