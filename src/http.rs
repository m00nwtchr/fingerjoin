use crate::backend::fan_out;
use crate::error::Error;
use crate::k8s::BackendState;
use crate::webfinger::{filter_rels, merge_jrd, to_json_bytes};
use axum::{
    Json, Router,
    body::Body,
    extract::{Query, State},
    http::{HeaderMap, Method, StatusCode, Uri, header},
    response::{IntoResponse, Response},
    routing::get,
};
use std::sync::Arc;
use tower_http::cors::{Any, CorsLayer};
use tower_http::trace::{DefaultMakeSpan, DefaultOnResponse, TraceLayer};
use tracing::{Level, debug, info, warn};

/// Cap on concurrent backend requests per incoming query.
const MAX_IN_FLIGHT: usize = 10;

/// host-meta documents are static per host, so they may be cached for long.
const HOST_META_CACHE_CONTROL: &str = "max-age=3600, public";

#[derive(Clone)]
pub struct AppState {
    pub backends: Arc<BackendState>,
    pub client: reqwest::Client,
    /// Lowercased domains this instance answers for; empty answers for any.
    pub served_domains: Arc<Vec<String>>,
}

impl AppState {
    fn serves(&self, host: &str) -> bool {
        self.served_domains.is_empty()
            || self
                .served_domains
                .iter()
                .any(|d| d.eq_ignore_ascii_case(host))
    }
}

/// The domain a resource belongs to: the part after the last `@` for `acct:`
/// and `mailto:`, the URL host for `http(s):`. Other schemes have none.
fn resource_host(resource: &url::Url) -> Option<&str> {
    match resource.scheme() {
        "acct" | "mailto" => resource.path().rsplit_once('@').map(|(_, h)| h),
        "http" | "https" => resource.host_str(),
        _ => None,
    }
}

pub fn app(state: AppState) -> Router {
    // RFC 7033 §5: WebFinger must be queryable cross-origin from browsers.
    // The layer also answers CORS preflights.
    let cors = CorsLayer::new()
        .allow_origin(Any)
        .allow_methods([Method::GET]);

    let webfinger = Router::new()
        .route("/.well-known/webfinger", get(handle_webfinger))
        .route("/.well-known/host-meta", get(handle_host_meta))
        .route("/.well-known/host-meta.json", get(handle_host_meta_json))
        .layer(cors)
        .layer(
            TraceLayer::new_for_http()
                .make_span_with(DefaultMakeSpan::new().level(Level::INFO))
                .on_response(DefaultOnResponse::new().level(Level::INFO)),
        );

    // Health routes stay outside the trace layer so probes do not flood the
    // access log every few seconds.
    Router::new()
        .merge(webfinger)
        .route("/healthz", get(handle_healthz))
        .route("/readyz", get(handle_readyz))
        .route("/health", get(handle_healthz))
        .with_state(state)
}

async fn handle_webfinger(
    State(state): State<AppState>,
    Query(params): Query<Vec<(String, String)>>,
) -> Result<Response, Error> {
    let resource = params
        .iter()
        .find(|(k, _)| k == "resource")
        .map(|(_, v)| v.clone())
        .ok_or_else(|| Error::InvalidResource("missing resource parameter".to_string()))?;

    // RFC 7033 allows any URI as the resource: acct:, https:, mailto:, ...
    // Mastodon and friends answer https: lookups, so only reject values that
    // are not absolute URIs at all.
    let Ok(parsed) = url::Url::parse(&resource) else {
        return Err(Error::InvalidResource(resource));
    };

    if !state.served_domains.is_empty() && !resource_host(&parsed).is_some_and(|h| state.serves(h))
    {
        return Err(Error::UnservedDomain(resource));
    }

    let rels: Vec<String> = params
        .iter()
        .filter(|(k, _)| k == "rel")
        .map(|(_, v)| v.clone())
        .collect();

    let backends = state.backends.get_all().await;
    if backends.is_empty() {
        warn!(resource = %resource, "webfinger request but no backends registered");
        return Err(Error::NoBackends);
    }

    debug!(resource = %resource, backends = backends.len(), "fanning out");

    let out = fan_out(&state.client, &backends, &resource, &rels, MAX_IN_FLIGHT).await;

    info!(
        resource = %resource,
        ok = out.successes.len(),
        not_found = out.not_found,
        gone = out.gone,
        declined = out.declined,
        failed = out.failed,
        "webfinger fan-out complete"
    );

    if out.successes.is_empty() {
        // Order matters for federation semantics: a transport failure means
        // the answer is unknown, so return a retryable 502 rather than a
        // definitive 404 that remote servers would cache as "no such user".
        return Err(if out.failed > 0 {
            warn!(resource = %resource, failed = out.failed, "no backend answered successfully");
            Error::AllBackendsFailed
        } else if out.gone > 0 {
            Error::ResourceGone
        } else {
            Error::ResourceNotFound
        });
    }

    let mut merged = merge_jrd(out.successes);
    filter_rels(&mut merged, &rels);
    let body = to_json_bytes(&merged)?;

    Ok(Response::builder()
        .status(StatusCode::OK)
        .header("Content-Type", "application/jrd+json")
        .header("Cache-Control", "max-age=300, public")
        .body(Body::from(body))
        .expect("static response must build"))
}

/// The `lrdd` template pointing at this host's WebFinger endpoint (RFC 6415).
///
/// The host comes from the Host header (or the HTTP/2 `:authority`) and is
/// round-tripped through URL parsing so that only a plain `host[:port]` can
/// reach the documents. Hosts outside `SERVED_DOMAINS` get a 404.
fn lrdd_template(state: &AppState, headers: &HeaderMap, uri: &Uri) -> Result<String, Error> {
    let raw = headers
        .get(header::HOST)
        .and_then(|v| v.to_str().ok())
        .or_else(|| uri.authority().map(|a| a.as_str()))
        .ok_or(Error::InvalidHost)?;
    let url = url::Url::parse(&format!("https://{raw}")).map_err(|_| Error::InvalidHost)?;
    let host = url.host_str().ok_or(Error::InvalidHost)?;
    if url.path() != "/"
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || !host
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "-.[]:".contains(c))
    {
        return Err(Error::InvalidHost);
    }
    if !state.serves(host) {
        return Err(Error::ResourceNotFound);
    }
    let authority = match url.port() {
        Some(port) => format!("{host}:{port}"),
        None => host.to_string(),
    };
    Ok(format!(
        "https://{authority}/.well-known/webfinger?resource={{uri}}"
    ))
}

fn host_meta_response(content_type: &str, body: String) -> Response {
    Response::builder()
        .status(StatusCode::OK)
        .header("Content-Type", content_type)
        .header("Cache-Control", HOST_META_CACHE_CONTROL)
        .body(Body::from(body))
        .expect("static response must build")
}

async fn handle_host_meta(
    State(state): State<AppState>,
    headers: HeaderMap,
    uri: Uri,
) -> Result<Response, Error> {
    let template = lrdd_template(&state, &headers, &uri)?;
    let body = format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
         <XRD xmlns=\"http://docs.oasis-open.org/ns/xri/xrd-1.0\">\n  \
         <Link rel=\"lrdd\" template=\"{template}\"/>\n\
         </XRD>\n"
    );
    Ok(host_meta_response("application/xrd+xml", body))
}

async fn handle_host_meta_json(
    State(state): State<AppState>,
    headers: HeaderMap,
    uri: Uri,
) -> Result<Response, Error> {
    let template = lrdd_template(&state, &headers, &uri)?;
    let body = serde_json::json!({
        "links": [{"rel": "lrdd", "template": template}],
    });
    Ok(host_meta_response("application/jrd+json", body.to_string()))
}

async fn handle_healthz(State(state): State<AppState>) -> Response {
    let backends = state.backends.get_all().await.len();
    let last_sync_seconds = state.backends.last_sync_age().await.map(|d| d.as_secs());
    Json(serde_json::json!({
        "status": "ok",
        "backends": backends,
        "last_sync_seconds": last_sync_seconds,
    }))
    .into_response()
}

async fn handle_readyz(State(state): State<AppState>) -> Response {
    if state.backends.synced().await {
        let backends = state.backends.get_all().await.len();
        Json(serde_json::json!({"status": "ready", "backends": backends})).into_response()
    } else {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({
                "status": "unready",
                "reason": "awaiting first HTTPRoute sync",
            })),
        )
            .into_response()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::Backend;
    use crate::testutil::{mock_client, spawn_mock_backend};
    use axum::body::to_bytes;
    use axum::http::Request;
    use tower::ServiceExt;

    async fn state_with(backends: Vec<Backend>) -> AppState {
        let st = Arc::new(BackendState::new());
        st.update(backends).await;
        AppState {
            backends: st,
            client: mock_client(),
            served_domains: Arc::new(vec![]),
        }
    }

    fn backend(url: &url::Url, priority: u16) -> Backend {
        Backend {
            name: format!("mock-{priority}"),
            url: url.clone(),
            priority,
        }
    }

    async fn get_response(state: AppState, uri: &str) -> Response {
        app(state)
            .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
            .await
            .unwrap()
    }

    async fn get_with_host(state: AppState, uri: &str, host: &str) -> Response {
        app(state)
            .oneshot(
                Request::builder()
                    .uri(uri)
                    .header("host", host)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap()
    }

    fn header<'a>(resp: &'a Response, name: &str) -> Option<&'a str> {
        resp.headers().get(name).map(|v| v.to_str().unwrap())
    }

    async fn body_json(resp: Response) -> serde_json::Value {
        let bytes = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
        serde_json::from_slice(&bytes).unwrap()
    }

    #[tokio::test]
    async fn test_missing_resource_is_400_with_cors() {
        let url = spawn_mock_backend("a").await;
        let resp = get_response(
            state_with(vec![backend(&url, 50)]).await,
            "/.well-known/webfinger",
        )
        .await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
        assert_eq!(
            resp.headers()
                .get("access-control-allow-origin")
                .map(|v| v.to_str().unwrap()),
            Some("*")
        );
    }

    #[tokio::test]
    async fn test_non_uri_resource_is_400() {
        let url = spawn_mock_backend("a").await;
        let resp = get_response(
            state_with(vec![backend(&url, 50)]).await,
            "/.well-known/webfinger?resource=alice%40example.com",
        )
        .await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn test_no_backends_is_503_with_retry_after() {
        let resp = get_response(
            state_with(vec![]).await,
            "/.well-known/webfinger?resource=acct:alice@example.com",
        )
        .await;
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            resp.headers()
                .get("retry-after")
                .and_then(|value| value.to_str().ok()),
            Some("10")
        );
    }

    #[tokio::test]
    async fn test_success_merges_and_sets_jrd_content_type() {
        let a = spawn_mock_backend("a").await;
        let b = spawn_mock_backend("b").await;
        let resp = get_response(
            state_with(vec![backend(&a, 10), backend(&b, 90)]).await,
            "/.well-known/webfinger?resource=acct:alice@example.com",
        )
        .await;

        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(
            resp.headers()
                .get("content-type")
                .map(|v| v.to_str().unwrap()),
            Some("application/jrd+json")
        );
        assert_eq!(
            resp.headers()
                .get("access-control-allow-origin")
                .map(|v| v.to_str().unwrap()),
            Some("*")
        );

        let body = body_json(resp).await;
        assert_eq!(body["subject"], "acct:alice@example.com");
        // One self link per variant (different hrefs) survives the merge...
        let links = body["links"].as_array().unwrap();
        assert_eq!(links.iter().filter(|l| l["rel"] == "self").count(), 2);
        // ...while the shared profile-page link deduplicates to one.
        assert_eq!(
            links
                .iter()
                .filter(|l| l["rel"] == "http://webfinger.net/rel/profile-page")
                .count(),
            1
        );
        // Higher priority backend wins the contested property.
        assert_eq!(body["properties"]["http://example.com/ns/variant"], "b");
        // Subscribe links differing only in `template` both survive.
        assert_eq!(
            links
                .iter()
                .filter(|l| l["rel"] == "http://ostatus.org/schema/1.0/subscribe")
                .count(),
            2
        );
        // Nonstandard `template` member passes through.
        assert!(
            links
                .iter()
                .any(|l| l["rel"] == "http://ostatus.org/schema/1.0/subscribe"
                    && l["template"].is_string())
        );
    }

    #[tokio::test]
    async fn test_rel_filter_applied_to_merged_result() {
        let a = spawn_mock_backend("a").await;
        let resp = get_response(
            state_with(vec![backend(&a, 50)]).await,
            "/.well-known/webfinger?resource=acct:alice@example.com&rel=self",
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body = body_json(resp).await;
        let links = body["links"].as_array().unwrap();
        assert!(!links.is_empty());
        assert!(links.iter().all(|l| l["rel"] == "self"));
    }

    #[tokio::test]
    async fn test_unknown_resource_is_404() {
        let a = spawn_mock_backend("a").await;
        let resp = get_response(
            state_with(vec![backend(&a, 50)]).await,
            "/.well-known/webfinger?resource=acct:missing@example.com",
        )
        .await;
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn test_gone_resource_is_410() {
        let a = spawn_mock_backend("a").await;
        let resp = get_response(
            state_with(vec![backend(&a, 50)]).await,
            "/.well-known/webfinger?resource=acct:gone@example.com",
        )
        .await;
        assert_eq!(resp.status(), StatusCode::GONE);
    }

    #[tokio::test]
    async fn test_declined_resource_is_404() {
        // The only backend rejects the resource form with 400: definitive
        // negative, so the client gets 404, never a retryable 502.
        let a = spawn_mock_backend("a").await;
        let resp = get_response(
            state_with(vec![backend(&a, 50)]).await,
            "/.well-known/webfinger?resource=acct:decline@example.com",
        )
        .await;
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn test_decline_does_not_poison_merge() {
        // One backend declines with 400 while another answers: the answer
        // must merge through as a 200.
        let a = spawn_mock_backend("a").await;
        let b = spawn_mock_backend("b").await;
        let resp = get_response(
            state_with(vec![backend(&a, 50), backend(&b, 60)]).await,
            "/.well-known/webfinger?resource=acct:decline@example.com",
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body = body_json(resp).await;
        assert_eq!(body["subject"], "acct:decline@example.com");
        assert_eq!(body["properties"]["http://example.com/ns/variant"], "b");
    }

    #[tokio::test]
    async fn test_backend_error_is_502() {
        let a = spawn_mock_backend("a").await;
        let resp = get_response(
            state_with(vec![backend(&a, 50)]).await,
            "/.well-known/webfinger?resource=acct:boom@example.com",
        )
        .await;
        assert_eq!(resp.status(), StatusCode::BAD_GATEWAY);
    }

    #[tokio::test]
    async fn test_transient_backend_errors_are_502() {
        // 408 and 429 say nothing about whether the resource exists, so an
        // all-transient fan-out must stay retryable rather than become 404.
        let a = spawn_mock_backend("a").await;
        for resource in ["acct:slow@example.com", "acct:throttle@example.com"] {
            let resp = get_response(
                state_with(vec![backend(&a, 50)]).await,
                &format!("/.well-known/webfinger?resource={resource}"),
            )
            .await;
            assert_eq!(resp.status(), StatusCode::BAD_GATEWAY);
        }
    }

    #[tokio::test]
    async fn test_mixed_failure_and_not_found_is_502() {
        // One backend says 404, another is down: the answer is unknown, so
        // the retryable status must win over the definitive 404.
        let a = spawn_mock_backend("a").await;
        let dead = {
            let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = l.local_addr().unwrap();
            drop(l);
            url::Url::parse(&format!("http://{addr}")).unwrap()
        };
        let resp = get_response(
            state_with(vec![backend(&a, 50), backend(&dead, 60)]).await,
            "/.well-known/webfinger?resource=acct:missing@example.com",
        )
        .await;
        assert_eq!(resp.status(), StatusCode::BAD_GATEWAY);
    }

    #[tokio::test]
    async fn test_cache_control_by_status() {
        let a = spawn_mock_backend("a").await;
        let state = state_with(vec![backend(&a, 50)]).await;
        let cases = [
            (
                "acct:alice@example.com",
                StatusCode::OK,
                "max-age=300, public",
            ),
            (
                "acct:missing@example.com",
                StatusCode::NOT_FOUND,
                "max-age=60",
            ),
            ("acct:gone@example.com", StatusCode::GONE, "max-age=60"),
            ("alice%40example.com", StatusCode::BAD_REQUEST, "no-store"),
            ("acct:boom@example.com", StatusCode::BAD_GATEWAY, "no-store"),
        ];
        for (resource, status, cache) in cases {
            let resp = get_response(
                state.clone(),
                &format!("/.well-known/webfinger?resource={resource}"),
            )
            .await;
            assert_eq!(resp.status(), status, "{resource}");
            assert_eq!(header(&resp, "cache-control"), Some(cache), "{resource}");
            assert_eq!(header(&resp, "access-control-allow-origin"), Some("*"));
        }

        let resp = get_response(
            state_with(vec![]).await,
            "/.well-known/webfinger?resource=acct:alice@example.com",
        )
        .await;
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(header(&resp, "cache-control"), Some("no-store"));
        assert_eq!(header(&resp, "access-control-allow-origin"), Some("*"));
    }

    #[tokio::test]
    async fn test_served_domains_scope_resources() {
        let a = spawn_mock_backend("a").await;
        let mut state = state_with(vec![backend(&a, 50)]).await;
        state.served_domains = Arc::new(vec!["example.com".to_string()]);

        for resource in [
            "acct:alice@example.com",
            "acct:alice@EXAMPLE.com",
            "acct:@example.com",
            "https://example.com/users/alice",
            "mailto:alice@example.com",
        ] {
            let resp = get_response(
                state.clone(),
                &format!("/.well-known/webfinger?resource={resource}"),
            )
            .await;
            assert_eq!(resp.status(), StatusCode::OK, "{resource}");
        }

        for resource in [
            "acct:alice@other.example",
            "acct:alice@sub.example.com",
            "https://sub.example.com/users/alice",
            "mailto:alice@other.example",
            "urn:example:alice",
        ] {
            let resp = get_response(
                state.clone(),
                &format!("/.well-known/webfinger?resource={resource}"),
            )
            .await;
            assert_eq!(resp.status(), StatusCode::BAD_REQUEST, "{resource}");
            assert_eq!(header(&resp, "cache-control"), Some("no-store"));
        }
    }

    #[tokio::test]
    async fn test_unset_served_domains_answers_any_domain() {
        let a = spawn_mock_backend("a").await;
        let resp = get_response(
            state_with(vec![backend(&a, 50)]).await,
            "/.well-known/webfinger?resource=acct:alice@anything.example",
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn test_host_meta_xrd() {
        let resp = get_with_host(
            state_with(vec![]).await,
            "/.well-known/host-meta",
            "Example.com",
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(header(&resp, "content-type"), Some("application/xrd+xml"));
        assert_eq!(header(&resp, "cache-control"), Some("max-age=3600, public"));
        assert_eq!(header(&resp, "access-control-allow-origin"), Some("*"));
        let bytes = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
        let body = String::from_utf8(bytes.to_vec()).unwrap();
        assert!(body.contains(r#"<XRD xmlns="http://docs.oasis-open.org/ns/xri/xrd-1.0">"#));
        assert!(body.contains(
            r#"<Link rel="lrdd" template="https://example.com/.well-known/webfinger?resource={uri}"/>"#
        ));
    }

    #[tokio::test]
    async fn test_host_meta_json() {
        let resp = get_with_host(
            state_with(vec![]).await,
            "/.well-known/host-meta.json",
            "example.com:8443",
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(header(&resp, "content-type"), Some("application/jrd+json"));
        assert_eq!(header(&resp, "cache-control"), Some("max-age=3600, public"));
        assert_eq!(header(&resp, "access-control-allow-origin"), Some("*"));
        let body = body_json(resp).await;
        assert_eq!(
            body,
            serde_json::json!({"links": [{
                "rel": "lrdd",
                "template": "https://example.com:8443/.well-known/webfinger?resource={uri}",
            }]})
        );
    }

    #[tokio::test]
    async fn test_host_meta_respects_served_domains() {
        let mut state = state_with(vec![]).await;
        state.served_domains = Arc::new(vec!["example.com".to_string()]);
        for path in ["/.well-known/host-meta", "/.well-known/host-meta.json"] {
            let ok = get_with_host(state.clone(), path, "example.com").await;
            assert_eq!(ok.status(), StatusCode::OK, "{path}");
            let other = get_with_host(state.clone(), path, "other.example").await;
            assert_eq!(other.status(), StatusCode::NOT_FOUND, "{path}");
        }
    }

    #[tokio::test]
    async fn test_host_meta_rejects_malformed_host() {
        for host in ["a@example.com", "example.com/x", "exa\"mple.com"] {
            let resp =
                get_with_host(state_with(vec![]).await, "/.well-known/host-meta", host).await;
            assert_eq!(resp.status(), StatusCode::BAD_REQUEST, "{host}");
            assert_eq!(header(&resp, "cache-control"), Some("no-store"));
        }
    }

    #[tokio::test]
    async fn test_readiness_gates_on_first_sync() {
        let st = Arc::new(BackendState::new());
        let state = AppState {
            backends: st.clone(),
            client: mock_client(),
            served_domains: Arc::new(vec![]),
        };

        let resp = get_response(state.clone(), "/readyz").await;
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);

        // An empty-but-completed sync still counts as ready.
        st.update(vec![]).await;
        let resp = get_response(state, "/readyz").await;
        assert_eq!(resp.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn test_healthz_always_ok() {
        let st = Arc::new(BackendState::new());
        let state = AppState {
            backends: st,
            client: mock_client(),
            served_domains: Arc::new(vec![]),
        };
        let resp = get_response(state, "/healthz").await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body = body_json(resp).await;
        assert_eq!(body["status"], "ok");
        assert_eq!(body["last_sync_seconds"], serde_json::Value::Null);
    }
}
