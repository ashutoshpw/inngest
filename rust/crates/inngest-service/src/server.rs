//! The HTTP server shell: Go `pkg/api` (`api.go`, `service.go`), the auth
//! middleware of `pkg/authn` and the server kind header of `pkg/headers`.

use std::time::Duration;

use axum::{
    Router,
    extract::{DefaultBodyLimit, FromRequestParts, Path, Request, State},
    http::{HeaderName, HeaderValue, Method, StatusCode, header, request::Parts},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{any, delete, get, post},
};
use serde::Serialize;
use tower_http::cors::{AllowHeaders, AllowOrigin, CorsLayer};

use crate::{
    AppState, REGISTRATION_BODY_LIMIT, accept_event, checkpoint_api, connect_api, graphql, intake,
    invoke_api, readback, readiness, realtime_api, rest_api, run_limit_api, run_status, sdk_api,
    signals, sync, test_api, ui,
};

/// Go `headers.HeaderKeyServerKind`.
const SERVER_KIND_HEADER: HeaderName = HeaderName::from_static("x-inngest-server-kind");

impl AppState {
    /// Every mount of the service. Go mounts its other APIs on the same router
    /// (`api.Mount`); port them as nested routers here.
    pub fn router(&self) -> Router {
        let graphql_routes = if self.ui_enabled {
            Router::new().route("/v0/gql", get(graphql::handle).post(graphql::handle))
        } else {
            Router::new()
        };
        // Routes behind Go's authn.SigningKeyMiddleware.
        let signed = Router::new()
            .route("/fn/register", post(sync::register))
            .route("/fn/remove", delete(sync::remove_app))
            .route("/native/v1/runs/{run_id}", get(run_status::read))
            .route("/v1/signals", post(signals::receive))
            .route(
                "/v1/checkpoint/{run_id}/async",
                post(checkpoint_api::async_steps).layer(DefaultBodyLimit::max(
                    checkpoint_api::MAX_CHECKPOINT_BODY_BYTES,
                )),
            )
            .route(
                "/v1/http/runs/{run_id}/async",
                post(checkpoint_api::async_steps).layer(DefaultBodyLimit::max(
                    checkpoint_api::MAX_CHECKPOINT_BODY_BYTES,
                )),
            )
            // Go coreapi, mounted at /v0 when the UI/GraphQL is enabled.
            .merge(graphql_routes)
            .route("/v0/runs/{run_id}", delete(sdk_api::cancel))
            .route("/v0/runs/{run_id}/batch", get(sdk_api::batch))
            .route("/v0/runs/{run_id}/actions", get(sdk_api::actions))
            .route("/v0/telemetry", post(sdk_api::telemetry))
            .route("/v1/events", get(rest_api::list_events))
            .route("/v1/events/{event_id}", get(rest_api::get_event))
            .route("/v1/events/{event_id}/runs", get(rest_api::event_runs))
            .route("/v1/runs/{run_id}", get(rest_api::get_run))
            .route("/v1/runs/{run_id}/jobs", get(rest_api::get_run_jobs))
            .route("/v1/functions", get(rest_api::list_functions))
            .route("/v1/apps/{app_id}/functions", get(readback))
            .merge(connect_api::routes())
            .merge(if self.server_kind == crate::ServerKind::Dev {
                Router::new()
                    .route(
                        "/fn/step-limit",
                        post(run_limit_api::set_step).delete(run_limit_api::remove_step),
                    )
                    .route(
                        "/fn/state-size-limit",
                        post(run_limit_api::set_state_size)
                            .delete(run_limit_api::remove_state_size),
                    )
            } else {
                Router::new()
            })
            .route_layer(middleware::from_fn_with_state(
                self.clone(),
                require_signing_key,
            ));
        let server_kind = HeaderValue::from_static(self.server_kind.as_str());
        let test_api_enabled = test_api::enabled();
        let test_api = if test_api_enabled {
            test_api::routes()
        } else {
            Router::new()
        };
        // Realtime token issuance is intentionally unsigned in Go dev mode;
        // the publish handler performs signing-key or realtime-JWT auth itself.
        let realtime = if self.server_kind == crate::ServerKind::Dev {
            realtime_api::routes()
        } else {
            Router::new()
        };
        let playground_routes = if self.ui_enabled {
            Router::new()
                .route("/v0", get(graphql::playground))
                .route("/v0/", get(graphql::playground))
        } else {
            Router::new()
        };
        // Go mounts its profiler router for both dev and cloud server kinds.
        // Keep only the root redirects; diagnostic descendants remain reserved
        // and return 404 through the fallback below.
        let profiler_routes = Router::new()
            .route("/debug", any(debug_index))
            .route("/debug/", any(debug_index));
        let router = Router::new()
            .route("/health", get(health))
            .route("/ready", get(readiness))
            .merge(profiler_routes)
            .merge(playground_routes)
            .route(
                "/e/{event_key}",
                post(accept_event).layer(DefaultBodyLimit::max(intake::MAX_EVENT_BODY_BYTES)),
            )
            .route(
                "/invoke/{slug}",
                post(invoke_api::invoke).layer(DefaultBodyLimit::max(intake::MAX_EVENT_BODY_BYTES)),
            )
            .merge(signed)
            .merge(test_api)
            .merge(realtime)
            // Go's UI NotFound handler is outside the signed route group, but
            // still receives the outer server-kind and CORS middleware.
            .fallback(
                move |State(state): State<AppState>, request: Request| async move {
                    fallback(state, request, test_api_enabled).await
                },
            )
            .layer(DefaultBodyLimit::max(REGISTRATION_BODY_LIMIT))
            .layer(middleware::map_response(move |mut response: Response| {
                let server_kind = server_kind.clone();
                async move {
                    response
                        .headers_mut()
                        .insert(SERVER_KIND_HEADER, server_kind);
                    response
                }
            }))
            // Outermost, so a preflight is answered here, as Go's cors handler
            // does.
            .layer(cors())
            .with_state(self.clone());
        router
    }
}

/// The options of `api.NewAPI`.
fn cors() -> CorsLayer {
    CorsLayer::new()
        .allow_origin(AllowOrigin::mirror_request())
        .allow_methods([
            Method::GET,
            Method::POST,
            Method::PUT,
            Method::DELETE,
            Method::OPTIONS,
        ])
        .allow_headers(AllowHeaders::mirror_request())
        .expose_headers([header::LINK, HeaderName::from_static("mcp-session-id")])
        .max_age(Duration::from_secs(60 * 60))
}

async fn fallback(state: AppState, request: Request, test_api_enabled: bool) -> Response {
    let path = request.uri().path();
    if is_profiler_path(path) {
        return with_profiler_no_cache(not_found_response());
    }
    if !state.ui_enabled
        || is_api_fallback_path(path, test_api_enabled)
        || (state.server_kind == crate::ServerKind::Cloud && is_cloud_run_limit_path(path))
    {
        return not_found().await;
    }

    ui::fallback(request).await
}

async fn debug_index(request: Request) -> Response {
    if request.method() != Method::GET {
        return with_profiler_no_cache(method_not_allowed_response());
    }

    let uri = request.uri();
    let path = if uri.query().is_none() {
        uri.path().trim_end_matches('/')
    } else {
        uri.path()
    };
    let mut location = path.to_owned();
    if let Some(query) = uri.query() {
        location.push('?');
        location.push_str(query);
    }
    location.push_str("/pprof/");
    let escaped_location = escape_redirect_html(&location);
    with_profiler_no_cache(
        (
            StatusCode::MOVED_PERMANENTLY,
            [
                (
                    header::LOCATION,
                    HeaderValue::from_bytes(location.as_bytes())
                        .expect("a request URI is a valid redirect target"),
                ),
                (
                    header::CONTENT_TYPE,
                    HeaderValue::from_static("text/html; charset=utf-8"),
                ),
            ],
            format!("<a href=\"{escaped_location}\">Moved Permanently</a>.\n\n"),
        )
            .into_response(),
    )
}

fn method_not_allowed_response() -> Response {
    let mut response = StatusCode::METHOD_NOT_ALLOWED.into_response();
    response
        .headers_mut()
        .insert(header::ALLOW, HeaderValue::from_static("GET"));
    response
}

fn with_profiler_no_cache(mut response: Response) -> Response {
    let headers = response.headers_mut();
    headers.insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static(
            "no-cache, no-store, no-transform, must-revalidate, private, max-age=0",
        ),
    );
    headers.insert(
        header::EXPIRES,
        HeaderValue::from_static("Thu, 01 Jan 1970 00:00:00 GMT"),
    );
    headers.insert(header::PRAGMA, HeaderValue::from_static("no-cache"));
    headers.insert(
        HeaderName::from_static("x-accel-expires"),
        HeaderValue::from_static("0"),
    );
    response
}

fn escape_redirect_html(location: &str) -> String {
    location
        .replace('&', "&amp;")
        .replace('\'', "&#39;")
        .replace('\"', "&quot;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

fn is_profiler_path(path: &str) -> bool {
    path == "/debug"
        || path
            .strip_prefix("/debug")
            .is_some_and(|tail| tail.starts_with('/'))
}

// Only top-level API mounts bypass devAPI's SPA fallback. Nested routes like
// /v1 share devAPI's NotFound handler and can still serve the shell on misses.
fn is_api_fallback_path(path: &str, test_api_enabled: bool) -> bool {
    ["/metrics", "/v0", "/v2", "/api/v2"].iter().any(|mount| {
        path == *mount
            || path
                .strip_prefix(mount)
                .is_some_and(|tail| tail.starts_with('/'))
    }) || (test_api_enabled
        && (path == "/test"
            || path
                .strip_prefix("/test")
                .is_some_and(|tail| tail.starts_with('/'))))
}

fn is_cloud_run_limit_path(path: &str) -> bool {
    matches!(path, "/fn/step-limit" | "/fn/state-size-limit")
}

async fn require_signing_key(
    State(state): State<AppState>,
    request: Request,
    next: Next,
) -> Response {
    // chi rejects a wrong method on this registered path before route auth.
    if request.uri().path() == "/fn/register" && request.method() != Method::POST {
        return next.run(request).await;
    }
    if state.is_authorized(request.headers()) {
        return next.run(request).await;
    }
    plain_error(StatusCode::UNAUTHORIZED, "Authentication failed\n")
}

/// Go `http.Error`.
fn plain_error(status: StatusCode, body: &'static str) -> Response {
    (status, [(header::X_CONTENT_TYPE_OPTIONS, "nosniff")], body).into_response()
}

async fn not_found() -> Response {
    not_found_response()
}

pub(crate) fn not_found_response() -> Response {
    plain_error(StatusCode::NOT_FOUND, "404 page not found\n")
}

/// Go `apiResponse`, written by `API.writeResponse` with a trailing newline.
#[derive(Serialize)]
struct ApiResponse {
    status: u16,
    message: &'static str,
    #[serde(skip_serializing_if = "str::is_empty")]
    error: &'static str,
}

fn api_response(status: StatusCode, message: &'static str, error: &'static str) -> Response {
    let mut body = serde_json::to_string(&ApiResponse {
        status: status.as_u16(),
        message,
        error,
    })
    .expect("an API response is serializable");
    body.push('\n');
    (status, [(header::CONTENT_TYPE, "application/json")], body).into_response()
}

/// Go `API.HealthCheck`: liveness only.
async fn health() -> Response {
    api_response(StatusCode::OK, "OK", "")
}

/// The key checks of Go `API.ReceiveEvent`, as an extractor so that they run
/// before the body is read. A dev server without event keys takes any key.
pub(crate) struct EventKey;

impl FromRequestParts<AppState> for EventKey {
    type Rejection = Response;

    async fn from_request_parts(parts: &mut Parts, state: &AppState) -> Result<Self, Response> {
        let Path(key) = Path::<String>::from_request_parts(parts, state)
            .await
            .map_err(IntoResponse::into_response)?;
        match reject_event_key(state, &key) {
            Some(denied) => Err(denied),
            None => Ok(Self),
        }
    }
}

fn reject_event_key(state: &AppState, key: &str) -> Option<Response> {
    if state.server_kind.require_keys() && state.event_keys.is_empty() {
        return Some(api_response(
            StatusCode::SERVICE_UNAVAILABLE,
            "",
            "Event keys are required to process events securely",
        ));
    }
    let known = state.event_keys.is_empty() || state.event_keys.iter().any(|k| k == key);
    (!known).then(|| api_response(StatusCode::UNAUTHORIZED, "", "Event key not found"))
}

#[cfg(test)]
mod tests;
