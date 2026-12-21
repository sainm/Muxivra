use crate::{
    config::{ExposureConfig, ServerConfig},
    store::{ConfigStore, Snapshot, StoreError},
};
use axum::{
    Json, Router,
    extract::{Path, State, Request},
    http::{HeaderMap, StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post, put},
};
use serde_json::{Value, json};
use std::sync::Arc;

#[derive(Clone)]
pub struct Management {
    pub store: Arc<ConfigStore>,
    token: Option<Arc<str>>,
}
impl Management {
    pub fn new(store: Arc<ConfigStore>, token: Option<String>) -> Self {
        Self { store, token: token.map(Arc::from) }
    }
}
pub fn router(management: Management) -> Router {
    Router::new()
        // Basic liveness contains no inventory or credentials; everything else requires admin auth.
        .route("/healthz", get(|| async { Json(json!({"status":"alive","version":env!("CARGO_PKG_VERSION")})) }))
        .route("/api/v1/config", get(config))
        .route("/api/v1/servers", get(servers))
        .route("/api/v1/servers/{name}", get(server).put(put_server).delete(delete_server))
        .route("/api/v1/servers/{name}/check", post(check_server))
        .route("/api/v1/exposure", put(put_exposure))
        .route_layer(middleware::from_fn_with_state(management.clone(), guard))
        .with_state(management)
}
async fn guard(State(state): State<Management>, req: Request, next: Next) -> Response {
    if req.uri().path() == "/healthz" { return next.run(req).await; }
    // No browser cross-origin access. In particular, block DNS rebinding of local management.
    let headers = req.headers();
    let allowed_host = headers.get(header::HOST).and_then(|h| h.to_str().ok())
        .and_then(|v| v.parse::<axum::http::uri::Authority>().ok())
        .is_some_and(|a| matches!(a.host(), "127.0.0.1" | "localhost" | "[::1]" | "::1"));
    if !allowed_host || headers.contains_key(header::ORIGIN) {
        return error(StatusCode::FORBIDDEN,"LOCAL_ONLY","Management API is available to local non-browser clients");
    }
    let Some(token) = &state.token else {
        return error(StatusCode::SERVICE_UNAVAILABLE,"MANAGEMENT_DISABLED","Configure the management token environment variable");
    };
    let provided = headers.get(header::AUTHORIZATION).and_then(|h| h.to_str().ok()).and_then(|h| h.strip_prefix("Bearer "));
    if !provided.is_some_and(|value| constant_time_eq(value.as_bytes(), token.as_bytes())) {
        return error(StatusCode::UNAUTHORIZED,"UNAUTHORIZED","Management bearer token is required");
    }
    next.run(req).await
}
fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() { return false; }
    let mut diff = 0u8;
    for (x,y) in a.iter().zip(b) { diff |= x ^ y; }
    diff == 0
}
fn error(status: StatusCode, code: &str, message: &str) -> Response {
    (status, Json(json!({"error":{"code":code,"message":message}}))).into_response()
}
fn change_response(result: Result<Snapshot,StoreError>) -> Response {
    match result {
        Ok(snapshot) => Json(json!({"revision":snapshot.revision,"applies_to":"new_sessions","reconnect_required":true})).into_response(),
        Err(StoreError::Conflict) => error(StatusCode::CONFLICT,"REVISION_CONFLICT","Reload configuration and retry after review"),
        Err(StoreError::Invalid(e)) => error(StatusCode::BAD_REQUEST,"INVALID_CONFIG",&e),
        Err(StoreError::Io) => error(StatusCode::INTERNAL_SERVER_ERROR,"CONFIG_WRITE_FAILED","Configuration was not changed"),
    }
}
fn revision(headers: &HeaderMap) -> Result<&str,Response> {
    let value = headers.get(header::IF_MATCH).and_then(|h| h.to_str().ok())
        .and_then(|h| h.strip_prefix('"').and_then(|h| h.strip_suffix('"')));
    value.filter(|v| v.len() == 64 && v.bytes().all(|b| b.is_ascii_hexdigit()))
        .ok_or_else(|| error(StatusCode::PRECONDITION_REQUIRED,"REVISION_REQUIRED","Pass the quoted config revision in the If-Match header"))
}
async fn config(State(state): State<Management>) -> Json<Value> {
    let snapshot = state.store.snapshot();
    Json(json!({"revision":snapshot.revision,"config":&*snapshot.config}))
}
async fn servers(State(state): State<Management>) -> Json<Value> {
    let snapshot = state.store.snapshot();
    Json(json!({"revision":snapshot.revision,"servers":snapshot.health.all()}))
}
async fn server(State(state): State<Management>, Path(name): Path<String>) -> Response {
    let snapshot = state.store.snapshot();
    match snapshot.health.get(&name) {
        Some(status) => Json(json!({"revision":snapshot.revision,"server":status})).into_response(),
        None => error(StatusCode::NOT_FOUND,"SERVER_NOT_FOUND","Unknown MCP server"),
    }
}
async fn check_server(State(state): State<Management>, Path(name): Path<String>) -> Response {
    let snapshot = state.store.snapshot();
    let Some(backend) = snapshot.config.servers.iter().find(|s| s.name == name) else {
        return error(StatusCode::NOT_FOUND,"SERVER_NOT_FOUND","Unknown MCP server");
    };
    // Run a real initialize + tools/list. The separate connection is never shared with a test run.
    match snapshot.health.probe(backend,&snapshot.config).await {
        Some(status) => Json(json!({"revision":snapshot.revision,"server":status})).into_response(),
        None => error(StatusCode::NOT_FOUND,"SERVER_NOT_FOUND","Unknown MCP server"),
    }
}
async fn put_server(State(state): State<Management>, Path(name): Path<String>, headers: HeaderMap,
    Json(server): Json<ServerConfig>) -> Response {
    if name != server.name { return error(StatusCode::BAD_REQUEST,"NAME_MISMATCH","URL name must equal body name"); }
    let expected = match revision(&headers) { Ok(r) => r.to_owned(), Err(e) => return e };
    // The local filesystem writes and config checks are moved off the async executor.
    match tokio::task::spawn_blocking(move || state.store.put_server(&expected, server)).await {
        Ok(result) => change_response(result),
        Err(_) => error(StatusCode::INTERNAL_SERVER_ERROR,"CONFIG_WRITE_FAILED","Configuration worker failed"),
    }
}
async fn delete_server(State(state): State<Management>, Path(name): Path<String>, headers: HeaderMap) -> Response {
    let expected = match revision(&headers) { Ok(r) => r.to_owned(), Err(e) => return e };
    if !state.store.snapshot().config.servers.iter().any(|s| s.name == name) {
        return error(StatusCode::NOT_FOUND,"SERVER_NOT_FOUND","Unknown MCP server");
    }
    match tokio::task::spawn_blocking(move || state.store.delete_server(&expected,&name)).await {
        Ok(result) => change_response(result),
        Err(_) => error(StatusCode::INTERNAL_SERVER_ERROR,"CONFIG_WRITE_FAILED","Configuration worker failed"),
    }
}
async fn put_exposure(State(state): State<Management>, headers: HeaderMap, Json(exposure): Json<ExposureConfig>) -> Response {
    let expected = match revision(&headers) { Ok(r) => r.to_owned(), Err(e) => return e };
    match tokio::task::spawn_blocking(move || state.store.put_exposure(&expected,exposure)).await {
        Ok(result) => change_response(result),
        Err(_) => error(StatusCode::INTERNAL_SERVER_ERROR,"CONFIG_WRITE_FAILED","Configuration worker failed"),
    }
}
