use crate::{
    config::{ExposureConfig, ServerConfig},
    health, migration,
    store::{ConfigStore, Snapshot, StoreError},
};
use axum::{
    Json, Router,
    extract::{Path, State, Request, Query},
    http::{HeaderMap, StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post, put},
};
use serde_json::{Value, json};
use serde::Deserialize;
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
        .route("/api/v1/servers/check-all", post(check_all))
        .route("/api/v1/servers/{name}/tools", get(tools))
        .route("/api/v1/servers/{name}/lifecycle/{action}", post(lifecycle))
        .route("/api/v1/events", get(events))
        .route("/api/v1/sessions", get(sessions))
        .route("/api/v1/sessions/{id}/policy", put(session_policy))
        .route("/api/v1/import/preview", post(import_preview))
        .route("/api/v1/import/apply", post(import_apply))
        .route("/api/v1/config/export/{format}", get(export_config))
        .route("/api/v1/policy", put(put_policy))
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
fn change_response(result: Result<Snapshot,StoreError>) -> Response { change_response_with_reconnect(result,false) }
fn change_response_with_reconnect(result: Result<Snapshot,StoreError>, reconnect: bool) -> Response {
    match result {
        Ok(snapshot) => Json(json!({"revision":snapshot.revision,"applies_to":if reconnect {"new_transport_sessions"} else {"live_policy"},"reconnect_required":reconnect})).into_response(),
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
    Json(json!({"revision":snapshot.revision,"servers":snapshot.health.all_for(&snapshot.config)}))
}
async fn server(State(state): State<Management>, Path(name): Path<String>) -> Response {
    let snapshot = state.store.snapshot();
    match snapshot.config.servers.iter().find(|s| s.name == name).and_then(|s| snapshot.health.get_for(s)) {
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
    match health::check_one(&state.store, &snapshot, backend).await {
        Some(status) => Json(json!({"revision":snapshot.revision,"server":status})).into_response(),
        None => error(StatusCode::NOT_FOUND,"SERVER_NOT_FOUND","Unknown MCP server"),
    }
}
async fn put_server(State(state): State<Management>, Path(name): Path<String>, headers: HeaderMap,
    Json(server): Json<ServerConfig>) -> Response {
    if name != server.name { return error(StatusCode::BAD_REQUEST,"NAME_MISMATCH","URL name must equal body name"); }
    let expected = match revision(&headers) { Ok(r) => r.to_owned(), Err(e) => return e };
    let reconnect = !state.store.snapshot().config.servers.iter().any(|s| s.same_connection(&server));
    // The local filesystem writes and config checks are moved off the async executor.
    match tokio::task::spawn_blocking(move || state.store.put_server(&expected, server)).await {
        Ok(result) => change_response_with_reconnect(result,reconnect),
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

#[derive(Deserialize)]
struct Page { offset: Option<usize>, limit: Option<usize>, after: Option<u64> }
async fn tools(State(state): State<Management>, Path(name): Path<String>, Query(page): Query<Page>) -> Response {
    let snapshot = state.store.snapshot();
    let Some(server) = snapshot.config.servers.iter().find(|s| s.name == name) else { return error(StatusCode::NOT_FOUND,"SERVER_NOT_FOUND","Unknown MCP server"); };
    match snapshot.health.tools(server, page.offset.unwrap_or(0), page.limit.unwrap_or(50)) {
        Some(value) => Json(json!({"revision":snapshot.revision,"inventory":value})).into_response(),
        None => error(StatusCode::NOT_FOUND,"SERVER_NOT_FOUND","Unknown MCP server")
    }
}
async fn check_all(State(state): State<Management>) -> Json<Value> {
    let snapshot = state.store.snapshot();
    health::check_all(state.store, snapshot.clone(), false).await;
    Json(json!({"revision":snapshot.revision,"servers":snapshot.health.all_for(&snapshot.config)}))
}
async fn events(State(state): State<Management>, Query(page): Query<Page>) -> Json<Value> {
    Json(json!({"events":state.store.audit.recent(page.after.unwrap_or(0), page.limit.unwrap_or(100)),
        "retention":1024,"persistent":state.store.audit.persistent()}))
}
async fn lifecycle(State(state): State<Management>, Path((name, action)): Path<(String,String)>, headers: HeaderMap) -> Response {
    let expected = match revision(&headers) { Ok(r) => r.to_owned(), Err(e) => return e };
    if !state.store.snapshot().config.servers.iter().any(|s| s.name == name) {
        return error(StatusCode::NOT_FOUND,"SERVER_NOT_FOUND","Unknown MCP server");
    }
    if !matches!(action.as_str(), "start" | "stop" | "restart") { return error(StatusCode::BAD_REQUEST,"INVALID_ACTION","Use start, stop or restart"); }
    let control = state.store.clone();
    let server_name = name.clone();
    let should_probe = action != "stop";
    let result = tokio::task::spawn_blocking(move || {
        let result = match action.as_str() {
            "start" => state.store.set_enabled(&expected,&name,true),
            "stop" => state.store.set_enabled(&expected,&name,false),
            _ => state.store.restart(&expected,&name)
        };
        if result.is_ok() { state.store.audit.record("lifecycle",Some(&name),"ok"); }
        result
    }).await;
    match result {
        Ok(Ok(snapshot)) => {
            let status = if should_probe {
                if let Some(server) = snapshot.config.servers.iter().find(|s| s.name == server_name) {
                    health::check_one(&control,&snapshot,server).await
                } else { None }
            } else { snapshot.health.get(&server_name) };
            Json(json!({"revision":snapshot.revision,"server":status,"reconnect_required":true,"applies_to":"new_sessions"})).into_response()
        }
        Ok(Err(e)) => change_response(Err(e)),
        Err(_) => error(StatusCode::INTERNAL_SERVER_ERROR,"LIFECYCLE_FAILED","Lifecycle worker failed")
    }
}
async fn import_preview(Json(request): Json<migration::ImportRequest>) -> Response {
    match migration::preview(request) {
        Ok(value) => Json(value).into_response(),
        Err(_) => error(StatusCode::BAD_REQUEST,"INVALID_IMPORT","Invalid client configuration or unsupported format")
    }
}
async fn export_config(State(state): State<Management>, Path(format): Path<String>) -> Response {
    let snapshot = state.store.snapshot();
    if snapshot.config.gateway.transport != crate::config::FrontTransport::Http {
        return error(StatusCode::BAD_REQUEST,"HTTP_REQUIRED","This export registers the HTTP gateway; select HTTP frontend");
    }
    match migration::export_gateway(&format,&format!("http://{}/mcp", snapshot.config.gateway.listen),snapshot.config.gateway.data_token_env.as_deref()) {
        Ok(value) => Json(value).into_response(),
        Err(_) => error(StatusCode::BAD_REQUEST,"INVALID_FORMAT","Use vscode, claude or codex")
    }
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Policy {
    exposure: ExposureConfig,
    // Each entry replaces that server's tool allowlist; unspecified servers are unchanged.
    server_tools: std::collections::BTreeMap<String, Vec<String>>,
}
async fn put_policy(State(state): State<Management>,headers: HeaderMap,Json(policy): Json<Policy>) -> Response {
    let expected = match revision(&headers) { Ok(r) => r.to_owned(), Err(e) => return e };
    let result = tokio::task::spawn_blocking(move || state.store.change(&expected, |cfg| {
        cfg.exposure = policy.exposure;
        for (name, allowed) in policy.server_tools {
            let server = cfg.servers.iter_mut().find(|s| s.name == name).ok_or_else(|| anyhow::anyhow!("unknown server in policy"))?;
            server.allow_all_tools = false;
            server.allowed_tools = allowed;
        }
        Ok(())
    })).await;
    match result { Ok(result) => change_response(result), Err(_) => error(StatusCode::INTERNAL_SERVER_ERROR,"CONFIG_WRITE_FAILED","Policy worker failed") }
}

/// Frontend HTTP data plane protection. Independent token; never accepts an admin token by default.
pub async fn data_guard(State(token): State<Option<Arc<str>>>, req: Request, next: Next) -> Response {
    let headers = req.headers();
    let local_host = headers.get(header::HOST).and_then(|h| h.to_str().ok())
        .and_then(|h| h.parse::<axum::http::uri::Authority>().ok())
        .is_some_and(|a| matches!(a.host(), "127.0.0.1" | "localhost" | "[::1]" | "::1"));
    if !local_host || headers.contains_key(header::ORIGIN) {
        return error(StatusCode::FORBIDDEN,"LOCAL_ONLY","Use a local native MCP client");
    }
    if let Some(token) = token {
        let provided = headers.get(header::AUTHORIZATION).and_then(|h| h.to_str().ok()).and_then(|h| h.strip_prefix("Bearer "));
        if !provided.is_some_and(|v| constant_time_eq(v.as_bytes(), token.as_bytes())) {
            return error(StatusCode::UNAUTHORIZED,"MCP_UNAUTHORIZED","Data-plane bearer token is required");
        }
    }
    next.run(req).await
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ImportApply { servers: Vec<ServerConfig> }
async fn import_apply(State(state): State<Management>, headers: HeaderMap, Json(request): Json<ImportApply>) -> Response {
    let expected = match revision(&headers) { Ok(r) => r.to_owned(), Err(e) => return e };
    match tokio::task::spawn_blocking(move || state.store.import_servers(&expected, request.servers)).await {
        Ok(result) => change_response(result),
        Err(_) => error(StatusCode::INTERNAL_SERVER_ERROR,"CONFIG_WRITE_FAILED","Import worker failed"),
    }
}

async fn sessions(State(state): State<Management>) -> Json<Value> {
    let snapshot = state.store.snapshot();
    let mut sessions = state.store.sessions.all();
    // Revocation is immediately visible even before a session makes another request.
    for entry in &mut sessions {
        for (name, status) in &mut entry.backends {
            if !snapshot.config.servers.iter().any(|s| &s.name == name && s.enabled) { *status = "revoked"; }
        }
    }
    Json(json!({"sessions":sessions}))
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SessionPolicyUpdate {
    expected_version: Option<u64>,
    binding: Option<crate::runtime::PhaseBinding>,
    #[serde(default)]
    tools: Vec<String>,
    #[serde(default)]
    resources: Vec<String>,
    #[serde(default)]
    prompts: Vec<String>,
}

fn valid_policy_key(s: &str, maximum: usize) -> bool {
    !s.trim().is_empty() && s.len() <= maximum && !s.chars().any(char::is_control)
}

fn validate_binding(binding: &crate::runtime::PhaseBinding, snapshot: &Snapshot) -> bool {
    if !valid_policy_key(&binding.task_id,128) || !valid_policy_key(&binding.phase,128) || binding.upstreams.len() > 64 {
        return false;
    }
    let active: std::collections::BTreeMap<_,_> = snapshot.config.servers.iter()
        .filter(|s| s.enabled).map(|s| (s.name.as_str(), s)).collect();
    if !binding.upstreams.iter().all(|backend| active.contains_key(backend.as_str())) { return false; }
    let mut pairs = std::collections::BTreeSet::new();
    binding.tool_grants.iter().all(|grant| {
        pairs.insert((grant.backend.as_str(),grant.name.as_str()))
            && binding.upstreams.contains(&grant.backend)
            && valid_policy_key(&grant.name,1024)
            && active.get(grant.backend.as_str()).is_some_and(|backend| backend.permits(&grant.name))
            && grant.required_arguments.len() <= 32
            && grant.required_arguments.keys().all(|key| valid_policy_key(key,128))
    })
}

async fn session_policy(State(state): State<Management>, Path(id): Path<u64>, Json(request): Json<SessionPolicyUpdate>) -> Response {
    use crate::runtime::{PolicyError, SessionPolicy};
    let SessionPolicyUpdate { expected_version, binding, tools, resources, prompts } = request;
    if tools.len() + resources.len() + prompts.len() + binding.as_ref().map_or(0, |b| b.tool_grants.len()) > 5000 {
        return error(StatusCode::BAD_REQUEST,"POLICY_TOO_LARGE","Limit session policy to 5000 entries");
    }
    if let Some(binding) = &binding {
        if !validate_binding(binding,&state.store.snapshot()) {
            return error(StatusCode::BAD_REQUEST,"INVALID_BINDING","Use distinct permitted tools on explicitly assigned enabled backends");
        }
    }
    match state.store.sessions.replace_policy(id, expected_version, SessionPolicy { tools, resources, prompts }, binding) {
        Ok(version) => {
            state.store.audit.record("session_policy_changed",None,"ok");
            state.store.sessions.notify(Some(id));
            Json(json!({"session_id":id,"policy_version":version,"applies_to":"next_request","reconnect_required":false})).into_response()
        }
        Err(PolicyError::NoSession) => error(StatusCode::NOT_FOUND,"SESSION_NOT_FOUND","Unknown or closed gateway session"),
        Err(PolicyError::VersionRequired) => error(StatusCode::PRECONDITION_REQUIRED,"POLICY_VERSION_REQUIRED","Strict phase updates require expected_version from the sessions API"),
        Err(PolicyError::VersionConflict) => error(StatusCode::CONFLICT,"POLICY_VERSION_CONFLICT","Reload session policy and review before retrying"),
        Err(PolicyError::InvalidMode) => error(StatusCode::BAD_REQUEST,"INVALID_POLICY_MODE","Strict sessions require a binding and prohibit tool aliases; compatibility sessions do not accept a binding"),
        Err(PolicyError::TaskConflict) => error(StatusCode::CONFLICT,"SESSION_TASK_CONFLICT","A strict session cannot be reassigned to another task; open a new session"),
    }
}
