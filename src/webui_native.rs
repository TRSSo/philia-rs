//! Built-in native Rust WebUI server fallback when `--native` is requested or `node` is unavailable.

use std::net::SocketAddr;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

use axum::Router;
use axum::extract::{Path as AxumPath, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, Uri, header};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{get, post};
use philia_connect::{RpcEndpoint, constant_time_eq};
use philia_project::{
  ManagerClient, ProjectKind, discover_workspace_plugins, resolve_project_config_file,
  scan_projects,
};
use philia_util::{PhiliaError, Result, new_ulid};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::net::TcpListener;

use crate::runner::{spawn_background_project, stop_background_project, wait_shutdown_signal};

const SESSION_COOKIE_NAME: &str = "philia_webui_token";

/// Configuration for the native WebUI server (`Project/WebUI/config.yml`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NativeWebUiConfig {
  #[serde(default = "default_host")]
  pub host: String,
  #[serde(default = "default_port")]
  pub port: u16,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub token: Option<String>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub static_dir: Option<PathBuf>,
}

fn default_host() -> String {
  "127.0.0.1".to_string()
}

fn default_port() -> u16 {
  2538
}

impl Default for NativeWebUiConfig {
  fn default() -> Self {
    Self {
      host: default_host(),
      port: default_port(),
      token: None,
      static_dir: None,
    }
  }
}

/// Resolve the WebUI config path under `<root>/Project/WebUI/config.yml`
/// with fallback to `<root>/Project/App/WebUI/config.yml`.
pub fn resolve_webui_config_path(root: &Path, explicit: Option<&Path>) -> PathBuf {
  if let Some(p) = explicit {
    return p.to_path_buf();
  }
  let primary = root.join("Project").join("WebUI").join("config.yml");
  if primary.is_file() {
    return primary;
  }
  let fallback = root
    .join("Project")
    .join("App")
    .join("WebUI")
    .join("config.yml");
  if fallback.is_file() {
    return fallback;
  }
  primary
}

/// Load or initialize the native WebUI config file.
pub fn load_or_init_webui_config(path: &Path) -> NativeWebUiConfig {
  if path.is_file()
    && let Ok(raw) = std::fs::read_to_string(path)
    && let Ok(cfg) = serde_yaml_ng::from_str::<NativeWebUiConfig>(&raw)
  {
    return cfg;
  }
  let cfg = NativeWebUiConfig {
    token: Some(new_ulid()),
    ..Default::default()
  };
  if let Some(parent) = path.parent()
    && !parent.as_os_str().is_empty()
  {
    let _ = std::fs::create_dir_all(parent);
  }
  if let Ok(yaml) = serde_yaml_ng::to_string(&cfg) {
    let _ = std::fs::write(path, yaml);
  }
  cfg
}

#[derive(Clone)]
struct NativeWebUiState {
  root: PathBuf,
  token: Option<String>,
  static_dir: Option<PathBuf>,
}

fn project_root_dir(root: &Path) -> PathBuf {
  let nested = root.join("Project");
  if nested.is_dir() {
    nested
  } else {
    root.to_path_buf()
  }
}

fn extract_request_token(headers: &HeaderMap) -> Option<String> {
  if let Some(auth) = headers
    .get(header::AUTHORIZATION)
    .and_then(|v| v.to_str().ok())
  {
    let trimmed = auth.trim();
    let tok = trimmed
      .strip_prefix("Bearer ")
      .or_else(|| trimmed.strip_prefix("bearer "))
      .map(str::trim)
      .unwrap_or(trimmed);
    if !tok.is_empty() {
      return Some(tok.to_string());
    }
  }
  if let Some(cookies) = headers.get(header::COOKIE).and_then(|v| v.to_str().ok()) {
    for part in cookies.split(';') {
      if let Some((k, v)) = part.trim().split_once('=')
        && k.trim() == SESSION_COOKIE_NAME
        && !v.trim().is_empty()
      {
        let raw_val = v.trim();
        return Some(
          percent_decode_query_component(raw_val).unwrap_or_else(|| raw_val.to_string()),
        );
      }
    }
  }
  None
}

fn is_authorized(state: &NativeWebUiState, headers: &HeaderMap) -> bool {
  let Some(expected) = state.token.as_deref().filter(|s| !s.is_empty()) else {
    return true;
  };
  extract_request_token(headers)
    .as_deref()
    .is_some_and(|tok| constant_time_eq(tok, expected))
}

fn unauthorized_response() -> Response {
  (
    StatusCode::UNAUTHORIZED,
    axum::Json(json!({
      "ok": false,
      "error": "Unauthorized",
    })),
  )
    .into_response()
}

fn parse_kind(kind: &str) -> Option<ProjectKind> {
  match kind.trim().to_ascii_lowercase().as_str() {
    "impl" => Some(ProjectKind::Impl),
    "app" => Some(ProjectKind::App),
    _ => None,
  }
}

fn find_project_dir(root: &Path, kind: ProjectKind, name: &str) -> Option<PathBuf> {
  let items = scan_projects(&project_root_dir(root));
  items
    .into_iter()
    .find(|p| p.kind == kind && p.name == name)
    .map(|p| p.path)
}

async fn auth_status(State(state): State<Arc<NativeWebUiState>>, headers: HeaderMap) -> Response {
  let required = state.token.as_deref().is_some_and(|s| !s.is_empty());
  let authenticated = is_authorized(&state, &headers);
  axum::Json(json!({
    "ok": true,
    "mode": "native",
    "required": required,
    "authenticated": authenticated,
  }))
  .into_response()
}

#[derive(Debug, Deserialize)]
struct LoginBody {
  token: String,
}

async fn auth_login(
  State(state): State<Arc<NativeWebUiState>>,
  axum::Json(body): axum::Json<LoginBody>,
) -> Response {
  let Some(expected) = state.token.as_deref().filter(|s| !s.is_empty()) else {
    return axum::Json(json!({
      "ok": true,
      "authenticated": true,
    }))
    .into_response();
  };
  if !constant_time_eq(body.token.trim(), expected) {
    return unauthorized_response();
  }
  let mut resp = axum::Json(json!({
    "ok": true,
    "authenticated": true,
  }))
  .into_response();
  if let Some(cookie) = build_session_cookie(expected) {
    resp.headers_mut().insert(header::SET_COOKIE, cookie);
  }
  resp
}

async fn auth_logout() -> Response {
  let mut resp = axum::Json(json!({
    "ok": true,
    "authenticated": false,
  }))
  .into_response();
  if let Ok(cookie) = HeaderValue::from_str(&format!(
    "{SESSION_COOKIE_NAME}=; Path=/; HttpOnly; Max-Age=0; SameSite=Lax"
  )) {
    resp.headers_mut().insert(header::SET_COOKIE, cookie);
  }
  resp
}

async fn api_overview(State(state): State<Arc<NativeWebUiState>>, headers: HeaderMap) -> Response {
  if !is_authorized(&state, &headers) {
    return unauthorized_response();
  }
  let projects = scan_projects(&project_root_dir(&state.root));
  let plugins = discover_workspace_plugins(&state.root);
  axum::Json(json!({
    "ok": true,
    "mode": "native",
    "version": env!("CARGO_PKG_VERSION"),
    "root": state.root.display().to_string(),
    "projectCount": projects.len(),
    "pluginCount": plugins.len(),
  }))
  .into_response()
}

async fn api_list_projects(
  State(state): State<Arc<NativeWebUiState>>,
  headers: HeaderMap,
) -> Response {
  if !is_authorized(&state, &headers) {
    return unauthorized_response();
  }
  let items = scan_projects(&project_root_dir(&state.root));
  let mut list = Vec::with_capacity(items.len());
  for item in items {
    let running = ManagerClient::is_project_running(&item.path).await;
    list.push(json!({
      "kind": item.kind.dir_name().to_ascii_lowercase(),
      "name": item.name,
      "path": item.path.display().to_string(),
      "running": running,
    }));
  }
  axum::Json(json!({ "ok": true, "projects": list })).into_response()
}

async fn api_project_detail(
  State(state): State<Arc<NativeWebUiState>>,
  AxumPath((kind_str, name)): AxumPath<(String, String)>,
  headers: HeaderMap,
) -> Response {
  if !is_authorized(&state, &headers) {
    return unauthorized_response();
  }
  let Some(kind) = parse_kind(&kind_str) else {
    return (
      StatusCode::BAD_REQUEST,
      axum::Json(json!({ "ok": false, "error": "invalid project kind" })),
    )
      .into_response();
  };
  let Some(dir) = find_project_dir(&state.root, kind, &name) else {
    return (
      StatusCode::NOT_FOUND,
      axum::Json(json!({ "ok": false, "error": "project not found" })),
    )
      .into_response();
  };
  let running = ManagerClient::is_project_running(&dir).await;
  axum::Json(json!({
    "ok": true,
    "kind": kind.dir_name().to_ascii_lowercase(),
    "name": name,
    "path": dir.display().to_string(),
    "running": running,
  }))
  .into_response()
}

async fn api_project_start(
  State(state): State<Arc<NativeWebUiState>>,
  AxumPath((kind_str, name)): AxumPath<(String, String)>,
  headers: HeaderMap,
) -> Response {
  if !is_authorized(&state, &headers) {
    return unauthorized_response();
  }
  let Some(kind) = parse_kind(&kind_str) else {
    return (
      StatusCode::BAD_REQUEST,
      axum::Json(json!({ "ok": false, "error": "invalid project kind" })),
    )
      .into_response();
  };
  let Some(dir) = find_project_dir(&state.root, kind, &name) else {
    return (
      StatusCode::NOT_FOUND,
      axum::Json(json!({ "ok": false, "error": "project not found" })),
    )
      .into_response();
  };
  match spawn_background_project(&dir, Some(&state.root)).await {
    Ok(pid) => axum::Json(json!({ "ok": true, "pid": pid })).into_response(),
    Err(err) => (
      StatusCode::INTERNAL_SERVER_ERROR,
      axum::Json(json!({ "ok": false, "error": err.to_string() })),
    )
      .into_response(),
  }
}

async fn api_project_stop(
  State(state): State<Arc<NativeWebUiState>>,
  AxumPath((kind_str, name)): AxumPath<(String, String)>,
  headers: HeaderMap,
) -> Response {
  if !is_authorized(&state, &headers) {
    return unauthorized_response();
  }
  let Some(kind) = parse_kind(&kind_str) else {
    return (
      StatusCode::BAD_REQUEST,
      axum::Json(json!({ "ok": false, "error": "invalid project kind" })),
    )
      .into_response();
  };
  let Some(dir) = find_project_dir(&state.root, kind, &name) else {
    return (
      StatusCode::NOT_FOUND,
      axum::Json(json!({ "ok": false, "error": "project not found" })),
    )
      .into_response();
  };
  match stop_background_project(&dir).await {
    Ok(()) => axum::Json(json!({ "ok": true })).into_response(),
    Err(err) => (
      StatusCode::INTERNAL_SERVER_ERROR,
      axum::Json(json!({ "ok": false, "error": err.to_string() })),
    )
      .into_response(),
  }
}

async fn api_project_get_config(
  State(state): State<Arc<NativeWebUiState>>,
  AxumPath((kind_str, name)): AxumPath<(String, String)>,
  headers: HeaderMap,
) -> Response {
  if !is_authorized(&state, &headers) {
    return unauthorized_response();
  }
  let Some(kind) = parse_kind(&kind_str) else {
    return (
      StatusCode::BAD_REQUEST,
      axum::Json(json!({ "ok": false, "error": "invalid project kind" })),
    )
      .into_response();
  };
  let Some(dir) = find_project_dir(&state.root, kind, &name) else {
    return (
      StatusCode::NOT_FOUND,
      axum::Json(json!({ "ok": false, "error": "project not found" })),
    )
      .into_response();
  };
  let cfg_path = resolve_project_config_file(&dir).unwrap_or_else(|| dir.join("config.yml"));
  match std::fs::read_to_string(&cfg_path) {
    Ok(raw) => {
      let parsed: Value = serde_yaml_ng::from_str(&raw).unwrap_or(Value::Null);
      axum::Json(json!({
        "ok": true,
        "path": cfg_path.display().to_string(),
        "raw": raw,
        "config": parsed,
      }))
      .into_response()
    }
    Err(e) => (
      StatusCode::NOT_FOUND,
      axum::Json(json!({ "ok": false, "error": e.to_string() })),
    )
      .into_response(),
  }
}

#[derive(Debug, Deserialize)]
struct PutConfigBody {
  raw: String,
}

async fn api_project_put_config(
  State(state): State<Arc<NativeWebUiState>>,
  AxumPath((kind_str, name)): AxumPath<(String, String)>,
  headers: HeaderMap,
  axum::Json(body): axum::Json<PutConfigBody>,
) -> Response {
  if !is_authorized(&state, &headers) {
    return unauthorized_response();
  }
  let Some(kind) = parse_kind(&kind_str) else {
    return (
      StatusCode::BAD_REQUEST,
      axum::Json(json!({ "ok": false, "error": "invalid project kind" })),
    )
      .into_response();
  };
  let Some(dir) = find_project_dir(&state.root, kind, &name) else {
    return (
      StatusCode::NOT_FOUND,
      axum::Json(json!({ "ok": false, "error": "project not found" })),
    )
      .into_response();
  };
  if let Err(err) = serde_yaml_ng::from_str::<Value>(&body.raw) {
    return (
      StatusCode::BAD_REQUEST,
      axum::Json(json!({ "ok": false, "error": format!("invalid YAML: {err}") })),
    )
      .into_response();
  }
  let cfg_path = resolve_project_config_file(&dir).unwrap_or_else(|| dir.join("config.yml"));
  let tmp = cfg_path.with_extension("yml.tmp");
  if let Err(err) = std::fs::write(&tmp, &body.raw).and_then(|()| std::fs::rename(&tmp, &cfg_path))
  {
    return (
      StatusCode::INTERNAL_SERVER_ERROR,
      axum::Json(json!({ "ok": false, "error": err.to_string() })),
    )
      .into_response();
  }
  axum::Json(json!({ "ok": true, "path": cfg_path.display().to_string() })).into_response()
}

async fn proxy_manager_method(
  state: Arc<NativeWebUiState>,
  headers: HeaderMap,
  kind_str: String,
  name: String,
  method: &str,
) -> Response {
  if !is_authorized(&state, &headers) {
    return unauthorized_response();
  }
  let Some(kind) = parse_kind(&kind_str) else {
    return (
      StatusCode::BAD_REQUEST,
      axum::Json(json!({ "ok": false, "error": "invalid project kind" })),
    )
      .into_response();
  };
  let Some(dir) = find_project_dir(&state.root, kind, &name) else {
    return (
      StatusCode::NOT_FOUND,
      axum::Json(json!({ "ok": false, "error": "project not found" })),
    )
      .into_response();
  };
  let client = match ManagerClient::connect(&dir).await {
    Ok(c) => c,
    Err(_) => {
      return axum::Json(json!({ "ok": true, "running": false, "data": Value::Null }))
        .into_response();
    }
  };
  let res = match method {
    "listNotices" => client.list_notice().await.map(|v| json!(v)),
    "getMetrics" => client.get_metrics().await.map(|v| json!(v)),
    "listConnections" => {
      client
        .socket()
        .request_raw("listConnections", Value::Null)
        .await
    }
    "getLogs" => client
      .get_log(philia_project::LoggerLevel::INFO, None, Some(100))
      .await
      .map(|v| json!(v)),
    _ => Err(PhiliaError::msg("unsupported manager method")),
  };
  match res {
    Ok(data) => axum::Json(json!({ "ok": true, "running": true, "data": data })).into_response(),
    Err(err) => (
      StatusCode::INTERNAL_SERVER_ERROR,
      axum::Json(json!({ "ok": false, "error": err.to_string() })),
    )
      .into_response(),
  }
}

async fn api_project_notices(
  State(state): State<Arc<NativeWebUiState>>,
  AxumPath((kind_str, name)): AxumPath<(String, String)>,
  headers: HeaderMap,
) -> Response {
  proxy_manager_method(state, headers, kind_str, name, "listNotices").await
}

async fn api_project_logs(
  State(state): State<Arc<NativeWebUiState>>,
  AxumPath((kind_str, name)): AxumPath<(String, String)>,
  headers: HeaderMap,
) -> Response {
  proxy_manager_method(state, headers, kind_str, name, "getLogs").await
}

async fn api_project_metrics(
  State(state): State<Arc<NativeWebUiState>>,
  AxumPath((kind_str, name)): AxumPath<(String, String)>,
  headers: HeaderMap,
) -> Response {
  proxy_manager_method(state, headers, kind_str, name, "getMetrics").await
}

async fn api_project_connections(
  State(state): State<Arc<NativeWebUiState>>,
  AxumPath((kind_str, name)): AxumPath<(String, String)>,
  headers: HeaderMap,
) -> Response {
  proxy_manager_method(state, headers, kind_str, name, "listConnections").await
}

fn guess_content_type(path: &Path) -> &'static str {
  match path.extension().and_then(|e| e.to_str()).unwrap_or("") {
    "html" | "htm" => "text/html; charset=utf-8",
    "js" | "mjs" => "application/javascript; charset=utf-8",
    "css" => "text/css; charset=utf-8",
    "json" => "application/json; charset=utf-8",
    "svg" => "image/svg+xml",
    "png" => "image/png",
    "ico" => "image/x-icon",
    "woff2" => "font/woff2",
    _ => "application/octet-stream",
  }
}

fn safe_join(base: &Path, req_path: &str) -> Option<PathBuf> {
  let mut out = base.to_path_buf();
  for comp in Path::new(req_path.trim_start_matches('/')).components() {
    match comp {
      Component::Normal(s) => out.push(s),
      Component::CurDir => {}
      _ => return None,
    }
  }
  Some(out)
}

fn decode_hex_nibble(b: u8) -> Option<u8> {
  match b {
    b'0'..=b'9' => Some(b - b'0'),
    b'a'..=b'f' => Some(b - b'a' + 10),
    b'A'..=b'F' => Some(b - b'A' + 10),
    _ => None,
  }
}

fn percent_decode_query_component(input: &str) -> Option<String> {
  let bytes = input.as_bytes();
  let mut out = Vec::with_capacity(bytes.len());
  let mut i = 0;
  while i < bytes.len() {
    match bytes[i] {
      b'+' => {
        out.push(b' ');
        i += 1;
      }
      b'%' if i + 2 < bytes.len() => {
        let hi = decode_hex_nibble(bytes[i + 1])?;
        let lo = decode_hex_nibble(bytes[i + 2])?;
        out.push((hi << 4) | lo);
        i += 3;
      }
      b => {
        out.push(b);
        i += 1;
      }
    }
  }
  String::from_utf8(out).ok()
}

fn extract_query_param(query: &str, key: &str) -> Option<String> {
  for pair in query.split('&') {
    if pair.is_empty() {
      continue;
    }
    let (raw_k, raw_v) = pair.split_once('=').unwrap_or((pair, ""));
    let decoded_k = percent_decode_query_component(raw_k)?;
    if decoded_k == key {
      return percent_decode_query_component(raw_v);
    }
  }
  None
}

fn build_session_cookie(expected_token: &str) -> Option<HeaderValue> {
  let encoded = crate::runner::percent_encode_query_component(expected_token);
  HeaderValue::from_str(&format!(
    "{SESSION_COOKIE_NAME}={encoded}; Path=/; HttpOnly; SameSite=Lax"
  ))
  .ok()
}

async fn serve_static_or_fallback(
  State(state): State<Arc<NativeWebUiState>>,
  uri: Uri,
) -> Response {
  if uri.path() == "/"
    && let Some(query) = uri.query()
    && let Some(url_token) = extract_query_param(query, "token")
    && !url_token.trim().is_empty()
    && let Some(expected) = state.token.as_deref().filter(|s| !s.is_empty())
    && constant_time_eq(url_token.trim(), expected)
  {
    let mut resp = Response::new(axum::body::Body::empty());
    *resp.status_mut() = StatusCode::FOUND;
    resp
      .headers_mut()
      .insert(header::LOCATION, HeaderValue::from_static("/"));
    if let Some(cookie) = build_session_cookie(expected) {
      resp.headers_mut().insert(header::SET_COOKIE, cookie);
    }
    return resp;
  }

  if let Some(ref dist_dir) = state.static_dir
    && dist_dir.is_dir()
  {
    let raw_path = uri.path();
    let candidate = if raw_path == "/" {
      Some(dist_dir.join("index.html"))
    } else {
      safe_join(dist_dir, raw_path)
    };
    if let Some(file_path) = candidate
      && file_path.is_file()
      && let Ok(bytes) = std::fs::read(&file_path)
    {
      let mime = guess_content_type(&file_path);
      return ([(header::CONTENT_TYPE, mime)], bytes).into_response();
    }
    let index = dist_dir.join("index.html");
    if index.is_file()
      && let Ok(bytes) = std::fs::read(&index)
    {
      return ([(header::CONTENT_TYPE, "text/html; charset=utf-8")], bytes).into_response();
    }
  }

  Html(format!(
    r#"<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width,initial-scale=1" />
  <title>philia-rs WebUI (Native)</title>
  <style>
    body {{ font-family: system-ui, -apple-system, sans-serif; max-width: 720px; margin: 3rem auto; padding: 0 1.25rem; color: #1f2937; }}
    h1 {{ margin-bottom: 0.25rem; }}
    code {{ background: #f3f4f6; padding: 0.15rem 0.35rem; border-radius: 4px; }}
    ul {{ line-height: 1.8; }}
  </style>
</head>
<body>
  <h1>philia-rs WebUI (Native Mode)</h1>
  <p>Running built-in Rust HTTP console (no Node.js required).</p>
  <p>Version: <code>{}</code></p>
  <p>Core REST API endpoints:</p>
  <ul>
    <li><code>GET /api/v1/auth/status</code></li>
    <li><code>POST /api/v1/auth/login</code> / <code>POST /api/v1/auth/logout</code></li>
    <li><code>GET /api/v1/overview</code></li>
    <li><code>GET /api/v1/projects</code></li>
    <li><code>GET /api/v1/projects/:kind/:name</code></li>
    <li><code>POST /api/v1/projects/:kind/:name/start</code> / <code>stop</code></li>
    <li><code>GET|PUT /api/v1/projects/:kind/:name/config</code></li>
    <li><code>GET /api/v1/projects/:kind/:name/notices|logs|metrics|connections</code></li>
  </ul>
</body>
</html>"#,
    env!("CARGO_PKG_VERSION")
  ))
  .into_response()
}

/// Build the axum [`Router`] for the native WebUI server.
pub fn build_native_webui_router(
  root: PathBuf,
  token: Option<String>,
  static_dir: Option<PathBuf>,
) -> Router {
  let state = Arc::new(NativeWebUiState {
    root,
    token: token.filter(|s| !s.is_empty()),
    static_dir,
  });

  Router::new()
    .route("/api/v1/auth/status", get(auth_status))
    .route("/api/v1/auth/login", post(auth_login))
    .route("/api/v1/auth/logout", post(auth_logout))
    .route("/api/v1/overview", get(api_overview))
    .route("/api/v1/projects", get(api_list_projects))
    .route("/api/v1/projects/{kind}/{name}", get(api_project_detail))
    .route(
      "/api/v1/projects/{kind}/{name}/start",
      post(api_project_start),
    )
    .route(
      "/api/v1/projects/{kind}/{name}/stop",
      post(api_project_stop),
    )
    .route(
      "/api/v1/projects/{kind}/{name}/config",
      get(api_project_get_config).put(api_project_put_config),
    )
    .route(
      "/api/v1/projects/{kind}/{name}/notices",
      get(api_project_notices),
    )
    .route("/api/v1/projects/{kind}/{name}/logs", get(api_project_logs))
    .route(
      "/api/v1/projects/{kind}/{name}/metrics",
      get(api_project_metrics),
    )
    .route(
      "/api/v1/projects/{kind}/{name}/connections",
      get(api_project_connections),
    )
    .fallback(serve_static_or_fallback)
    .with_state(state)
}

/// Resolve the default static dist directory under `<root>/plugin/Philia-WebUI/dist`.
pub fn resolve_default_static_dir(root: &Path, explicit: Option<&Path>) -> Option<PathBuf> {
  if let Some(p) = explicit {
    return Some(p.to_path_buf());
  }
  let c1 = root.join("plugin").join("Philia-WebUI").join("dist");
  if c1.is_dir() {
    return Some(c1);
  }
  let c2 = root.join("plugins").join("Philia-WebUI").join("dist");
  if c2.is_dir() {
    return Some(c2);
  }
  None
}

/// Start the built-in native WebUI server and wait until shutdown signal.
pub async fn run_native_webui_server(
  root: &Path,
  host: &str,
  port: u16,
  token: Option<String>,
  static_dir: Option<PathBuf>,
) -> Result<()> {
  run_native_webui_server_with_options(root, host, port, token, static_dir, false).await
}

/// Start the built-in native WebUI server, optionally opening the magic login URL in the default browser.
pub async fn run_native_webui_server_with_options(
  root: &Path,
  host: &str,
  port: u16,
  token: Option<String>,
  static_dir: Option<PathBuf>,
  open: bool,
) -> Result<()> {
  let addr = if host.contains(':') && !host.starts_with('[') {
    format!("[{host}]:{port}")
  } else {
    format!("{host}:{port}")
  };
  let listener = TcpListener::bind(&addr)
    .await
    .map_err(|e| PhiliaError::msg(format!("failed to bind native WebUI at {addr}: {e}")))?;
  let bound: SocketAddr = listener
    .local_addr()
    .map_err(|e| PhiliaError::msg(format!("failed to read bound address: {e}")))?;

  let (display_url, login_url) =
    crate::runner::format_webui_urls(&bound.ip().to_string(), bound.port(), token.as_deref());
  let app = build_native_webui_router(root.to_path_buf(), token, static_dir);
  println!("Native WebUI listening at {display_url}");
  if login_url != display_url {
    println!("Native WebUI magic login URL: {login_url}");
  }
  if open && let Err(err) = crate::runner::open_browser(&login_url) {
    eprintln!("warning: {err}");
  }
  axum::serve(listener, app)
    .with_graceful_shutdown(wait_shutdown_signal())
    .await
    .map_err(|e| PhiliaError::msg(format!("native WebUI server error: {e}")))
}

#[cfg(test)]
mod tests {
  use super::*;
  use tokio::io::{AsyncReadExt, AsyncWriteExt};

  async fn raw_http(addr: SocketAddr, req: &str) -> String {
    let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut buf = Vec::new();
    stream.read_to_end(&mut buf).await.unwrap();
    String::from_utf8_lossy(&buf).into_owned()
  }

  #[tokio::test]
  async fn native_webui_auth_and_overview() {
    let root = std::env::temp_dir().join(format!(
      "philia-native-webui-{}",
      std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos()
    ));
    std::fs::create_dir_all(root.join("Project").join("App").join("Demo")).unwrap();

    let app = build_native_webui_router(root.clone(), Some("demo-token".to_string()), None);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
      let _ = axum::serve(listener, app).await;
    });

    // Unauthenticated overview -> 401
    let res = raw_http(
      addr,
      "GET /api/v1/overview HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    )
    .await;
    assert!(res.starts_with("HTTP/1.1 401"), "unexpected: {res}");

    // Auth status
    let res = raw_http(
      addr,
      "GET /api/v1/auth/status HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    )
    .await;
    assert!(res.contains("\"required\":true"), "unexpected: {res}");

    // Authenticated overview
    let res = raw_http(
      addr,
      "GET /api/v1/overview HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer demo-token\r\nConnection: close\r\n\r\n",
    )
    .await;
    assert!(res.starts_with("HTTP/1.1 200"), "unexpected: {res}");
    assert!(res.contains("\"ok\":true"), "unexpected: {res}");

    // Authenticated projects lists Demo
    let res = raw_http(
      addr,
      "GET /api/v1/projects HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer demo-token\r\nConnection: close\r\n\r\n",
    )
    .await;
    assert!(res.contains("Demo"), "unexpected: {res}");

    // Magic login URL exchange: GET /?token=demo-token -> 302 + Set-Cookie
    let res = raw_http(
      addr,
      "GET /?token=demo-token HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    )
    .await;
    assert!(res.starts_with("HTTP/1.1 302"), "unexpected: {res}");
    let res_lower = res.to_ascii_lowercase();
    assert!(res_lower.contains("location: /"), "unexpected: {res}");
    assert!(
      res.contains("philia_webui_token=demo-token; Path=/; HttpOnly; SameSite=Lax"),
      "unexpected: {res}"
    );

    // Cookie sent on subsequent API calls authenticates cleanly
    let res = raw_http(
      addr,
      "GET /api/v1/overview HTTP/1.1\r\nHost: localhost\r\nCookie: philia_webui_token=demo-token\r\nConnection: close\r\n\r\n",
    )
    .await;
    assert!(res.starts_with("HTTP/1.1 200"), "unexpected: {res}");

    // Invalid magic token does not set session cookie
    let res = raw_http(
      addr,
      "GET /?token=wrong-token HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    )
    .await;
    assert!(res.starts_with("HTTP/1.1 200"), "unexpected: {res}");
    assert!(
      !res.to_ascii_lowercase().contains("set-cookie:"),
      "unexpected cookie on invalid token: {res}"
    );

    server.abort();
    let _ = std::fs::remove_dir_all(&root);
  }
}
