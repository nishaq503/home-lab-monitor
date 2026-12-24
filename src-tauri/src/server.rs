use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use serde_json::{Value, json};
use tiny_http::{Header, Method, Request, Response, ResponseBox, Server as HttpServer, StatusCode};

use crate::audit::Surface;
use crate::collector::Poller;
use crate::config::is_loopback;
use crate::download::DownloadRequest;
use crate::hub::{AuthDecision, HubContext, IngestBatch, IngestTick};
use crate::manage::{ManageApi, ManageError};
use crate::secrets::BasicCredential;
use crate::store::{Store, Tick, now_secs};

const SERVER: &str = "home-lab-monitor/0.1";

const AUDIT_FEED_LIMIT: i64 = 50;

const AGENT_FEED_LIMIT: i64 = 200;

const ALERT_FEED_LIMIT: i64 = 50;

const STALE_AFTER_S: f64 = 300.0;

const INDEX_HTML: &[u8] = include_bytes!("../web/index.html");
const APP_JS: &[u8] = include_bytes!("../web/app.js");
const STYLE_CSS: &[u8] = include_bytes!("../web/style.css");

const FLEET_HTML: &[u8] = include_bytes!("../web/fleet.html");
const FLEET_JS: &[u8] = include_bytes!("../web/fleet.js");
const FLEET_CSS: &[u8] = include_bytes!("../web/fleet.css");

const MANAGEMENT_HTML: &[u8] = include_bytes!("../web/management.html");
const MANAGEMENT_JS: &[u8] = include_bytes!("../web/management.js");
const MANAGEMENT_CSS: &[u8] = include_bytes!("../web/management.css");

const WEB_FILES: &[(&str, &[u8])] = &[
    ("index.html", INDEX_HTML),
    ("app.js", APP_JS),
    ("style.css", STYLE_CSS),
    ("fleet.html", FLEET_HTML),
    ("fleet.js", FLEET_JS),
    ("fleet.css", FLEET_CSS),
    ("management.html", MANAGEMENT_HTML),
    ("management.js", MANAGEMENT_JS),
    ("management.css", MANAGEMENT_CSS),
];

#[derive(Debug, thiserror::Error)]
pub enum ServerError {
    #[error("bind {host}:{port}: {source}")]
    Bind {
        host: String,
        port: u16,
        #[source]
        source: Box<dyn std::error::Error + Send + Sync>,
    },
    #[error("non-loopback bind {host}:{port} requires an HTTP Basic credential (#92)")]
    BasicMissing { host: String, port: u16 },
    #[error(transparent)]
    Serve(#[from] std::io::Error),
}

pub struct Server {
    http: HttpServer,
    store: Arc<Store>,
    poller: Arc<Poller>,
    host: String,
    hub: Arc<HubContext>,
    basic: Option<BasicCredential>,
    manage: Option<Arc<ManageApi>>,
}

impl Server {
    pub fn bind(
        host: &str,
        port: u16,
        store: Arc<Store>,
        poller: Arc<Poller>,
        hub: Arc<HubContext>,
        basic: Option<BasicCredential>,
        manage: Option<Arc<ManageApi>>,
    ) -> Result<Self, ServerError> {
        if !is_loopback(host) && basic.is_none() {
            return Err(ServerError::BasicMissing {
                host: host.to_owned(),
                port,
            });
        }
        let http = HttpServer::http((host, port)).map_err(|source| ServerError::Bind {
            host: host.to_owned(),
            port,
            source,
        })?;
        Ok(Self {
            http,
            store,
            poller,
            host: host.to_owned(),
            hub,
            basic,
            manage,
        })
    }

    pub fn local_addr(&self) -> Option<std::net::SocketAddr> {
        self.http.server_addr().to_ip()
    }

    pub fn serve(&self) -> Result<(), ServerError> {
        loop {
            match self.http.recv() {
                Ok(request) => {
                    if let Some(reason) = refusal(&request, &self.host) {
                        let resp = header(error_response(reason, 403), "Server", SERVER);
                        let _ = request.respond(resp);
                        continue;
                    }
                    let url = request.url();
                    let path = url.split_once('?').map_or(url, |(p, _)| p);
                    let m2m = path == "/api/ingest" || path == "/api/export";
                    if request
                        .remote_addr()
                        .is_some_and(|addr| addr.ip().is_loopback())
                        && !m2m
                    {
                        self.hub.presence().note_loopback_fetch();
                    }
                    if let Some(cred) = &self.basic
                        && !m2m
                        && !basic_ok(request_header(&request, "authorization"), cred)
                    {
                        let resp = header(
                            header(
                                error_response("authentication required", 401),
                                "WWW-Authenticate",
                                r#"Basic realm="home-lab-monitor""#,
                            ),
                            "Server",
                            SERVER,
                        );
                        let _ = request.respond(resp);
                        continue;
                    }
                    let store = Arc::clone(&self.store);
                    let poller = Arc::clone(&self.poller);
                    let hub = Arc::clone(&self.hub);
                    let manage = self.manage.clone();
                    std::thread::spawn(move || {
                        handle_request(request, &store, &poller, &hub, &manage)
                    });
                }
                Err(e) => {
                    tracing::error!("server loop stopped: {e}");
                    return Err(ServerError::Serve(e));
                }
            }
        }
    }
}

fn handle_request(
    mut request: Request,
    store: &Store,
    poller: &Poller,
    hub: &HubContext,
    manage: &Option<Arc<ManageApi>>,
) {
    let url = request.url().to_owned();
    let (path, query) = match url.split_once('?') {
        Some((p, q)) => (p, Some(q)),
        None => (url.as_str(), None),
    };
    let response = match *request.method() {
        Method::Get if path == "/api/export" => {
            route_export(store, hub, request_header(&request, "authorization"))
        }
        Method::Get => route_get(path, query, store, poller, hub, manage),
        Method::Post => {
            let mut body = Vec::new();
            let _ = request.as_reader().read_to_end(&mut body);
            if path == "/api/ingest" {
                route_ingest(&body, store, hub, request_header(&request, "authorization"))
            } else if path == "/api/pairing/mint" {
                route_mint(hub)
            } else if path.starts_with("/api/manage/") {
                match manage {
                    Some(manage) => route_manage_post(&body, path, manage),
                    None => not_found(),
                }
            } else {
                route_post(&body, path, store)
            }
        }
        _ => Response::empty(StatusCode(501)).boxed(),
    };
    let response = header(response, "Server", SERVER);
    let _ = request.respond(response);
}

fn refusal(request: &Request, bind_host: &str) -> Option<&'static str> {
    let host = request_header(request, "host").unwrap_or_default();
    if !host_allowed(host, bind_host) {
        return Some("host not allowed");
    }
    if matches!(request.method(), Method::Post) {
        if let Some(origin) = request_header(request, "origin") {
            if !origin_allowed(origin, host) {
                return Some("cross-origin request refused");
            }
        }
    }
    None
}

fn request_header<'a>(request: &'a Request, name: &'static str) -> Option<&'a str> {
    request
        .headers()
        .iter()
        .find(|h| h.field.equiv(name))
        .map(|h| h.value.as_str())
}

fn host_allowed(host_header: &str, bind_host: &str) -> bool {
    if bind_host.eq_ignore_ascii_case("0.0.0.0") || bind_host.eq_ignore_ascii_case("::") {
        return true;
    }
    let name = host_name(host_header);
    is_loopback(name) || name.eq_ignore_ascii_case(bind_host)
}

fn host_name(host: &str) -> &str {
    match host.strip_prefix('[') {
        Some(rest) => rest.split_once(']').map_or(host, |(name, _)| name),
        None => host.split_once(':').map_or(host, |(name, _)| name),
    }
}

fn origin_allowed(origin: &str, host: &str) -> bool {
    origin.split_once("://").is_some_and(|(scheme, authority)| {
        scheme.eq_ignore_ascii_case("http") && authority.eq_ignore_ascii_case(host)
    })
}

fn basic_ok(header: Option<&str>, cred: &BasicCredential) -> bool {
    let Some(decoded) = header.and_then(basic_header) else {
        return false;
    };
    let Some(sep) = decoded.iter().position(|&b| b == b':') else {
        return false;
    };
    let (user, rest) = decoded.split_at(sep);
    let pass = &rest[1..];
    constant_time_eq(user, cred.user().expose().as_bytes())
        & constant_time_eq(pass, cred.pass().expose().as_bytes())
}

fn basic_header(header: &str) -> Option<Vec<u8>> {
    let (scheme, rest) = header.split_once(' ')?;
    if !scheme.eq_ignore_ascii_case("basic") {
        return None;
    }
    base64_decode(rest.trim()).filter(|bytes| !bytes.is_empty())
}

fn base64_decode(input: &str) -> Option<Vec<u8>> {
    let bytes = input.as_bytes();
    if bytes.is_empty() || !bytes.len().is_multiple_of(4) {
        return None;
    }
    let total = bytes.len() / 4;
    let mut out = Vec::with_capacity(total * 3);
    for (i, chunk) in bytes.chunks(4).enumerate() {
        let pad = chunk.iter().filter(|&&b| b == b'=').count();
        if pad > 0
            && (i + 1 != total
                || pad > 2
                || !chunk[..4 - pad].iter().all(|&b| b64_val(b).is_some()))
        {
            return None;
        }
        let mut acc = 0u32;
        for (j, &b) in chunk.iter().enumerate() {
            if b == b'=' {
                break;
            }
            acc |= b64_val(b)? << (18 - 6 * j as u32);
        }
        out.extend(
            [(acc >> 16) as u8, (acc >> 8) as u8, acc as u8]
                .iter()
                .take(3 - pad),
        );
    }
    Some(out)
}

fn b64_val(byte: u8) -> Option<u32> {
    match byte {
        b'A'..=b'Z' => Some((byte - b'A') as u32),
        b'a'..=b'z' => Some((byte - b'a') as u32 + 26),
        b'0'..=b'9' => Some((byte - b'0') as u32 + 52),
        b'+' => Some(62),
        b'/' => Some(63),
        _ => None,
    }
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b) {
        diff |= x ^ y;
    }
    diff == 0
}

fn route_get(
    path: &str,
    query: Option<&str>,
    store: &Store,
    poller: &Poller,
    hub: &HubContext,
    manage: &Option<Arc<ManageApi>>,
) -> ResponseBox {
    if path.starts_with("/api/") {
        return api_get(path, query, store, poller, hub, manage);
    }
    let name = if path == "/" {
        "index.html"
    } else if path == "/fleet" {
        "fleet.html"
    } else if path == "/manage" {
        "management.html"
    } else {
        path.trim_start_matches('/')
    };
    if let Some((_, bytes)) = WEB_FILES.iter().find(|(p, _)| *p == name) {
        return file_response(bytes, content_type(name));
    }
    not_found()
}

fn api_get(
    path: &str,
    query: Option<&str>,
    store: &Store,
    poller: &Poller,
    hub: &HubContext,
    manage: &Option<Arc<ManageApi>>,
) -> ResponseBox {
    match path {
        "/api/snapshot" => finish(snapshot_value(store, poller, hub)),
        "/api/fleet" => finish(fleet_value(store, hub)),
        "/api/agents" => finish(agents_value(query, store)),
        "/api/history" => finish(history_value(query, store)),
        "/api/turns" => finish(turns_value(query, store)),
        "/api/db" => finish(db_value(store)),
        "/api/manage"
        | "/api/manage/events"
        | "/api/manage/config"
        | "/api/manage/config/history" => match manage {
            Some(manage) => route_manage_get(manage, path, query),
            None => not_found(),
        },
        _ => not_found(),
    }
}

fn finish(result: Result<Value, String>) -> ResponseBox {
    match result {
        Ok(value) => json_response(&value, 200),
        Err(message) => error_response(&message, 500),
    }
}

fn snapshot_value(store: &Store, poller: &Poller, hub: &HubContext) -> Result<Value, String> {
    let tick = store
        .engines()
        .first()
        .map(|engine| store.latest_tick(engine))
        .transpose()
        .map_err(|e| e.to_string())?;
    let mut ticks = serde_json::Map::with_capacity(store.engines().len());
    for engine in store.engines() {
        let latest = store.latest_tick(engine).map_err(|e| e.to_string())?;
        ticks.insert(engine.clone(), to_value(latest)?);
    }
    let db = to_value(store.db_info().map_err(|e| e.to_string())?)?;
    let audit = store
        .audit_events(AUDIT_FEED_LIMIT)
        .map_err(|e| e.to_string())?;
    let alerts = poller.alerts_config();
    let ongoing = store.ongoing_alerts().map_err(|e| e.to_string())?;
    let recent = store
        .recent_alerts(ALERT_FEED_LIMIT)
        .map_err(|e| e.to_string())?;
    let pairing: Vec<Value> = hub
        .registry()
        .records()
        .map_err(|e| e.to_string())?
        .into_iter()
        .map(|r| json!({ "token": r.token.expose(), "node": r.node }))
        .collect();
    Ok(json!({
        "now": now_secs(),
        "monitor": poller.snapshot(),
        "tick": to_value(tick)?,
        "ticks": ticks,
        "db": db,
        "audit": to_value(audit)?,
        "alerts": json!({
            "thresholds": alerts.thresholds_value(),
            "rules": alerts.rules_value(),
            "ongoing": to_value(ongoing)?,
            "recent": to_value(recent)?,
        }),
        "pairing": pairing,
    }))
}

fn history_value(query: Option<&str>, store: &Store) -> Result<Value, String> {
    let raw = query_param(query, "window").unwrap_or("3600");
    let window: f64 = raw
        .parse()
        .map_err(|_| format!("could not convert string to float: '{raw}'"))?;
    let window = if window <= 0.0 { None } else { Some(window) };
    let engine = query_param(query, "engine")
        .unwrap_or_else(|| store.engines().first().map_or("", String::as_str));
    let hist = match query_param(query, "node") {
        Some(node) => store.history_for(node, engine, window, 600),
        None => store.history(engine, window, 600),
    };
    to_value(hist.map_err(|e| e.to_string())?)
}

fn fleet_value(store: &Store, hub: &HubContext) -> Result<Value, String> {
    #[derive(Default)]
    struct FleetNode {
        engines: BTreeSet<String>,
        ticks: serde_json::Map<String, Value>,
        last_ts: Option<f64>,
    }
    let now = now_secs();
    let mut nodes: BTreeMap<String, FleetNode> = BTreeMap::new();
    for (node, engine, tick) in store.fleet_latest().map_err(|e| e.to_string())? {
        let entry = nodes.entry(node).or_default();
        entry.engines.insert(engine.clone());
        entry.ticks.insert(engine, to_value(&tick)?);
        entry.last_ts = Some(entry.last_ts.map_or(tick.ts, |prev| prev.max(tick.ts)));
    }
    let own = store.node_name().to_owned();
    if !store.engines().is_empty() || nodes.contains_key(&own) {
        let entry = nodes.entry(own.clone()).or_default();
        for engine in store.engines() {
            entry.engines.insert(engine.clone());
            entry.ticks.entry(engine.clone()).or_insert(Value::Null);
        }
        if !hub.presence().is_detected() {
            nodes.remove(&own);
        }
    }
    let nodes: Vec<Value> = nodes
        .into_iter()
        .map(|(name, row)| {
            let online = row.last_ts.is_some_and(|ts| ts >= now - STALE_AFTER_S);
            json!({
                "node": name,
                "hub": name == store.node_name(),
                "online": online,
                "last_ts": row.last_ts,
                "engines": row.engines,
                "ticks": row.ticks,
            })
        })
        .collect();
    Ok(json!({
        "now": now,
        "stale_after_s": STALE_AFTER_S,
        "nodes": nodes,
    }))
}

fn agents_value(query: Option<&str>, store: &Store) -> Result<Value, String> {
    let node = query_param(query, "node").unwrap_or(store.node_name());
    let rows = store
        .agent_rows(&node, AGENT_FEED_LIMIT)
        .map_err(|e| e.to_string())?;
    Ok(json!({ "node": node, "rows": to_value(rows)? }))
}

fn turns_value(query: Option<&str>, store: &Store) -> Result<Value, String> {
    let raw = query_param(query, "limit").unwrap_or("100");
    let limit: i64 = raw
        .parse()
        .map_err(|_| format!("invalid literal for int() with base 10: '{raw}'"))?;
    let turns = to_value(
        store
            .turns(limit.clamp(1, 500))
            .map_err(|e| e.to_string())?,
    )?;
    Ok(json!({ "turns": turns }))
}

fn db_value(store: &Store) -> Result<Value, String> {
    to_value(store.db_info().map_err(|e| e.to_string())?)
}

fn query_param<'a>(query: Option<&'a str>, key: &str) -> Option<&'a str> {
    let query = query?;
    query
        .split('&')
        .filter_map(|pair| pair.split_once('='))
        .find(|(k, _)| *k == key)
        .map(|(_, v)| v)
        .filter(|v| !v.is_empty())
}

fn to_value<T: serde::Serialize>(value: T) -> Result<Value, String> {
    serde_json::to_value(value).map_err(|e| e.to_string())
}

fn json_response(value: &Value, status: u16) -> ResponseBox {
    let resp = Response::from_string(value.to_string())
        .with_status_code(StatusCode(status))
        .boxed();
    header(resp, "Content-Type", "application/json; charset=utf-8")
}

fn route_post(body: &[u8], path: &str, store: &Store) -> ResponseBox {
    let before: f64 = match serde_json::from_slice::<PruneBody>(body) {
        Ok(PruneBody { before }) => before,
        Err(e) => return error_response(&e.to_string(), 400),
    };
    let result: Result<Value, String> = match path {
        "/api/prune/estimate" => store
            .prune_estimate(before)
            .map_err(|e| e.to_string())
            .and_then(to_value),
        "/api/prune" => store
            .prune(before)
            .map_err(|e| e.to_string())
            .and_then(to_value),
        _ => return not_found(),
    };
    match result {
        Ok(value) => json_response(&value, 200),
        Err(message) => error_response(&message, 400),
    }
}

#[derive(serde::Deserialize)]
struct PruneBody {
    before: f64,
}

fn route_manage_get(manage: &ManageApi, path: &str, query: Option<&str>) -> ResponseBox {
    let outcome: Result<Value, ManageError> = match path {
        "/api/manage" => match query_param(query, "node") {
            Some(node) => manage.drill_down(node),
            None => Err(ManageError::MissingArg("node")),
        },
        "/api/manage/events" => manage.events(),
        "/api/manage/config" => match (query_param(query, "node"), query_param(query, "engine")) {
            (Some(node), Some(engine)) => manage.config_read(node, engine),
            _ => Err(ManageError::MissingArg("node")),
        },
        "/api/manage/config/history" => match query_param(query, "node") {
            Some(node) => manage.config_history(node, query_param(query, "engine")),
            None => Err(ManageError::MissingArg("node")),
        },
        _ => unreachable!("dispatched path is a management GET route"),
    };
    match outcome {
        Ok(value) => json_response(&value, 200),
        Err(error) => error_response(&error.to_string(), manage_error_status(&error, false)),
    }
}

fn route_manage_post(body: &[u8], path: &str, manage: &ManageApi) -> ResponseBox {
    let parsed: Value = match serde_json::from_slice(body) {
        Ok(value) => value,
        Err(error) => return error_response(&error.to_string(), 400),
    };
    let str_field = |key: &str| {
        parsed
            .get(key)
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned()
    };
    let outcome: Result<Value, ManageError> = match path {
        "/api/manage/action" => manage.action(&str_field("node"), &str_field("verb"), &parsed),
        "/api/manage/config" => {
            let expected = parsed.get("expected_hash").and_then(Value::as_str);
            manage.config_apply(
                &str_field("node"),
                &str_field("engine"),
                &str_field("content"),
                expected,
            )
        }
        "/api/manage/config/rollback" => {
            manage.config_rollback(&str_field("node"), &str_field("commit_sha"))
        }
        "/api/manage/download" => {
            let node = str_field("node");
            let source = str_field("source");
            let model = str_field("model");
            if node.is_empty() || source.is_empty() || model.is_empty() {
                Err(ManageError::MissingArg("node/source/model"))
            } else {
                manage.download(
                    &node,
                    &DownloadRequest {
                        source,
                        model,
                        engine: parsed
                            .get("engine")
                            .and_then(Value::as_str)
                            .map(str::to_owned),
                        size_bytes: parsed.get("size_bytes").and_then(Value::as_u64),
                    },
                )
            }
        }
        _ => unreachable!("dispatched path is a management POST route"),
    };
    match outcome {
        Ok(value) => json_response(&value, 200),
        Err(error) => error_response(&error.to_string(), manage_error_status(&error, true)),
    }
}

fn manage_error_status(error: &ManageError, post: bool) -> u16 {
    match error {
        ManageError::NoTarget { .. }
        | ManageError::VerbNotAllowed(_)
        | ManageError::MissingArg(_)
        | ManageError::RepoNotConfigured
        | ManageError::NotBox { .. } => 400,
        _ if post => 400,
        _ => 500,
    }
}

fn route_ingest(body: &[u8], store: &Store, hub: &HubContext, auth: Option<&str>) -> ResponseBox {
    let token = match auth.and_then(bearer_token) {
        Some(token) => token,
        None => return error_response("ingest: bearer token required", 401),
    };
    let batch: IngestBatch = match serde_json::from_slice(body) {
        Ok(batch) => batch,
        Err(e) => return error_response(&format!("ingest batch: {e}"), 400),
    };
    if batch.node.trim().is_empty() {
        return error_response("ingest batch: node is empty", 400);
    }
    for ingest in &batch.ticks {
        if ingest.engine.trim().is_empty() {
            return error_response("ingest batch: tick engine is empty", 400);
        }
        if !ingest.tick.ts.is_finite() || ingest.tick.ts <= 0.0 {
            return error_response("ingest batch: tick ts must be positive and finite", 400);
        }
    }
    for row in &batch.audit {
        if row.surface != Surface::Agent.wire() {
            return error_response("ingest batch: audit row surface must be agent", 400);
        }
        if row.node != batch.node {
            return error_response("ingest batch: audit row node must be the pushing Node", 400);
        }
        if !row.ts.is_finite() || row.ts <= 0.0 {
            return error_response("ingest batch: audit ts must be positive and finite", 400);
        }
    }
    match hub.registry().authenticate(token, &batch.node) {
        Ok(AuthDecision::Accepted | AuthDecision::Pinned) => {}
        Ok(AuthDecision::UnknownToken) => {
            return error_response("ingest: unknown token", 401);
        }
        Ok(AuthDecision::Mismatch) => {
            return error_response("ingest: token is pinned to another Node", 403);
        }
        Err(e) => return error_response(&format!("ingest: pairing registry: {e}"), 500),
    }
    let mut grouped: BTreeMap<&str, Vec<Tick>> = BTreeMap::new();
    for ingest in &batch.ticks {
        grouped
            .entry(ingest.engine.as_str())
            .or_default()
            .push(ingest.tick.clone());
    }
    for (engine, ticks) in &grouped {
        if let Err(e) = store.ingest_ticks(&batch.node, engine, ticks) {
            return error_response(&format!("ingest merge: {e}"), 400);
        }
    }
    if let Err(e) = store.ingest_audit(&batch.audit) {
        return error_response(&format!("ingest merge: {e}"), 400);
    }
    json_response(&json!({ "flush_interval_s": hub.directive_s() }), 200)
}

fn bearer_token(header: &str) -> Option<&str> {
    let (scheme, token) = header.split_once(' ')?;
    if !scheme.eq_ignore_ascii_case("bearer") {
        return None;
    }
    let token = token.trim();
    if token.is_empty() { None } else { Some(token) }
}

fn route_mint(hub: &HubContext) -> ResponseBox {
    match hub.registry().mint() {
        Ok(token) => json_response(&json!({ "token": token.expose() }), 200),
        Err(e) => error_response(&format!("pairing mint: {e}"), 500),
    }
}

fn route_export(store: &Store, hub: &HubContext, auth: Option<&str>) -> ResponseBox {
    let token = match auth.and_then(bearer_token) {
        Some(token) => token,
        None => return error_response("export: bearer token required", 401),
    };
    match hub.registry().contains(token) {
        Ok(true) => {}
        Ok(false) => return error_response("export: unknown token", 401),
        Err(e) => return error_response(&format!("export: pairing registry: {e}"), 500),
    }
    let rows = match store.export_ticks() {
        Ok(rows) => rows,
        Err(e) => return error_response(&format!("export: {e}"), 500),
    };
    let mut grouped: BTreeMap<(String, String), Vec<Tick>> = BTreeMap::new();
    for (node, engine, tick) in rows {
        grouped.entry((node, engine)).or_default().push(tick);
    }
    let audit = match store.export_audit() {
        Ok(rows) => rows,
        Err(e) => return error_response(&format!("export: {e}"), 500),
    };
    let batches: Vec<IngestBatch> = grouped
        .into_iter()
        .map(|((node, engine), ticks)| IngestBatch {
            node,
            ticks: ticks
                .into_iter()
                .map(|tick| IngestTick {
                    engine: engine.clone(),
                    tick,
                })
                .collect(),
            audit: Vec::new(),
        })
        .collect();
    json_response(&json!({ "batches": batches, "audit": audit }), 200)
}

fn content_type(path: &str) -> &'static str {
    match std::path::Path::new(path)
        .extension()
        .and_then(|e| e.to_str())
    {
        Some("html") => "text/html; charset=utf-8",
        Some("css") => "text/css; charset=utf-8",
        Some("js") => "text/javascript; charset=utf-8",
        Some("svg") => "image/svg+xml",
        Some("json") => "application/json",
        Some("png") => "image/png",
        Some("ico") => "image/x-icon",
        _ => "application/octet-stream",
    }
}

fn file_response(bytes: &'static [u8], ctype: &'static str) -> ResponseBox {
    let resp = Response::from_data(bytes.to_vec())
        .with_chunked_threshold(usize::MAX)
        .boxed();
    let resp = header(resp, "Content-Type", ctype);
    header(resp, "Cache-Control", "no-store")
}

fn error_response(message: &str, status: u16) -> ResponseBox {
    let body = json!({"error": message}).to_string();
    let resp = Response::from_string(body)
        .with_status_code(StatusCode(status))
        .boxed();
    header(resp, "Content-Type", "application/json; charset=utf-8")
}

fn not_found() -> ResponseBox {
    error_response("not found", 404)
}

fn header(resp: ResponseBox, name: &'static str, value: &'static str) -> ResponseBox {
    if let Ok(h) = Header::from_bytes(name, value) {
        return resp.with_header(h);
    }
    tracing::error!("header {name} rejected; serving without it");
    resp
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::{AuditRow, Tick, Turn};
    use std::io::{Read, Write};
    use std::net::TcpStream;

    struct Fixture {
        port: u16,
        store: Arc<Store>,
        hub: Arc<HubContext>,
        token: String,
        basic: Option<BasicCredential>,
        _dir: tempfile::TempDir,
    }

    fn fixture() -> Fixture {
        fixture_with(&["basalt"])
    }

    fn fixture_with(engines: &[&str]) -> Fixture {
        let dir = tempfile::TempDir::new().expect("tempdir");
        let store = Arc::new(
            Store::open(&dir.path().join("monitor.db"), "test-node", engines).expect("open store"),
        );
        let poller = Arc::new(Poller::new(
            vec![crate::collector::create("basalt", "http://127.0.0.1:9", 3.0).expect("collector")],
            Arc::clone(&store),
            1.0,
            crate::rules::AlertsConfig::with_defaults(),
            None,
        ));
        let registry = crate::hub::TokenRegistry::open(dir.path().join("pairing.json"));
        let hub = Arc::new(HubContext::new(30.0, registry));
        let token = hub.registry().mint().expect("mint").expose().to_owned();
        let manage = Arc::new(ManageApi::open(Arc::clone(&store), dir.path(), None, None));
        let server = Server::bind(
            "127.0.0.1",
            0,
            store.clone(),
            poller,
            Arc::clone(&hub),
            None,
            Some(manage),
        )
        .expect("bind");
        let port = server.local_addr().expect("local addr").port();
        std::thread::spawn(move || {
            let _ = server.serve();
        });
        Fixture {
            port,
            store,
            hub,
            token,
            basic: None,
            _dir: dir,
        }
    }

    fn fixture_exposed() -> Fixture {
        let dir = tempfile::TempDir::new().expect("tempdir");
        let store = Arc::new(
            Store::open(&dir.path().join("monitor.db"), "test-node", &["basalt"])
                .expect("open store"),
        );
        let poller = Arc::new(Poller::new(
            vec![crate::collector::create("basalt", "http://127.0.0.1:9", 3.0).expect("collector")],
            Arc::clone(&store),
            1.0,
            crate::rules::AlertsConfig::with_defaults(),
            None,
        ));
        let registry = crate::hub::TokenRegistry::open(dir.path().join("pairing.json"));
        let hub = Arc::new(HubContext::new(30.0, registry));
        let token = hub.registry().mint().expect("mint").expose().to_owned();
        let manage = Arc::new(ManageApi::open(Arc::clone(&store), dir.path(), None, None));
        let basic = Some(
            crate::secrets::HubSecrets::open(dir.path())
                .basic_auth_or_generate()
                .expect("credential"),
        );
        let server = Server::bind(
            "0.0.0.0",
            0,
            store.clone(),
            poller,
            Arc::clone(&hub),
            basic.clone(),
            Some(manage),
        )
        .expect("bind");
        let port = server.local_addr().expect("local addr").port();
        std::thread::spawn(move || {
            let _ = server.serve();
        });
        Fixture {
            port,
            store,
            hub,
            token,
            basic,
            _dir: dir,
        }
    }

    fn exchange(port: u16, raw: &str) -> (u16, Vec<(String, String)>, Vec<u8>) {
        let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("connect");
        stream.write_all(raw.as_bytes()).expect("write");
        let mut buf = Vec::new();
        stream.read_to_end(&mut buf).expect("read");
        let cut = buf
            .windows(4)
            .position(|w| w == b"\r\n\r\n")
            .expect("header terminator");
        let head = String::from_utf8_lossy(&buf[..cut]).into_owned();
        let body = buf[cut + 4..].to_vec();
        let mut lines = head.lines();
        let status = lines
            .next()
            .and_then(|line| line.split_whitespace().nth(1))
            .and_then(|code| code.parse().ok())
            .expect("status code");
        let headers = lines
            .filter_map(|line| line.split_once(':'))
            .map(|(k, v)| (k.trim().to_ascii_lowercase(), v.trim().to_ascii_lowercase()))
            .collect();
        (status, headers, body)
    }

    fn get(port: u16, path: &str) -> (u16, Vec<(String, String)>, Vec<u8>) {
        exchange(
            port,
            &format!("GET {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n"),
        )
    }

    fn post(port: u16, path: &str, body: &str) -> (u16, Vec<(String, String)>, Vec<u8>) {
        exchange(
            port,
            &format!(
                "POST {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            ),
        )
    }

    fn post_ingest(
        port: u16,
        body: &str,
        token: Option<&str>,
    ) -> (u16, Vec<(String, String)>, Vec<u8>) {
        let auth = token
            .map(|t| format!("\r\nAuthorization: Bearer {t}"))
            .unwrap_or_default();
        exchange(
            port,
            &format!(
                "POST /api/ingest HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Type: application/json{auth}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            ),
        )
    }

    fn header_of<'a>(headers: &'a [(String, String)], name: &str) -> Option<&'a str> {
        headers
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.as_str())
    }

    fn basic_header_value(user: &str, pass: &str) -> String {
        const ALPHABET: &[u8; 64] =
            b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        let bytes = format!("{user}:{pass}").into_bytes();
        let mut out = String::new();
        for chunk in bytes.chunks(3) {
            let acc = ((chunk[0] as u32) << 16)
                | chunk.get(1).map_or(0, |&b| (b as u32) << 8)
                | chunk.get(2).map_or(0, |&b| b as u32);
            for i in 0..4 {
                out.push(ALPHABET[((acc >> (18 - 6 * i)) & 0x3F) as usize] as char);
            }
        }
        match bytes.len() % 3 {
            1 => out.truncate(out.len() - 2),
            2 => out.truncate(out.len() - 1),
            _ => {}
        }
        out.push_str(&"=".repeat((3 - bytes.len() % 3) % 3));
        out
    }

    fn get_with_auth(port: u16, user: &str, pass: &str) -> (u16, Vec<(String, String)>, Vec<u8>) {
        exchange(
            port,
            &format!(
                "GET / HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Basic {}\r\nConnection: close\r\n\r\n",
                basic_header_value(user, pass)
            ),
        )
    }

    fn get_export(port: u16, token: Option<&str>) -> (u16, Vec<(String, String)>, Vec<u8>) {
        let auth = token
            .map(|t| format!("\r\nAuthorization: Bearer {t}"))
            .unwrap_or_default();
        exchange(
            port,
            &format!(
                "GET /api/export HTTP/1.1\r\nHost: 127.0.0.1{auth}\r\nConnection: close\r\n\r\n"
            ),
        )
    }

    #[test]
    fn exposed_bind_demands_basic_on_every_surface() {
        let f = fixture_exposed();
        let cred = f
            .basic
            .clone()
            .expect("exposed fixture carries a credential");
        let (status, headers, _) = get(f.port, "/");
        assert_eq!(status, 401);
        assert_eq!(
            header_of(&headers, "www-authenticate"),
            Some(r#"basic realm="home-lab-monitor""#)
        );
        let (status, _, body) = get_with_auth(f.port, cred.user().expose(), cred.pass().expose());
        assert_eq!(status, 200);
        assert!(!body.is_empty());
        let (status, _, _) = get_with_auth(f.port, cred.user().expose(), "wrong");
        assert_eq!(status, 401);
        let (status, _, _) = exchange(
            f.port,
            "GET / HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Basic !!!\r\nConnection: close\r\n\r\n",
        );
        assert_eq!(status, 401);
    }

    #[test]
    fn ingest_keeps_its_bearer_contract_under_basic() {
        let f = fixture_exposed();
        let (status, _, resp) = post_ingest(f.port, &ingest_body(100.0), Some(&f.token));
        assert_eq!(status, 200);
        assert_eq!(directive_of(&resp), Some(30.0));
    }

    #[test]
    fn the_export_route_is_token_gated_and_serves_the_gap() {
        let f = fixture();
        f.store
            .ingest_ticks(
                "gpu-box",
                "basalt",
                &[Tick {
                    ts: 100.0,
                    ..Tick::default()
                }],
            )
            .expect("ingest");
        f.store
            .record_tick(
                "basalt",
                &Tick {
                    ts: 200.0,
                    ..Tick::default()
                },
            )
            .expect("record");
        f.store
            .record_audit(&crate::store::AuditRow {
                detail: None,
                ts: 300.0,
                surface: "agent".to_owned(),
                verb: Some("message".to_owned()),
                node: "gpu-box".to_owned(),
                target: Some("webapp".to_owned()),
                result: "rejected".to_owned(),
            })
            .expect("record");
        assert_eq!(get_export(f.port, None).0, 401);
        assert_eq!(get_export(f.port, Some("nope")).0, 401);
        let (status, _, body) = get_export(f.port, Some(&f.token));
        assert_eq!(status, 200);
        let payload: crate::hub::ExportPayload = serde_json::from_slice(&body).expect("payload");
        assert_eq!(payload.batches.len(), 1);
        assert_eq!(payload.batches[0].node, "gpu-box");
        assert_eq!(payload.batches[0].ticks[0].tick.ts, 100.0);
        assert_eq!(payload.audit.len(), 1);
        assert_eq!(payload.audit[0].verb.as_deref(), Some("message"));
        let exposed = fixture_exposed();
        assert_eq!(get_export(exposed.port, Some(&exposed.token)).0, 200);
    }

    #[test]
    fn host_and_origin_gates_still_apply_under_basic() {
        let f = fixture_exposed();
        let cred = f.basic.clone().expect("credential");
        let auth = basic_header_value(cred.user().expose(), cred.pass().expose());
        let (status, _, _) = exchange(
            f.port,
            "POST /api/prune HTTP/1.1\r\nHost: 127.0.0.1\r\nOrigin: http://evil.example\r\nContent-Type: application/json\r\nContent-Length: 15\r\nConnection: close\r\n\r\n{\"before\": 1.0}",
        );
        assert_eq!(status, 403);
        let (status, _, _) = exchange(
            f.port,
            &format!(
                "POST /api/prune HTTP/1.1\r\nHost: 127.0.0.1\r\nOrigin: http://evil.example\r\nAuthorization: Basic {auth}\r\nContent-Type: application/json\r\nContent-Length: 15\r\nConnection: close\r\n\r\n{{\"before\": 1.0}}"
            ),
        );
        assert_eq!(status, 403);
        let (status, _, _) = exchange(
            f.port,
            "GET / HTTP/1.1\r\nHost: evil.example\r\nConnection: close\r\n\r\n",
        );
        assert_eq!(status, 401);
        let (status, _, _) = exchange(
            f.port,
            &format!(
                "GET / HTTP/1.1\r\nHost: evil.example\r\nAuthorization: Basic {auth}\r\nConnection: close\r\n\r\n"
            ),
        );
        assert_eq!(status, 200);
    }

    #[test]
    fn base64_decode_accepts_canonical_shapes_and_refuses_garbage() {
        assert_eq!(
            base64_decode("YWRtaW46c2VjcmV0").as_deref(),
            Some(b"admin:secret".as_slice())
        );
        assert_eq!(base64_decode("YWJj").as_deref(), Some(b"abc".as_slice()));
        assert_eq!(base64_decode("YWI=").as_deref(), Some(b"ab".as_slice()));
        assert_eq!(base64_decode("YQ==").as_deref(), Some(b"a".as_slice()));
        assert_eq!(base64_decode(""), None);
        assert_eq!(base64_decode("YYY"), None);
        assert_eq!(base64_decode("!!!!"), None);
        assert_eq!(base64_decode("=YAI"), None);
        assert_eq!(base64_decode("AB=D"), None);
        assert_eq!(base64_decode("YWRtaW46 c2VjcmV0"), None);
    }

    #[test]
    fn root_serves_the_frozen_index() {
        let f = fixture();
        let (status, headers, body) = get(f.port, "/");
        assert_eq!(status, 200);
        assert_eq!(
            header_of(&headers, "content-type"),
            Some("text/html; charset=utf-8")
        );
        assert_eq!(header_of(&headers, "cache-control"), Some("no-store"));
        assert_eq!(header_of(&headers, "server"), Some("home-lab-monitor/0.1"));
        let on_disk = std::fs::read("web/index.html").expect("asset");
        assert_eq!(body, on_disk);
    }

    #[test]
    fn assets_serve_with_their_content_types() {
        let f = fixture();
        for (path, ctype, file) in [
            ("/app.js", "text/javascript; charset=utf-8", "app.js"),
            ("/style.css", "text/css; charset=utf-8", "style.css"),
            ("/index.html", "text/html; charset=utf-8", "index.html"),
        ] {
            let (status, headers, body) = get(f.port, path);
            assert_eq!(status, 200, "{path}");
            assert_eq!(header_of(&headers, "content-type"), Some(ctype), "{path}");
            assert_eq!(
                header_of(&headers, "cache-control"),
                Some("no-store"),
                "{path}"
            );
            let on_disk = std::fs::read(format!("web/{file}")).expect("asset");
            assert_eq!(body, on_disk, "{path}");
        }
    }

    #[test]
    fn unknown_paths_are_404_json() {
        let f = fixture();
        for path in ["/nope.html", "/api", "/app.js/", "/index.html/"] {
            let (status, headers, body) = get(f.port, path);
            assert_eq!(status, 404, "{path}");
            assert_eq!(
                header_of(&headers, "content-type"),
                Some("application/json; charset=utf-8"),
                "{path}"
            );
            assert_eq!(body, br#"{"error":"not found"}"#, "{path}");
        }
    }

    #[test]
    fn traversal_cannot_escape_the_asset_set() {
        let f = fixture();
        for path in [
            "/../README.md",
            "/..%2f..%2fetc%2fpasswd",
            "/%2e%2e/%2e%2e/etc/passwd",
            "/style.css/../../../etc/passwd",
        ] {
            let (status, _, body) = get(f.port, path);
            assert_eq!(status, 404, "{path}");
            assert_eq!(body, br#"{"error":"not found"}"#, "{path}");
        }
    }
    fn seed(store: &Store) {
        let base = now_secs();
        for i in 0..3 {
            store
                .record_tick(
                    "basalt",
                    &Tick {
                        ts: base - f64::from(i),
                        prefill_tok_s: Some(2.0),
                        decode_tok_s: Some(4.0),
                        ..Tick::default()
                    },
                )
                .expect("record tick");
        }
        for i in 0..3 {
            store
                .upsert_turns(&[Turn {
                    id: format!("t{i}"),
                    started_at: Some(base - f64::from(i)),
                    state: Some("done".to_string()),
                    ..Turn::default()
                }])
                .expect("upsert turns");
        }
    }

    #[test]
    fn snapshot_route_reports_liveness_tick_and_db() {
        let f = fixture();
        let (status, _, body) = get(f.port, "/api/snapshot");
        assert_eq!(status, 200);
        let v: Value = serde_json::from_slice(&body).expect("json");
        assert!(v["now"].as_f64().is_some());
        assert_eq!(v["monitor"]["up"], json!(false));
        assert_eq!(v["monitor"]["model"], Value::Null);
        assert_eq!(v["tick"], Value::Null);
        assert_eq!(v["ticks"], json!({ "basalt": null }));
        assert_eq!(v["db"]["ticks"], json!(0));

        seed(&f.store);
        let (_, _, body) = get(f.port, "/api/snapshot");
        let v: Value = serde_json::from_slice(&body).expect("json");
        assert_eq!(v["tick"]["prefill_tok_s"], json!(2.0));
        assert_eq!(v["db"]["ticks"], json!(3));
        assert_eq!(v["db"]["turns"], json!(3));
        assert_eq!(v["ticks"]["basalt"]["prefill_tok_s"], json!(2.0));
    }

    #[test]
    fn history_route_buckets_with_window_param() {
        let f = fixture();
        seed(&f.store);
        let (status, _, body) = get(f.port, "/api/history?window=3600");
        assert_eq!(status, 200);
        let v: Value = serde_json::from_slice(&body).expect("json");
        assert_eq!(v["window_s"], json!(3600.0));
        assert_eq!(v["bucket_s"], json!(6.0));
        assert!(v["points"].as_array().is_some_and(|p| !p.is_empty()));
        let (_, _, body) = get(f.port, "/api/history");
        let v: Value = serde_json::from_slice(&body).expect("json");
        assert_eq!(v["window_s"], json!(3600.0));
        let (_, _, body) = get(f.port, "/api/history?window=0");
        let v: Value = serde_json::from_slice(&body).expect("json");
        assert!(v["points"].as_array().is_some_and(|p| !p.is_empty()));
        let (status, _, body) = get(f.port, "/api/history?window=abc");
        assert_eq!(status, 500);
        assert!(serde_json::from_slice::<Value>(&body).expect("json")["error"].is_string());
    }

    #[test]
    fn history_engine_param_selects_the_engine() {
        let f = fixture_with(&["basalt", "vllm"]);
        let base = now_secs();
        f.store
            .record_tick(
                "basalt",
                &Tick {
                    ts: base,
                    prefill_tok_s: Some(1.0),
                    ..Tick::default()
                },
            )
            .expect("tick");
        f.store
            .record_tick(
                "vllm",
                &Tick {
                    ts: base,
                    prefill_tok_s: Some(2.0),
                    ..Tick::default()
                },
            )
            .expect("tick");
        let prefill = |qs: &str| -> Value {
            let (status, _, body) = get(f.port, &format!("/api/history?window=3600{qs}"));
            assert_eq!(status, 200, "{qs}");
            serde_json::from_slice::<Value>(&body).expect("json")["points"][0]["prefill_tok_s"]
                .clone()
        };
        assert_eq!(prefill(""), json!(1.0));
        assert_eq!(prefill("&engine=basalt"), json!(1.0));
        assert_eq!(prefill("&engine=vllm"), json!(2.0));
        let (_, _, body) = get(f.port, "/api/history?window=3600&engine=nope");
        let v: Value = serde_json::from_slice(&body).expect("json");
        assert_eq!(v["points"], json!([]));
    }

    #[test]
    fn turns_route_orders_and_clamps_limit() {
        let f = fixture();
        seed(&f.store);
        let (status, _, body) = get(f.port, "/api/turns");
        assert_eq!(status, 200);
        let v: Value = serde_json::from_slice(&body).expect("json");
        let turns = v["turns"].as_array().expect("turns array");
        assert_eq!(turns.len(), 3);
        assert_eq!(turns[0]["id"], json!("t0"));
        assert_eq!(turns[2]["id"], json!("t2"));

        let count = |qs: &str| -> usize {
            let (_, _, body) = get(f.port, &format!("/api/turns{qs}"));
            serde_json::from_slice::<Value>(&body).expect("json")["turns"]
                .as_array()
                .expect("turns array")
                .len()
        };
        assert_eq!(count("?limit=2"), 2);
        assert_eq!(count("?limit=0"), 1);
        assert_eq!(count("?limit=999"), 3);
        let (status, _, body) = get(f.port, "/api/turns?limit=abc");
        assert_eq!(status, 500);
        assert!(serde_json::from_slice::<Value>(&body).expect("json")["error"].is_string());
    }

    #[test]
    fn db_route_reports_size_and_counts() {
        let f = fixture();
        seed(&f.store);
        let (status, _, body) = get(f.port, "/api/db");
        assert_eq!(status, 200);
        let v: Value = serde_json::from_slice(&body).expect("json");
        assert_eq!(v["ticks"], json!(3));
        assert_eq!(v["turns"], json!(3));
        assert!(v["file_bytes"].as_u64().is_some_and(|b| b > 0));
        assert!(v["oldest_ts"].is_number());
        assert!(v["newest_ts"].is_number());
    }

    #[test]
    fn unknown_api_route_is_404_json() {
        let f = fixture();
        let (status, headers, body) = get(f.port, "/api/nope");
        assert_eq!(status, 404);
        assert_eq!(
            header_of(&headers, "content-type"),
            Some("application/json; charset=utf-8")
        );
        assert_eq!(body, br#"{"error":"not found"}"#);
    }
    #[test]
    fn prune_estimate_route_returns_counts() {
        let f = fixture();
        seed(&f.store);
        let (status, headers, body) = post(f.port, "/api/prune/estimate", r#"{"before": 0}"#);
        assert_eq!(status, 200);
        assert_eq!(
            header_of(&headers, "content-type"),
            Some("application/json; charset=utf-8")
        );
        let v: Value = serde_json::from_slice(&body).expect("json");
        assert_eq!(v["before"], json!(0.0));
        assert_eq!(v["ticks"], json!(0));
        assert_eq!(v["turns"], json!(0));
        assert_eq!(v["est_bytes_reclaimed"], json!(0));
        assert!(v["total_rows"].as_i64().is_some_and(|n| n > 0));
        assert!(v["file_bytes"].as_u64().is_some_and(|b| b > 0));
    }

    #[test]
    fn prune_route_deletes_only_older_rows() {
        let f = fixture();
        let base = now_secs();
        f.store
            .record_tick(
                "basalt",
                &Tick {
                    ts: 1.0,
                    prefill_tok_s: Some(1.0),
                    ..Tick::default()
                },
            )
            .expect("old tick");
        f.store
            .record_tick(
                "basalt",
                &Tick {
                    ts: base,
                    prefill_tok_s: Some(2.0),
                    ..Tick::default()
                },
            )
            .expect("new tick");
        let cutoff = base - 10.0;
        let (status, _, body) = post(f.port, "/api/prune", &format!(r#"{{"before": {cutoff}}}"#));
        assert_eq!(status, 200);
        let v: Value = serde_json::from_slice(&body).expect("json");
        assert_eq!(v["deleted_ticks"], json!(1));
        assert_eq!(v["deleted_turns"], json!(0));
        let after = f.store.latest_tick("basalt").expect("latest tick");
        assert_eq!(after.expect("a tick remains").ts, base);
    }

    #[test]
    fn malformed_post_body_is_400_even_on_unknown_route() {
        let f = fixture();
        let (status, _, body) = post(f.port, "/api/nope", "not json");
        assert_eq!(status, 400);
        assert!(serde_json::from_slice::<Value>(&body).expect("json")["error"].is_string());
        assert_eq!(post(f.port, "/api/prune", "{}").0, 400);
        assert_eq!(post(f.port, "/api/prune", r#"{"before": "abc"}"#).0, 400);
        assert_eq!(post(f.port, "/api/prune", "").0, 400);
    }

    #[test]
    fn valid_body_unknown_route_is_404() {
        let f = fixture();
        let (status, _, body) = post(f.port, "/api/nope", r#"{"before": 0}"#);
        assert_eq!(status, 404);
        assert_eq!(body, br#"{"error":"not found"}"#);
    }

    fn raw_request(method: &str, path: &str, host: &str, extra: &str) -> String {
        let body = if method == "POST" {
            r#"{"before": 0}"#
        } else {
            ""
        };
        format!(
            "{method} {path} HTTP/1.1\r\nHost: {host}\r\n{extra}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        )
    }

    #[test]
    fn host_not_on_allowlist_is_refused() {
        let f = fixture();
        for host in ["rebind.attacker.com:8090", "evil.example", "test"] {
            let raw = raw_request("GET", "/api/snapshot", host, "");
            let (status, _, body) = exchange(f.port, &raw);
            assert_eq!(status, 403, "{host}");
            assert!(serde_json::from_slice::<Value>(&body).expect("json")["error"].is_string());
        }
        assert_eq!(
            exchange(f.port, &raw_request("GET", "/", "evil.example", "")).0,
            403
        );
        assert_eq!(
            exchange(
                f.port,
                &raw_request("POST", "/api/prune", "evil.example", "")
            )
            .0,
            403
        );
        let no_host = "GET /api/snapshot HTTP/1.1\r\nConnection: close\r\n\r\n";
        assert_eq!(exchange(f.port, no_host).0, 403);
    }

    #[test]
    fn cross_origin_post_is_refused() {
        let f = fixture();
        let host = format!("127.0.0.1:{}", f.port);
        for origin in [
            "http://evil.example",
            "http://evil.example:8090",
            "http://127.0.0.2:8090",
            "null",
        ] {
            let extra = format!("Origin: {origin}\r\n");
            let raw = raw_request("POST", "/api/prune", &host, &extra);
            assert_eq!(exchange(f.port, &raw).0, 403, "{origin}");
        }
        let extra = format!("Origin: http://{host}\r\n");
        let raw = raw_request("POST", "/api/prune", &host, &extra);
        assert_eq!(exchange(f.port, &raw).0, 200);
        let raw = raw_request("POST", "/api/prune", &host, "");
        assert_eq!(exchange(f.port, &raw).0, 200);
        let extra = "Origin: http://evil.example\r\n";
        let raw = raw_request("GET", "/api/snapshot", &host, extra);
        assert_eq!(exchange(f.port, &raw).0, 200);
    }

    #[test]
    fn loopback_hosts_keep_working() {
        let f = fixture();
        for host in [
            "127.0.0.1",
            "127.0.0.1:8090",
            "localhost",
            "localhost:8090",
            "LOCALHOST",
            "[::1]:8090",
        ] {
            let raw = raw_request("GET", "/api/snapshot", host, "");
            assert_eq!(exchange(f.port, &raw).0, 200, "{host}");
        }
    }

    #[test]
    fn host_allowlist_matches_bind_host_and_wildcards() {
        assert!(host_allowed("192.168.1.5:8090", "192.168.1.5"));
        assert!(host_allowed("localhost:8090", "192.168.1.5"));
        assert!(!host_allowed("evil.example", "192.168.1.5"));
        assert!(host_allowed("anything.example:8090", "0.0.0.0"));
        assert!(host_allowed("anything.example:8090", "::"));
        assert_eq!(host_name("[::1]:8090"), "::1");
        assert_eq!(host_name("127.0.0.1:1234"), "127.0.0.1");
        assert_eq!(host_name("localhost"), "localhost");
        assert!(origin_allowed("http://127.0.0.1:8090", "127.0.0.1:8090"));
        assert!(!origin_allowed("http://127.0.0.1:8091", "127.0.0.1:8090"));
        assert!(!origin_allowed("null", "127.0.0.1:8090"));
    }

    #[test]
    fn snapshot_carries_recent_management_events() {
        let f = fixture();
        let (status, _, body) = get(f.port, "/api/snapshot");
        assert_eq!(status, 200);
        let v: Value = serde_json::from_slice(&body).expect("json");
        assert_eq!(v["audit"], json!([]));

        f.store
            .record_audit(&AuditRow {
                detail: None,
                ts: 10.0,
                surface: "hub-ui".to_owned(),
                verb: Some("kill".to_owned()),
                node: "gpu-box".to_owned(),
                target: Some("llama.cpp".to_owned()),
                result: "ok".to_owned(),
            })
            .expect("audit");
        f.store
            .record_audit(&AuditRow {
                detail: None,
                ts: 20.0,
                surface: "chat".to_owned(),
                verb: Some("load".to_owned()),
                node: "gpu-box".to_owned(),
                target: None,
                result: "refused".to_owned(),
            })
            .expect("audit");
        let (_, _, body) = get(f.port, "/api/snapshot");
        let v: Value = serde_json::from_slice(&body).expect("json");
        assert_eq!(
            v["audit"],
            json!([
                { "ts": 20.0, "surface": "chat", "verb": "load", "node": "gpu-box", "target": null, "result": "refused" },
                { "ts": 10.0, "surface": "hub-ui", "verb": "kill", "node": "gpu-box", "target": "llama.cpp", "result": "ok" }
            ])
        );
    }

    #[test]
    fn snapshot_audit_feed_is_capped_newest_first() {
        let f = fixture();
        for i in 0..55 {
            f.store
                .record_audit(&AuditRow {
                    detail: None,
                    ts: f64::from(i),
                    surface: "auto".to_owned(),
                    verb: Some("state".to_owned()),
                    node: "test-node".to_owned(),
                    target: None,
                    result: "ok".to_owned(),
                })
                .expect("audit");
        }
        let (_, _, body) = get(f.port, "/api/snapshot");
        let v: Value = serde_json::from_slice(&body).expect("json");
        let audit = v["audit"].as_array().expect("audit array");
        assert_eq!(audit.len(), 50);
        assert_eq!(audit[0]["ts"], json!(54.0));
    }

    fn ingest_body(ts: f64) -> String {
        ingest_body_as("test-node", ts)
    }

    fn ingest_body_as(node: &str, ts: f64) -> String {
        json!({
            "node": node,
            "ticks": [
                { "engine": "basalt", "tick": { "ts": ts, "gpu_util": 0.5 } },
                { "engine": "basalt", "tick": { "ts": ts + 1.0 } },
            ]
        })
        .to_string()
    }

    fn directive_of(body: &[u8]) -> Option<f64> {
        serde_json::from_slice::<Value>(body)
            .ok()?
            .get("flush_interval_s")
            .and_then(Value::as_f64)
    }

    #[test]
    fn ingest_merges_a_pushed_batch_and_answers_the_directive() {
        let f = fixture();
        let body = ingest_body(100.0);
        let (status, _, resp) = post_ingest(f.port, &body, Some(&f.token));
        assert_eq!(status, 200);
        assert_eq!(directive_of(&resp), Some(30.0));
        assert_eq!(f.store.db_info().expect("db info").ticks, 2);
        let (status, _, resp) = post_ingest(f.port, &body, Some(&f.token));
        assert_eq!(status, 200);
        assert_eq!(directive_of(&resp), Some(30.0));
        assert_eq!(f.store.db_info().expect("db info").ticks, 2);
    }

    #[test]
    fn ingest_merges_agent_audit_rows_and_refuses_bad_shapes() {
        let f = fixture();
        let row = |surface: &str, node: &str, ts: f64| {
            json!({
                "ts": ts,
                "surface": surface,
                "verb": "message",
                "node": node,
                "target": "webapp",
                "result": "rejected",
            })
        };
        let body = |rows: Vec<Value>| {
            json!({ "node": "test-node", "ticks": [], "audit": rows }).to_string()
        };
        let good = body(vec![row("agent", "test-node", 1000.0)]);
        assert_eq!(post_ingest(f.port, &good, Some(&f.token)).0, 200);
        assert_eq!(post_ingest(f.port, &good, Some(&f.token)).0, 200);
        let rows = f.store.audit_events(10).expect("events");
        assert_eq!(rows.len(), 1, "a replayed row merges to one");
        assert_eq!(rows[0].surface, "agent");
        assert_eq!(rows[0].verb.as_deref(), Some("message"));
        assert_eq!(rows[0].result, "rejected");
        assert_eq!(
            post_ingest(
                f.port,
                &body(vec![row("hub-ui", "test-node", 1000.0)]),
                Some(&f.token)
            )
            .0,
            400
        );
        assert_eq!(
            post_ingest(
                f.port,
                &body(vec![row("agent", "gpu-box", 1000.0)]),
                Some(&f.token)
            )
            .0,
            400
        );
        assert_eq!(
            post_ingest(
                f.port,
                &body(vec![row("agent", "test-node", 0.0)]),
                Some(&f.token)
            )
            .0,
            400
        );
        assert_eq!(f.store.audit_events(10).expect("events").len(), 1);
    }

    #[test]
    fn the_ingest_directive_follows_presence_signals() {
        let f = fixture();
        f.hub.presence().set_focused(true);
        let (_, _, resp) = post_ingest(f.port, &ingest_body(100.0), Some(&f.token));
        assert_eq!(directive_of(&resp), Some(1.0));
        f.hub.presence().set_focused(false);
        let (status, _, _) = get(f.port, "/api/snapshot");
        assert_eq!(status, 200);
        let (_, _, resp) = post_ingest(f.port, &ingest_body(200.0), Some(&f.token));
        assert_eq!(directive_of(&resp), Some(1.0));
    }

    #[test]
    fn ingest_refuses_malformed_batches() {
        let f = fixture();
        let (status, _, _) = post_ingest(f.port, "not json", Some(&f.token));
        assert_eq!(status, 400);
        let (status, _, _) = post_ingest(f.port, r#"{"node": "  ", "ticks": []}"#, Some(&f.token));
        assert_eq!(status, 400);
        let (status, _, _) = post_ingest(
            f.port,
            r#"{"node": "n", "ticks": [{"engine": " ", "tick": {"ts": 5}}]}"#,
            Some(&f.token),
        );
        assert_eq!(status, 400);
        let (status, _, _) = post_ingest(
            f.port,
            r#"{"node": "n", "ticks": [{"engine": "basalt", "tick": {"ts": 0}}]}"#,
            Some(&f.token),
        );
        assert_eq!(status, 400);
        let (status, _, _) = post_ingest(
            f.port,
            r#"{"node": "n", "ticks": [{"engine": "basalt", "tick": {}}]}"#,
            Some(&f.token),
        );
        assert_eq!(status, 400);
        let (status, _, resp) = post_ingest(
            f.port,
            r#"{"node": "test-node", "ticks": [{"engine": "basalt", "tick": {"ts": 5}, "extra": 1}]}"#,
            Some(&f.token),
        );
        assert_eq!(status, 200);
        assert!(directive_of(&resp).is_some());
        assert_eq!(f.store.db_info().expect("db info").ticks, 1);
    }

    #[test]
    fn ingest_requires_a_paired_bearer_token() {
        let f = fixture();
        let body = ingest_body(100.0);
        let (status, _, _) = post_ingest(f.port, &body, None);
        assert_eq!(status, 401);
        let (status, _, _) = post_ingest(f.port, &body, Some("forged"));
        assert_eq!(status, 401);
        let (status, _, _) = post_ingest(f.port, &body, Some(""));
        assert_eq!(status, 401);
        assert_eq!(f.store.db_info().expect("db info").ticks, 0);
    }

    #[test]
    fn mint_then_ingest_pins_the_token_and_refuses_a_mismatched_node() {
        let f = fixture();
        let (status, _, resp) = post(f.port, "/api/pairing/mint", "");
        assert_eq!(status, 200);
        let token: String = serde_json::from_slice::<Value>(&resp).expect("json")["token"]
            .as_str()
            .expect("token")
            .to_owned();
        let (status, _, _) = post_ingest(f.port, &ingest_body(100.0), Some(&token));
        assert_eq!(status, 200);
        assert_eq!(f.store.db_info().expect("db info").ticks, 2);
        let (status, _, _) = post_ingest(f.port, &ingest_body_as("other-box", 300.0), Some(&token));
        assert_eq!(status, 403);
        assert_eq!(f.store.db_info().expect("db info").ticks, 2);
        let (_, _, resp) = get(f.port, "/api/snapshot");
        let v: Value = serde_json::from_slice(&resp).expect("json");
        let pairing = v["pairing"].as_array().expect("pairing array");
        let entry = pairing
            .iter()
            .find(|e| e["token"] == json!(token))
            .expect("minted entry");
        assert_eq!(entry["node"], json!("test-node"));
        let fixture_entry = pairing
            .iter()
            .find(|e| e["token"] == json!(f.token))
            .expect("fixture entry");
        assert_eq!(fixture_entry["node"], json!(null));
    }

    #[test]
    fn an_unknown_node_name_pins_on_its_first_ingest() {
        let f = fixture();
        let (status, _, _) =
            post_ingest(f.port, &ingest_body_as("fresh-box", 100.0), Some(&f.token));
        assert_eq!(status, 200);
        let (status, _, _) =
            post_ingest(f.port, &ingest_body_as("fresh-box", 200.0), Some(&f.token));
        assert_eq!(status, 200);
        let (status, _, _) = post_ingest(f.port, &ingest_body_as("other", 300.0), Some(&f.token));
        assert_eq!(status, 403);
    }

    fn ingest_one(
        port: u16,
        token: &str,
        node: &str,
        engine: &str,
        ts: f64,
        gpu_util: Option<f64>,
    ) {
        let body = json!({
            "node": node,
            "ticks": [{ "engine": engine, "tick": { "ts": ts, "gpu_util": gpu_util } }],
        })
        .to_string();
        let (status, _, _) = post_ingest(port, &body, Some(token));
        assert_eq!(status, 200);
    }

    fn mint(port: u16) -> String {
        let (status, _, resp) = post(port, "/api/pairing/mint", "");
        assert_eq!(status, 200);
        serde_json::from_slice::<Value>(&resp).expect("json")["token"]
            .as_str()
            .expect("token")
            .to_owned()
    }

    #[test]
    fn fleet_table_lists_every_reported_node_with_latest_ticks() {
        let f = fixture();
        let now = now_secs();
        ingest_one(f.port, &f.token, "gpu-box", "basalt", now - 2.0, Some(0.5));
        ingest_one(
            f.port,
            &mint(f.port),
            "sparse-box",
            "llamacpp",
            now - 400.0,
            None,
        );

        let (status, _, body) = get(f.port, "/api/fleet");
        assert_eq!(status, 200);
        let v: Value = serde_json::from_slice(&body).expect("json");
        assert_eq!(v["stale_after_s"], json!(STALE_AFTER_S));
        let nodes = v["nodes"].as_array().expect("nodes");

        let gpu = nodes
            .iter()
            .find(|n| n["node"] == json!("gpu-box"))
            .expect("gpu-box row");
        assert_eq!(gpu["online"], json!(true));
        assert_eq!(gpu["hub"], json!(false));
        assert_eq!(gpu["engines"], json!(["basalt"]));
        assert_eq!(gpu["ticks"]["basalt"]["gpu_util"], json!(0.5));
        assert_eq!(gpu["ticks"]["basalt"]["ts"], json!(now - 2.0));

        let sparse = nodes
            .iter()
            .find(|n| n["node"] == json!("sparse-box"))
            .expect("sparse-box row");
        assert_eq!(sparse["online"], json!(false));
        assert_eq!(sparse["ticks"]["llamacpp"]["gpu_util"], Value::Null);

        let own = nodes
            .iter()
            .find(|n| n["node"] == json!("test-node"))
            .expect("own row");
        assert_eq!(own["hub"], json!(true));
        assert_eq!(own["engines"], json!(["basalt"]));
        assert_eq!(own["ticks"]["basalt"], Value::Null);
    }

    #[test]
    fn the_hub_row_follows_presence_docked_in_away_out() {
        let f = fixture();
        f.hub.presence().set_focused(false);
        let away = fleet_value(&f.store, &f.hub).expect("fleet value");
        let nodes = away["nodes"].as_array().expect("nodes");
        assert!(nodes.iter().all(|n| n["node"] != json!("test-node")));
        f.hub.presence().set_focused(true);
        let docked = fleet_value(&f.store, &f.hub).expect("fleet value");
        let nodes = docked["nodes"].as_array().expect("nodes");
        let own = nodes
            .iter()
            .find(|n| n["node"] == json!("test-node"))
            .expect("own row");
        assert_eq!(own["hub"], json!(true));
        assert_eq!(own["engines"], json!(["basalt"]));
    }

    #[test]
    fn history_node_param_buckets_a_foreign_node() {
        let f = fixture();
        let now = now_secs();
        ingest_one(
            f.port,
            &f.token,
            "gpu-box",
            "basalt",
            now - 10.0,
            Some(0.25),
        );
        let (status, _, body) = get(f.port, "/api/history?node=gpu-box&window=3600");
        assert_eq!(status, 200);
        let v: Value = serde_json::from_slice(&body).expect("json");
        let points = v["points"].as_array().expect("points");
        assert_eq!(points.len(), 1);
        assert_eq!(points[0]["gpu_util"], json!(0.25));
        let (_, _, body) = get(f.port, "/api/history?window=3600");
        let v: Value = serde_json::from_slice(&body).expect("json");
        assert!(v["points"].as_array().expect("points").is_empty());
        let (_, _, body) = get(f.port, "/api/history?node=nope&window=3600");
        let v: Value = serde_json::from_slice(&body).expect("json");
        assert!(v["points"].as_array().expect("points").is_empty());
    }

    #[test]
    fn the_agents_route_serves_a_nodes_agent_rows_newest_first() {
        let f = fixture();
        let body = json!({
            "node": "gpu-box",
            "ticks": [],
            "audit": [
                { "ts": 100.0, "surface": "agent", "verb": "spawn", "node": "gpu-box", "target": "webapp", "result": "ok" },
                { "ts": 101.0, "surface": "agent", "verb": "subagent", "node": "gpu-box", "target": "webapp", "detail": "scout", "result": "ok" },
            ],
        })
        .to_string();
        let (status, _, _) = post_ingest(f.port, &body, Some(&f.token));
        assert_eq!(status, 200);

        let (status, _, body) = get(f.port, "/api/agents?node=gpu-box");
        assert_eq!(status, 200);
        let v: Value = serde_json::from_slice(&body).expect("json");
        let rows = v["rows"].as_array().expect("rows");
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0]["verb"], json!("subagent"));
        assert_eq!(rows[0]["detail"], json!("scout"));
        assert_eq!(rows[1]["verb"], json!("spawn"));
        assert!(rows[1].get("detail").is_none());
        let (status, _, body) = get(f.port, "/api/agents?node=silent-box");
        assert_eq!(status, 200);
        let v: Value = serde_json::from_slice(&body).expect("json");
        assert_eq!(v["rows"], json!([]));
    }

    #[test]
    fn the_fleet_route_serves_the_fleet_surface() {
        let f = fixture();
        let (status, headers, _) = get(f.port, "/fleet");
        assert_eq!(status, 200);
        assert_eq!(
            header_of(&headers, "content-type"),
            Some("text/html; charset=utf-8")
        );
        let (status, _, _) = get(f.port, "/fleet.js");
        assert_eq!(status, 200);
        let (status, _, _) = get(f.port, "/fleet.css");
        assert_eq!(status, 200);
    }

    #[test]
    fn the_manage_route_serves_the_management_surface() {
        let f = fixture();
        let (status, headers, _) = get(f.port, "/manage");
        assert_eq!(status, 200);
        assert_eq!(
            header_of(&headers, "content-type"),
            Some("text/html; charset=utf-8")
        );
        let (status, _, _) = get(f.port, "/management.js");
        assert_eq!(status, 200);
        let (status, _, _) = get(f.port, "/management.css");
        assert_eq!(status, 200);
    }

    #[test]
    fn manage_routes_answer_the_frozen_error_contract() {
        let f = fixture();
        let (status, _, body) = get(f.port, "/api/manage");
        assert_eq!(status, 400, "{}", String::from_utf8_lossy(&body));
        let (status, _, body) = get(f.port, "/api/manage?node=test-node");
        assert_eq!(status, 400, "{}", String::from_utf8_lossy(&body));
        let (status, _, body) = get(f.port, "/api/manage/config?node=test-node&engine=basalt");
        assert_eq!(status, 400, "{}", String::from_utf8_lossy(&body));
        let (status, _, body) = get(f.port, "/api/manage/events");
        assert_eq!(status, 200);
        let v: Value = serde_json::from_slice(&body).expect("json");
        assert!(v["events"].as_array().expect("events").is_empty());
        assert!(v["box_node"].is_null());
        let (status, _, _) = post(f.port, "/api/manage/action", "{not json");
        assert_eq!(status, 400);
        let (status, _, body) = post(
            f.port,
            "/api/manage/action",
            r#"{"node":"test-node","verb":"rm"}"#,
        );
        assert_eq!(status, 400, "{}", String::from_utf8_lossy(&body));
        let (status, _, body) = post(
            f.port,
            "/api/manage/action",
            r#"{"node":"test-node","verb":"kill","engine":"basalt"}"#,
        );
        assert_eq!(status, 400, "{}", String::from_utf8_lossy(&body));
        let (status, _, body) = post(
            f.port,
            "/api/manage/download",
            r#"{"node":"test-node","source":"hf"}"#,
        );
        assert_eq!(status, 400, "{}", String::from_utf8_lossy(&body));
    }

    #[test]
    fn manage_events_feed_rides_the_audit_rows() {
        let f = fixture();
        f.store
            .record_audit(&AuditRow {
                detail: None,
                ts: 10.0,
                surface: "hub-ui".to_owned(),
                verb: Some("kill".to_owned()),
                node: "test-node".to_owned(),
                target: Some("basalt".to_owned()),
                result: "ok".to_owned(),
            })
            .expect("audit");
        let (_, _, body) = get(f.port, "/api/manage/events");
        let v: Value = serde_json::from_slice(&body).expect("json");
        let events = v["events"].as_array().expect("events");
        assert_eq!(events.len(), 1);
        assert_eq!(events[0]["verb"], "kill");
        assert_eq!(events[0]["node"], "test-node");
    }
}
