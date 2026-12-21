//! In-process HTTP server: the six-route JSON API and the frozen
//! dashboard's static serving — a port of the Python-era `server.py`.
//!
//! The compatibility surface is frozen-and-additive (spec #13, ADR-0002):
//! the six routes, the error contract (GET-side failures 500, POST-side
//! failures 400, unknown `/api/*` 404), and the static-serving headers
//! (`Cache-Control: no-store`, per-suffix content types). Two deliberate
//! divergences from the Python era:
//!
//! - Error *message* text is the Rust error's `Display`, not the Python
//!   exception name; the frozen contract is the status code plus the
//!   `{"error": ...}` shape.
//! - The dashboard is embedded at compile time ([`WEB_FILES`]), so the
//!   traversal guard is structural: nothing is read from disk at runtime,
//!   so no path can escape the asset set.
//!
//! Threading: tiny_http parallelizes connections and preserves per-connection
//! request order; each request is handled on its own thread, the Python-era
//! ThreadingHTTPServer model.

use std::sync::Arc;

use serde_json::{Value, json};
use tiny_http::{Header, Method, Request, Response, ResponseBox, Server as HttpServer, StatusCode};

use crate::collector::Poller;
use crate::store::{Store, now_secs};

/// The Python era's `server_version`: every response identifies the monitor.
const SERVER: &str = "home-lab-monitor/0.1";

/// The frozen dashboard, embedded at compile time: headless and desktop
/// serve the same bytes the Python era served from `home_lab_monitor/web/`.
/// When the Python package retires (#24), the assets move into `src-tauri`
/// and only these includes change.
const INDEX_HTML: &[u8] = include_bytes!("../../home_lab_monitor/web/index.html");
const APP_JS: &[u8] = include_bytes!("../../home_lab_monitor/web/app.js");
const STYLE_CSS: &[u8] = include_bytes!("../../home_lab_monitor/web/style.css");

/// Served assets: request path (no leading slash) → bytes. The Python era
/// resolved paths under `web/` on disk; this is the same file set.
const WEB_FILES: &[(&str, &[u8])] = &[
    ("index.html", INDEX_HTML),
    ("app.js", APP_JS),
    ("style.css", STYLE_CSS),
];

/// Why the server could not start or serve.
#[derive(Debug, thiserror::Error)]
pub enum ServerError {
    /// The listen address could not be bound: the port is held (another
    /// instance — the attach probe of #18 is the pre-check for that) or the
    /// host does not resolve.
    #[error("bind {host}:{port}: {source}")]
    Bind {
        /// The configured host.
        host: String,
        /// The configured port.
        port: u16,
        /// The underlying bind failure.
        #[source]
        source: Box<dyn std::error::Error + Send + Sync>,
    },
    /// The serve loop stopped on an I/O-level failure.
    #[error(transparent)]
    Serve(#[from] std::io::Error),
}

/// The bound monitor server: six-route API + static dashboard on one
/// listener, sharing the store and the poll loop with the entry point.
pub struct Server {
    http: HttpServer,
    store: Arc<Store>,
    poller: Arc<Poller>,
}

impl Server {
    /// Bind the dashboard on `host:port`. A bind failure is a hard error —
    /// an unparseable host or a held port fails loudly at startup instead
    /// of degrading to the default (the config loader honors any non-empty
    /// host; see docs/future-work.md).
    pub fn bind(
        host: &str,
        port: u16,
        store: Arc<Store>,
        poller: Arc<Poller>,
    ) -> Result<Self, ServerError> {
        let http = HttpServer::http((host, port)).map_err(|source| ServerError::Bind {
            host: host.to_owned(),
            port,
            source,
        })?;
        Ok(Self {
            http,
            store,
            poller,
        })
    }

    /// The bound address — the configured one, except after a port-0 bind.
    pub fn local_addr(&self) -> Option<std::net::SocketAddr> {
        self.http.server_addr().to_ip()
    }

    /// Serve until the listen socket dies or the process ends. One handler
    /// thread per request; tiny_http keeps per-connection ordering.
    pub fn serve(&self) -> Result<(), ServerError> {
        loop {
            match self.http.recv() {
                Ok(request) => {
                    let store = Arc::clone(&self.store);
                    let poller = Arc::clone(&self.poller);
                    std::thread::spawn(move || handle_request(request, &store, &poller));
                }
                Err(e) => {
                    tracing::error!("server loop stopped: {e}");
                    return Err(ServerError::Serve(e));
                }
            }
        }
    }
}

/// Dispatch one request: GET/POST routes, 501 for anything else (the
/// Python-era handler answered unsupported methods with an HTML 501; the
/// frozen contract covers only the routes, so an empty 501 stands in).
fn handle_request(mut request: Request, store: &Store, poller: &Poller) {
    let url = request.url().to_owned();
    let (path, query) = match url.split_once('?') {
        Some((p, q)) => (p, Some(q)),
        None => (url.as_str(), None),
    };
    let response = match *request.method() {
        Method::Get => route_get(path, query, store, poller),
        Method::Post => {
            // The Python-era do_POST reads the body before dispatching:
            // a malformed body is a 400 even on an unknown route.
            let mut body = Vec::new();
            let _ = request.as_reader().read_to_end(&mut body);
            route_post(&body, path, store)
        }
        _ => Response::empty(StatusCode(501)).boxed(),
    };
    let response = header(response, "Server", SERVER);
    let _ = request.respond(response);
}

/// GET dispatch: the static asset set and the `/api/*` routes. The Python
/// era resolved `lstrip("/")`-ed paths under `web/` on disk behind a
/// traversal guard; here the asset map is embedded, so the guard is
/// structural — a name must match an embedded file exactly, nothing is read
/// from disk.
fn route_get(path: &str, query: Option<&str>, store: &Store, poller: &Poller) -> ResponseBox {
    if path.starts_with("/api/") {
        return api_get(path, query, store, poller);
    }
    let name = if path == "/" {
        "index.html"
    } else {
        path.trim_start_matches('/')
    };
    if let Some((_, bytes)) = WEB_FILES.iter().find(|(p, _)| *p == name) {
        return file_response(bytes, content_type(name));
    }
    not_found()
}

/// The `/api/*` GET routes. Each branch yields a `Result<Value, String>`;
/// `Ok` becomes a 200 JSON body, `Err` the frozen 500 error shape. An
/// unknown `/api/*` path is 404, never 500 — matching Python's dispatch,
/// where the 404 `else` sits outside the `try` that maps exceptions to 500.
fn api_get(path: &str, query: Option<&str>, store: &Store, poller: &Poller) -> ResponseBox {
    match path {
        "/api/snapshot" => finish(snapshot_value(store, poller)),
        "/api/history" => finish(history_value(query, store)),
        "/api/turns" => finish(turns_value(query, store)),
        "/api/db" => finish(db_value(store)),
        _ => not_found(),
    }
}

/// Map a route's result to a 200 JSON body or a 500 error body.
fn finish(result: Result<Value, String>) -> ResponseBox {
    match result {
        Ok(value) => json_response(&value, 200),
        Err(message) => error_response(&message, 500),
    }
}

fn snapshot_value(store: &Store, poller: &Poller) -> Result<Value, String> {
    let tick = to_value(store.latest_tick().map_err(|e| e.to_string())?)?;
    let db = to_value(store.db_info().map_err(|e| e.to_string())?)?;
    Ok(json!({
        "now": now_secs(),
        "monitor": poller.snapshot(),
        "tick": tick,
        "db": db,
    }))
}

fn history_value(query: Option<&str>, store: &Store) -> Result<Value, String> {
    let raw = query_param(query, "window").unwrap_or("3600");
    let window: f64 = raw
        .parse()
        .map_err(|_| format!("could not convert string to float: '{raw}'"))?;
    let window = if window <= 0.0 { None } else { Some(window) };
    to_value(store.history(window, 600).map_err(|e| e.to_string())?)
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

/// The first value of `key` in a query string, parse_qs-style: `&`-separated
/// `k=v` pairs, blank values dropped, first occurrence wins. No
/// percent-decoding — both API params are numeric.
fn query_param<'a>(query: Option<&'a str>, key: &str) -> Option<&'a str> {
    let query = query?;
    query
        .split('&')
        .filter_map(|pair| pair.split_once('='))
        .find(|(k, _)| *k == key)
        .map(|(_, v)| v)
        .filter(|v| !v.is_empty())
}

/// Serialize to a `Value`, mapping the (unreachable here) failure to the
/// frozen 500 error text rather than panicking inside `json!`.
fn to_value<T: serde::Serialize>(value: T) -> Result<Value, String> {
    serde_json::to_value(value).map_err(|e| e.to_string())
}

/// A JSON body at `status` with the API content type.
fn json_response(value: &Value, status: u16) -> ResponseBox {
    let resp = Response::from_string(value.to_string())
        .with_status_code(StatusCode(status))
        .boxed();
    header(resp, "Content-Type", "application/json; charset=utf-8")
}

/// POST dispatch: the two prune routes. The body is parsed before routing —
/// matching Python's `do_POST`, where `json.loads` and `float(body["before"])`
/// run inside the `try`, so a malformed body is a 400 even on an unknown
/// route. Store errors map to 400 here too (Python's `do_POST` maps every
/// exception to 400, unlike GET's 500).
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

/// The POST body of both prune routes. The Python era read only
/// `body["before"]` and ignored extra keys; `float()` also accepted a
/// numeric string, but neither the dashboard nor the parity harness sends
/// one, so a JSON number is all this accepts.
#[derive(serde::Deserialize)]
struct PruneBody {
    before: f64,
}

/// The Python-era suffix → content-type table; unmapped suffixes are
/// octet-stream.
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

/// A static file: content type by suffix, `Cache-Control: no-store` (the
/// dashboard must never serve stale bytes after an update).
fn file_response(bytes: &'static [u8], ctype: &'static str) -> ResponseBox {
    let resp = Response::from_data(bytes.to_vec()).boxed();
    let resp = header(resp, "Content-Type", ctype);
    header(resp, "Cache-Control", "no-store")
}

/// The frozen error shape: `{"error": <message>}`.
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

/// Adds a static ASCII header. tiny_http rejects non-ASCII fields/values,
/// which cannot happen here — the impossible Err is logged, never panicked.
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
    use crate::store::{Tick, Turn};
    use std::io::{Read, Write};
    use std::net::TcpStream;

    /// A bound server on a random port with its fixtures; the serve loop
    /// runs on a detached thread that ends with the test process.
    struct Fixture {
        port: u16,
        store: Arc<Store>,
        _dir: tempfile::TempDir,
    }

    fn fixture() -> Fixture {
        let dir = tempfile::TempDir::new().expect("tempdir");
        let store =
            Arc::new(Store::open(&dir.path().join("monitor.db"), "test-node").expect("open store"));
        let poller = Arc::new(Poller::new(
            crate::collector::create("basalt", "http://127.0.0.1:9", 3.0).expect("collector"),
            Arc::clone(&store),
            1.0,
        ));
        let server = Server::bind("127.0.0.1", 0, store.clone(), poller).expect("bind");
        let port = server.local_addr().expect("local addr").port();
        std::thread::spawn(move || {
            let _ = server.serve();
        });
        Fixture {
            port,
            store,
            _dir: dir,
        }
    }

    /// One raw HTTP/1.1 exchange on a fresh connection (`Connection:
    /// close`, so the response is the last thing on the wire); returns
    /// (status, lowercased headers, body).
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
            &format!("GET {path} HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n"),
        )
    }

    /// One POST exchange with a JSON body (the prune routes).
    fn post(port: u16, path: &str, body: &str) -> (u16, Vec<(String, String)>, Vec<u8>) {
        exchange(
            port,
            &format!(
                "POST {path} HTTP/1.1\r\nHost: test\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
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
        // The served bytes are the on-disk frozen asset, verbatim.
        let on_disk = std::fs::read("../home_lab_monitor/web/index.html").expect("asset");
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
            let on_disk = std::fs::read(format!("../home_lab_monitor/web/{file}")).expect("asset");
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
            "/../home_lab_monitor/config.py",
            "/..%2f..%2fetc%2fpasswd",
            "/%2e%2e/%2e%2e/etc/passwd",
            "/style.css/../../../etc/passwd",
        ] {
            let (status, _, body) = get(f.port, path);
            assert_eq!(status, 404, "{path}");
            assert_eq!(body, br#"{"error":"not found"}"#, "{path}");
        }
    }
    /// Seed three recent ticks and three turns with deterministic values.
    fn seed(store: &Store) {
        let base = now_secs();
        for i in 0..3 {
            store
                .record_tick(&Tick {
                    ts: base - f64::from(i),
                    prefill_tok_s: Some(2.0),
                    decode_tok_s: Some(4.0),
                    ..Tick::default()
                })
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
        // Empty store: tick is null; the never-run poller is down.
        let (status, _, body) = get(f.port, "/api/snapshot");
        assert_eq!(status, 200);
        let v: Value = serde_json::from_slice(&body).expect("json");
        assert!(v["now"].as_f64().is_some());
        assert_eq!(v["monitor"]["up"], json!(false));
        assert_eq!(v["monitor"]["model"], Value::Null);
        assert_eq!(v["tick"], Value::Null);
        assert_eq!(v["db"]["ticks"], json!(0));

        seed(&f.store);
        let (_, _, body) = get(f.port, "/api/snapshot");
        let v: Value = serde_json::from_slice(&body).expect("json");
        assert_eq!(v["tick"]["prefill_tok_s"], json!(2.0));
        assert_eq!(v["db"]["ticks"], json!(3));
        assert_eq!(v["db"]["turns"], json!(3));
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
        // The default window is 3600; window=0 means "everything".
        let (_, _, body) = get(f.port, "/api/history");
        let v: Value = serde_json::from_slice(&body).expect("json");
        assert_eq!(v["window_s"], json!(3600.0));
        let (_, _, body) = get(f.port, "/api/history?window=0");
        let v: Value = serde_json::from_slice(&body).expect("json");
        assert!(v["points"].as_array().is_some_and(|p| !p.is_empty()));
        // A non-numeric window is a 500 with the frozen error shape.
        let (status, _, body) = get(f.port, "/api/history?window=abc");
        assert_eq!(status, 500);
        assert!(serde_json::from_slice::<Value>(&body).expect("json")["error"].is_string());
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
        assert_eq!(turns[0]["id"], json!("t0")); // newest started_at first
        assert_eq!(turns[2]["id"], json!("t2"));

        let count = |qs: &str| -> usize {
            let (_, _, body) = get(f.port, &format!("/api/turns{qs}"));
            serde_json::from_slice::<Value>(&body).expect("json")["turns"]
                .as_array()
                .expect("turns array")
                .len()
        };
        assert_eq!(count("?limit=2"), 2);
        assert_eq!(count("?limit=0"), 1); // clamped up to 1
        assert_eq!(count("?limit=999"), 3); // capped at 500; all rows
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
        assert_eq!(v["ticks"], json!(0)); // nothing predates the epoch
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
            .record_tick(&Tick {
                ts: 1.0,
                prefill_tok_s: Some(1.0),
                ..Tick::default()
            })
            .expect("old tick");
        f.store
            .record_tick(&Tick {
                ts: base,
                prefill_tok_s: Some(2.0),
                ..Tick::default()
            })
            .expect("new tick");
        let cutoff = base - 10.0;
        let (status, _, body) = post(f.port, "/api/prune", &format!(r#"{{"before": {cutoff}}}"#));
        assert_eq!(status, 200);
        let v: Value = serde_json::from_slice(&body).expect("json");
        assert_eq!(v["deleted_ticks"], json!(1)); // only the ts=1 tick
        assert_eq!(v["deleted_turns"], json!(0));
        // The recent tick survives the prune.
        let after = f.store.latest_tick().expect("latest tick");
        assert_eq!(after.expect("a tick remains").ts, base);
    }

    #[test]
    fn malformed_post_body_is_400_even_on_unknown_route() {
        let f = fixture();
        // Malformed JSON on an unknown route is still 400: the body is
        // parsed before dispatch, exactly as Python's do_POST does.
        let (status, _, body) = post(f.port, "/api/nope", "not json");
        assert_eq!(status, 400);
        assert!(serde_json::from_slice::<Value>(&body).expect("json")["error"].is_string());
        // Missing "before" key.
        assert_eq!(post(f.port, "/api/prune", "{}").0, 400);
        // Non-numeric "before".
        assert_eq!(post(f.port, "/api/prune", r#"{"before": "abc"}"#).0, 400);
        // Empty body.
        assert_eq!(post(f.port, "/api/prune", "").0, 400);
    }

    #[test]
    fn valid_body_unknown_route_is_404() {
        let f = fixture();
        let (status, _, body) = post(f.port, "/api/nope", r#"{"before": 0}"#);
        assert_eq!(status, 404);
        assert_eq!(body, br#"{"error":"not found"}"#);
    }
}
