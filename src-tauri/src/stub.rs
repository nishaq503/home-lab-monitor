//! Stub-Basalt fixture server: serves the four monitored endpoints
//! byte-for-byte from recorded fixtures.
//!
//! Test/CI infrastructure (issue #54 ports the Python-era `tests/parity/`
//! stub): the parity tests run it in-process; the footprint workflow
//! launches it as the binary's `stub` subcommand (prints the URL to
//! stdout, runs until killed) because CI cannot reach the lab's Basalt.

use std::io::Write;
use std::path::Path;

use tiny_http::{Header, Method, Response, Server};

/// The four monitored endpoints: request path → (fixture file, content
/// type). `/metrics` serves the Prometheus capture for any query — the
/// monitor only ever asks for `?format=prometheus`.
const ROUTES: &[(&str, &str, &str)] = &[
    ("/metrics", "metrics.prom", "text/plain; charset=utf-8"),
    ("/v1/status", "status.json", "application/json"),
    ("/slots", "slots.json", "application/json"),
    ("/api/monitor", "monitor.json", "application/json"),
];

/// Bound stub server on an ephemeral port; the URL is `http://host:port`.
pub struct StubServer {
    url: String,
}

impl StubServer {
    /// Bind `host:0` and spawn the serve thread; the server outlives this
    /// value (the test process reclaims it at exit).
    ///
    /// # Errors
    ///
    /// Bind failure, or a non-TCP listen address (unreachable for a
    /// `host:port` bind).
    pub fn start(
        fixtures: &Path,
        host: &str,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let server = Server::http(format!("{host}:0"))?;
        let url = format!("http://{host}:{}", tcp_port(&server)?);
        let fixtures = fixtures.to_path_buf();
        std::thread::spawn(move || serve(&server, &fixtures));
        Ok(Self { url })
    }

    /// Bind, print the URL to stdout, and serve until the process is killed
    /// (the binary's `stub` subcommand).
    ///
    /// # Errors
    ///
    /// Bind failure, stdout write failure, or a non-TCP listen address.
    pub fn serve_blocking(
        fixtures: &Path,
        host: &str,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let server = Server::http(format!("{host}:0"))?;
        let url = format!("http://{host}:{}", tcp_port(&server)?);
        let mut stdout = std::io::stdout();
        stdout.write_all(url.as_bytes())?;
        stdout.write_all(b"\n")?;
        stdout.flush()?;
        serve(&server, fixtures);
        Ok(())
    }

    /// URL of the running stub.
    pub fn url(&self) -> &str {
        &self.url
    }
}

/// `stub --fixtures DIR [--host HOST]` subcommand entry: print the URL,
/// serve until killed.
///
/// # Errors
///
/// Missing or unknown flags, or serve failure.
pub fn cmd_stub(args: &[String]) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let mut fixtures: Option<String> = None;
    let mut host = "127.0.0.1".to_owned();
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--fixtures" => {
                i += 1;
                fixtures = Some(flag_value(args, i, "--fixtures")?);
            }
            "--host" => {
                i += 1;
                host = flag_value(args, i, "--host")?;
            }
            other => return Err(format!("stub: unknown argument {other}").into()),
        }
        i += 1;
    }
    let Some(dir) = fixtures else {
        return Err("stub: --fixtures DIR is required".into());
    };
    StubServer::serve_blocking(Path::new(&dir), &host)
}

fn flag_value(
    args: &[String],
    i: usize,
    flag: &str,
) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
    args.get(i)
        .cloned()
        .ok_or_else(|| format!("{flag} needs a value").into())
}

fn tcp_port(server: &Server) -> Result<u16, Box<dyn std::error::Error + Send + Sync>> {
    match server.server_addr() {
        tiny_http::ListenAddr::IP(addr) => Ok(addr.port()),
        tiny_http::ListenAddr::Unix(_) => {
            Err("stub: unix listen address (unreachable for a host:port bind)".into())
        }
    }
}

fn serve(server: &Server, fixtures: &Path) {
    for request in server.incoming_requests() {
        let response = respond(fixtures, &request);
        // Client disconnects are noise for a fixture server: the next
        // request carries the parity signal.
        let _ = request.respond(response);
    }
}

fn respond(fixtures: &Path, request: &tiny_http::Request) -> Response<std::io::Cursor<Vec<u8>>> {
    if request.method() != &Method::Get {
        return Response::from_data(Vec::new()).with_status_code(501);
    }
    let path = request
        .url()
        .split_once('?')
        .map_or(request.url(), |(p, _)| p);
    let Some(&(_, fixture, ctype)) = ROUTES.iter().find(|(p, _, _)| *p == path) else {
        return Response::from_data(Vec::new()).with_status_code(404);
    };
    let Ok(body) = std::fs::read(fixtures.join(fixture)) else {
        return Response::from_data(Vec::new()).with_status_code(500);
    };
    let len = body.len().to_string();
    let mut resp = Response::from_data(body);
    // tiny_http switches to chunked encoding without an explicit
    // Content-Length; the Python-era server sent both headers and
    // keep-alive clients need the length.
    if let Ok(h) = Header::from_bytes("Content-Type", ctype) {
        resp = resp.with_header(h);
    }
    if let Ok(h) = Header::from_bytes("Content-Length", len.as_str()) {
        resp = resp.with_header(h);
    }
    resp
}
