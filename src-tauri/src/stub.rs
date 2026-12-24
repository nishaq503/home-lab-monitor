use std::io::Write;
use std::path::Path;

use tiny_http::{Header, Method, Response, Server};

const ROUTES: &[(&str, &str, &str)] = &[
    ("/metrics", "metrics.prom", "text/plain; charset=utf-8"),
    ("/v1/status", "status.json", "application/json"),
    ("/slots", "slots.json", "application/json"),
    ("/api/monitor", "monitor.json", "application/json"),
];

pub struct StubServer {
    url: String,
}

impl StubServer {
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

    pub fn url(&self) -> &str {
        &self.url
    }
}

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
    if let Ok(h) = Header::from_bytes("Content-Type", ctype) {
        resp = resp.with_header(h);
    }
    if let Ok(h) = Header::from_bytes("Content-Length", len.as_str()) {
        resp = resp.with_header(h);
    }
    resp
}
