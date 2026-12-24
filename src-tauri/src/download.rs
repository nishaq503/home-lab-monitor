use std::io::{BufRead, BufReader};
use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use serde_json::{Map, Value, json};

use crate::audit::{AuditedVerbs, Surface};
use crate::config_history::NodeVerbs;
use crate::dispatcher::{DispError, HubDispatcher, NodeContext, NodeError, Verb};
use crate::secrets::{NodeSecrets, Secret};
use crate::ssh::SshTarget;
use crate::store::Store;

const SSE_SILENCE: Duration = Duration::from_secs(120);

pub fn run(
    agent: &ureq::Agent,
    ctx: &NodeContext,
    source: &str,
    model: &str,
    engine_url: Option<&str>,
) -> Result<Value, NodeError> {
    match source {
        "hf" => hf_download(ctx, model),
        "ollama" => ollama_pull(ctx, model),
        "llamacpp" => router_download(
            agent,
            engine_url.ok_or_else(|| {
                NodeError::Validation("source \"llamacpp\": no router url resolved".into())
            })?,
            model,
        ),
        other => Err(NodeError::Validation(format!(
            "source {other:?}: not one of hf, ollama, llamacpp"
        ))),
    }
}

fn hf_download(ctx: &NodeContext, model: &str) -> Result<Value, NodeError> {
    if ctx.models_dir.as_os_str().is_empty() {
        return Err(NodeError::Unconfigured(
            "models dir unknown (set models_dir in dispatcher.toml)".into(),
        ));
    }
    let token = hf_token(ctx)?;
    let mut cmd = tool_command(ctx, "hf");
    cmd.arg("download")
        .arg(model)
        .arg("--local-dir")
        .arg(&ctx.models_dir);
    if let Some(token) = &token {
        cmd.env("HF_TOKEN", token.expose());
    }
    run_tool(&mut cmd, "hf download", model, token.as_ref())?;
    Ok(downloaded("hf", model))
}

fn ollama_pull(ctx: &NodeContext, model: &str) -> Result<Value, NodeError> {
    let mut cmd = tool_command(ctx, "ollama");
    cmd.arg("pull").arg(model);
    run_tool(&mut cmd, "ollama pull", model, None)?;
    Ok(downloaded("ollama", model))
}

fn router_download(agent: &ureq::Agent, url: &str, model: &str) -> Result<Value, NodeError> {
    let mut resp = agent
        .post(&format!("{url}/models"))
        .header("Content-Type", "application/json")
        .send(json!({ "model": model }).to_string())
        .map_err(|e| NodeError::Engine(format!("POST {url}/models: {e}")))?;
    let status = resp.status().as_u16();
    if !(200..300).contains(&status) {
        let body = resp.body_mut().read_to_string().unwrap_or_default();
        return Err(crate::verb_adapters::engine_refusal(status, &body));
    }
    sse_verdict(url)?;
    Ok(downloaded("llamacpp", model))
}

fn sse_verdict(url: &str) -> Result<(), NodeError> {
    let sse_url = format!("{url}/models/sse");
    let agent: ureq::Agent = ureq::Agent::config_builder()
        .timeout_global(None)
        .timeout_connect(Some(Duration::from_secs(10)))
        .timeout_per_read(Some(SSE_SILENCE))
        .http_status_as_error(false)
        .build()
        .into();
    let mut resp = agent
        .get(&sse_url)
        .call()
        .map_err(|e| NodeError::Engine(format!("GET {sse_url}: {e}")))?;
    let status = resp.status().as_u16();
    if !(200..300).contains(&status) {
        let body = resp.body_mut().read_to_string().unwrap_or_default();
        return Err(crate::verb_adapters::engine_refusal(status, &body));
    }
    let mut lines = BufReader::new(resp.into_body().into_reader());
    loop {
        let mut line = String::new();
        match lines.read_line(&mut line) {
            Ok(0) => {
                return Err(NodeError::Engine(format!(
                    "{sse_url}: the stream ended without a terminal event"
                )));
            }
            Ok(_) => {
                let payload = line.strip_prefix("data:").unwrap_or(line.as_str()).trim();
                if payload.contains("download_finished") {
                    return Ok(());
                }
                if payload.contains("download_failed") {
                    return Err(NodeError::Engine(format!(
                        "router download failed: {payload}"
                    )));
                }
            }
            Err(e) => {
                return Err(NodeError::Engine(format!("GET {sse_url}: {e}")));
            }
        }
    }
}

fn run_tool(
    cmd: &mut Command,
    what: &'static str,
    model: &str,
    token: Option<&Secret>,
) -> Result<(), NodeError> {
    let out = cmd
        .output()
        .map_err(|e| NodeError::Io(format!("{what}: {e}")))?;
    if out.status.success() {
        return Ok(());
    }
    let detail = redact(crate::ssh::encode_remote_output(&out.stderr), token);
    let detail = detail.trim();
    if detail.is_empty() {
        return Err(NodeError::Io(format!("{what} {model} failed")));
    }
    Err(NodeError::Io(format!("{what} {model}: {detail}")))
}

fn tool_command(ctx: &NodeContext, tool: &str) -> Command {
    match &ctx.tools_dir {
        Some(dir) => Command::new(dir.join(tool)),
        None => Command::new(tool),
    }
}

fn hf_token(ctx: &NodeContext) -> Result<Option<Secret>, NodeError> {
    let store = match &ctx.secrets_base {
        Some(dir) => NodeSecrets::open(dir.as_path()),
        None => {
            let Ok(store) = NodeSecrets::open_default() else {
                return Ok(None);
            };
            store
        }
    };
    let token = store
        .hf_token()
        .map_err(|e| NodeError::Io(format!("HF_TOKEN store: {e}")))?;
    Ok(token)
}

fn redact(text: String, token: Option<&Secret>) -> String {
    match token {
        Some(token) => text.replace(token.expose(), "[redacted]"),
        None => text,
    }
}

fn downloaded(source: &'static str, model: &str) -> Value {
    json!({ "source": source, "model": model, "status": "downloaded" })
}

pub struct DownloadRequest {
    pub source: String,
    pub model: String,
    pub engine: Option<String>,
    pub size_bytes: Option<u64>,
}

#[derive(Debug, thiserror::Error)]
pub enum DownloadError {
    #[error("df pre-flight failed: {0}")]
    Preflight(#[source] DispError),
    #[error("insufficient disk space: {free_bytes} bytes free, {needed_bytes} needed")]
    InsufficientSpace { free_bytes: u64, needed_bytes: u64 },
    #[error("download failed: {0}")]
    Launch(#[source] DispError),
}

pub struct Downloads<D: NodeVerbs = HubDispatcher> {
    verbs: D,
}

impl Downloads<AuditedVerbs<HubDispatcher>> {
    pub fn open(base: &Path, audit_store: Arc<Store>) -> Self {
        Self {
            verbs: AuditedVerbs::new(HubDispatcher::open(base), audit_store, Surface::HubUi),
        }
    }
}

impl<D: NodeVerbs> Downloads<D> {
    pub fn with_verbs(verbs: D) -> Self {
        Self { verbs }
    }

    pub fn download(
        &self,
        target: &SshTarget,
        request: &DownloadRequest,
    ) -> Result<Value, DownloadError> {
        let df = self
            .verbs
            .call(target, Verb::Df, &Map::new())
            .map_err(DownloadError::Preflight)?;
        let free_bytes = df
            .get("free_bytes")
            .and_then(Value::as_u64)
            .ok_or_else(|| {
                DownloadError::Preflight(DispError::BadResponse(
                    "df pre-flight carries no free_bytes".into(),
                ))
            })?;
        if let Some(needed_bytes) = request.size_bytes {
            if free_bytes < needed_bytes {
                return Err(DownloadError::InsufficientSpace {
                    free_bytes,
                    needed_bytes,
                });
            }
        }
        let mut args = Map::new();
        args.insert("source".to_owned(), json!(request.source));
        args.insert("model".to_owned(), json!(request.model));
        if let Some(engine) = &request.engine {
            args.insert("engine".to_owned(), json!(engine));
        }
        self.verbs
            .call(target, Verb::Download, &args)
            .map_err(DownloadError::Launch)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};

    use crate::config::EngineEntry;
    use crate::dispatcher::{Args, Response, dispatch_with};

    const TOKEN: &str = "hf_abcdefghijklmnopqrstuvwxyz012345";

    struct Fixture {
        dir: tempfile::TempDir,
    }

    impl Fixture {
        fn new() -> Self {
            let dir = tempfile::tempdir().expect("tmp dir");
            std::fs::create_dir(dir.path().join("models")).expect("models dir");
            let tools = dir.path().join("tools");
            std::fs::create_dir(&tools).expect("tools dir");
            for tool in ["hf", "ollama"] {
                let path = tools.join(tool);
                write_stub(&path, &tools, dir.path());
                crate::testutil::warm_script(&path);
            }
            let _ = std::fs::remove_file(tools.join("tool.log"));
            let _ = std::fs::remove_file(dir.path().join("models").join(".incomplete"));
            NodeSecrets::open(dir.path())
                .put_hf_token(&Secret::new(TOKEN))
                .expect("put token");
            Self { dir }
        }

        fn context(&self) -> NodeContext {
            NodeContext {
                engines: Vec::new(),
                http_timeout_s: 1.0,
                models_dir: self.dir.path().join("models"),
                engine_config_paths: HashMap::new(),
                config_error: None,
                tools_dir: Some(self.dir.path().join("tools")),
                secrets_base: Some(self.dir.path().to_path_buf()),
                archive_box: None,
                box_archive_dir: None,
                box_receive_dir: None,
            }
        }

        fn log(&self) -> String {
            std::fs::read_to_string(self.dir.path().join("tools/tool.log")).unwrap_or_default()
        }

        fn verdict(&self, text: &str) {
            std::fs::write(self.dir.path().join("tools/verdict"), text).expect("verdict marker");
        }
    }

    fn write_stub(path: &Path, tools: &Path, root: &Path) {
        let log = tools.join("tool.log");
        let verdict = tools.join("verdict");
        let partial = root.join("models").join(".incomplete");
        let script = format!(
            "#!/bin/sh\necho \"argv: $*\" >> {log}\necho \"env-token: ${{HF_TOKEN:-}}\" >> {log}\ntouch {partial}\nif [ -f {verdict} ]; then cat {verdict} >&2; exit 1; fi\nexit 0\n",
            log = log.display(),
            partial = partial.display(),
            verdict = verdict.display(),
        );
        std::fs::write(path, script).expect("write stub");
        let mut permissions = std::fs::metadata(path).expect("metadata").permissions();
        std::os::unix::fs::PermissionsExt::set_mode(&mut permissions, 0o755);
        std::fs::set_permissions(path, permissions).expect("chmod");
    }

    fn dispatch_download(ctx: &NodeContext, args: Value) -> Response {
        let request = json!({ "verb": "download", "args": args });
        dispatch_with(request.to_string().as_bytes(), ctx)
    }

    #[test]
    fn hf_download_rides_env_never_argv() {
        let fx = Fixture::new();
        let ctx = fx.context();
        let response = dispatch_download(
            &ctx,
            json!({"source": "hf", "model": "meta-llama/Llama-3.2-1B"}),
        );
        assert!(response.ok, "{:?}", response.error);
        let log = fx.log();
        assert!(
            log.contains("argv: download meta-llama/Llama-3.2-1B --local-dir"),
            "{log}"
        );
        assert!(
            log.contains(&format!("env-token: {TOKEN}")),
            "the token must ride the child env: {log}"
        );
        for line in log.lines().filter(|l| l.starts_with("argv:")) {
            assert!(!line.contains(TOKEN), "argv carried the token: {line}");
        }
        let envelope = serde_json::to_string(&response).expect("serialize");
        assert!(!envelope.contains(TOKEN), "the response carried the token");
    }

    #[test]
    fn resume_rides_the_native_partial_never_a_reset() {
        let fx = Fixture::new();
        let ctx = fx.context();
        for _ in 0..2 {
            let response = dispatch_download(&ctx, json!({"source": "hf", "model": "org/repo"}));
            assert!(response.ok, "{:?}", response.error);
        }
        assert!(
            ctx.models_dir.join(".incomplete").exists(),
            "the partial must survive the retry"
        );
        let invocations = fx.log().lines().filter(|l| l.starts_with("argv:")).count();
        assert_eq!(invocations, 2, "each retry re-invokes the resumable tool");
        let response = dispatch_download(&ctx, json!({"source": "ollama", "model": "llama3.2:1b"}));
        assert!(response.ok, "{:?}", response.error);
    }

    #[test]
    fn native_integrity_failures_refuse_honestly() {
        let fx = Fixture::new();
        let ctx = fx.context();
        fx.verdict("sha256 mismatch for blob abc123\n");
        for (source, model) in [("hf", "org/repo"), ("ollama", "llama3.2:1b")] {
            let response = dispatch_download(&ctx, json!({"source": source, "model": model}));
            assert!(!response.ok, "{source} must refuse on the tool's verdict");
            let error = response.error.expect("error");
            assert_eq!(error.code, "io");
            assert!(
                error.message.contains("sha256 mismatch"),
                "{}",
                error.message
            );
        }
    }

    #[test]
    fn token_is_redacted_from_tool_output_riding_a_refusal() {
        let fx = Fixture::new();
        let ctx = fx.context();
        fx.verdict(&format!("auth error: {TOKEN}\n"));
        let response = dispatch_download(&ctx, json!({"source": "hf", "model": "org/repo"}));
        assert!(!response.ok);
        let message = response.error.expect("error").message;
        assert!(
            !message.contains(TOKEN),
            "the refusal must not carry the token: {message}"
        );
        assert!(message.contains("[redacted]"), "{message}");
    }

    #[test]
    fn download_validation_gates_at_the_trust_boundary() {
        let fx = Fixture::new();
        let ctx = fx.context();
        for args in [
            json!({"model": "org/repo"}),
            json!({"source": "modelscope", "model": "org/repo"}),
            json!({"source": "hf", "model": "semi; rm -rf /"}),
            json!({"source": "llamacpp", "model": "ggml-org/gemma:Q4_K_M"}),
        ] {
            let response = dispatch_download(&ctx, args.clone());
            assert!(!response.ok, "{args} must be refused");
            assert_eq!(response.error.expect("error").code, "validation", "{args}");
        }
        let mut routed = fx.context();
        routed.engines = vec![EngineEntry {
            id: "vllm".to_owned(),
            url: "http://127.0.0.1:1".to_owned(),
        }];
        let response = dispatch_download(
            &routed,
            json!({"source": "llamacpp", "engine": "vllm", "model": "ggml-org/gemma:Q4_K_M"}),
        );
        assert!(!response.ok);
        assert_eq!(response.error.expect("error").code, "validation");
        let mut no_dir = fx.context();
        no_dir.models_dir = PathBuf::new();
        let response = dispatch_download(&no_dir, json!({"source": "hf", "model": "org/repo"}));
        assert!(!response.ok);
        assert_eq!(response.error.expect("error").code, "unconfigured");
    }

    struct FakeRouter {
        base_url: String,
        calls: Arc<Mutex<Vec<Value>>>,
        sse: Arc<Mutex<String>>,
        stopping: Arc<AtomicBool>,
        accept: Option<std::thread::JoinHandle<()>>,
    }

    impl FakeRouter {
        fn start() -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").expect("bind fake router");
            listener.set_nonblocking(true).expect("nonblocking");
            let addr = listener.local_addr().expect("addr");
            let calls = Arc::new(Mutex::new(Vec::new()));
            let sse = Arc::new(Mutex::new(String::new()));
            let stopping = Arc::new(AtomicBool::new(false));
            let (c_calls, c_sse, c_stop) =
                (Arc::clone(&calls), Arc::clone(&sse), Arc::clone(&stopping));
            let accept = std::thread::spawn(move || {
                while !c_stop.load(Ordering::SeqCst) {
                    match listener.accept() {
                        Ok((stream, _)) => {
                            let (c, s) = (Arc::clone(&c_calls), Arc::clone(&c_sse));
                            std::thread::spawn(move || serve_router_conn(stream, c, s));
                        }
                        Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                            std::thread::sleep(Duration::from_millis(2));
                        }
                        Err(_) => break,
                    }
                }
            });
            Self {
                base_url: format!("http://{addr}"),
                calls,
                sse,
                stopping,
                accept: Some(accept),
            }
        }

        fn set_sse(&self, body: &str) {
            *self.sse.lock().expect("sse") = body.to_owned();
        }

        fn calls(&self) -> Vec<Value> {
            self.calls.lock().expect("calls").clone()
        }

        fn stop(&mut self) {
            self.stopping.store(true, Ordering::SeqCst);
            if let Some(handle) = self.accept.take() {
                let _ = handle.join();
            }
        }
    }

    fn serve_router_conn(
        stream: TcpStream,
        calls: Arc<Mutex<Vec<Value>>>,
        sse: Arc<Mutex<String>>,
    ) {
        let mut reader = BufReader::new(stream.try_clone().expect("clone"));
        let mut writer = std::io::BufWriter::new(stream);
        let mut line = String::new();
        if reader.read_line(&mut line).unwrap_or(0) == 0 {
            return;
        }
        let mut parts = line.split_whitespace();
        let method = parts.next().unwrap_or_default().to_owned();
        let mut content_length = 0usize;
        loop {
            let mut header = String::new();
            if reader.read_line(&mut header).unwrap_or(0) == 0 {
                break;
            }
            let header = header.trim_end();
            if header.is_empty() {
                break;
            }
            if let Some((name, value)) = header.split_once(':') {
                if name.eq_ignore_ascii_case("content-length") {
                    content_length = value.trim().parse().unwrap_or(0);
                }
            }
        }
        let mut body = vec![0u8; content_length];
        if content_length > 0 && reader.read_exact(&mut body).is_err() {
            return;
        }
        let (head, payload) = if method == "POST" {
            calls
                .lock()
                .expect("calls")
                .push(serde_json::from_slice(&body).unwrap_or(Value::Null));
            (
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 2\r\n\r\n"
                    .to_owned(),
                "{}".to_owned(),
            )
        } else {
            let stream = sse.lock().expect("sse").clone();
            (
                format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\n\r\n",
                    stream.len()
                ),
                stream,
            )
        };
        let _ = writer
            .write_all(head.as_bytes())
            .and_then(|()| writer.write_all(payload.as_bytes()))
            .and_then(|()| writer.flush());
    }

    fn routed_ctx(router: &FakeRouter) -> (Fixture, NodeContext) {
        let fx = Fixture::new();
        let mut ctx = fx.context();
        ctx.engines = vec![EngineEntry {
            id: "llama.cpp".to_owned(),
            url: router.base_url.clone(),
        }];
        (fx, ctx)
    }

    #[test]
    fn router_download_posts_resumable_and_waits_for_the_verdict() {
        let mut router = FakeRouter::start();
        router.set_sse(
            "data: {\"type\":\"download_progress\",\"done\":1,\"total\":2}\n\n\
             data: {\"type\":\"download_finished\"}\n\n",
        );
        let (_fx, ctx) = routed_ctx(&router);
        let model = "ggml-org/gemma-3-4b-it-GGUF:Q4_K_M";
        let args = json!({"source": "llamacpp", "engine": "llama.cpp", "model": model});
        let response = dispatch_download(&ctx, args.clone());
        assert!(response.ok, "{:?}", response.error);
        let response = dispatch_download(&ctx, args);
        assert!(response.ok, "{:?}", response.error);
        let calls = router.calls();
        assert_eq!(calls.len(), 2, "the re-post resumes; no delete in between");
        assert_eq!(calls[0]["model"], model);
        router.stop();
    }

    #[test]
    fn router_download_failure_rides_the_sse_verdict() {
        let mut router = FakeRouter::start();
        router.set_sse("data: {\"type\":\"download_failed\",\"error\":\"digest mismatch\"}\n\n");
        let (_fx, ctx) = routed_ctx(&router);
        let response = dispatch_download(
            &ctx,
            json!({"source": "llamacpp", "engine": "llama.cpp", "model": "ggml-org/gemma:Q4_K_M"}),
        );
        assert!(!response.ok, "the SSE verdict must refuse");
        let message = response.error.expect("error").message;
        assert!(message.contains("digest mismatch"), "{message}");
        router.stop();
    }

    enum DfAnswer {
        Ok(u64),
        NoField,
        Refused,
    }

    #[derive(Clone)]
    struct FakeNode {
        calls: Arc<Mutex<Vec<(Verb, Value)>>>,
        df: Arc<Mutex<DfAnswer>>,
    }

    impl NodeVerbs for FakeNode {
        fn call(&self, _target: &SshTarget, verb: Verb, args: &Args) -> Result<Value, DispError> {
            self.calls.lock().expect("calls").push((verb, json!(args)));
            match verb {
                Verb::Df => match &*self.df.lock().expect("df") {
                    DfAnswer::Ok(free) => Ok(json!({"path": "/models", "free_bytes": free})),
                    DfAnswer::NoField => Ok(json!({"path": "/models"})),
                    DfAnswer::Refused => Err(DispError::VerbRefused {
                        verb: "df".into(),
                        code: "io".into(),
                        message: "df: no such file or directory".into(),
                    }),
                },
                Verb::Download => Ok(json!({
                    "source": "hf",
                    "model": "org/repo",
                    "status": "downloaded",
                })),
                other => panic!("fake node: unexpected verb {other:?}"),
            }
        }
    }

    impl FakeNode {
        fn new(df: DfAnswer) -> Self {
            Self {
                calls: Arc::new(Mutex::new(Vec::new())),
                df: Arc::new(Mutex::new(df)),
            }
        }

        fn set_df(&self, df: DfAnswer) {
            *self.df.lock().expect("df") = df;
        }

        fn verbs(&self) -> Vec<Verb> {
            self.calls
                .lock()
                .expect("calls")
                .iter()
                .map(|(verb, _)| *verb)
                .collect()
        }
    }

    fn target(node: &str) -> SshTarget {
        SshTarget {
            node: node.to_owned(),
            addr: "10.0.0.5".to_owned(),
            user: "hlm".to_owned(),
        }
    }

    fn request(size_bytes: Option<u64>) -> DownloadRequest {
        DownloadRequest {
            source: "hf".to_owned(),
            model: "org/repo".to_owned(),
            engine: None,
            size_bytes,
        }
    }

    #[test]
    fn llamacpp_request_rides_the_declared_engine() {
        let fake = FakeNode::new(DfAnswer::Ok(1000));
        let downloads = Downloads {
            verbs: fake.clone(),
        };
        let request = DownloadRequest {
            source: "llamacpp".to_owned(),
            model: "ggml-org/gemma:Q4_K_M".to_owned(),
            engine: Some("llama.cpp".to_owned()),
            size_bytes: None,
        };
        downloads
            .download(&target("node-a"), &request)
            .expect("launch");
        let args = fake.calls.lock().expect("calls")[1].1.clone();
        assert_eq!(args["source"], "llamacpp");
        assert_eq!(args["engine"], "llama.cpp");
    }

    #[test]
    fn df_preflight_failure_refuses_and_never_launches() {
        let fake = FakeNode::new(DfAnswer::Refused);
        let downloads = Downloads {
            verbs: fake.clone(),
        };
        let err = downloads
            .download(&target("node-a"), &request(None))
            .expect_err("a failed pre-flight must refuse");
        assert!(matches!(err, DownloadError::Preflight(_)), "{err:?}");
        assert_eq!(
            fake.verbs(),
            vec![Verb::Df],
            "the download must never launch"
        );
    }

    #[test]
    fn df_answer_without_free_bytes_is_a_preflight_failure() {
        let fake = FakeNode::new(DfAnswer::NoField);
        let downloads = Downloads {
            verbs: fake.clone(),
        };
        let err = downloads
            .download(&target("node-a"), &request(None))
            .expect_err("a malformed pre-flight must refuse");
        assert!(matches!(err, DownloadError::Preflight(_)), "{err:?}");
        assert_eq!(fake.verbs(), vec![Verb::Df]);
    }

    #[test]
    fn insufficient_space_refuses_before_launch() {
        let fake = FakeNode::new(DfAnswer::Ok(100));
        let downloads = Downloads {
            verbs: fake.clone(),
        };
        let err = downloads
            .download(&target("node-a"), &request(Some(200)))
            .expect_err("free space below the expected size must refuse");
        assert!(
            matches!(
                err,
                DownloadError::InsufficientSpace {
                    free_bytes: 100,
                    needed_bytes: 200
                }
            ),
            "{err:?}"
        );
        assert_eq!(
            fake.verbs(),
            vec![Verb::Df],
            "the download must never launch"
        );
    }

    #[test]
    fn passing_preflight_launches_the_verb() {
        let fake = FakeNode::new(DfAnswer::Ok(1000));
        let downloads = Downloads {
            verbs: fake.clone(),
        };
        let data = downloads
            .download(&target("node-a"), &request(Some(100)))
            .expect("launch");
        assert_eq!(data["status"], "downloaded");
        assert_eq!(fake.verbs(), vec![Verb::Df, Verb::Download]);
        let args = fake.calls.lock().expect("calls")[1].1.clone();
        assert_eq!(args["source"], "hf");
        assert_eq!(args["model"], "org/repo");
        fake.set_df(DfAnswer::Ok(1));
        let data = downloads
            .download(&target("node-a"), &request(None))
            .expect("launch without a size hint");
        assert_eq!(data["status"], "downloaded");
        assert_eq!(
            fake.verbs(),
            vec![Verb::Df, Verb::Download, Verb::Df, Verb::Download]
        );
    }
}
