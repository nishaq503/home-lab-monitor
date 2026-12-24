//! Per-engine load/unload verb adapters (ticket #79, spec #57 Family 6
//! §Verbs & semantics; ADR-0008).
//!
//! One uniform load/unload UX over five Engines with very different
//! control surfaces. The live-verified facts (spec §Corrections, #48–51)
//! are baked in as per-engine translations:
//!
//! - **Basalt** v0.10.0 is NOT read-only: full control plane —
//!   `POST /v1/load` / `POST /v1/unload` (dynamic).
//! - **llama.cpp** router mode: `POST /models/load` /
//!   `POST /models/unload?wait=1` (dynamic). Single-model mode is
//!   detected from the process cmdline and refused — router mode is
//!   required (#79 AC2). (The router's autoload-on-GET is a collector
//!   fact, #86; these verbs never GET `/models`.)
//! - **Ollama**: load = `POST /api/generate` with `keep_alive: -1`
//!   (preload); stop/unload = `keep_alive: 0` — there is no
//!   `/api/stop` (#48, #79 AC4).
//! - **vLLM** / **SGLang**: model swap is restart-static — load
//!   translates into a restart sequence (stop → swap → start) and
//!   reports it visibly (`restarted`). vLLM `/sleep`+`/wake_up` exist
//!   only under `VLLM_SERVER_DEV_MODE=1` and wake is OOM-fragile on a
//!   shared card: best-effort with bounded retry (#50, #79 AC3).
//!   SGLang dynamic levers are flag- + admin-gated and
//!   `/update_weights_from_disk` is fatal on fp8 — treated as
//!   restart-risky (#51); the adapter never rides those levers.
//!
//! Unload on the restart-static Engines has no honest dynamic
//! translation (one model per process, no unload lever): an honest
//! refusal pointing at `kill` beats a fake success — and a silent
//! process stop would bypass kill's confirmation gate (ADR-0008:
//! confirmations sit above the protocol). Delete is never a Node-side
//! verb (spec §Verbs scope). Confirmations and the audit table sit
//! above the protocol (#82/#106), not here.

use std::time::Duration;

use serde_json::{Value, json};

use crate::dispatcher::NodeError;

/// Wake retry budget: `/wake_up` is OOM-fragile on a shared card —
/// best-effort with bounded retries (spec §Corrections, #50).
const WAKE_ATTEMPTS: usize = 3;
const WAKE_RETRY_DELAY: Duration = Duration::from_millis(100);

/// Tokens that make a `llama-server` process single-model: the router
/// starts without a model argument; the single-model server starts with
/// one (llama.cpp README "Using multiple models" / "Common params").
const SINGLE_MODEL_MARKERS: &[&str] = &[
    "-m",
    "--model",
    "-hf",
    "--hf-repo",
    "-hff",
    "--hf-file",
    "-mu",
    "-dr",
];

/// The load/unload operation, per verb.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Op {
    Load,
    Unload,
}

/// `load` verb: the per-engine translation (#79).
pub fn load(agent: &ureq::Agent, engine: &str, url: &str, model: &str) -> Result<Value, NodeError> {
    match engine {
        "vllm" | "sglang" => restart_translation(agent, engine, url, model, Op::Load),
        _ => dynamic(agent, engine, url, model, Op::Load),
    }
}

/// `unload` verb: the inverse translation (#79).
pub fn unload(
    agent: &ureq::Agent,
    engine: &str,
    url: &str,
    model: &str,
) -> Result<Value, NodeError> {
    match engine {
        "vllm" | "sglang" => restart_translation(agent, engine, url, model, Op::Unload),
        _ => dynamic(agent, engine, url, model, Op::Unload),
    }
}

/// Dynamic translation (Basalt, Ollama, llama.cpp router): one loopback
/// call, no restart. llama.cpp checks the mode first — the management
/// API only exists in router mode.
fn dynamic(
    agent: &ureq::Agent,
    engine: &str,
    url: &str,
    model: &str,
    op: Op,
) -> Result<Value, NodeError> {
    if matches!(engine, "llama.cpp" | "llama.cpp-router") {
        ensure_router_mode(engine)?;
    }
    let (path, body) = dynamic_call(engine, op, model)?;
    let response = http_json(agent, "POST", &format!("{url}{path}"), Some(&body))?;
    let mut out = json!({
        "engine": engine,
        "model": model,
        "mode": "dynamic",
        "restarted": false,
        "warnings": [],
    });
    // Basalt's control answers carry a status; the others don't.
    if let Some(status) = response.get("status").and_then(Value::as_str) {
        out["status"] = json!(status);
    }
    Ok(out)
}

/// The loopback call shape per dynamic Engine: (path, JSON body) — the
/// live-verified recipes (spec §Corrections;
/// docs/research/engine-management-surfaces.md).
fn dynamic_call(engine: &str, op: Op, model: &str) -> Result<(String, Value), NodeError> {
    match engine {
        "basalt" => Ok(match op {
            Op::Load => ("/v1/load".to_owned(), json!({ "model": model })),
            Op::Unload => ("/v1/unload".to_owned(), json!({ "model": model })),
        }),
        // Ollama: preload = generate with `keep_alive: -1`; stop =
        // `keep_alive: 0` — no `/api/stop` exists (#48).
        "ollama" => Ok(match op {
            Op::Load => (
                "/api/generate".to_owned(),
                json!({ "model": model, "keep_alive": -1 }),
            ),
            Op::Unload => (
                "/api/generate".to_owned(),
                json!({ "model": model, "keep_alive": 0 }),
            ),
        }),
        // llama.cpp router: unload waits for the child to exit
        // (`?wait=1`), so the answer confirms the unload.
        "llama.cpp" | "llama.cpp-router" => Ok(match op {
            Op::Load => ("/models/load".to_owned(), json!({ "model": model })),
            Op::Unload => (
                "/models/unload?wait=1".to_owned(),
                json!({ "model": model }),
            ),
        }),
        other => Err(NodeError::Unsupported(format!(
            "no dynamic load/unload adapter for engine {other:?}"
        ))),
    }
}

/// llama.cpp single-model detection (AC2): the dynamic management API
/// only exists in router mode. A `llama-server` carrying a model
/// argument is single-model; the router parent — and its per-model
/// children — is not. No process: the mode is unknowable, so the
/// loopback call answers honestly.
fn ensure_router_mode(engine: &str) -> Result<(), NodeError> {
    let pids = crate::dispatcher::find_engine_pids(crate::dispatcher::engine_tokens(engine))?;
    if pids.is_empty() {
        return Ok(());
    }
    let single_model = pids.iter().all(|pid| {
        crate::dispatcher::read_proc_cmdline(*pid)
            .map(|argv| has_single_model_marker(&argv))
            // Unreadable cmdline (process went away): not a detection.
            .unwrap_or(false)
    });
    if single_model {
        return Err(NodeError::Unsupported(
            "llama.cpp is running in single-model mode; router mode is required for dynamic load/unload"
                .to_owned(),
        ));
    }
    Ok(())
}

/// True when the recorded argv carries a model argument — the
/// single-model `llama-server` shape.
fn has_single_model_marker(argv: &[String]) -> bool {
    argv.iter()
        .any(|arg| SINGLE_MODEL_MARKERS.contains(&arg.as_str()))
}

/// Restart translation (vLLM/SGLang, AC1/AC3): the model swap is a
/// restart sequence — stop → swap the model argument → start — reported
/// visibly (`restarted`). Unload refuses honestly (see module doc).
fn restart_translation(
    agent: &ureq::Agent,
    engine: &str,
    url: &str,
    model: &str,
    op: Op,
) -> Result<Value, NodeError> {
    if op == Op::Unload {
        return Err(NodeError::Unsupported(format!(
            "{engine} serves one model per process with no dynamic unload — stop the Engine with the kill verb"
        )));
    }
    let pids = crate::dispatcher::find_engine_pids(crate::dispatcher::engine_tokens(engine))?;
    if pids.is_empty() {
        return Err(NodeError::Validation(format!(
            "engine {engine} has no running process — the restart translation cannot invent a start command"
        )));
    }
    // Probe every process: the swap point is the model argument in its
    // recorded argv. A process without a recognizable model argument
    // (config-file launch) refuses the whole translation — the config
    // write + restart path is `configure` (#80), not here.
    let mut probed = Vec::with_capacity(pids.len());
    for pid in pids {
        let argv = crate::dispatcher::read_proc_cmdline(pid)?;
        match model_token_index(engine, &argv) {
            Some(idx) => probed.push((pid, argv, idx)),
            None => {
                return Err(NodeError::Validation(format!(
                    "engine {engine} pid {pid} carries no recognizable model argument (config-file launch?) — edit the config (configure) and restart"
                )));
            }
        }
    }
    let differing: Vec<(i32, Vec<String>, usize)> = probed
        .into_iter()
        .filter(|(_, argv, idx)| argv[*idx] != model)
        .collect();
    if differing.is_empty() {
        // Already serving the target: best-effort wake when the Engine
        // is asleep (vLLM dev-mode endpoints only, #50).
        let warnings = if engine == "vllm" {
            wake_if_asleep(agent, url)
        } else {
            Vec::new()
        };
        return Ok(json!({
            "engine": engine,
            "model": model,
            "mode": "restart",
            "restarted": false,
            "warnings": warnings,
        }));
    }
    let mut warnings = Vec::new();
    if engine == "sglang" && model.to_lowercase().contains("fp8") {
        warnings.push(
            "fp8 weights: /update_weights_from_disk is fatal (shape mismatch → rollback fail → process death) — swap treated as restart-risky"
                .to_owned(),
        );
    }
    let mut processes = Vec::with_capacity(differing.len());
    for (pid, mut argv, idx) in differing {
        argv[idx] = model.to_owned();
        let cwd = std::fs::read_link(format!("/proc/{pid}/cwd")).ok();
        let env = crate::dispatcher::read_proc_environ(pid);
        crate::dispatcher::signal_pid(pid, "TERM")?;
        let stopped = crate::dispatcher::wait_exit(pid, crate::dispatcher::RESTART_EXIT_TIMEOUT);
        let new_pid = if stopped {
            Some(crate::dispatcher::respawn(&argv, cwd.as_deref(), &env)?)
        } else {
            None
        };
        processes.push(json!({ "pid": pid, "stopped": stopped, "new_pid": new_pid }));
    }
    Ok(json!({
        "engine": engine,
        "model": model,
        "mode": "restart",
        "restarted": true,
        "warnings": warnings,
        "processes": processes,
    }))
}

/// The index of the model argument in the recorded argv — the swap
/// point of the restart translation. vLLM: `vllm serve MODEL ...`
/// (positional after `serve`). SGLang: `--model-path MODEL` or
/// `sglang serve MODEL ...`. A flag-looking next token means the model
/// comes from a config file — `None` (honest refusal upstream).
fn model_token_index(engine: &str, argv: &[String]) -> Option<usize> {
    match engine {
        "vllm" => token_after(argv, "serve"),
        "sglang" => token_after(argv, "--model-path").or_else(|| token_after(argv, "serve")),
        _ => None,
    }
}

/// The index of the token following `flag`, when present and not itself
/// flag-shaped.
fn token_after(argv: &[String], flag: &str) -> Option<usize> {
    let idx = argv.iter().position(|a| a == flag)? + 1;
    match argv.get(idx) {
        Some(token) if !token.starts_with('-') => Some(idx),
        _ => None,
    }
}

/// Best-effort wake of a sleeping vLLM (AC3): `/is_sleeping` +
/// `/wake_up` exist only under `VLLM_SERVER_DEV_MODE=1` (#50) — a
/// missing endpoint means "not sleeping" and passes silently. Wake is
/// OOM-fragile on a shared card: bounded retries, then a warning —
/// never a fake success, never a verb failure.
fn wake_if_asleep(agent: &ureq::Agent, url: &str) -> Vec<String> {
    let sleeping = http_json(agent, "GET", &format!("{url}/is_sleeping"), None)
        .ok()
        .and_then(|status| status.get("is_sleeping").and_then(Value::as_bool))
        == Some(true);
    if !sleeping {
        return Vec::new();
    }
    let mut last_error = String::new();
    for attempt in 1..=WAKE_ATTEMPTS {
        match http_json(agent, "POST", &format!("{url}/wake_up"), None) {
            Ok(_) => return Vec::new(),
            Err(e) => {
                last_error = e.to_string();
                if attempt < WAKE_ATTEMPTS {
                    std::thread::sleep(WAKE_RETRY_DELAY);
                }
            }
        }
    }
    vec![format!(
        "wake_up failed after {WAKE_ATTEMPTS} attempts: {last_error}"
    )]
}

/// One loopback Engine call: 2xx → parsed JSON body; non-2xx → the
/// Engine's refusal (status + sanitized body); transport failure →
/// refusal. Honest at every step — no fake success (#38 posture).
fn http_json(
    agent: &ureq::Agent,
    method: &str,
    url: &str,
    body: Option<&Value>,
) -> Result<Value, NodeError> {
    let sent = if method == "GET" {
        // GET carries no body in this module (the sleep-state poll).
        agent.get(url).call()
    } else {
        match body {
            Some(body) => agent
                .post(url)
                .header("Content-Type", "application/json")
                .send(body.to_string()),
            None => agent.post(url).send_empty(),
        }
    };
    let mut response = sent.map_err(|e| NodeError::Engine(format!("{method} {url}: {e}")))?;
    let status = response.status().as_u16();
    let text = response
        .body_mut()
        .read_to_string()
        .map_err(|e| NodeError::Engine(format!("{method} {url}: response body: {e}")))?;
    if !(200..300).contains(&status) {
        return Err(engine_refusal(status, &text));
    }
    serde_json::from_str(&text)
        .map_err(|e| NodeError::Engine(format!("http {status}: engine answered non-JSON ({e})")))
}

/// The Engine's own refusal: status + body, control characters
/// output-encoded and bounded (the envelope carries it, not a log).
/// Shared with the download verb's router path (#81).
pub(crate) fn engine_refusal(status: u16, body: &str) -> NodeError {
    let detail = crate::ssh::encode_remote_output(body.as_bytes());
    let detail: String = detail.chars().take(512).collect();
    if detail.is_empty() {
        NodeError::Engine(format!("http {status}"))
    } else {
        NodeError::Engine(format!("http {status}: {detail}"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::{BTreeMap, HashMap, VecDeque};
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Instant;

    use crate::dispatcher::{NodeContext, dispatch_with};

    fn ctx() -> NodeContext {
        NodeContext {
            engines: Vec::new(),
            // Generous under parallel load: a loopback ureq call can
            // exceed 1 s on a busy machine, and a timed-out
            // /is_sleeping GET would read as "not sleeping" and skew
            // the wake-call counts (#57 review).
            http_timeout_s: 5.0,
            models_dir: PathBuf::from("/nonexistent-models"),
            engine_config_paths: HashMap::new(),
            config_error: None,
            tools_dir: None,
            secrets_base: None,
            archive_box: None,
            box_archive_dir: None,
            box_receive_dir: None,
        }
    }

    fn ctx_with_engines(engines: &[(&str, &str)]) -> NodeContext {
        NodeContext {
            engines: engines
                .iter()
                .map(|(id, url)| crate::config::EngineEntry {
                    id: (*id).to_owned(),
                    url: (*url).to_owned(),
                })
                .collect(),
            ..ctx()
        }
    }

    fn dispatch_json(context: &NodeContext, request: &Value) -> crate::dispatcher::Response {
        dispatch_with(request.to_string().as_bytes(), context)
    }

    fn load_request(engine: &str, model: &str) -> Value {
        json!({"verb": "load", "args": {"engine": engine, "model": model}})
    }

    fn unload_request(engine: &str, model: &str) -> Value {
        json!({"verb": "unload", "args": {"engine": engine, "model": model}})
    }

    // --- fake loopback Engine API --------------------------------------

    /// One recorded loopback call: method, path (with query), parsed body.
    #[derive(Debug, Clone)]
    struct Call {
        method: String,
        path: String,
        body: Value,
    }

    #[derive(Default)]
    struct FakeEngineState {
        calls: Mutex<Vec<Call>>,
        /// path → queued (status, body) answers, popped per call;
        /// exhausted queues default to 200 `{}`.
        script: Mutex<BTreeMap<String, VecDeque<(u16, String)>>>,
    }

    /// A loopback fake Engine API: scripted per-path answers and recorded
    /// calls, for per-engine call-sequence assertions (ureq-callable).
    struct FakeEngine {
        base_url: String,
        state: Arc<FakeEngineState>,
        stopping: Arc<AtomicBool>,
        accept: Option<std::thread::JoinHandle<()>>,
    }

    impl FakeEngine {
        fn start() -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").expect("bind fake engine");
            listener.set_nonblocking(true).expect("nonblocking");
            let addr = listener.local_addr().expect("addr");
            let state = Arc::new(FakeEngineState::default());
            let stopping = Arc::new(AtomicBool::new(false));
            let (thread_state, thread_stop) = (Arc::clone(&state), Arc::clone(&stopping));
            let accept = std::thread::spawn(move || {
                while !thread_stop.load(Ordering::SeqCst) {
                    match listener.accept() {
                        Ok((stream, _)) => {
                            stream.set_nonblocking(false).expect("blocking");
                            let conn_state = Arc::clone(&thread_state);
                            std::thread::spawn(move || serve_conn(stream, conn_state));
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
                state,
                stopping,
                accept: Some(accept),
            }
        }

        fn stop(&mut self) {
            self.stopping.store(true, Ordering::SeqCst);
            if let Some(handle) = self.accept.take() {
                let _ = handle.join();
            }
        }

        fn queue(&self, path: &str, answers: &[(u16, &str)]) {
            let mut script = self.state.script.lock().expect("script");
            script.insert(
                path.to_owned(),
                answers
                    .iter()
                    .map(|(status, body)| (*status, (*body).to_owned()))
                    .collect(),
            );
        }

        fn calls(&self) -> Vec<Call> {
            self.state.calls.lock().expect("calls").clone()
        }

        fn calls_to(&self, path: &str) -> Vec<Call> {
            self.calls()
                .into_iter()
                .filter(|c| c.path == path)
                .collect()
        }
    }

    fn serve_conn(stream: TcpStream, state: Arc<FakeEngineState>) {
        let mut writer = std::io::BufWriter::new(stream.try_clone().expect("clone"));
        let mut reader = BufReader::new(stream);
        let mut line = String::new();
        if reader.read_line(&mut line).unwrap_or(0) == 0 {
            return;
        }
        let mut parts = line.split_whitespace();
        let method = parts.next().unwrap_or_default().to_owned();
        let path = parts.next().unwrap_or_default().to_owned();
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
        let body_json: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
        state.calls.lock().expect("calls").push(Call {
            method,
            path: path.clone(),
            body: body_json,
        });
        let (status, resp) = {
            let mut script = state.script.lock().expect("script");
            match script.get_mut(&path) {
                Some(queue) if !queue.is_empty() => {
                    queue.pop_front().expect("non-empty queue answered")
                }
                _ => (200, "{}".to_owned()),
            }
        };
        let reason = if status == 200 { "OK" } else { "Error" };
        let head = format!(
            "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
            resp.len()
        );
        let _ = writer
            .write_all(head.as_bytes())
            .and_then(|()| writer.write_all(resp.as_bytes()))
            .and_then(|()| writer.flush());
    }

    /// A fake Engine process: a shell script carrying the Engine's
    /// binary name (the /proc cmdline token match) that idles until
    /// TERM — the restart translation's clean-stop path. The reaper
    /// thread reaps the child so /proc drops it promptly (wait_exit);
    /// callers assert lifecycle through /proc and the returned pid.
    fn spawn_fake_engine(dir: &Path, name: &str, args: &[&str]) -> i32 {
        let script = dir.join(name);
        std::fs::write(
            &script,
            "#!/bin/sh\ntrap 'kill $CHILD 2>/dev/null; exit 0' TERM\nsleep 300 &\nCHILD=$!\nwait $CHILD\n",
        )
        .expect("write script");
        let mut permissions = std::fs::metadata(&script).expect("metadata").permissions();
        std::os::unix::fs::PermissionsExt::set_mode(&mut permissions, 0o755);
        std::fs::set_permissions(&script, permissions).expect("chmod");
        // ETXTBSY class: the script was just written — retry the
        // transient "Text file busy" spawn (#57 review).
        let mut child =
            crate::testutil::spawn_with_etxtbsy_retry(&script, args).expect("spawn fake engine");
        let pid = i32::try_from(child.id()).expect("pid fits");

        // spawn→/proc visibility race: execve may not have completed
        // when spawn returns — /proc/<pid>/cmdline transiently carries
        // the harness argv and the basename-token scan would miss the
        // fake engine. Wait (bounded) until the scanner sees it.
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let visible =
                crate::dispatcher::find_engine_pids(&[name]).is_ok_and(|pids| pids.contains(&pid));
            if visible || Instant::now() >= deadline {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        std::thread::spawn(move || {
            let _ = child.wait();
        });
        pid
    }

    /// Sweep orphaned fake-engine processes from previous test runs:
    /// scripts of failed runs survive as init-orphans for their sleep
    /// window and would flip detection or restart verdicts. Tokens are
    /// per-test (each Engine token is spawned by exactly one test), so
    /// the sweep never touches a sibling test's process.
    fn sweep_engine_processes(tokens: &[&str]) {
        let pids = crate::dispatcher::find_engine_pids(tokens).expect("proc walk");
        for pid in pids {
            let _ = crate::dispatcher::signal_pid(pid, "KILL");
            assert!(crate::dispatcher::wait_exit(pid, Duration::from_secs(5)));
        }
    }

    // --- dynamic engines: Basalt / Ollama / llama.cpp router -----------

    #[test]
    fn basalt_loads_and_unloads_via_the_control_plane() {
        let mut fake = FakeEngine::start();
        let context = ctx_with_engines(&[("basalt", &fake.base_url)]);
        fake.queue("/v1/load", &[(200, r#"{"status":"loaded"}"#)]);
        let response = dispatch_json(&context, &load_request("basalt", "qwen4"));
        assert!(response.ok, "{:?}", response.error);
        let data = response.data.expect("data");
        assert_eq!(data["engine"], "basalt");
        assert_eq!(data["mode"], "dynamic");
        assert_eq!(data["restarted"], false);
        assert_eq!(data["status"], "loaded");
        assert_eq!(data["warnings"], json!([]));
        let calls = fake.calls();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].method, "POST");
        assert_eq!(calls[0].path, "/v1/load");
        assert_eq!(calls[0].body, json!({ "model": "qwen4" }));

        fake.queue("/v1/unload", &[(200, r#"{"status":"unloaded"}"#)]);
        let response = dispatch_json(&context, &unload_request("basalt", "qwen4"));
        assert!(response.ok, "{:?}", response.error);
        assert_eq!(response.data.expect("data")["status"], "unloaded");
        assert_eq!(fake.calls()[1].path, "/v1/unload");

        // The Engine's refusal rides back honestly (status + reason).
        fake.queue("/v1/load", &[(409, r#"{"reason":"busy"}"#)]);
        let response = dispatch_json(&context, &load_request("basalt", "qwen4"));
        assert!(!response.ok);
        let error = response.error.expect("error");
        assert_eq!(error.code, "engine");
        assert!(error.message.contains("409"), "{}", error.message);
        assert!(error.message.contains("busy"), "{}", error.message);

        // Unreachable Engine: honest refusal, never a fake success.
        let dead = ctx_with_engines(&[("basalt", "http://127.0.0.1:1")]);
        let response = dispatch_json(&dead, &load_request("basalt", "qwen4"));
        assert!(!response.ok);
        assert_eq!(response.error.expect("error").code, "engine");
        fake.stop();
    }

    #[test]
    fn ollama_stop_rides_keep_alive_zero() {
        let mut fake = FakeEngine::start();
        let context = ctx_with_engines(&[("ollama", &fake.base_url)]);
        // Load: preload with keep_alive -1 (empty-prompt generate).
        let response = dispatch_json(&context, &load_request("ollama", "llama3.2"));
        assert!(response.ok, "{:?}", response.error);
        assert_eq!(response.data.expect("data")["mode"], "dynamic");
        // Stop: keep_alive 0 — no /api/stop exists (#48, AC4).
        let response = dispatch_json(&context, &unload_request("ollama", "llama3.2"));
        assert!(response.ok, "{:?}", response.error);
        let calls = fake.calls();
        assert_eq!(
            calls
                .iter()
                .map(|c| (c.method.as_str(), c.path.as_str()))
                .collect::<Vec<_>>(),
            [("POST", "/api/generate"), ("POST", "/api/generate")]
        );
        assert_eq!(calls[0].body["model"], "llama3.2");
        assert_eq!(calls[0].body["keep_alive"], -1);
        assert_eq!(calls[1].body["keep_alive"], 0);
        assert!(!calls.iter().any(|c| c.path.contains("stop")));
        fake.stop();
    }

    #[test]
    fn llama_router_mode_is_required_and_dynamic() {
        let dir = tempfile::tempdir().expect("tmp dir");
        sweep_engine_processes(&["llama-server", "llama-service"]);
        let mut fake = FakeEngine::start();
        let model = "ggml-org/gemma-3-4b-it-GGUF:Q4_K_M";

        // Router mode: the management API answers dynamically. The
        // router-shaped process (no model argument) is what detection
        // sees; the phases stay sequential in one test so no parallel
        // test's process can flip the mode verdict.
        let router_pid =
            spawn_fake_engine(dir.path(), "llama-server", &["--models-dir", "/srv/models"]);
        let context = ctx_with_engines(&[("llama.cpp-router", &fake.base_url)]);
        fake.queue("/models/load", &[(200, r#"{"success":true}"#)]);
        let response = dispatch_json(&context, &load_request("llama.cpp-router", model));
        assert!(response.ok, "{:?}", response.error);
        assert_eq!(response.data.expect("data")["mode"], "dynamic");
        // Unload waits for the child to exit (?wait=1).
        fake.queue("/models/unload?wait=1", &[(200, r#"{"success":true}"#)]);
        let response = dispatch_json(&context, &unload_request("llama.cpp-router", model));
        assert!(response.ok, "{:?}", response.error);
        let calls = fake.calls();
        assert_eq!(
            calls.iter().map(|c| c.path.as_str()).collect::<Vec<_>>(),
            ["/models/load", "/models/unload?wait=1"]
        );
        assert_eq!(calls[1].body, json!({ "model": model }));
        crate::dispatcher::signal_pid(router_pid, "KILL").expect("kill fake");
        assert!(crate::dispatcher::wait_exit(
            router_pid,
            Duration::from_secs(5)
        ));

        // Single-model mode: detected from the process cmdline and
        // refused with the required-mode warning (AC2) — both verbs.
        let pid = spawn_fake_engine(dir.path(), "llama-server", &["-m", "/x.gguf"]);
        let context = ctx_with_engines(&[("llama.cpp", "http://127.0.0.1:1")]);
        let response = dispatch_json(&context, &load_request("llama.cpp", "model.gguf"));
        assert!(!response.ok);
        let error = response.error.expect("error");
        assert_eq!(error.code, "unsupported");
        assert!(error.message.contains("router mode"), "{}", error.message);
        let response = dispatch_json(&context, &unload_request("llama.cpp", "model.gguf"));
        assert!(!response.ok);
        assert_eq!(response.error.expect("error").code, "unsupported");
        crate::dispatcher::signal_pid(pid, "KILL").expect("kill fake");
        assert!(crate::dispatcher::wait_exit(pid, Duration::from_secs(5)));
        fake.stop();
    }

    // --- restart-static engines: vLLM / SGLang --------------------------

    #[test]
    fn vllm_swap_restarts_visibly_and_wake_retries() {
        let dir = tempfile::tempdir().expect("tmp dir");
        let mut fake = FakeEngine::start();
        let context = ctx_with_engines(&[("vllm", &fake.base_url)]);
        sweep_engine_processes(&["vllm"]);

        // Nothing running: the translation cannot invent a start.
        let response = dispatch_json(&context, &load_request("vllm", "NewModel"));
        assert!(!response.ok);
        assert_eq!(response.error.expect("error").code, "validation");

        // The fake Engine serves OldModel.
        let pid = spawn_fake_engine(dir.path(), "vllm", &["serve", "OldModel"]);

        // Already serving the target while asleep: wake retries, then
        // succeeds — no restart, no warning (AC3).
        fake.queue("/is_sleeping", &[(200, r#"{"is_sleeping":true}"#)]);
        fake.queue("/wake_up", &[(500, r#"{"error":"oom"}"#), (200, "{}")]);
        let response = dispatch_json(&context, &load_request("vllm", "OldModel"));
        assert!(response.ok, "{:?}", response.error);
        let data = response.data.expect("data");
        assert_eq!(data["mode"], "restart");
        assert_eq!(data["restarted"], false);
        assert_eq!(data["warnings"], json!([]));
        assert_eq!(fake.calls_to("/wake_up").len(), 2);
        assert!(Path::new(&format!("/proc/{pid}")).exists());

        // Wake stays OOM-fragile: three failed attempts → a warning,
        // still not a verb failure (best-effort).
        fake.queue("/is_sleeping", &[(200, r#"{"is_sleeping":true}"#)]);
        fake.queue(
            "/wake_up",
            &[
                (500, r#"{"error":"oom"}"#),
                (500, r#"{"error":"oom"}"#),
                (500, r#"{"error":"oom"}"#),
            ],
        );
        let response = dispatch_json(&context, &load_request("vllm", "OldModel"));
        assert!(response.ok, "{:?}", response.error);
        let data = response.data.expect("data");
        let warnings = data["warnings"].as_array().expect("warnings");
        assert_eq!(warnings.len(), 1);
        assert!(
            warnings[0]
                .as_str()
                .expect("warning")
                .contains("3 attempts")
        );
        assert_eq!(fake.calls_to("/wake_up").len(), 5);

        // Model swap: the restart sequence — stop → swap → start,
        // reported visibly (AC1).
        let response = dispatch_json(&context, &load_request("vllm", "NewModel"));
        assert!(response.ok, "{:?}", response.error);
        let data = response.data.expect("data");
        assert_eq!(data["restarted"], true);
        let processes = data["processes"].as_array().expect("processes");
        assert_eq!(processes.len(), 1);
        assert_eq!(processes[0]["pid"], pid);
        assert_eq!(processes[0]["stopped"], true);
        let new_pid = processes[0]["new_pid"].as_i64().expect("new_pid");
        assert!(new_pid > 0);
        // The respawn rides the same spawn→/proc visibility race as
        // spawn_fake_engine (#57 review): execve may not have completed
        // when respawn returns, so the transient cmdline carries the
        // harness argv. Wait (bounded, 10 ms poll) until the swapped
        // model is visible, then assert.
        let cmdline_path = format!("/proc/{new_pid}/cmdline");
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let cmdline = std::fs::read(&cmdline_path).expect("new cmdline");
            if String::from_utf8_lossy(&cmdline).contains("NewModel") {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "respawned argv never carried the swapped model: {cmdline_path}"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
        // No wake call rode the restart path (the fresh process is up).
        assert_eq!(fake.calls_to("/wake_up").len(), 5);
        crate::dispatcher::signal_pid(new_pid as i32, "TERM").expect("kill respawn");
        fake.stop();
    }

    #[test]
    fn sglang_fp8_swap_is_restart_risky() {
        let dir = tempfile::tempdir().expect("tmp dir");
        sweep_engine_processes(&["sglang"]);
        let context = ctx_with_engines(&[("sglang", "http://127.0.0.1:1")]);

        // Config-file launch: no model argument in argv — honest refusal.
        let pid = spawn_fake_engine(dir.path(), "sglang", &["serve", "--config", "/x.yaml"]);
        let response = dispatch_json(&context, &load_request("sglang", "org/model"));
        assert!(!response.ok);
        assert_eq!(response.error.expect("error").code, "validation");
        crate::dispatcher::signal_pid(pid, "KILL").expect("kill fake");
        assert!(crate::dispatcher::wait_exit(pid, Duration::from_secs(5)));

        // fp8 swap: the restart translation carries the restart-risky
        // warning (the dynamic lever is fatal on fp8, #51).
        let pid = spawn_fake_engine(dir.path(), "sglang", &["serve", "OldModel"]);
        let response = dispatch_json(&context, &load_request("sglang", "org/model-FP8"));
        assert!(response.ok, "{:?}", response.error);
        let data = response.data.expect("data");
        assert_eq!(data["restarted"], true);
        let warnings = data["warnings"].as_array().expect("warnings");
        assert_eq!(warnings.len(), 1);
        assert!(warnings[0].as_str().expect("warning").contains("fp8"));
        let new_pid = data["processes"][0]["new_pid"].as_i64().expect("new_pid");
        crate::dispatcher::signal_pid(new_pid as i32, "TERM").expect("kill respawn");
    }

    #[test]
    fn static_engines_refuse_unload_honestly() {
        // No process, no fake server: the refusal precedes both — and
        // points at kill (whose confirmation gate sits above the
        // protocol, ADR-0008).
        let context = ctx_with_engines(&[("vllm", "http://127.0.0.1:1")]);
        let response = dispatch_json(&context, &unload_request("vllm", "org/model"));
        assert!(!response.ok);
        let error = response.error.expect("error");
        assert_eq!(error.code, "unsupported");
        assert!(error.message.contains("kill"), "{}", error.message);
        let context = ctx_with_engines(&[("sglang", "http://127.0.0.1:1")]);
        let response = dispatch_json(&context, &unload_request("sglang", "org/model"));
        assert!(!response.ok);
        assert_eq!(response.error.expect("error").code, "unsupported");
    }

    // --- trust boundary -------------------------------------------------

    #[test]
    fn load_unload_validation_gates_at_the_trust_boundary() {
        let context = ctx_with_engines(&[("basalt", "http://127.0.0.1:1")]);
        for request in [
            // Missing model.
            json!({"verb": "load", "args": {"engine": "basalt"}}),
            json!({"verb": "unload", "args": {"engine": "basalt"}}),
            // Injection-shaped model name: refused before any call.
            json!({"verb": "load", "args": {"engine": "basalt", "model": "m; rm -rf /"}}),
            json!({"verb": "unload", "args": {"engine": "basalt", "model": "../etc"}}),
            // Undeclared engine.
            json!({"verb": "load", "args": {"engine": "vllm", "model": "m"}}),
            // Wrong-typed model.
            json!({"verb": "load", "args": {"engine": "basalt", "model": 42}}),
        ] {
            let response = dispatch_json(&context, &request);
            assert!(!response.ok, "{request} must be refused");
            assert_eq!(
                response.error.expect("error").code,
                "validation",
                "{request}"
            );
        }
    }

    // --- pure translation shapes ------------------------------------------

    #[test]
    fn dynamic_call_shapes_match_the_verified_recipes() {
        assert_eq!(
            dynamic_call("basalt", Op::Load, "m").expect("shape"),
            ("/v1/load".to_owned(), json!({ "model": "m" }))
        );
        assert_eq!(
            dynamic_call("basalt", Op::Unload, "m").expect("shape"),
            ("/v1/unload".to_owned(), json!({ "model": "m" }))
        );
        assert_eq!(
            dynamic_call("ollama", Op::Load, "m").expect("shape"),
            (
                "/api/generate".to_owned(),
                json!({ "model": "m", "keep_alive": -1 })
            )
        );
        assert_eq!(
            dynamic_call("ollama", Op::Unload, "m").expect("shape"),
            (
                "/api/generate".to_owned(),
                json!({ "model": "m", "keep_alive": 0 })
            )
        );
        assert_eq!(
            dynamic_call("llama.cpp", Op::Load, "m").expect("shape"),
            ("/models/load".to_owned(), json!({ "model": "m" }))
        );
        assert_eq!(
            dynamic_call("llama.cpp-router", Op::Unload, "m").expect("shape"),
            ("/models/unload?wait=1".to_owned(), json!({ "model": "m" }))
        );
        assert!(dynamic_call("vllm", Op::Load, "m").is_err());
    }

    #[test]
    fn model_token_extraction_reads_recorded_argv_shapes() {
        let argv =
            |parts: &[&str]| -> Vec<String> { parts.iter().map(|s| (*s).to_owned()).collect() };
        // vllm serve MODEL (the documented launch shape).
        assert_eq!(
            model_token_index(
                "vllm",
                &argv(&["vllm", "serve", "Qwen/Qwen3-0.6B", "--port", "8000"])
            ),
            Some(2)
        );
        // Config-file launch: the token after `serve` is flag-shaped.
        assert_eq!(
            model_token_index("vllm", &argv(&["vllm", "serve", "--config", "config.yaml"])),
            None
        );
        // sglang serve MODEL_PATH (positional).
        assert_eq!(
            model_token_index(
                "sglang",
                &argv(&["sglang", "serve", "Qwen/Qwen3-0.6B", "--host", "127.0.0.1"])
            ),
            Some(2)
        );
        // sglang.launch_server --model-path MODEL (flag pair).
        assert_eq!(
            model_token_index(
                "sglang",
                &argv(&[
                    "python3",
                    "-m",
                    "sglang.launch_server",
                    "--model-path",
                    "org/model",
                    "--port",
                    "30000"
                ])
            ),
            Some(4)
        );
        assert_eq!(
            model_token_index("basalt", &argv(&["basalt", "serve"])),
            None
        );
    }

    #[test]
    fn single_model_detection_reads_model_markers() {
        let argv =
            |parts: &[&str]| -> Vec<String> { parts.iter().map(|s| (*s).to_owned()).collect() };
        // Single-model shapes carry a model argument.
        assert!(has_single_model_marker(&argv(&[
            "llama-server",
            "-m",
            "/x.gguf"
        ])));
        assert!(has_single_model_marker(&argv(&[
            "llama-server",
            "--model",
            "/x.gguf"
        ])));
        assert!(has_single_model_marker(&argv(&[
            "llama-server",
            "-hf",
            "org/repo:Q4"
        ])));
        // Router shapes carry none (the parent, the service daemon);
        // `--models-dir` is not a model marker.
        assert!(!has_single_model_marker(&argv(&[
            "llama-server",
            "--models-dir",
            "/srv/models"
        ])));
        assert!(!has_single_model_marker(&argv(&[
            "llama", "service", "start", "--port", "9931"
        ])));
    }
}
