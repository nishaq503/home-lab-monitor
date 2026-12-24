use std::collections::BTreeMap;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::Value;

use crate::audit::record_agent;
use crate::bridge::{INFORM_ONLY_METHODS, lock, render_request, sleep_chunked};
use crate::delivery::SuppressionGate;
use crate::interaction::{DigestItem, InboundBatch, InboundRouter, Interaction};
use crate::slack::{CHANNEL_ALERTS, CHANNEL_LOGS, SlackTransport, repo_channel};
use crate::store::Store;

pub const DEFAULT_DIGEST_CADENCE: Duration = Duration::from_mins(30);

pub(crate) const DIGEST_COMMAND: &str = "digest";

const SPOOL_POLL: Duration = Duration::from_millis(500);

pub struct Routing {
    transport: Arc<SlackTransport>,
    interaction: Arc<Interaction>,
    repos: Vec<String>,
    gate: SuppressionGate,
    cadence: Duration,
    queue: Mutex<Vec<DigestItem>>,
    store: Option<Arc<Store>>,
    stopping: Arc<AtomicBool>,
    threads: Mutex<Vec<std::thread::JoinHandle<()>>>,
}

impl Routing {
    pub fn new(
        transport: Arc<SlackTransport>,
        interaction: Arc<Interaction>,
        repos: Vec<String>,
        gate: SuppressionGate,
        cadence: Duration,
        hooks_spool: Option<PathBuf>,
        store: Option<Arc<Store>>,
    ) -> Arc<Self> {
        let routing = Arc::new(Self {
            transport,
            interaction,
            repos,
            gate,
            cadence,
            queue: Mutex::new(Vec::new()),
            store,
            stopping: Arc::new(AtomicBool::new(false)),
            threads: Mutex::new(Vec::new()),
        });
        {
            let mut threads = lock(&routing.threads);
            if let Some(handle) = spawn_digest(Arc::clone(&routing)) {
                threads.push(handle);
            }
            let watcher = hooks_spool.and_then(|spool| {
                spawn_watcher(spool, Arc::clone(&routing), Arc::clone(&routing.stopping))
            });
            if let Some(handle) = watcher {
                threads.push(handle);
            }
        }
        routing
    }

    pub fn alert(&self, target: &str, text: &str) {
        if self.gate.suppressed_now() {
            tracing::debug!(target, "routing: #alerts soft ping suppressed");
            if let Some(store) = &self.store {
                record_agent(store, "alert", Some(target), None, "suppressed");
            }
            return;
        }
        if let Err(e) = self.transport.post_bridge(CHANNEL_ALERTS, text, None) {
            tracing::error!(target, error = %e, "routing: #alerts soft ping failed");
        }
    }

    pub fn frame(&self, repo: &str, frame: &Value) {
        if let Err(e) = self
            .transport
            .post_bridge(CHANNEL_LOGS, &frame.to_string(), None)
        {
            tracing::debug!(repo, error = %e, "routing: #logs dump failed");
        }
        if let Some(line) = frame_digest_line(frame) {
            lock(&self.queue).push(DigestItem {
                repo: repo.to_owned(),
                text: line,
            });
        }
        let method = frame.get("method").and_then(Value::as_str).unwrap_or("");
        if frame.get("type").and_then(Value::as_str) == Some("extension_ui_request")
            && !INFORM_ONLY_METHODS.contains(&method)
        {
            let title = frame
                .get("title")
                .and_then(Value::as_str)
                .filter(|t| !t.trim().is_empty())
                .unwrap_or(if method.is_empty() {
                    "a question"
                } else {
                    method
                });
            self.alert(repo, &format!("repo `{repo}` blocked on: {title}"));
        }
    }

    pub fn digest_now(&self, repo: Option<&str>) {
        self.flush(repo);
    }

    pub fn stop(&self) {
        self.stopping.store(true, Ordering::SeqCst);
        for thread in std::mem::take(&mut *lock(&self.threads)) {
            if let Err(e) = thread.join() {
                tracing::error!(error = ?e, "routing: thread failed");
            }
        }
    }

    fn flush(&self, only: Option<&str>) {
        if self.gate.suppressed_now() {
            tracing::debug!("routing: digest delivery suppressed");
            return;
        }
        let queued = std::mem::take(&mut *lock(&self.queue));
        let drained = self.interaction.drain_digest();
        let mut items: Vec<DigestItem> = Vec::with_capacity(queued.len() + drained.len());
        let mut held: Vec<DigestItem> = Vec::new();
        for item in queued.into_iter().chain(drained) {
            match only {
                Some(repo) if item.repo != repo => held.push(item),
                _ => items.push(item),
            }
        }
        if !held.is_empty() {
            lock(&self.queue).extend(held);
        }
        if items.is_empty() {
            return;
        }
        let mut groups: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
        for item in &items {
            groups.entry(&item.repo).or_default().push(&item.text);
        }
        for (repo, lines) in groups {
            let text = format!("digest —\n{}", lines.join("\n"));
            if let Err(e) = self.transport.post_bridge(&repo_channel(repo), &text, None) {
                tracing::error!(repo, error = %e, "routing: digest post failed");
            }
        }
    }

    fn repo_of_channel(&self, channel: &str) -> Option<&str> {
        self.repos
            .iter()
            .map(String::as_str)
            .find(|repo| repo_channel(repo) == channel)
    }
}

impl InboundRouter for Routing {
    fn route(&self, batch: InboundBatch<'_>) {
        let repo = self.repo_of_channel(batch.channel);
        let mut passthrough: Vec<Value> = Vec::new();
        for message in batch.messages {
            let asked = repo.is_some()
                && message.get("user").is_some()
                && message
                    .get("text")
                    .and_then(Value::as_str)
                    .is_some_and(|t| t.trim().eq_ignore_ascii_case(DIGEST_COMMAND));
            if asked {
                if let Some(store) = &self.store {
                    record_agent(store, "command", Some(batch.channel), None, "ok");
                }
                self.digest_now(repo);
            } else {
                passthrough.push(message.clone());
            }
        }
        if !passthrough.is_empty() {
            self.interaction.route(InboundBatch {
                channel: batch.channel,
                messages: &passthrough,
            });
        }
    }

    fn tick(&self) {
        self.interaction.tick();
    }
}

fn frame_digest_line(frame: &Value) -> Option<String> {
    let label = match frame.get("type").and_then(Value::as_str)? {
        "prompt_result" | "session_settled" => "turn settled",
        "subagent_lifecycle" => "subagent lifecycle",
        "progress" => "progress",
        _ => return None,
    };
    let detail = ["status", "phase", "name"]
        .iter()
        .find_map(|key| frame.get(*key).and_then(Value::as_str));
    Some(match detail {
        Some(detail) => format!("{label}: {detail}"),
        None => label.to_owned(),
    })
}

fn spawn_digest(routing: Arc<Routing>) -> Option<std::thread::JoinHandle<()>> {
    let cadence = routing.cadence;
    let stopping = Arc::clone(&routing.stopping);
    match std::thread::Builder::new()
        .name("routing-digest".to_owned())
        .spawn(move || {
            loop {
                if stopping.load(Ordering::SeqCst) || !sleep_chunked(cadence, &stopping) {
                    break;
                }
                routing.flush(None);
            }
        }) {
        Ok(handle) => Some(handle),
        Err(e) => {
            tracing::error!(error = %e, "routing: digest thread failed to spawn");
            None
        }
    }
}

fn spawn_watcher(
    spool: PathBuf,
    routing: Arc<Routing>,
    stopping: Arc<AtomicBool>,
) -> Option<std::thread::JoinHandle<()>> {
    match std::thread::Builder::new()
        .name("routing-tui-watch".to_owned())
        .spawn(move || {
            let mut offset = 0u64;
            let mut seen: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
            loop {
                if stopping.load(Ordering::SeqCst) {
                    break;
                }
                match read_new_lines(&spool, &mut offset) {
                    Ok(lines) => {
                        for line in lines {
                            let Some((target, detail)) = blocked_signal(&line) else {
                                continue;
                            };
                            let key = format!(
                                "{target}|{}",
                                serde_json::from_str::<Value>(&line)
                                    .ok()
                                    .and_then(|f| f
                                        .get("id")
                                        .and_then(Value::as_str)
                                        .map(str::to_owned))
                                    .unwrap_or_else(|| line.clone())
                            );
                            if !seen.insert(key) {
                                continue;
                            }
                            routing.alert(
                                &target,
                                &format!(
                                    "TUI session `{target}` blocked — observe-only \
                                     (no RPC attach): {detail}"
                                ),
                            );
                        }
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    Err(e) => tracing::warn!(error = %e, "routing: hooks spool read failed"),
                }
                if !sleep_chunked(SPOOL_POLL, &stopping) {
                    break;
                }
            }
        }) {
        Ok(handle) => Some(handle),
        Err(e) => {
            tracing::error!(error = %e, "routing: TUI watcher thread failed to spawn");
            None
        }
    }
}

fn read_new_lines(path: &Path, offset: &mut u64) -> std::io::Result<Vec<String>> {
    let mut file = File::open(path)?;
    let len = file.metadata()?.len();
    if len < *offset {
        *offset = 0;
    }
    if len == *offset {
        return Ok(Vec::new());
    }
    file.seek(SeekFrom::Start(*offset))?;
    let mut buf = Vec::new();
    file.read_to_end(&mut buf)?;
    let mut lines = Vec::new();
    let mut consumed = 0usize;
    let mut rest = buf.as_slice();
    while let Some(pos) = rest.iter().position(|&b| b == b'\n') {
        let text = String::from_utf8_lossy(&rest[..pos]).trim_end().to_owned();
        if !text.is_empty() {
            lines.push(text);
        }
        consumed += pos + 1;
        rest = &rest[pos + 1..];
    }
    *offset += consumed as u64;
    Ok(lines)
}

fn blocked_signal(line: &str) -> Option<(String, String)> {
    let frame = serde_json::from_str::<Value>(line).ok()?;
    let method = frame.get("method").and_then(Value::as_str).unwrap_or("");
    let question = frame.get("type").and_then(Value::as_str) == Some("extension_ui_request")
        && !INFORM_ONLY_METHODS.contains(&method);
    let explicit = frame.get("blocked").and_then(Value::as_bool) == Some(true);
    if !question && !explicit {
        return None;
    }
    let target = frame
        .get("repo")
        .and_then(Value::as_str)
        .or_else(|| frame.get("session").and_then(Value::as_str))
        .unwrap_or("tui");
    let detail = if question {
        render_request(&frame)
    } else {
        frame
            .get("text")
            .and_then(Value::as_str)
            .unwrap_or("blocked")
            .to_owned()
    };
    Some((target.to_owned(), detail))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bridge::SessionsRegistry;
    use crate::interaction::{DEFAULT_DEFER_WAIT, InteractionChat};
    use crate::slack::fake::{FakeSlack, channel_calls, test_cfg, token, wait_until};
    use crate::slack::{BRIDGE_MARKER, SlackTransport};
    use serde_json::json;
    use std::time::Instant;

    const CHOICE_FRAME: &str = r#"{"type":"extension_ui_request","id":"q1","method":"select","title":"Allow tool: bash","options":["Approve","Deny"]}"#;

    struct Harness {
        dir: tempfile::TempDir,
        fake: FakeSlack,
        routing: Arc<Routing>,
        interaction: Arc<Interaction>,
        store: Arc<Store>,
        clock: Arc<Mutex<Instant>>,
    }

    impl Harness {
        fn start(cadence: Duration, spool: Option<PathBuf>, maintenance: bool) -> Self {
            let dir = tempfile::tempdir().expect("tmp");
            let fake = FakeSlack::start();
            let store = Arc::new(
                Store::open(&dir.path().join("monitor.db"), "test-node", &["basalt"])
                    .expect("open store"),
            );
            let transport = SlackTransport::start(
                test_cfg(&fake, vec!["webapp".to_owned(), "api".to_owned()]),
                token(),
                Some(Arc::clone(&store)),
            )
            .expect("start");
            let sessions: SessionsRegistry = BTreeMap::new();
            let clock = Arc::new(Mutex::new(Instant::now()));
            let clock_fn: Arc<dyn Fn() -> Instant + Send + Sync> = {
                let clock = Arc::clone(&clock);
                Arc::new(move || *lock(&clock))
            };
            let chat: Arc<dyn InteractionChat> = transport.clone();
            let interaction = Arc::new(Interaction::new(
                chat,
                Arc::new(Mutex::new(sessions)),
                Some(Arc::clone(&store)),
                clock_fn,
            ));
            let routing = Routing::new(
                transport.clone(),
                Arc::clone(&interaction),
                vec!["webapp".to_owned(), "api".to_owned()],
                SuppressionGate::new(None, Arc::new(AtomicBool::new(maintenance))),
                cadence,
                spool,
                Some(Arc::clone(&store)),
            );
            Self {
                dir,
                fake,
                routing,
                interaction,
                store,
                clock,
            }
        }

        fn posts_to(&self, channel: &str) -> Vec<String> {
            channel_calls(&self.fake.state, "chat.postMessage", channel)
                .iter()
                .map(|c| c.params["text"].as_str().unwrap_or_default().to_owned())
                .collect()
        }

        fn audit_verbs(&self) -> Vec<(Option<String>, Option<String>, String)> {
            self.store
                .audit_events(50)
                .expect("audit rows")
                .iter()
                .map(|r| (r.verb.clone(), r.target.clone(), r.result.clone()))
                .collect()
        }

        fn advance(&self, by: Duration) {
            *lock(&self.clock) += by;
        }
    }

    fn settled() -> Value {
        json!({"type": "session_settled"})
    }

    #[test]
    fn routine_events_batch_into_the_digest_at_the_cadence_when_non_empty() {
        let h = Harness::start(Duration::from_millis(50), None, false);
        std::thread::sleep(Duration::from_millis(250));
        assert!(
            h.posts_to("Crepo-webapp").is_empty(),
            "an empty queue posted: {:?}",
            h.posts_to("Crepo-webapp")
        );
        h.routing.frame("webapp", &settled());
        assert!(
            wait_until(Duration::from_secs(5), || h
                .posts_to("Crepo-webapp")
                .iter()
                .any(|t| t.contains("digest —"))),
            "the digest never posted: {:?}",
            h.posts_to("Crepo-webapp")
        );
        let posts = h.posts_to("Crepo-webapp");
        let digest = posts
            .iter()
            .find(|t| t.contains("digest —"))
            .expect("digest")
            .clone();
        assert!(digest.contains("turn settled"), "{digest}");
        assert!(
            digest.starts_with(BRIDGE_MARKER),
            "Bridge posts carry the reserved marker: {digest}"
        );
        h.routing.stop();
    }

    #[test]
    fn on_demand_digest_composes_now_and_is_repo_scoped() {
        let h = Harness::start(Duration::from_secs(600), None, false);
        h.routing.frame("webapp", &settled());
        h.routing.frame("api", &settled());
        h.routing.digest_now(Some("webapp"));
        let webapp = h.posts_to("Crepo-webapp");
        assert_eq!(
            webapp.iter().filter(|t| t.contains("digest —")).count(),
            1,
            "{webapp:?}"
        );
        assert!(h.posts_to("Crepo-api").is_empty(), "api posted early");
        h.routing.digest_now(None);
        assert!(
            h.posts_to("Crepo-api")
                .iter()
                .any(|t| t.contains("digest —")),
            "the held api item never delivered: {:?}",
            h.posts_to("Crepo-api")
        );
        h.routing.stop();
    }

    #[test]
    fn the_drain_queue_handoff_composes_into_the_digest() {
        let h = Harness::start(Duration::from_secs(600), None, false);
        let frame: Value = serde_json::from_str(CHOICE_FRAME).expect("frame");
        h.interaction.question("webapp", &frame);
        let posted = "0000000000.000001";
        h.routing.route(InboundBatch {
            channel: "repo-webapp",
            messages: &[json!({"ts": posted, "reactions": [{"name": "clock3", "user": "U1"}]})],
        });
        for ping in 1..=3 {
            h.advance(DEFAULT_DEFER_WAIT);
            h.routing.tick();
            assert!(
                h.posts_to("Crepo-webapp")
                    .iter()
                    .any(|t| t.contains(&format!("reminder {ping}/3"))),
                "reminder {ping} never posted: {:?}",
                h.posts_to("Crepo-webapp")
            );
        }
        h.advance(DEFAULT_DEFER_WAIT);
        h.routing.tick();
        assert!(
            !h.interaction.stale_blocked().is_empty(),
            "the stale-blocked mark never landed"
        );
        h.routing.digest_now(None);
        let posts = h.posts_to("Crepo-webapp");
        let digest = posts
            .iter()
            .find(|t| t.contains("digest —"))
            .expect("digest")
            .clone();
        assert!(
            digest.contains("deferred question exhausted its reminders")
                && digest.contains("Allow tool: bash"),
            "{digest}"
        );
        h.routing.stop();
    }

    #[test]
    fn maintenance_suppresses_delivery_only_and_recording_stands() {
        let h = Harness::start(Duration::from_secs(600), None, true);
        h.routing.alert("webapp", "repo `webapp` blocked on: x");
        assert!(
            h.posts_to("Calerts").is_empty(),
            "a suppressed soft ping posted: {:?}",
            h.posts_to("Calerts")
        );
        assert!(
            h.audit_verbs().iter().any(|(v, t, r)| {
                v.as_deref() == Some("alert") && t.as_deref() == Some("webapp") && r == "suppressed"
            }),
            "the suppressed ping was not recorded: {:?}",
            h.audit_verbs()
        );
        h.routing.frame("webapp", &settled());
        h.routing.digest_now(None);
        assert!(
            h.posts_to("Crepo-webapp")
                .iter()
                .all(|t| !t.contains("digest —")),
            "a suppressed digest posted: {:?}",
            h.posts_to("Crepo-webapp")
        );
        assert!(!h.posts_to("Clogs").is_empty(), "the raw dump never posted");
        h.routing.stop();
    }

    #[test]
    fn agent_notifications_never_ride_the_rule_engine() {
        let server = tiny_http::Server::http("127.0.0.1:0").expect("bind webhook");
        let port = match server.server_addr() {
            tiny_http::ListenAddr::IP(addr) => addr.port(),
            tiny_http::ListenAddr::Unix(_) => panic!("unix listen address"),
        };
        let received = Arc::new(Mutex::new(0usize));
        let counter = Arc::clone(&received);
        std::thread::spawn(move || {
            for mut request in server.incoming_requests() {
                let mut body = String::new();
                let _ = request.as_reader().read_to_string(&mut body);
                *counter.lock().expect("counter") += 1;
                let _ = request.respond(tiny_http::Response::from_string("ok"));
            }
        });
        let h = Harness::start(Duration::from_millis(50), None, false);
        let delivery = crate::delivery::Delivery::new(
            crate::delivery::DeliveryConfig {
                webhook_url: Some(format!("http://127.0.0.1:{port}")),
                ..Default::default()
            },
            Arc::new(AtomicBool::new(false)),
            None,
            2.0,
        );
        delivery.deliver(&crate::delivery::AlertEvent {
            tier: crate::rules::Tier::Warning,
            rule: "gpu_temp".to_owned(),
            target: "basalt".to_owned(),
            value: Some(82.0),
            ts: 1_000.0,
            resolved: false,
        });
        assert!(
            wait_until(Duration::from_secs(5), || *received
                .lock()
                .expect("counter")
                >= 1),
            "the rule alert never reached the webhook"
        );
        h.routing.alert("webapp", "repo `webapp` blocked on: x");
        h.routing.frame("webapp", &settled());
        assert!(
            wait_until(Duration::from_secs(5), || h
                .posts_to("Crepo-webapp")
                .iter()
                .any(|t| t.contains("digest —"))),
            "the digest never posted"
        );
        assert!(
            !h.posts_to("Calerts").is_empty(),
            "the soft ping never posted"
        );
        assert_eq!(
            *received.lock().expect("counter"),
            1,
            "an agent notification rode the rule engine's delivery"
        );
        h.routing.stop();
    }

    #[test]
    fn tui_run_sessions_are_observe_only_and_ping_on_blocked() {
        let dir = tempfile::tempdir().expect("tmp");
        let spool = dir.path().join("hooks.jsonl");
        let h = Harness::start(Duration::from_secs(600), Some(spool.clone()), false);
        let write = |line: &str| {
            use std::io::Write;
            let mut file = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(&spool)
                .expect("open spool");
            writeln!(file, "{line}").expect("write spool");
        };
        write(
            r#"{"type":"extension_ui_request","id":"q1","method":"select","title":"Allow rm?","options":["Yes","No"],"repo":"webapp"}"#,
        );
        assert!(
            wait_until(Duration::from_secs(5), || h
                .posts_to("Calerts")
                .iter()
                .any(|t| t.contains("blocked"))),
            "the blocked soft ping never posted: {:?}",
            h.posts_to("Calerts")
        );
        let posts = h.posts_to("Calerts");
        let ping = posts
            .iter()
            .find(|t| t.contains("blocked"))
            .expect("ping")
            .clone();
        assert!(
            ping.contains("observe-only") && ping.contains("webapp"),
            "{ping}"
        );
        write(
            r#"{"type":"extension_ui_request","id":"q1","method":"select","title":"Allow rm?","options":["Yes","No"],"repo":"webapp"}"#,
        );
        write(r#"{"type":"progress","repo":"webapp"}"#);
        write(r#"{"type":"extension_ui_request","method":"setStatus","text":"working"}"#);
        std::thread::sleep(Duration::from_millis(300));
        assert_eq!(
            h.posts_to("Calerts")
                .iter()
                .filter(|t| t.contains("blocked"))
                .count(),
            1,
            "dedupe or gating failed: {:?}",
            h.posts_to("Calerts")
        );
        write(
            r#"{"type":"extension_ui_request","id":"q2","method":"select","title":"Allow rm?","options":["Yes","No"],"repo":"webapp"}"#,
        );
        assert!(
            wait_until(Duration::from_secs(5), || h
                .posts_to("Calerts")
                .iter()
                .filter(|t| t.contains("blocked"))
                .count()
                == 2),
            "the second episode never pinged: {:?}",
            h.posts_to("Calerts")
        );
        h.routing.stop();
    }

    #[test]
    fn the_digest_command_routes_on_demand_without_answering_questions() {
        let h = Harness::start(Duration::from_secs(600), None, false);
        let frame: Value = serde_json::from_str(CHOICE_FRAME).expect("frame");
        h.interaction.question("webapp", &frame);
        h.routing.frame("webapp", &settled());
        h.routing.route(InboundBatch {
            channel: "repo-webapp",
            messages: &[json!({"ts": "200.001", "user": "U1", "text": "digest"})],
        });
        assert!(
            h.posts_to("Crepo-webapp")
                .iter()
                .any(|t| t.contains("digest —")),
            "the on-demand digest never posted: {:?}",
            h.posts_to("Crepo-webapp")
        );
        assert!(
            h.audit_verbs().iter().any(|(v, t, r)| {
                v.as_deref() == Some("command") && t.as_deref() == Some("repo-webapp") && r == "ok"
            }),
            "the command was not audited: {:?}",
            h.audit_verbs()
        );
        assert!(
            !h.audit_verbs()
                .iter()
                .any(|(v, _, _)| v.as_deref() == Some("answer")),
            "the digest command answered the question: {:?}",
            h.audit_verbs()
        );
        h.routing.stop();
    }
}
