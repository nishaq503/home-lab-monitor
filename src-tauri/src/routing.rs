//! Routing & notifications (#105, umbrella spec #57 Family 7 §Routing
//! & notifications): the routing table + digest composer.
//!
//! # The table (spec #57)
//!
//! - **Goal thread** (the repo channel's thread): agent status /
//!   approvals / completions. Approvals deliver through the
//!   interaction surface (#104); the agent's own status/completion
//!   posts ride the MCP tool wrapper (#84).
//! - **`#alerts` soft ping**: blocking decisions + errors/crashes —
//!   an immediate chat notification. A soft ping is a plain post: the
//!   push is the user-side channel setting, never a mention. **Agent
//!   events bypass the rule engine** (#33 stays metrics-only): a soft
//!   ping rides chat, never [`crate::delivery`]/[`crate::rules`].
//! - **`#repo` top-level**: the ~30-min digest **when non-empty** +
//!   on-demand (`digest` text in the repo channel, or
//!   [`Routing::digest_now`]). Composition sources: #104's drain
//!   queue ([`Interaction::drain_digest`]) + the Bridge's pipe frames.
//! - **`#logs`**: the raw dump — every pipe frame, ungated (muted
//!   sink; the user invites the bot only when they want the dump).
//!
//! Quiet hours + maintenance suppress `#alerts` and digest **delivery
//! only** — never recording (#95's gate, same decision): a suppressed
//! soft ping is audited (`alert`/`suppressed`, metadata only);
//! suppressed digest items stay queued until the window lifts.
//!
//! # TUI-run sessions are observe-only
//!
//! The Bridge cannot attach RPC to a session it does not own (the pipe
//! owner keeps it — #52), so observation rides the hooks spool
//! (`agent.hooks_spool`): a JSONL line carrying a pending question
//! frame or `blocked: true` produces a `#alerts` soft ping, once per
//! episode. Nothing answers, steers, or attaches.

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

/// The default digest cadence: the ~30-min digest (spec #57).
pub const DEFAULT_DIGEST_CADENCE: Duration = Duration::from_mins(30);

/// The on-demand trigger: `digest` text in a repo channel.
pub(crate) const DIGEST_COMMAND: &str = "digest";

/// The hooks-spool tail poll: the spool is appended by harness hooks,
/// never by the Bridge — a short poll keeps the soft ping immediate.
const SPOOL_POLL: Duration = Duration::from_millis(500);

/// The routing layer: the #105 table — `#alerts` soft pings, the
/// ~30-min digest composer (queue + #104's drain handoff + pipe
/// frames), the `#logs` raw dump, and the observe-only TUI watcher.
pub struct Routing {
    transport: Arc<SlackTransport>,
    interaction: Arc<Interaction>,
    /// The declared repos: `#repo-<name>` channels map back to repos
    /// for the on-demand digest trigger.
    repos: Vec<String>,
    gate: SuppressionGate,
    cadence: Duration,
    /// Routine pipe-frame events awaiting the digest.
    queue: Mutex<Vec<DigestItem>>,
    /// The metadata-only audit store; `None` logs the gap instead.
    store: Option<Arc<Store>>,
    stopping: Arc<AtomicBool>,
    threads: Mutex<Vec<std::thread::JoinHandle<()>>>,
}

impl Routing {
    /// Build the routing layer over a live transport and attach it to
    /// the Bridge (`attach_routing`), then hand it to the transport as
    /// the inbound router (it decorates #104's surface with the
    /// on-demand digest trigger). `hooks_spool` arms the observe-only
    /// TUI watcher; `None` leaves TUI sessions unobserved.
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

    /// One `#alerts` soft ping: blocking decisions + errors/crashes —
    /// immediate, gated (suppressed → recorded as an audit row, never
    /// posted; delivery only). Agent events never ride the rule
    /// engine's delivery — #33 stays metrics-only.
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

    /// One pipe frame from the Bridge: the `#logs` raw dump (ungated —
    /// a muted sink), routine events → the digest queue, and blocking
    /// decisions → an immediate `#alerts` soft ping (the question
    /// itself still delivers to the goal thread through #104).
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

    /// The on-demand digest: compose now instead of at the cadence.
    /// Gated like every delivery — suppressed items stay queued for
    /// the window lift. `Some(repo)` scopes the digest to one repo
    /// (the channel trigger); `None` composes everything queued.
    pub fn digest_now(&self, repo: Option<&str>) {
        self.flush(repo);
    }

    /// Stop the cadence thread and the TUI watcher. Idempotent.
    pub fn stop(&self) {
        self.stopping.store(true, Ordering::SeqCst);
        for thread in std::mem::take(&mut *lock(&self.threads)) {
            if let Err(e) = thread.join() {
                tracing::error!(error = ?e, "routing: thread failed");
            }
        }
    }

    /// Compose + deliver the digest. Suppressed → the items stay
    /// queued (recorded, delivered when the window lifts); empty →
    /// nothing posts (spec: "when non-empty").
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
        // A repo-scoped digest holds the other repos' items for the
        // next flush — they are recorded, not consumed.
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

    /// The declared repo a `#repo-<name>` channel belongs to.
    fn repo_of_channel(&self, channel: &str) -> Option<&str> {
        self.repos
            .iter()
            .map(String::as_str)
            .find(|repo| repo_channel(repo) == channel)
    }
}

impl InboundRouter for Routing {
    fn route(&self, batch: InboundBatch<'_>) {
        // `digest` text in a repo channel = the on-demand digest
        // (#105). The command message does not reach #104's surface —
        // a question must not answer itself with free-form text.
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

/// The digest line a routine pipe frame batches into (glossary:
/// completions, progress, subagent lifecycle). The frame shapes are
/// not pinned beyond #52's probe — the label stays loose, detail is
/// whatever the frame carries.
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

/// The cadence thread: flush at the ~30-min cadence — the digest
/// posts only when the queue is non-empty (spec #57).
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

/// The observe-only TUI watcher (#105): tails the hooks spool; a
/// pending question or `blocked: true` line soft-pings `#alerts`,
/// once per episode (keyed by repo/session + frame id). The watcher
/// never attaches RPC, answers, or steers — observation only.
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

/// The new complete lines of the spool since `offset` — a partial
/// trailing line stays for the next read; a truncated/rotated file
/// restarts from the top.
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

/// One spool line's blocked verdict: a pending question frame (the
/// shape the RPC pipe carries — hooks spool the same frames) or an
/// explicit `blocked: true`. `shortcut:` the spool shape is not
/// pinned by a probe — pin it when omp's hooks output is captured.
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

    /// A select frame without `approval`: a multiple-choice question —
    /// free-form text answers it (the #104 surface), so a leaked
    /// `digest` command would answer it (the observable for test 7).
    const CHOICE_FRAME: &str = r#"{"type":"extension_ui_request","id":"q1","method":"select","title":"Allow tool: bash","options":["Approve","Deny"]}"#;

    /// Everything one routing test wires: the fake Slack, the transport,
    /// a hand-driven clock, and the routing layer over them.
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

    /// A settled turn: the routine pipe frame the digest batches.
    fn settled() -> Value {
        json!({"type": "session_settled"})
    }

    #[test]
    fn routine_events_batch_into_the_digest_at_the_cadence_when_non_empty() {
        // An idle cadence posts nothing — the digest is "when
        // non-empty" only.
        let h = Harness::start(Duration::from_millis(50), None, false);
        std::thread::sleep(Duration::from_millis(250));
        assert!(
            h.posts_to("Crepo-webapp").is_empty(),
            "an empty queue posted: {:?}",
            h.posts_to("Crepo-webapp")
        );
        // A routine frame batches; the cadence delivers it once.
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
        // A cadence too long to matter: every delivery here is
        // on-demand.
        let h = Harness::start(Duration::from_secs(600), None, false);
        h.routing.frame("webapp", &settled());
        h.routing.frame("api", &settled());
        // Scoped: only webapp's digest posts now; api's item is held.
        h.routing.digest_now(Some("webapp"));
        let webapp = h.posts_to("Crepo-webapp");
        assert_eq!(
            webapp.iter().filter(|t| t.contains("digest —")).count(),
            1,
            "{webapp:?}"
        );
        assert!(h.posts_to("Crepo-api").is_empty(), "api posted early");
        // Unscoped: the held item delivers.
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
        // #104's seam end to end: a deferred question exhausts its
        // reminders, drops to the drain queue, and the digest composer
        // delivers it.
        let h = Harness::start(Duration::from_secs(600), None, false);
        let frame: Value = serde_json::from_str(CHOICE_FRAME).expect("frame");
        h.interaction.question("webapp", &frame);
        let posted = "0000000000.000001";
        // 🕒: the snooze chain anchors at delivery.
        h.routing.route(InboundBatch {
            channel: "repo-webapp",
            messages: &[json!({"ts": posted, "reactions": [{"name": "clock3", "user": "U1"}]})],
        });
        // Three reminders, each spaced from its delivery…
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
        // …then the fourth pass exhausts: drain queue + stale mark.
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
        // The soft ping: recorded (audit row), never posted.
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
        // The digest: items stay queued (recorded), delivery waits.
        h.routing.frame("webapp", &settled());
        h.routing.digest_now(None);
        assert!(
            h.posts_to("Crepo-webapp")
                .iter()
                .all(|t| !t.contains("digest —")),
            "a suppressed digest posted: {:?}",
            h.posts_to("Crepo-webapp")
        );
        // The #logs dump is not gated — a muted sink, not a delivery.
        assert!(!h.posts_to("Clogs").is_empty(), "the raw dump never posted");
        h.routing.stop();
    }

    #[test]
    fn agent_notifications_never_ride_the_rule_engine() {
        // The webhook is the rule engine's delivery path (#95): a rule
        // alert reaches it; agent soft pings + digests never do — #33
        // stays metrics-only.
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
        // The rule engine's own alert delivers — the endpoint works.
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
        // Agent events: chat only — the webhook count never moves.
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
        // A pending question from a TUI-run session: a soft ping.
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
        // The same episode re-reported: one ping, ever.
        write(
            r#"{"type":"extension_ui_request","id":"q1","method":"select","title":"Allow rm?","options":["Yes","No"],"repo":"webapp"}"#,
        );
        // Not a blocked signal: no ping.
        write(r#"{"type":"progress","repo":"webapp"}"#);
        // An inform-only frame: not a blocking decision.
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
        // A new episode: a second ping.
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
        // A live question on the surface (a choice frame: free-form
        // text would answer it).
        let frame: Value = serde_json::from_str(CHOICE_FRAME).expect("frame");
        h.interaction.question("webapp", &frame);
        // A routine event to digest on demand.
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
        // The command did not leak into #104's surface: the question
        // is still pending (no `answer` row — a leak would answer the
        // choice frame with the free-form text).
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
