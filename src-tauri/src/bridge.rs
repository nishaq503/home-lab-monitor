//! The Node-side Bridge: process core, lifecycle, crash recovery
//! (ticket #65, umbrella #57 Family 7; ADR-0009).
//!
//! The Bridge owns every omp process on its Node. Flag-gated
//! ([`crate::config::AgentConfig::enabled`]), it rides `--headless` —
//! not a standalone daemon, not an omp extension (hooks are
//! inform-only and cannot answer `extension_ui_request`; RPC belongs
//! to the pipe owner, #52).
//!
//! # Pipe ownership (#52, live-probed on omp v19.8.6)
//!
//! Each session spawns `--mode rpc-ui` (never `--no-ui` — it silently
//! auto-denies approvals) with stdin/stdout piped. The Bridge holds
//! the write end of stdin: owner death → stdin EOF → the child shuts
//! down in <0.5 s, session flushed on exit. What survives an owner
//! death is the *session*, not the process.
//!
//! # Lifecycle
//!
//! - App start: declared repos with a persisted session id resume via
//!   `--resume`; declared auto-start repos without one spawn fresh; a
//!   state entry whose repo is no longer declared is skipped with a
//!   warning (stale).
//! - Crash: the supervisor respawns the child — immediate on the first
//!   crash, exponential-capped backoff after repeated crashes, reset
//!   when a child survives [`BridgeConfig::healthy_after`]. A crash
//!   before the first session write fresh-starts (nothing to resume),
//!   logged.
//! - Recovery: questions pending (unanswered) at crash are re-posted
//!   through the [`RecoverySink`] seam plus a re-covered note;
//!   `--restore` is UNKNOWN and unused (#52 §3).
//! - Session ids persist to a 0600 state file the moment `ready` →
//!   `get_state` reports them (omp's session file is created lazily,
//!   so this is the earliest durable point).
//!
//! # Harness scope
//!
//! omp first; the [`RecoverySink`] seam stays harness-agnostic — the
//! Slack transport is ticket #73, which wires the real sink
//! ([`LogSink`] is the logging default until then).

use std::collections::{BTreeMap, HashSet};
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::audit::record_agent;
use crate::config::RepoDecl;
use crate::store::Store;

/// Bridge failure: filesystem, session lookup, pipe write, or frame
/// serialization.
#[derive(Debug, thiserror::Error)]
pub enum BridgeError {
    /// Filesystem failure at a bridge path.
    #[error("bridge io at {path}: {source}")]
    Io {
        /// Path the OS failed on.
        path: PathBuf,
        /// Underlying OS error.
        source: std::io::Error,
    },
    /// No live session for the repo (not running, or already down).
    #[error("no bridge session for repo {repo:?}")]
    NoSession {
        /// Repo without a live session.
        repo: String,
    },
    /// A supervisor already runs (or is exiting) for the repo — the
    /// on-demand spin-up/refuse path (#107): a double spawn inside one
    /// Node is never arbitrated away silently, it is refused here.
    #[error("repo {repo:?} is already supervised")]
    Supervised {
        /// Repo whose supervisor is already up.
        repo: String,
    },
    /// Writing a frame to the session's stdin failed.
    #[error("write to {repo:?} session stdin failed: {source}")]
    Write {
        /// Repo whose stdin failed.
        repo: String,
        /// Underlying OS error.
        source: std::io::Error,
    },
    /// A frame could not be serialized.
    #[error("frame serialization: {source}")]
    Frame {
        /// Underlying serialization error.
        source: serde_json::Error,
    },
    /// The state file could not be parsed.
    #[error("bridge state at {path}: {source}")]
    State {
        /// Path of the state file.
        path: PathBuf,
        /// Underlying parsing error.
        source: serde_json::Error,
    },
}

/// Lock a mutex, recovering from poison — a crashed supervisor must
/// not brick the registry.
pub(crate) fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn io_err(path: &Path, source: std::io::Error) -> BridgeError {
    BridgeError::Io {
        path: path.to_path_buf(),
        source,
    }
}

/// Persisted session ids per repo — the 0600 state file's shape.
#[derive(Debug, Default, Serialize, Deserialize)]
struct BridgeState {
    /// Repo name → its last reported session record.
    #[serde(default)]
    sessions: BTreeMap<String, SessionRecord>,
}

/// One repo's persisted session.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct SessionRecord {
    /// Session id as reported by `get_state` (or derived from the file).
    session_id: String,
    /// The session file path, when `get_state` reported one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    session_file: Option<String>,
}

/// Write `state` to `path` as a 0600 file, parents 0700 — the secrets
/// module's permission convention (ticket #63).
fn write_state(path: &Path, state: &BridgeState) -> Result<(), BridgeError> {
    let body = serde_json::to_string_pretty(state).map_err(|source| BridgeError::State {
        path: path.to_path_buf(),
        source,
    })?;
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(|source| io_err(path, source))?;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
        if let Some(parent) = path.parent() {
            fs::set_permissions(parent, fs::Permissions::from_mode(0o700))
                .map_err(|source| io_err(path, source))?;
        }
        let mut file = fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(path)
            .map_err(|source| io_err(path, source))?;
        file.write_all(body.as_bytes())
            .map_err(|source| io_err(path, source))?;
        // Fix a pre-existing file's mode too — the state file always owns 0600.
        fs::set_permissions(path, fs::Permissions::from_mode(0o600))
            .map_err(|source| io_err(path, source))?;
    }
    #[cfg(not(unix))]
    fs::write(path, body.as_bytes()).map_err(|source| io_err(path, source))?;
    Ok(())
}

/// Read the state file; absent → empty state; malformed → `Err` (the
/// caller degrades to a fresh start, logged).
fn read_state(path: &Path) -> Result<BridgeState, BridgeError> {
    match fs::read_to_string(path) {
        Ok(text) => serde_json::from_str(&text).map_err(|source| BridgeError::State {
            path: path.to_path_buf(),
            source,
        }),
        Err(source) if source.kind() == std::io::ErrorKind::NotFound => Ok(BridgeState::default()),
        Err(source) => Err(io_err(path, source)),
    }
}

/// A question that was pending (unanswered) when its session's process
/// died — delivered to its thread on recovery (#52's re-issue path:
/// omp drops pending questions on resume, nothing re-asks by itself).
pub struct RepostedQuestion {
    /// Repo the session serves.
    pub repo: String,
    /// Session id if one was persisted before the crash; `None` = the
    /// crash preceded the first session write.
    pub session_id: Option<String>,
    /// Human-readable rendering of the pending request (select → title
    /// + options; form → the HTML as-is).
    pub question: String,
    /// The raw `extension_ui_request` frame, for transports that
    /// render it themselves (#73).
    pub frame: Value,
}

/// Where crash recovery delivers: question re-posts and re-covered
/// notes. The seam ticket #73 wires to Slack; [`LogSink`] is the
/// logging default.
pub trait RecoverySink: Send + Sync {
    /// Re-post `question` to its thread after the session was
    /// re-covered.
    fn re_post_question(&self, question: &RepostedQuestion);
    /// Note that the session was re-covered after a crash (`#alerts`
    /// once #73 wires it).
    fn note_recovered(&self, repo: &str, session_id: Option<&str>, detail: &str);
}

/// The default [`RecoverySink`]: logs only, delivers nothing. Ticket
/// #73 wires the real Slack transport.
#[derive(Debug, Default, Clone, Copy)]
pub struct LogSink;

impl RecoverySink for LogSink {
    fn re_post_question(&self, question: &RepostedQuestion) {
        tracing::warn!(
            repo = %question.repo,
            session_id = ?question.session_id,
            question = %question.question,
            "bridge: question pending at crash would re-post to its thread (no transport wired — #73)"
        );
    }
    fn note_recovered(&self, repo: &str, session_id: Option<&str>, detail: &str) {
        tracing::info!(
            repo,
            session_id = ?session_id,
            detail,
            "bridge: session re-covered after crash"
        );
    }
}

/// One lifecycle audit row (#103, spec #57 Family 7 §Safety & auth):
/// metadata only — the event kind and the repo, never question or
/// command text. `None` audit: the event flows, no row (the production
/// wiring always provides a store).
fn audit_lifecycle(audit: &Option<Arc<Store>>, verb: &str, repo: &str, result: &str) {
    if let Some(store) = audit {
        record_agent(store, verb, Some(repo), None, result);
    }
}

/// What the Bridge needs to run: harness binary, declared repos, state
/// file location, session directory, supervision timings, and the
/// management store for lifecycle audit rows (#103).
#[derive(Debug, Clone)]
pub struct BridgeConfig {
    /// Harness binary to spawn — pinned per Node (#52 §6); `"omp"` on
    /// PATH by default.
    pub omp_bin: String,
    /// Declared repos; auto-start ones spawn at app start, all resume
    /// from persisted session ids.
    pub repos: Vec<RepoDecl>,
    /// The 0600 state file holding session ids per repo.
    pub state_path: PathBuf,
    /// Session directory passed to the harness as `--session-dir`.
    pub session_dir: PathBuf,
    /// First backoff step for repeated crashes (the first crash after
    /// a healthy run respawns immediately).
    pub backoff_base: Duration,
    /// Backoff ceiling.
    pub backoff_cap: Duration,
    /// A child surviving this long resets the backoff to immediate.
    pub healthy_after: Duration,
    /// The management store for lifecycle audit rows (#103):
    /// `surface=agent` rows for spawn/resume/spin-down, crash recovery,
    /// and question re-issue — metadata only. `None`: no rows.
    pub audit: Option<Arc<Store>>,
}

impl BridgeConfig {
    /// Production backoff base: 1 s, doubling per repeated crash.
    pub const DEFAULT_BACKOFF_BASE: Duration = Duration::from_secs(1);
    /// Production backoff ceiling: 60 s.
    pub const DEFAULT_BACKOFF_CAP: Duration = Duration::from_secs(60);
    /// Production healthy-run reset threshold: 30 s.
    pub const DEFAULT_HEALTHY_AFTER: Duration = Duration::from_secs(30);
}

/// `extension_ui_request` methods that expect no reply (#52 §2):
/// plugins/extensions emit them; answering is wrong.
pub(crate) const INFORM_ONLY_METHODS: &[&str] = &[
    "setStatus",
    "notify",
    "setWidget",
    "set_editor_text",
    "open_url",
];

/// A question frame seen and not yet answered or settled.
struct PendingQuestion {
    /// Human-readable rendering of the request.
    question: String,
    /// The raw frame, for transports that render it themselves (#73).
    frame: Value,
}

/// repo → the live session's stdin (the Bridge's write end of the
/// pipe; `None` once the child is down).
pub(crate) type SessionsRegistry = BTreeMap<String, Arc<Mutex<Option<ChildStdin>>>>;

/// Render a question frame for re-posting: select → title + options;
/// form → the HTML as-is (Slack rendering is #73's); anything else →
/// title, else the method name.
pub(crate) fn render_request(frame: &Value) -> String {
    let method = frame.get("method").and_then(Value::as_str).unwrap_or("");
    let title = frame.get("title").and_then(Value::as_str).unwrap_or("");
    match method {
        "select" => {
            let options: Vec<&str> = frame
                .get("options")
                .and_then(Value::as_array)
                .map(|opts| opts.iter().filter_map(Value::as_str).collect())
                .unwrap_or_default();
            if options.is_empty() {
                title.to_owned()
            } else {
                format!("{title} [{}]", options.join(" / "))
            }
        }
        "form" => frame
            .get("html")
            .and_then(Value::as_str)
            .unwrap_or(title)
            .to_owned(),
        other if title.is_empty() => other.to_owned(),
        _ => title.to_owned(),
    }
}

/// The re-covered note text (#65's `#alerts` note; #105 routes it as
/// a gated soft ping): repo + session + the crash detail.
pub fn re_covered_note(repo: &str, session_id: Option<&str>, detail: &str) -> String {
    format!(
        "re-covered after recovery: repo `{repo}` (session `{}`) — {detail}",
        session_id.unwrap_or("(none yet)")
    )
}

fn str_field(value: &Value, key: &str) -> Option<String> {
    value
        .get(key)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

/// Session id + file from a `get_state` response: `data` first, then
/// the top level (the exact nesting is not pinned — #52 §6). The id
/// falls back to the session file's stem.
fn extract_session(frame: &Value) -> Option<(String, Option<String>)> {
    let mut candidates: Vec<&Value> = Vec::with_capacity(2);
    if let Some(data) = frame.get("data").filter(|d| d.is_object()) {
        candidates.push(data);
    }
    candidates.push(frame);
    for candidate in candidates {
        let file = str_field(candidate, "sessionFile");
        let id = match str_field(candidate, "sessionId") {
            Some(id) => Some(id),
            None => file.as_deref().map(|f| {
                Path::new(f)
                    .file_stem()
                    .and_then(|s| s.to_str())
                    .unwrap_or(f)
                    .to_owned()
            }),
        };
        if let Some(id) = id {
            return Some((id, file));
        }
    }
    None
}

/// The Node-side Bridge: owns the Node's omp processes, supervises
/// them, persists session ids, and re-posts questions pending at
/// crash through its [`RecoverySink`].
pub struct Bridge {
    cfg: BridgeConfig,
    sink: Arc<dyn RecoverySink>,
    /// The interaction layer (#104): question delivery, reaction/text
    /// routing, and the defer state machine. Attached before `start`
    /// when a chat transport exists; `None` keeps the Bridge chat-dark.
    interaction: Mutex<Option<Arc<crate::interaction::Interaction>>>,
    /// The routing layer (#105): the `#alerts` soft pings, the digest
    /// composer's pipe-frame source, and the `#logs` raw dump.
    /// Attached before `start` when a chat transport exists.
    routing: Mutex<Option<Arc<crate::routing::Routing>>>,
    state: Arc<Mutex<BridgeState>>,
    sessions: Arc<Mutex<SessionsRegistry>>,
    /// repo → the instant its last pipe frame arrived (#107): the
    /// idle-timeout clock the fleet manager reads to spin a served
    /// session down. A working session keeps it fresh (frames flow);
    /// an idle one ages past the timeout.
    activity: Arc<Mutex<BTreeMap<String, Instant>>>,
    /// Repos with a turn in flight (#107): the doorbell steers these
    /// and prompts the rest. Updated from the frame stream.
    busy: Arc<Mutex<HashSet<String>>>,
    /// Repos with a supervisor thread up (#107): the spin-up guard —
    /// an in-Node double spawn is refused, a cross-Node one is the
    /// user's doing (visible in Slack).
    supervising: Arc<Mutex<HashSet<String>>>,
    stopping: Arc<AtomicBool>,
    started: AtomicBool,
    threads: Mutex<Vec<std::thread::JoinHandle<()>>>,
}

impl Bridge {
    /// Build a Bridge. `sink` receives crash-recovery question re-posts
    /// and re-covered notes; [`LogSink`] is the logging default until
    /// #73 wires the Slack transport.
    pub fn new(cfg: BridgeConfig, sink: Arc<dyn RecoverySink>) -> Self {
        Self {
            cfg,
            sink,
            state: Arc::new(Mutex::new(BridgeState::default())),
            sessions: Arc::new(Mutex::new(BTreeMap::new())),
            activity: Arc::new(Mutex::new(BTreeMap::new())),
            busy: Arc::new(Mutex::new(HashSet::new())),
            supervising: Arc::new(Mutex::new(HashSet::new())),
            threads: Mutex::new(Vec::new()),
            interaction: Mutex::new(None),
            routing: Mutex::new(None),
            stopping: Arc::new(AtomicBool::new(false)),
            started: AtomicBool::new(false),
        }
    }

    /// Attach the interaction layer (#104) before [`Bridge::start`]:
    /// question frames then deliver to chat and inbound reactions/text
    /// route back through it. Without one the Bridge stays chat-dark
    /// (questions only re-post on crash recovery).
    pub fn attach_interaction(&self, interaction: Arc<crate::interaction::Interaction>) {
        *lock(&self.interaction) = Some(interaction);
    }

    /// Attach the routing layer (#105) before [`Bridge::start`]: pipe
    /// frames then ride the routing table — `#logs` raw dump, routine
    /// events → the ~30-min digest, blocking decisions + crash notes →
    /// `#alerts` soft pings. Without one the frames stay unsent.
    pub fn attach_routing(&self, routing: Arc<crate::routing::Routing>) {
        *lock(&self.routing) = Some(routing);
    }

    /// The live-session registry handle (#104): the interaction layer
    /// writes `extension_ui_response` frames through [`write_frame`].
    pub(crate) fn sessions(&self) -> Arc<Mutex<SessionsRegistry>> {
        Arc::clone(&self.sessions)
    }

    /// Start the supervision set: every declared repo with a persisted
    /// session id resumes (`--resume`); declared auto-start repos
    /// without one spawn fresh; state entries for repos no longer
    /// declared are skipped with a warning. Idempotent — a second call
    /// is a no-op.
    pub fn start(&self) {
        if self.started.swap(true, Ordering::SeqCst) {
            tracing::debug!("bridge: start called twice; ignored");
            return;
        }
        let state = match read_state(&self.cfg.state_path) {
            Ok(state) => state,
            Err(e) => {
                tracing::warn!(
                    error = %e,
                    path = %self.cfg.state_path.display(),
                    "bridge: state file unusable; fresh start"
                );
                BridgeState::default()
            }
        };
        *lock(&self.state) = state;
        let declared: BTreeMap<&str, &RepoDecl> = self
            .cfg
            .repos
            .iter()
            .map(|r| (r.name.as_str(), r))
            .collect();
        let mut plan: Vec<(String, Option<String>)> = Vec::new();
        for (repo, record) in &lock(&self.state).sessions {
            if declared.contains_key(repo.as_str()) {
                plan.push((repo.clone(), Some(record.session_id.clone())));
            } else {
                tracing::warn!(repo = %repo, "bridge: state entry for an undeclared repo; skipped");
            }
        }
        for decl in &self.cfg.repos {
            let persisted = lock(&self.state).sessions.contains_key(&decl.name);
            if decl.auto_start && !persisted {
                plan.push((decl.name.clone(), None));
            }
        }
        let session_count = plan.len();
        let mut threads = lock(&self.threads);
        for (repo, resume) in plan {
            match self.spawn_supervisor(repo.clone(), resume) {
                Ok(handle) => threads.push(handle),
                Err(e) => {
                    tracing::error!(repo = %repo, error = %e, "bridge: supervisor thread failed")
                }
            }
        }
        tracing::info!(sessions = session_count, "bridge: supervision started");
    }

    /// Graceful stop: closes every live session's stdin — owner-side
    /// EOF takes each child down in <0.5 s with the session flushed
    /// (#52) — and joins the supervisor threads. Process exit needs no
    /// call: the kernel closing the pipes is the same EOF path.
    pub fn stop(&self) {
        self.stopping.store(true, Ordering::SeqCst);
        {
            let registry = lock(&self.sessions);
            for (repo, entry) in registry.iter() {
                let live = lock(entry).is_some();
                *lock(entry) = None;
                if live {
                    audit_lifecycle(&self.cfg.audit, "spin-down", repo, "ok");
                }
            }
        }
        for thread in std::mem::take(&mut *lock(&self.threads)) {
            if let Err(e) = thread.join() {
                tracing::error!(error = ?e, "bridge: supervisor thread failed");
            }
        }
        tracing::info!("bridge: stopped");
    }

    /// Write one RPC frame (JSON) to the repo's live session stdin —
    /// the write side of pipe ownership that #73's approval/steer/abort
    /// relay rides.
    ///
    /// # Errors
    /// [`BridgeError::NoSession`] when the repo has no live session,
    /// [`BridgeError::Write`] when the pipe write fails,
    /// [`BridgeError::Frame`] when the frame does not serialize.
    pub fn send_command(&self, repo: &str, frame: &Value) -> Result<(), BridgeError> {
        write_frame(&self.sessions, repo, frame)
    }

    /// Mid-turn steer relay: inject guidance into the live session. Wire
    /// shape verified against omp 19.8.10 (re-probed at #84; #52 probe):
    /// `{"type":"steer","message":…}` → `success:true`, delivered at the
    /// turn's next safe point.
    pub fn steer(&self, repo: &str, message: &str) -> Result<(), BridgeError> {
        self.send_command(repo, &json!({"type": "steer", "message": message}))
    }

    /// Mid-turn abort relay: stop the in-flight turn — ~30 ms
    /// harness-side (#52 probe), then `prompt_result status:"aborted"`.
    pub fn abort(&self, repo: &str) -> Result<(), BridgeError> {
        self.send_command(repo, &json!({"type": "abort"}))
    }

    /// Idle doorbell: deliver a new prompt (a goal) to the live
    /// session — the steer sibling for #107's doorbell (prompt idle /
    /// steer mid-turn).
    /// shortcut: the prompt payload mirrors the probed steer shape
    /// (`message`); the RPC command table verifies `prompt` but its
    /// exact fields are not probe-captured — pin against
    /// `rpc-wire.schema.json` when the harness prompt verb is captured.
    pub fn prompt(&self, repo: &str, message: &str) -> Result<(), BridgeError> {
        self.send_command(repo, &json!({"type": "prompt", "message": message}))
    }

    /// Whether the repo has a live session stdin right now.
    pub fn has_live_session(&self, repo: &str) -> bool {
        lock(&self.sessions)
            .get(repo)
            .map(|entry| lock(entry).is_some())
            .unwrap_or(false)
    }

    /// Whether the repo has a turn in flight (#107): the doorbell
    /// steers these and prompts the rest.
    pub fn turn_active(&self, repo: &str) -> bool {
        lock(&self.busy).contains(repo)
    }

    /// The instant the repo's last pipe frame arrived (#107), if one
    /// was seen; the fleet manager's idle-timeout clock.
    pub fn last_activity(&self, repo: &str) -> Option<Instant> {
        lock(&self.activity).get(repo).copied()
    }

    /// The persisted session id for a repo, if the state file recorded
    /// one (#107): the idle-timeout resume and the on-demand spin-up
    /// resume ride it.
    pub fn persisted_session(&self, repo: &str) -> Option<String> {
        lock(&self.state)
            .sessions
            .get(repo)
            .map(|record| record.session_id.clone())
    }

    /// Spin up or resume one repo's session on demand (#107): the
    /// fleet manager's spin-up (user-posted or proposal-approved) and
    /// the idle-timeout resume ride it. A repo whose supervisor is
    /// already up is refused — the double spin-up is the user's doing
    /// across Nodes (visible in Slack), never a silent in-Node
    /// duplicate. An idle spin-down parks the supervisor (releasing the
    /// guard), so a post after spin-down resumes the saved session.
    ///
    /// # Errors
    /// [`BridgeError::Supervised`] when a supervisor already runs,
    /// [`BridgeError::Io`] when the supervisor thread failed to spawn.
    pub fn spin_up(&self, repo: &str, resume: Option<String>) -> Result<(), BridgeError> {
        if lock(&self.supervising).contains(repo) {
            return Err(BridgeError::Supervised {
                repo: repo.to_owned(),
            });
        }
        match self.spawn_supervisor(repo.to_owned(), resume) {
            Ok(_) => Ok(()),
            Err(source) => Err(BridgeError::Io {
                path: self.cfg.session_dir.clone(),
                source,
            }),
        }
    }

    /// Request an idle-timeout spin-down for one repo (#107): close the
    /// session's stdin — owner-side EOF is the clean shutdown that saves
    /// the session (#52). The child exits 0; the supervisor reads that as
    /// a spin-down (not a crash) and parks instead of respawning. The
    /// next post resumes the saved session.
    pub fn request_spin_down(&self, repo: &str) {
        if let Some(entry) = lock(&self.sessions).get(repo) {
            *lock(entry) = None;
        }
        audit_lifecycle(&self.cfg.audit, "spin-down", repo, "idle-timeout");
    }

    /// Spawn one repo's supervisor thread. The single choke point for
    /// starting supervision (the app-start plan and #107's on-demand
    /// spin-up both ride it): it tracks the repo in `supervising` for
    /// the spin-up guard and hands the fleet-coordination state to the
    /// supervisor.
    fn spawn_supervisor(
        &self,
        repo: String,
        resume: Option<String>,
    ) -> std::io::Result<std::thread::JoinHandle<()>> {
        let cfg = self.cfg.clone();
        let sink = Arc::clone(&self.sink);
        let state = Arc::clone(&self.state);
        let sessions = Arc::clone(&self.sessions);
        let activity = Arc::clone(&self.activity);
        let busy = Arc::clone(&self.busy);
        let supervising = Arc::clone(&self.supervising);
        let stopping = Arc::clone(&self.stopping);
        let interaction = lock(&self.interaction).clone();
        let routing = lock(&self.routing).clone();
        lock(&self.supervising).insert(repo.clone());
        let closure_repo = repo.clone();
        let result = std::thread::Builder::new()
            .name(format!("bridge-{repo}"))
            .spawn(move || {
                let mut supervisor = Supervisor {
                    cfg,
                    repo: closure_repo.clone(),
                    sink,
                    state,
                    sessions,
                    activity,
                    busy,
                    interaction,
                    routing,
                    stopping,
                };
                supervisor.supervise(resume);
                // The supervisor has parked or stopped: release the
                // spin-up guard for this repo.
                lock(&supervising).remove(&closure_repo);
            });
        if result.is_err() {
            lock(&self.supervising).remove(&repo);
        }
        result
    }
}

/// Write one JSON frame + newline to the repo's live stdin.
pub(crate) fn write_frame(
    sessions: &Mutex<SessionsRegistry>,
    repo: &str,
    frame: &Value,
) -> Result<(), BridgeError> {
    let mut line = serde_json::to_string(frame).map_err(|source| BridgeError::Frame { source })?;
    line.push('\n');
    let entry = lock(sessions).get(repo).cloned();
    let Some(entry) = entry else {
        return Err(BridgeError::NoSession {
            repo: repo.to_owned(),
        });
    };
    let mut stdin = lock(&entry);
    match stdin.as_mut() {
        Some(stdin) => stdin
            .write_all(line.as_bytes())
            .map_err(|source| BridgeError::Write {
                repo: repo.to_owned(),
                source,
            }),
        None => Err(BridgeError::NoSession {
            repo: repo.to_owned(),
        }),
    }
}

/// One repo's supervision state, owned by its thread.
struct Supervisor {
    cfg: BridgeConfig,
    repo: String,
    sink: Arc<dyn RecoverySink>,
    state: Arc<Mutex<BridgeState>>,
    sessions: Arc<Mutex<SessionsRegistry>>,
    /// repo → last pipe frame instant (#107): the idle-timeout clock.
    activity: Arc<Mutex<BTreeMap<String, Instant>>>,
    /// Repos with a turn in flight (#107): the doorbell's steer set.
    busy: Arc<Mutex<HashSet<String>>>,
    stopping: Arc<AtomicBool>,
    /// The interaction layer (#104), when a chat transport is wired.
    interaction: Option<Arc<crate::interaction::Interaction>>,
    /// The routing layer (#105), when a chat transport is wired.
    routing: Option<Arc<crate::routing::Routing>>,
}

/// How a session's run ended.
enum SessionEnd {
    /// The Bridge stopped; the child is down by design.
    Stopped,
    /// An idle-timeout spin-down (#107): the child exited cleanly on
    /// the owner-side EOF that saves the session. The supervisor parks
    /// (no respawn); the next post resumes the saved session.
    SpunDown,
    /// The child died on its own; `healthy` = it survived long enough
    /// to reset the backoff.
    Crashed {
        /// Whether the child survived ≥ `healthy_after`.
        healthy: bool,
    },
}

impl Supervisor {
    /// The supervision loop for one repo: spawn → run → on crash, back
    /// off and respawn. Ends when the Bridge stops.
    fn supervise(&mut self, resume: Option<String>) {
        let Some(decl) = self.cfg.repos.iter().find(|r| r.name == self.repo).cloned() else {
            tracing::error!(repo = %self.repo, "bridge: supervisor for undeclared repo; exiting");
            return;
        };
        let mut attempt: u32 = 0;
        let mut crashed = false;
        let mut resume = resume;
        loop {
            if self.stopping.load(Ordering::SeqCst) {
                break;
            }
            if attempt > 0
                && !sleep_chunked(
                    respawn_delay(attempt, self.cfg.backoff_base, self.cfg.backoff_cap),
                    &self.stopping,
                )
            {
                break;
            }
            let spawned_at = Instant::now();
            let mut child = match spawn_child(&self.cfg, &decl, resume.as_deref()) {
                Ok(child) => child,
                Err(source) => {
                    tracing::error!(repo = %self.repo, attempt, error = %source, "bridge: spawn failed");
                    attempt = attempt.saturating_add(1);
                    crashed = true;
                    continue;
                }
            };
            tracing::info!(repo = %self.repo, attempt, resume = ?resume, "bridge: session up");
            audit_lifecycle(
                &self.cfg.audit,
                if resume.is_some() { "resume" } else { "spawn" },
                &self.repo,
                "ok",
            );
            if crashed {
                let detail = match &resume {
                    Some(_) => format!(
                        "omp session re-covered after crash (resuming {})",
                        self.repo
                    ),
                    None => format!(
                        "omp session re-covered after crash (fresh start for {} — no session id persisted yet)",
                        self.repo
                    ),
                };
                if let Some(routing) = &self.routing {
                    // The re-covered note is an `#alerts` soft ping
                    // (#105): gated by quiet hours + maintenance,
                    // recorded when suppressed.
                    routing.alert(
                        &self.repo,
                        &re_covered_note(&self.repo, resume.as_deref(), &detail),
                    );
                } else {
                    self.sink
                        .note_recovered(&self.repo, resume.as_deref(), &detail);
                }
                audit_lifecycle(&self.cfg.audit, "crash-recovery", &self.repo, "error");
            }
            match self.run(&mut child, &mut resume, spawned_at) {
                SessionEnd::Stopped => break,
                // #107: an idle-timeout spin-down parks the supervisor —
                // the session is saved, the next post resumes it.
                SessionEnd::SpunDown => {
                    lock(&self.busy).remove(&self.repo);
                    break;
                }
                SessionEnd::Crashed { healthy } => {
                    if healthy {
                        attempt = 0;
                    }
                    attempt = attempt.saturating_add(1);
                    crashed = true;
                }
            }
        }
        if let Some(entry) = lock(&self.sessions).get(&self.repo) {
            *lock(entry) = None;
        }
        tracing::debug!(repo = %self.repo, "bridge: supervisor exited");
    }

    /// Run one child to its end: drain stdout frames, track pending
    /// questions, persist session ids. Returns how it ended.
    fn run(
        &mut self,
        child: &mut Child,
        resume: &mut Option<String>,
        spawned_at: Instant,
    ) -> SessionEnd {
        let stdin = child.stdin.take();
        let stdout = child.stdout.take();
        {
            let mut registry = lock(&self.sessions);
            if self.stopping.load(Ordering::SeqCst) {
                drop(stdin); // stop() already scanned: EOF the child ourselves
            } else if let Some(stdin) = stdin {
                registry.insert(self.repo.clone(), Arc::new(Mutex::new(Some(stdin))));
            }
        }
        let mut pending: Vec<PendingQuestion> = Vec::new();
        if let Some(stdout) = stdout {
            for line in BufReader::new(stdout).lines() {
                let Ok(line) = line else { break };
                let Ok(frame) = serde_json::from_str::<Value>(&line) else {
                    tracing::debug!(repo = %self.repo, "bridge: non-JSON stdout line ignored");
                    continue;
                };
                self.handle_frame(&frame, &mut pending, resume);
            }
        }
        // stdout ended: the child is down or going down. Reap it.
        if let Some(entry) = lock(&self.sessions).get(&self.repo) {
            *lock(entry) = None;
        }
        let status = child.wait().ok();
        if self.stopping.load(Ordering::SeqCst) {
            return SessionEnd::Stopped;
        }
        // #107: a clean exit (code 0) that is not a stop is an idle
        // spin-down — the owner-side EOF shutdown saved the session.
        // Park the supervisor: no respawn, no re-post, no crash note.
        // The interaction question state dies with the session (#104).
        if status
            .as_ref()
            .and_then(|s| s.code())
            .is_some_and(|c| c == 0)
        {
            if let Some(interaction) = &self.interaction {
                interaction.clear(&self.repo);
            }
            return SessionEnd::SpunDown;
        }
        let healthy = spawned_at.elapsed() >= self.cfg.healthy_after;
        if let Some(status) = &status {
            tracing::warn!(repo = %self.repo, ?status, healthy, "bridge: session down");
        }
        if !pending.is_empty() {
            tracing::info!(
                repo = %self.repo,
                pending = pending.len(),
                "bridge: re-issuing questions pending at crash"
            );
            for q in &pending {
                self.sink.re_post_question(&RepostedQuestion {
                    repo: self.repo.clone(),
                    session_id: resume.clone(),
                    question: q.question.clone(),
                    frame: q.frame.clone(),
                });
                audit_lifecycle(&self.cfg.audit, "question-re-issue", &self.repo, "ok");
            }
        }
        // The interaction layer's question state dies with the session
        // (#104): a re-posted question is informational — omp drops
        // pending questions on resume, so nothing can answer it.
        if let Some(interaction) = &self.interaction {
            interaction.clear(&self.repo);
        }
        SessionEnd::Crashed { healthy }
    }

    /// One stdout frame from the harness.
    fn handle_frame(
        &self,
        frame: &Value,
        pending: &mut Vec<PendingQuestion>,
        resume: &mut Option<String>,
    ) {
        // #105: every pipe frame rides the routing layer — the `#logs`
        // raw dump, routine events → the digest queue, blocking
        // decisions → an immediate `#alerts` soft ping.
        if let Some(routing) = &self.routing {
            routing.frame(&self.repo, &frame);
        }
        // #107: every frame is activity — the idle-timeout clock. A
        // working session keeps it fresh; an idle one ages past timeout.
        lock(&self.activity).insert(self.repo.clone(), Instant::now());
        match frame.get("type").and_then(Value::as_str).unwrap_or("") {
            "ready" => {
                tracing::debug!(repo = %self.repo, "bridge: harness ready; asking state");
                if let Err(e) = write_frame(
                    &self.sessions,
                    &self.repo,
                    &json!({"id": "bridge-get-state", "type": "get_state"}),
                ) {
                    tracing::debug!(repo = %self.repo, error = %e, "bridge: get_state write failed");
                }
            }
            "response" => {
                let is_state = frame.get("command").and_then(Value::as_str) == Some("get_state")
                    && frame.get("success").and_then(Value::as_bool) == Some(true);
                if !is_state {
                    return;
                }
                match extract_session(frame) {
                    Some((id, file)) => {
                        self.persist_session(&id, file.as_ref());
                        *resume = Some(id);
                    }
                    None => {
                        tracing::debug!(repo = %self.repo, "bridge: get_state response carried no session id")
                    }
                }
            }
            "extension_ui_request" => {
                let method = frame.get("method").and_then(Value::as_str).unwrap_or("");
                if INFORM_ONLY_METHODS.contains(&method) {
                    tracing::debug!(repo = %self.repo, method, "bridge: inform-only ui frame ignored");
                    return;
                }
                // #107: a blocked turn is mid-turn — the doorbell
                // steers rather than prompting a fresh turn on top.
                lock(&self.busy).insert(self.repo.clone());
                tracing::info!(repo = %self.repo, method, "bridge: question pending");
                pending.push(PendingQuestion {
                    question: render_request(frame),
                    frame: frame.clone(),
                });
                // Deliver to the interaction surface (#104): command
                // text renders before the human reacts — the approval
                // flow is the guard against injection steering the ✅.
                if let Some(interaction) = &self.interaction {
                    interaction.question(&self.repo, frame);
                }
            }
            "prompt_result" | "session_settled" => {
                // #107: the turn settled — the repo is idle again.
                lock(&self.busy).remove(&self.repo);
                if !pending.is_empty() {
                    tracing::debug!(
                        repo = %self.repo,
                        cleared = pending.len(),
                        "bridge: turn settled; pending questions cleared"
                    );
                    pending.clear();
                }
                if let Some(interaction) = &self.interaction {
                    interaction.clear(&self.repo);
                }
            }
            // #108: a subagent lifecycle frame becomes an agent event
            // for the fleet data path — metadata only: the subagent
            // identity the frame carries, never frame text. The frame
            // also rides the routing layer above (the #logs dump and
            // the digest); this row is the Hub drill-down's data.
            "subagent_lifecycle" => {
                if let Some(store) = &self.cfg.audit {
                    let detail = frame.get("name").and_then(Value::as_str);
                    record_agent(store, "subagent", Some(&self.repo), detail, "ok");
                }
            }
            // #107: a turn in flight marks the repo busy — the doorbell
            // steers these instead of prompting a fresh turn on top.
            "agent_start" | "turn_start" | "message_update" | "tool_execution_start" => {
                lock(&self.busy).insert(self.repo.clone());
            }
            _ => {}
        }
    }

    /// Record the session id in the shared state + the 0600 state file
    /// — the earliest durable point (#52: omp's session file is created
    /// lazily, so a crash before this leaves nothing to resume).
    fn persist_session(&self, session_id: &str, session_file: Option<&String>) {
        let mut state = lock(&self.state);
        state.sessions.insert(
            self.repo.clone(),
            SessionRecord {
                session_id: session_id.to_owned(),
                session_file: session_file.map(|s| s.clone()),
            },
        );
        if let Err(e) = write_state(&self.cfg.state_path, &state) {
            tracing::warn!(
                repo = %self.repo,
                error = %e,
                path = %self.cfg.state_path.display(),
                "bridge: state write failed"
            );
        }
    }
}

/// Spawn the harness for one repo. `--mode rpc-ui` always (never
/// `--no-ui` — it silently auto-denies approvals, #52 §2); `--resume`
/// when a session id is known. Stderr inherits: diagnostics stay
/// visible, and a piped stderr nobody drains could deadlock the child.
fn spawn_child(
    cfg: &BridgeConfig,
    decl: &RepoDecl,
    resume: Option<&str>,
) -> Result<Child, std::io::Error> {
    fs::create_dir_all(&cfg.session_dir)?;
    let mut cmd = Command::new(&cfg.omp_bin);
    cmd.arg("--mode")
        .arg("rpc-ui")
        .arg("--session-dir")
        .arg(&cfg.session_dir)
        .arg("--cwd")
        .arg(&decl.path)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit());
    if let Some(id) = resume {
        cmd.arg("--resume").arg(id);
    }
    cmd.spawn()
}

/// Crash-respawn delay: immediate on the first crash, then
/// `base * 2^(attempt-2)`, capped at `cap` (spec: "immediate, capped
/// backoff").
fn respawn_delay(attempt: u32, base: Duration, cap: Duration) -> Duration {
    if attempt <= 1 {
        return Duration::ZERO;
    }
    let steps = attempt - 2;
    if steps >= 32 {
        return cap;
    }
    base.saturating_mul(1u32 << steps).min(cap)
}

/// Sleep `delay` in ≤50 ms chunks, bailing out early when the Bridge
/// stops; `false` means the stop interrupted.
pub(crate) fn sleep_chunked(delay: Duration, stopping: &AtomicBool) -> bool {
    let mut left = delay;
    while !left.is_zero() {
        if stopping.load(Ordering::SeqCst) {
            return false;
        }
        let step = left.min(Duration::from_millis(50));
        std::thread::sleep(step);
        left -= step;
    }
    !stopping.load(Ordering::SeqCst)
}

#[cfg(test)]
#[cfg(unix)]
pub(crate) mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;
    use std::os::unix::process::ExitStatusExt;

    /// The controllable fake omp child (#65): reads stdin until EOF
    /// (pipe ownership), then "flushes" the session; emits JSON frames
    /// on stdout. Knobs ride the wrapper script's exports — never
    /// process-global env (tests run in parallel).
    const FAKE_SCRIPT: &str = r#"#!/bin/sh
if [ -n "$HLM_FAKE_ARGV" ]; then printf '%s\n' "$*" >> "$HLM_FAKE_ARGV"; fi
launch=1
if [ -n "$HLM_FAKE_COUNTER" ]; then
  launch=$(cat "$HLM_FAKE_COUNTER" 2>/dev/null || echo 0)
  launch=$((launch + 1))
  printf '%s\n' "$launch" > "$HLM_FAKE_COUNTER"
fi
case "$HLM_FAKE_MODE" in
crash) exit 1 ;;
crash_later) sleep "${HLM_FAKE_HOLD_S:-0.1}"; exit 1 ;;
esac
if [ -n "$HLM_FAKE_CRASH_UNTIL" ] && [ "$launch" -le "$HLM_FAKE_CRASH_UNTIL" ]; then exit 1; fi
if [ "$HLM_FAKE_MODE" = rpc ]; then
  printf '%s\n' '{"type":"ready","protocolVersion":1}'
fi
if [ -n "$HLM_FAKE_QUESTION" ]; then
  printf '%s\n' "{\"type\":\"extension_ui_request\",\"id\":\"q1\",\"method\":\"select\",\"title\":\"${HLM_FAKE_QUESTION}\",\"options\":[\"Approve\",\"Deny\"],\"approval\":true}"
elif [ -n "$HLM_FAKE_INFOONLY" ]; then
  printf '%s\n' "{\"type\":\"extension_ui_request\",\"id\":\"s1\",\"method\":\"setStatus\",\"text\":\"${HLM_FAKE_INFOONLY}\"}"
fi
if [ -n "$HLM_FAKE_BUSY" ]; then printf '%s\n' '{"type":"turn_start"}'; fi
if [ -n "$HLM_FAKE_SETTLE" ]; then printf '%s\n' '{"type":"session_settled"}'; fi
if [ -n "$HLM_FAKE_SUBAGENT" ]; then printf '%s\n' "{\"type\":\"subagent_lifecycle\",\"name\":\"${HLM_FAKE_SUBAGENT}\",\"status\":\"started\"}"; fi
while IFS= read -r line; do
  if [ -n "$HLM_FAKE_RELAY_LOG" ]; then
    printf '%s %s\n' "$(date +%s%3N)" "$line" >> "$HLM_FAKE_RELAY_LOG"
  fi
  case "$line" in
    *get_state*)
      if [ "${HLM_FAKE_STATE:-0}" = 1 ]; then
        printf '%s\n' "{\"type\":\"response\",\"command\":\"get_state\",\"success\":true,\"data\":{\"sessionId\":\"${HLM_FAKE_SESSION_ID}\",\"sessionFile\":\"${HLM_FAKE_SESSION_FILE}\"}}"
      fi
      if [ "${HLM_FAKE_DIE:-0}" = 1 ] && [ "$launch" -le "${HLM_FAKE_DIE_UNTIL:-1}" ]; then
        sleep 0.05
        exit 1
      fi
      ;;
    *ping*) printf '%s\n' '{"type":"response","command":"ping","success":true}' ;;
  esac
done
if [ -n "$HLM_FAKE_TRANSCRIPT" ]; then printf 'flushed\n' >> "$HLM_FAKE_TRANSCRIPT"; fi
exit 0
"#;

    /// Write a fake child: a wrapper exporting `knobs`, then the
    /// shared script body.
    pub(crate) fn fake_child(dir: &Path, name: &str, knobs: &[(&str, &str)]) -> PathBuf {
        let script = dir.join(name);
        let mut body = String::from("#!/bin/sh\n");
        for (key, value) in knobs {
            body.push_str(&format!("export {key}='{value}'\n"));
        }
        body.push_str(FAKE_SCRIPT);
        fs::write(&script, body).expect("write fake");
        fs::set_permissions(&script, fs::Permissions::from_mode(0o700)).expect("chmod");
        script
    }

    fn repo(name: &str, path: &Path, auto_start: bool) -> RepoDecl {
        RepoDecl {
            name: name.to_owned(),
            path: path.to_path_buf(),
            auto_start,
            model: None,
            engine: None,
        }
    }

    fn test_cfg(dir: &Path, script: &Path) -> BridgeConfig {
        BridgeConfig {
            omp_bin: script.display().to_string(),
            repos: vec![repo("home", dir, true)],
            state_path: dir.join("state.json"),
            session_dir: dir.join("sessions"),
            backoff_base: Duration::from_millis(20),
            backoff_cap: Duration::from_millis(100),
            healthy_after: Duration::from_secs(1),
            audit: None,
        }
    }

    fn wait_until(deadline: Duration, mut cond: impl FnMut() -> bool) -> bool {
        let start = Instant::now();
        while !cond() {
            if start.elapsed() >= deadline {
                return false;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        true
    }

    fn file_contains(path: &Path, needle: &str) -> bool {
        fs::read_to_string(path).is_ok_and(|text| text.contains(needle))
    }

    fn line_count(path: &Path) -> usize {
        fs::read_to_string(path)
            .map(|text| text.lines().count())
            .unwrap_or(0)
    }

    #[derive(Default)]
    struct MockSink {
        calls: Mutex<Vec<String>>,
    }

    impl MockSink {
        fn calls(&self) -> Vec<String> {
            lock(&self.calls).clone()
        }
    }

    impl RecoverySink for MockSink {
        fn re_post_question(&self, question: &RepostedQuestion) {
            lock(&self.calls).push(format!(
                "repost|{}|{}|{}",
                question.repo,
                question.session_id.as_deref().unwrap_or("-"),
                question.question
            ));
        }
        fn note_recovered(&self, repo: &str, session_id: Option<&str>, detail: &str) {
            lock(&self.calls).push(format!(
                "note|{repo}|{}|{detail}",
                session_id.unwrap_or("-")
            ));
        }
    }

    #[test]
    fn session_ids_persist_to_the_0600_state_file() {
        let dir = tempfile::tempdir().expect("tmp");
        let script = fake_child(
            dir.path(),
            "fake-omp.sh",
            &[
                ("HLM_FAKE_MODE", "rpc"),
                ("HLM_FAKE_STATE", "1"),
                ("HLM_FAKE_SESSION_ID", "sess-0600"),
                ("HLM_FAKE_SESSION_FILE", "/tmp/sessions/sess-0600.jsonl"),
            ],
        );
        let bridge = Bridge::new(test_cfg(dir.path(), &script), Arc::new(LogSink));
        bridge.start();
        let state_path = dir.path().join("state.json");
        assert!(
            wait_until(Duration::from_secs(5), || state_path.exists()),
            "state file never written"
        );
        let text = fs::read_to_string(&state_path).expect("read state");
        let parsed: Value = serde_json::from_str(&text).expect("state json");
        assert_eq!(parsed["sessions"]["home"]["session_id"], "sess-0600");
        let mode = fs::metadata(&state_path)
            .expect("meta")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600, "state file must be 0600");
        bridge.stop();
    }

    // Full module path: libtest `--exact` matches the whole name.
    const OWNER_TEST: &str =
        "bridge::tests::killing_the_owner_takes_the_child_down_in_under_half_a_second";

    /// Runs inside the re-invoked test binary: own a fake child with
    /// the Bridge, then park — the parent SIGKILLs us (that is the
    /// test).
    fn owner_body() {
        let dir = PathBuf::from(std::env::var_os("HLM_OWNER_DIR").expect("owner dir"));
        let cfg = BridgeConfig {
            omp_bin: dir.join("fake-omp.sh").display().to_string(),
            repos: vec![repo("home", &dir, true)],
            state_path: dir.join("state.json"),
            session_dir: dir.join("sessions"),
            backoff_base: Duration::from_millis(10),
            backoff_cap: Duration::from_millis(50),
            healthy_after: Duration::from_secs(10),
            audit: None,
        };
        Bridge::new(cfg, Arc::new(LogSink)).start();
        // Park up to 10 s; the parent kills us long before. A short
        // park bounds the damage if the parent's kill is ever missed:
        // an orphaned owner keeps the test binary mapped as an active
        // text file — ETXTBSY on the next or a parallel cargo build.
        for _ in 0..400 {
            std::thread::sleep(Duration::from_millis(25));
        }
    }

    #[test]
    fn killing_the_owner_takes_the_child_down_in_under_half_a_second() {
        if std::env::var_os("HLM_BRIDGE_OWNER").is_some() {
            owner_body();
            return;
        }
        let dir = tempfile::tempdir().expect("tmp");
        let argv_log = dir.path().join("argv.log");
        let transcript = dir.path().join("transcript.log");
        let argv_s = argv_log.display().to_string();
        let transcript_s = transcript.display().to_string();
        let script = fake_child(
            dir.path(),
            "fake-omp.sh",
            &[
                ("HLM_FAKE_ARGV", argv_s.as_str()),
                ("HLM_FAKE_TRANSCRIPT", transcript_s.as_str()),
            ],
        );
        let mut owner = Command::new(std::env::current_exe().expect("exe"))
            .args([OWNER_TEST, "--exact"])
            .env("HLM_BRIDGE_OWNER", "1")
            .env("HLM_OWNER_DIR", dir.path())
            .spawn()
            .expect("owner process");
        // The owner must not outlive this test: an orphan keeps the
        // test binary mapped as an active text file, and the next or a
        // parallel cargo build gets ETXTBSY replacing it. The guard
        // kills it even if an assert below panics first.
        struct OwnerGuard(Option<u32>);
        impl Drop for OwnerGuard {
            fn drop(&mut self) {
                if let Some(pid) = self.0 {
                    let _ = Command::new("sh")
                        .args(["-c", &format!("kill -9 {pid}")])
                        .status();
                }
            }
        }
        let mut guard = OwnerGuard(Some(owner.id()));
        assert!(
            wait_until(Duration::from_secs(5), || argv_log.exists()),
            "owner never spawned the fake child"
        );
        let killed_at = Instant::now();
        let _ = Command::new("sh")
            .args(["-c", &format!("kill -9 {}", owner.id())])
            .status();
        let flushed = wait_until(Duration::from_millis(500), || {
            file_contains(&transcript, "flushed")
        });
        let elapsed = killed_at.elapsed();
        let owner_status = owner.wait().expect("wait owner");
        // Reaped — disarm the guard: a stale kill -9 could hit a recycled pid.
        guard.0 = None;
        assert!(
            flushed,
            "child still up 500 ms after owner death (stdin EOF never reached it)"
        );
        assert!(
            elapsed < Duration::from_millis(500),
            "owner death took {elapsed:?} to reach the child"
        );
        assert_eq!(owner_status.signal(), Some(9), "owner must die by SIGKILL");
        // The wrapper exists only to prove the script was exercised.
        assert!(argv_log.exists(), "{}", script.display());
    }

    #[test]
    fn stopping_closes_stdin_and_the_session_flushes_on_exit() {
        let dir = tempfile::tempdir().expect("tmp");
        let argv_log = dir.path().join("argv.log");
        let transcript = dir.path().join("transcript.log");
        let argv_s = argv_log.display().to_string();
        let transcript_s = transcript.display().to_string();
        let script = fake_child(
            dir.path(),
            "fake-omp.sh",
            &[
                ("HLM_FAKE_ARGV", argv_s.as_str()),
                ("HLM_FAKE_TRANSCRIPT", transcript_s.as_str()),
            ],
        );
        let bridge = Bridge::new(test_cfg(dir.path(), &script), Arc::new(LogSink));
        bridge.start();
        assert!(
            wait_until(Duration::from_secs(5), || argv_log.exists()),
            "child never came up"
        );
        let stopped_at = Instant::now();
        bridge.stop();
        let elapsed = stopped_at.elapsed();
        assert!(
            file_contains(&transcript, "flushed"),
            "session must flush on the EOF shutdown"
        );
        assert!(
            elapsed < Duration::from_millis(500),
            "stop took {elapsed:?}"
        );
        assert_eq!(line_count(&argv_log), 1, "no respawn after stop");
    }

    #[test]
    fn a_crashed_child_is_respawned_until_it_sticks() {
        let dir = tempfile::tempdir().expect("tmp");
        let argv_log = dir.path().join("argv.log");
        let counter = dir.path().join("counter");
        let argv_s = argv_log.display().to_string();
        let counter_s = counter.display().to_string();
        let script = fake_child(
            dir.path(),
            "fake-omp.sh",
            &[
                ("HLM_FAKE_ARGV", argv_s.as_str()),
                ("HLM_FAKE_COUNTER", counter_s.as_str()),
                ("HLM_FAKE_CRASH_UNTIL", "3"),
            ],
        );
        let bridge = Bridge::new(test_cfg(dir.path(), &script), Arc::new(LogSink));
        bridge.start();
        assert!(
            wait_until(Duration::from_secs(5), || line_count(&argv_log) >= 4),
            "respawn never reached 4 launches"
        );
        bridge.stop();
        assert_eq!(
            line_count(&argv_log),
            4,
            "three crashes, one sticking child"
        );
    }

    #[test]
    fn respawn_delay_is_immediate_then_exponential_capped() {
        let base = Duration::from_millis(100);
        let cap = Duration::from_millis(500);
        assert_eq!(respawn_delay(0, base, cap), Duration::ZERO);
        assert_eq!(respawn_delay(1, base, cap), Duration::ZERO);
        assert_eq!(respawn_delay(2, base, cap), base);
        assert_eq!(respawn_delay(3, base, cap), base * 2);
        assert_eq!(respawn_delay(4, base, cap), base * 4);
        assert_eq!(respawn_delay(5, base, cap), cap); // 8× base clamps
        assert_eq!(respawn_delay(u32::MAX, base, cap), cap); // no overflow
    }

    #[test]
    fn a_healthy_run_resets_the_backoff_to_immediate() {
        let dir = tempfile::tempdir().expect("tmp");
        let argv_log = dir.path().join("argv.log");
        let argv_s = argv_log.display().to_string();
        let script = fake_child(
            dir.path(),
            "fake-omp.sh",
            &[
                ("HLM_FAKE_ARGV", argv_s.as_str()),
                ("HLM_FAKE_MODE", "crash_later"),
                ("HLM_FAKE_HOLD_S", "0.1"),
            ],
        );
        let mut cfg = test_cfg(dir.path(), &script);
        cfg.healthy_after = Duration::from_millis(50);
        // Without the reset, the 3rd launch would wait ≥5 s.
        cfg.backoff_base = Duration::from_secs(5);
        let bridge = Bridge::new(cfg, Arc::new(LogSink));
        let started_at = Instant::now();
        bridge.start();
        assert!(
            wait_until(Duration::from_secs(5), || line_count(&argv_log) >= 3),
            "respawn never reached 3 launches"
        );
        let elapsed = started_at.elapsed();
        bridge.stop();
        assert!(
            elapsed < Duration::from_millis(1500),
            "backoff was not reset after healthy runs ({elapsed:?} to 3 launches)"
        );
    }

    #[test]
    fn a_crash_before_the_first_session_write_fresh_starts() {
        let dir = tempfile::tempdir().expect("tmp");
        let argv_log = dir.path().join("argv.log");
        let counter = dir.path().join("counter");
        let argv_s = argv_log.display().to_string();
        let counter_s = counter.display().to_string();
        let script = fake_child(
            dir.path(),
            "fake-omp.sh",
            &[
                ("HLM_FAKE_ARGV", argv_s.as_str()),
                ("HLM_FAKE_COUNTER", counter_s.as_str()),
                ("HLM_FAKE_CRASH_UNTIL", "1"),
            ],
        );
        let bridge = Bridge::new(test_cfg(dir.path(), &script), Arc::new(LogSink));
        bridge.start();
        assert!(
            wait_until(Duration::from_secs(5), || line_count(&argv_log) >= 2),
            "respawn never reached 2 launches"
        );
        let lines: Vec<String> = fs::read_to_string(&argv_log)
            .expect("read argv")
            .lines()
            .map(str::to_owned)
            .collect();
        assert!(
            !lines[1].contains("--resume"),
            "nothing was persisted yet; expected a fresh start, got: {}",
            lines[1]
        );
        bridge.stop();
    }

    #[test]
    fn resume_reopens_the_persisted_session() {
        let dir = tempfile::tempdir().expect("tmp");
        let argv_log = dir.path().join("argv.log");
        let counter = dir.path().join("counter");
        let argv_s = argv_log.display().to_string();
        let counter_s = counter.display().to_string();
        let script = fake_child(
            dir.path(),
            "fake-omp.sh",
            &[
                ("HLM_FAKE_ARGV", argv_s.as_str()),
                ("HLM_FAKE_COUNTER", counter_s.as_str()),
                ("HLM_FAKE_MODE", "rpc"),
                ("HLM_FAKE_STATE", "1"),
                ("HLM_FAKE_SESSION_ID", "sess-resume"),
                ("HLM_FAKE_SESSION_FILE", "/tmp/sessions/sess-resume.jsonl"),
                ("HLM_FAKE_DIE", "1"),
                ("HLM_FAKE_DIE_UNTIL", "1"),
            ],
        );
        let bridge = Bridge::new(test_cfg(dir.path(), &script), Arc::new(LogSink));
        bridge.start();
        assert!(
            wait_until(Duration::from_secs(5), || line_count(&argv_log) >= 2),
            "respawn never reached 2 launches"
        );
        let lines: Vec<String> = fs::read_to_string(&argv_log)
            .expect("read argv")
            .lines()
            .map(str::to_owned)
            .collect();
        assert!(
            lines[1].contains("--resume") && lines[1].contains("sess-resume"),
            "expected --resume sess-resume, got: {}",
            lines[1]
        );
        let state_path = dir.path().join("state.json");
        let text = fs::read_to_string(&state_path).expect("read state");
        let parsed: Value = serde_json::from_str(&text).expect("state json");
        assert_eq!(parsed["sessions"]["home"]["session_id"], "sess-resume");
        bridge.stop();
    }

    #[test]
    fn an_unanswered_question_is_reposted_with_a_recovered_note() {
        let dir = tempfile::tempdir().expect("tmp");
        let argv_log = dir.path().join("argv.log");
        let counter = dir.path().join("counter");
        let argv_s = argv_log.display().to_string();
        let counter_s = counter.display().to_string();
        let script = fake_child(
            dir.path(),
            "fake-omp.sh",
            &[
                ("HLM_FAKE_ARGV", argv_s.as_str()),
                ("HLM_FAKE_COUNTER", counter_s.as_str()),
                ("HLM_FAKE_MODE", "rpc"),
                ("HLM_FAKE_STATE", "1"),
                ("HLM_FAKE_SESSION_ID", "sess-q"),
                ("HLM_FAKE_SESSION_FILE", "/tmp/sessions/sess-q.jsonl"),
                ("HLM_FAKE_QUESTION", "Allow tool: bash?"),
                ("HLM_FAKE_DIE", "1"),
                ("HLM_FAKE_DIE_UNTIL", "1"),
            ],
        );
        let sink = Arc::new(MockSink::default());
        let dyn_sink: Arc<dyn RecoverySink> = sink.clone();
        let bridge = Bridge::new(test_cfg(dir.path(), &script), dyn_sink);
        bridge.start();
        // Sequence presence, not order: a loaded machine can fail the
        // first spawn (ETXTBSY on the just-written script), which adds
        // a fresh-start note ahead of the re-post — the verdict is that
        // both expected calls land (future-work's timing-flake note).
        assert!(
            wait_until(Duration::from_secs(5), || {
                let calls = sink.calls();
                calls
                    .iter()
                    .any(|c| c.starts_with("repost|home|sess-q|Allow tool: bash?"))
                    && calls
                        .iter()
                        .any(|c| c.starts_with("note|home|sess-q|") && c.contains("re-covered"))
            }),
            "re-post + note never arrived: {:?}",
            sink.calls()
        );
        bridge.stop();
    }

    #[test]
    fn inform_only_frames_are_never_reposted() {
        let dir = tempfile::tempdir().expect("tmp");
        let argv_log = dir.path().join("argv.log");
        let counter = dir.path().join("counter");
        let argv_s = argv_log.display().to_string();
        let counter_s = counter.display().to_string();
        let script = fake_child(
            dir.path(),
            "fake-omp.sh",
            &[
                ("HLM_FAKE_ARGV", argv_s.as_str()),
                ("HLM_FAKE_COUNTER", counter_s.as_str()),
                ("HLM_FAKE_MODE", "rpc"),
                ("HLM_FAKE_INFOONLY", "generating"),
                ("HLM_FAKE_DIE", "1"),
                ("HLM_FAKE_DIE_UNTIL", "1"),
            ],
        );
        let sink = Arc::new(MockSink::default());
        let dyn_sink: Arc<dyn RecoverySink> = sink.clone();
        let bridge = Bridge::new(test_cfg(dir.path(), &script), dyn_sink);
        bridge.start();
        assert!(
            wait_until(Duration::from_secs(5), || {
                line_count(&argv_log) >= 2 && !sink.calls().is_empty()
            }),
            "crash note never arrived"
        );
        let calls = sink.calls();
        assert!(
            calls.iter().all(|c| c.starts_with("note|")),
            "inform-only frame must not re-post: {calls:?}"
        );
        bridge.stop();
    }

    #[test]
    fn a_settled_turn_clears_pending_questions() {
        let dir = tempfile::tempdir().expect("tmp");
        let argv_log = dir.path().join("argv.log");
        let counter = dir.path().join("counter");
        let argv_s = argv_log.display().to_string();
        let counter_s = counter.display().to_string();
        let script = fake_child(
            dir.path(),
            "fake-omp.sh",
            &[
                ("HLM_FAKE_ARGV", argv_s.as_str()),
                ("HLM_FAKE_COUNTER", counter_s.as_str()),
                ("HLM_FAKE_MODE", "rpc"),
                ("HLM_FAKE_QUESTION", "Answered before the crash"),
                ("HLM_FAKE_SETTLE", "1"),
                ("HLM_FAKE_DIE", "1"),
                ("HLM_FAKE_DIE_UNTIL", "1"),
            ],
        );
        let sink = Arc::new(MockSink::default());
        let dyn_sink: Arc<dyn RecoverySink> = sink.clone();
        let bridge = Bridge::new(test_cfg(dir.path(), &script), dyn_sink);
        bridge.start();
        assert!(
            wait_until(Duration::from_secs(5), || {
                line_count(&argv_log) >= 2 && !sink.calls().is_empty()
            }),
            "crash note never arrived"
        );
        let calls = sink.calls();
        assert!(
            calls.iter().all(|c| c.starts_with("note|")),
            "a settled turn must not re-post: {calls:?}"
        );
        bridge.stop();
    }

    #[test]
    fn send_command_reaches_the_live_stdin_and_refuses_absent_sessions() {
        let dir = tempfile::tempdir().expect("tmp");
        let argv_log = dir.path().join("argv.log");
        let transcript = dir.path().join("transcript.log");
        let argv_s = argv_log.display().to_string();
        let transcript_s = transcript.display().to_string();
        let script = fake_child(
            dir.path(),
            "fake-omp.sh",
            &[
                ("HLM_FAKE_ARGV", argv_s.as_str()),
                ("HLM_FAKE_TRANSCRIPT", transcript_s.as_str()),
            ],
        );
        let bridge = Bridge::new(test_cfg(dir.path(), &script), Arc::new(LogSink));
        bridge.start();
        assert!(
            wait_until(Duration::from_secs(5), || argv_log.exists()),
            "child never came up"
        );
        assert!(
            bridge
                .send_command("home", &json!({"type": "ping"}))
                .is_ok()
        );
        assert!(matches!(
            bridge.send_command("ghost", &json!({})),
            Err(BridgeError::NoSession { .. })
        ));
        bridge.stop();
        assert!(
            file_contains(&transcript, "flushed"),
            "pipe must stay intact through the write"
        );
    }

    #[test]
    fn steer_and_abort_relay_land_in_the_live_session_mid_turn() {
        let dir = tempfile::tempdir().expect("tmp");
        let relay_log = dir.path().join("relay.log");
        let relay_s = relay_log.display().to_string();
        let script = fake_child(
            dir.path(),
            "fake-omp.sh",
            &[
                ("HLM_FAKE_MODE", "rpc"),
                ("HLM_FAKE_RELAY_LOG", relay_s.as_str()),
            ],
        );
        let bridge = Bridge::new(test_cfg(dir.path(), &script), Arc::new(LogSink));
        bridge.start();
        assert!(
            wait_until(Duration::from_secs(5), || relay_log.exists()),
            "child never came up"
        );
        // Mid-turn relay: the live session is reading its pipe; steer +
        // abort must land immediately. The harness-side abort is ~30 ms
        // (#52 probe); the 500 ms deadline measures the pipe path with
        // generous margin.
        bridge
            .steer("home", "prefer the smaller model")
            .expect("steer");
        bridge.abort("home").expect("abort");
        assert!(
            wait_until(Duration::from_millis(500), || {
                file_contains(&relay_log, "\"type\":\"steer\"")
                    && file_contains(&relay_log, "prefer the smaller model")
                    && file_contains(&relay_log, "\"type\":\"abort\"")
            }),
            "steer/abort must land in the live session's stdin mid-turn"
        );
        bridge.stop();
    }

    #[test]
    fn a_malformed_state_file_falls_back_to_a_fresh_start() {
        let dir = tempfile::tempdir().expect("tmp");
        let argv_log = dir.path().join("argv.log");
        let argv_s = argv_log.display().to_string();
        let script = fake_child(
            dir.path(),
            "fake-omp.sh",
            &[("HLM_FAKE_ARGV", argv_s.as_str())],
        );
        fs::write(dir.path().join("state.json"), "not json{{{").expect("write state");
        let bridge = Bridge::new(test_cfg(dir.path(), &script), Arc::new(LogSink));
        bridge.start();
        assert!(
            wait_until(Duration::from_secs(5), || argv_log.exists()),
            "child never came up"
        );
        let first = fs::read_to_string(&argv_log)
            .expect("read argv")
            .lines()
            .next()
            .unwrap_or_default()
            .to_owned();
        assert!(
            !first.contains("--resume"),
            "malformed state must not resume; got: {first}"
        );
        bridge.stop();
    }

    /// A temp-dir management store for the lifecycle-audit assertions.
    fn audit_store() -> (tempfile::TempDir, Arc<Store>) {
        let dir = tempfile::tempdir().expect("tmp");
        let store = Arc::new(
            Store::open(&dir.path().join("monitor.db"), "test-node", &["basalt"])
                .expect("open store"),
        );
        (dir, store)
    }

    /// The lifecycle rows of one store, as (verb, result) pairs.
    fn lifecycle_rows(store: &Store) -> Vec<(String, String)> {
        store
            .audit_events(20)
            .expect("events")
            .into_iter()
            .map(|r| (r.verb.expect("verb"), r.result))
            .collect()
    }

    #[test]
    fn spawn_and_spin_down_audit_as_metadata_only_rows() {
        let dir = tempfile::tempdir().expect("tmp");
        let script = fake_child(dir.path(), "fake-omp.sh", &[]);
        let (_sdir, store) = audit_store();
        let mut cfg = test_cfg(dir.path(), &script);
        cfg.audit = Some(Arc::clone(&store));
        let bridge = Bridge::new(cfg, Arc::new(LogSink));
        bridge.start();
        assert!(
            wait_until(Duration::from_secs(5), || {
                !lifecycle_rows(&store).is_empty()
            }),
            "the spawn row never arrived"
        );
        bridge.stop();
        assert!(
            wait_until(Duration::from_secs(5), || {
                lifecycle_rows(&store)
                    .iter()
                    .any(|(verb, _)| verb == "spin-down")
            }),
            "the spin-down row never arrived"
        );
        let rows = store.audit_events(20).expect("events");
        let mut verbs: Vec<String> = lifecycle_rows(&store)
            .into_iter()
            .map(|(verb, _)| verb)
            .collect();
        verbs.sort();
        assert_eq!(verbs, ["spawn", "spin-down"], "exactly the two events");
        for row in &rows {
            assert_eq!(row.surface, "agent");
            assert_eq!(row.node, "test-node");
            assert_eq!(row.target.as_deref(), Some("home"));
            assert_eq!(row.result, "ok");
        }
    }

    #[test]
    fn subagent_lifecycle_frames_become_agent_events() {
        let dir = tempfile::tempdir().expect("tmp");
        let script = fake_child(
            dir.path(),
            "fake-omp.sh",
            &[("HLM_FAKE_MODE", "rpc"), ("HLM_FAKE_SUBAGENT", "scout")],
        );
        let (_sdir, store) = audit_store();
        let mut cfg = test_cfg(dir.path(), &script);
        cfg.audit = Some(Arc::clone(&store));
        let bridge = Bridge::new(cfg, Arc::new(LogSink));
        bridge.start();
        assert!(
            wait_until(Duration::from_secs(5), || {
                store
                    .agent_rows("test-node", 20)
                    .expect("rows")
                    .iter()
                    .any(|r| r.verb.as_deref() == Some("subagent"))
            }),
            "the subagent event never arrived"
        );
        bridge.stop();
        let row = store
            .agent_rows("test-node", 20)
            .expect("rows")
            .into_iter()
            .find(|r| r.verb.as_deref() == Some("subagent"))
            .expect("subagent row");
        // Metadata only: the subagent identity the frame carries,
        // never frame text (#108's fleet data path).
        assert_eq!(row.surface, "agent");
        assert_eq!(row.node, "test-node");
        assert_eq!(row.target.as_deref(), Some("home"));
        assert_eq!(row.detail.as_deref(), Some("scout"));
        assert_eq!(row.result, "ok");
    }

    #[test]
    fn a_resumed_session_audits_resume() {
        let dir = tempfile::tempdir().expect("tmp");
        let script = fake_child(
            dir.path(),
            "fake-omp.sh",
            &[
                ("HLM_FAKE_MODE", "rpc"),
                ("HLM_FAKE_STATE", "1"),
                ("HLM_FAKE_SESSION_ID", "sess-r"),
            ],
        );
        let (_sdir, store) = audit_store();
        let mut cfg = test_cfg(dir.path(), &script);
        cfg.audit = Some(Arc::clone(&store));
        // First run: fresh spawn, the session id persists.
        let bridge = Bridge::new(cfg.clone(), Arc::new(LogSink));
        bridge.start();
        // The spawn row fires before the get_state response lands:
        // sync on the persisted state file, not the row, before stop().
        let state_path = dir.path().join("state.json");
        assert!(
            wait_until(Duration::from_secs(5), || {
                fs::read_to_string(&state_path)
                    .map(|t| t.contains("sess-r"))
                    .unwrap_or(false)
            }),
            "the session never persisted"
        );
        bridge.stop();
        // Second run: the persisted session resumes.
        let bridge = Bridge::new(cfg, Arc::new(LogSink));
        bridge.start();
        assert!(
            wait_until(Duration::from_secs(5), || {
                lifecycle_rows(&store).iter().any(|(v, _)| v == "resume")
            }),
            "the resume row never arrived"
        );
        bridge.stop();
    }

    #[test]
    fn crash_recovery_and_question_reissue_are_audited() {
        let dir = tempfile::tempdir().expect("tmp");
        let script = fake_child(
            dir.path(),
            "fake-omp.sh",
            &[
                ("HLM_FAKE_MODE", "rpc"),
                ("HLM_FAKE_STATE", "1"),
                ("HLM_FAKE_SESSION_ID", "sess-q"),
                ("HLM_FAKE_QUESTION", "Allow tool: bash?"),
                ("HLM_FAKE_DIE", "1"),
                ("HLM_FAKE_DIE_UNTIL", "1"),
            ],
        );
        let (_sdir, store) = audit_store();
        let mut cfg = test_cfg(dir.path(), &script);
        cfg.audit = Some(Arc::clone(&store));
        let bridge = Bridge::new(cfg, Arc::new(LogSink));
        bridge.start();
        assert!(
            wait_until(Duration::from_secs(5), || {
                let rows = lifecycle_rows(&store);
                rows.iter().any(|(v, _)| v == "question-re-issue")
                    && rows.iter().any(|(v, _)| v == "crash-recovery")
            }),
            "the recovery rows never arrived"
        );
        bridge.stop();
        let rows = store.audit_events(20).expect("events");
        for row in &rows {
            assert_eq!(row.surface, "agent");
            assert_eq!(row.target.as_deref(), Some("home"));
            // Metadata only: the question text never rides a row.
            let serialized = serde_json::to_string(row).expect("serialize");
            assert!(
                !serialized.contains("Allow tool"),
                "row carries question text: {serialized}"
            );
        }
        let rows = lifecycle_rows(&store);
        assert!(
            rows.iter()
                .any(|(v, r)| v == "question-re-issue" && r == "ok"),
            "the re-issue row: {rows:?}"
        );
        assert!(
            rows.iter()
                .any(|(v, r)| v == "crash-recovery" && r == "error"),
            "the crash-recovery row: {rows:?}"
        );
    }
    #[test]
    fn pipe_frames_ride_routing_logs_dump_digest_and_blocking_ping() {
        use crate::interaction::{Interaction, InteractionChat};
        use crate::slack::SlackTransport;
        use crate::slack::fake::{
            FakeSlack, calls_of, channel_calls, test_cfg as slack_cfg, token,
        };
        // #105: the Bridge's pipe frames ride the routing layer — every
        // frame dumps to `#logs`, the settled turn batches into the
        // digest, and the pending question soft-pings `#alerts`.
        let dir = tempfile::tempdir().expect("tmp");
        let script = fake_child(
            dir.path(),
            "fake-omp.sh",
            &[
                ("HLM_FAKE_QUESTION", "Allow tool: bash?"),
                ("HLM_FAKE_SETTLE", "1"),
            ],
        );
        let fake = FakeSlack::start();
        let store = Arc::new(
            Store::open(&dir.path().join("monitor.db"), "test-node", &["basalt"])
                .expect("open store"),
        );
        let transport = SlackTransport::start(
            slack_cfg(&fake, vec!["home".to_owned()]),
            token(),
            Some(Arc::clone(&store)),
        )
        .expect("start");
        let sessions: SessionsRegistry = BTreeMap::new();
        let interaction = Arc::new(Interaction::new(
            transport.clone() as Arc<dyn InteractionChat>,
            Arc::new(Mutex::new(sessions)),
            Some(Arc::clone(&store)),
            Arc::new(Instant::now),
        ));
        let routing = crate::routing::Routing::new(
            transport.clone(),
            interaction,
            vec!["home".to_owned()],
            crate::delivery::SuppressionGate::new(None, Arc::new(AtomicBool::new(false))),
            Duration::from_millis(50),
            None,
            Some(Arc::clone(&store)),
        );
        let bridge = Bridge::new(test_cfg(dir.path(), &script), Arc::new(LogSink));
        bridge.attach_routing(Arc::clone(&routing));
        bridge.start();
        // The blocking decision: an immediate `#alerts` soft ping.
        assert!(
            wait_until(Duration::from_secs(5), || {
                calls_of(&fake.state, "chat.postMessage").iter().any(|c| {
                    c.params["channel"] == json!("Calerts")
                        && c.params["text"]
                            .as_str()
                            .is_some_and(|t| t.contains("blocked on"))
                })
            }),
            "the blocked soft ping never posted"
        );
        // The raw dump: every pipe frame posts to `#logs`.
        assert!(
            wait_until(Duration::from_secs(5), || {
                channel_calls(&fake.state, "chat.postMessage", "Clogs").len() >= 2
            }),
            "the #logs dump never posted"
        );
        // The routine event: the settled turn batches into the digest.
        assert!(
            wait_until(Duration::from_secs(5), || {
                channel_calls(&fake.state, "chat.postMessage", "Crepo-home")
                    .iter()
                    .any(|c| {
                        c.params["text"]
                            .as_str()
                            .is_some_and(|t| t.contains("turn settled"))
                    })
            }),
            "the digest never posted"
        );
        bridge.stop();
        routing.stop();
        transport.stop();
    }
}
