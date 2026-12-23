//! Node-side forced-command Dispatcher endpoint + Hub-side invocation
//! (ticket #72, spec #57 Family 6 §Plane & security; ADR-0008; #38
//! structural rules).
//!
//! The Dispatcher is the Node's only inbound command surface: one request
//! per SSH session — verb + JSON arguments on **stdin**, JSON result on
//! **stdout**. Never argv interpolation: the Hub-side command is fixed
//! template text ([`DISPATCHER_COMMAND`]) and every dynamic value rides
//! the stdin envelope (#38: sshd executes via the shell `-c`, the remote
//! shell re-parses whatever the command carries).
//!
//! The verb allowlist is closed: [`Verb`] is the frozen set. Adding a
//! verb is a protocol change (ADR-0008), and [`PROTOCOL_VERSION`] moves
//! with it — the Hub pins the version at provisioning ([`HubDispatcher::
//! pin_version`]) and checks it at connect ([`HubDispatcher::call`]); a
//! mismatch refuses verbs and prompts re-provision.
//!
//! Per-verb validation lives at the trust boundary, before any engine
//! API call: model-name charset ([`validate_model_name`]), path
//! containment under the models dir ([`resolve_under`]), download host
//! allowlist = HuggingFace + Ollama registry ([`validate_download_host`]).
//!
//! Confirmations (kill/restart, box-cleanup delete) and the audit table
//! sit ABOVE the protocol (#82 audit, #106 confirm UI) — not inside it.
//! sudo is deliberately never used: verbs run as the dedicated non-root
//! SSH user against loopback engine APIs and user-owned files (#38 blast
//! radius); a verb needing more answers with an honest refusal, never a
//! fake success.
//!
//! Node facts (models dir, per-Engine config paths) live in
//! `dispatcher.toml` beside the monitor config — kept out of
//! `config.toml` so the shell UI's engine save (which rewrites
//! `[[engines]]`) never drops them (docs/node-ssh-setup.md).

use std::collections::HashMap;
use std::ffi::OsStr;
use std::io::{Read, Write};
use std::path::{Component, Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};

use crate::ssh::{HubSsh, SshError, SshTarget};

/// Dispatcher protocol version. Pinned per Node at provisioning, checked
/// by the Hub at connect; moves when the verb set or wire shape changes
/// (adding a verb is a protocol change, ADR-0008). v2: `load`/`unload`
/// registered with their per-engine adapters (#79). v3: `configure` read
/// mode reports the config file `path` (config history, #80). v4:
/// `download` registered with its per-target native execution (#81);
/// `archive`/`pull-back`/`box-cleanup-delete` with their handlers (#102).
pub const PROTOCOL_VERSION: u32 = 5;

/// The fixed remote command for one Dispatcher session — template text
/// carrying no Node data (#38). With the `command=` forced-command line
/// installed (docs/node-ssh-setup.md) sshd runs the forced command and
/// ignores this; without it, the binary must be on the SSH user's PATH.
pub const DISPATCHER_COMMAND: &str = "home-lab-monitor dispatcher";

/// Maximum stdin envelope size (bytes): the configure content cap plus
/// overhead. Anything larger is refused before parsing.
const MAX_REQUEST_BYTES: usize = 4 * 1024 * 1024;

/// Maximum configure content size (bytes): engine config files are
/// small; the cap keeps the envelope bounded.
const MAX_CONFIG_BYTES: usize = 1024 * 1024;

/// Grace period for an engine process to exit after SIGTERM before
/// restart reports it as still running.
pub(crate) const RESTART_EXIT_TIMEOUT: Duration = Duration::from_secs(10);

/// The closed verb allowlist (ADR-0008). The ADR's full set is complete:
/// `archive`/`pull-back` (#102) and `box-cleanup-delete` (#93/#102)
/// registered with their handlers and validation (incremental freeze:
/// no stub handlers, no fake success responses).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verb {
    /// Version handshake: protocol + app version.
    Version,
    /// Declared Engines + on-disk Models inventory.
    List,
    /// Live per-Engine state via the loopback engine API.
    State,
    /// Terminate the Engine's process (same-uid, #38 no-sudo posture).
    Kill,
    /// Restart the Engine's process (same-uid, #38 no-sudo posture).
    Restart,
    /// Read or write the Engine's config file; returns its drift hash.
    Configure,
    /// Disk-space pre-flight under the models dir.
    Df,
    /// Load a model into the Engine (per-engine adapter, #79).
    Load,
    /// Unload a model from the Engine (per-engine adapter, #79).
    Unload,
    /// Download a Model from an allowlisted source (per-target native
    /// execution, #81).
    Download,
    /// Move Models to the Storage box — the manual "archive now" path
    /// (#102); the automatic loop runs Node-side.
    Archive,
    /// Return an archived Model to this Node (#102, pull-back).
    PullBack,
    /// Delete selected box-full rows ON THE BOX only (#102, spec #57
    /// §Box-full): archived models + snapshots.
    BoxCleanupDelete,
}

impl Verb {
    /// The wire name of this verb.
    pub fn wire(&self) -> &'static str {
        match self {
            Verb::Version => "version",
            Verb::List => "list",
            Verb::State => "state",
            Verb::Kill => "kill",
            Verb::Restart => "restart",
            Verb::Configure => "configure",
            Verb::Df => "df",
            Verb::Load => "load",
            Verb::Unload => "unload",
            Verb::Download => "download",
            Verb::Archive => "archive",
            Verb::PullBack => "pull-back",
            Verb::BoxCleanupDelete => "box-cleanup-delete",
        }
    }

    /// Parse a wire name; `None` when outside the closed allowlist.
    pub fn parse(name: &str) -> Option<Verb> {
        match name {
            "version" => Some(Verb::Version),
            "list" => Some(Verb::List),
            "state" => Some(Verb::State),
            "kill" => Some(Verb::Kill),
            "restart" => Some(Verb::Restart),
            "configure" => Some(Verb::Configure),
            "df" => Some(Verb::Df),
            "load" => Some(Verb::Load),
            "unload" => Some(Verb::Unload),
            "download" => Some(Verb::Download),
            "archive" => Some(Verb::Archive),
            "pull-back" => Some(Verb::PullBack),
            "box-cleanup-delete" => Some(Verb::BoxCleanupDelete),
            _ => None,
        }
    }
}

/// Verb arguments: a JSON object (never a bare value).
pub type Args = Map<String, Value>;

/// One Dispatcher response: the verdict plus either result data or the
/// refusal. Shared by both sides — the Node serializes it, the Hub
/// deserializes it.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Response {
    /// True when the verb executed; false on any refusal.
    pub ok: bool,
    /// Result data on success.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
    /// The refusal on failure.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<ErrorBody>,
}

/// A refusal: stable code plus a human-readable message.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ErrorBody {
    /// Stable machine-readable code (`bad_request`, `verb_not_allowed`,
    /// `validation`, `unconfigured`, `unsupported`, `io`, `engine`).
    pub code: String,
    /// Human-readable reason (output-safe: never carries key material).
    pub message: String,
}

impl Response {
    /// A successful response carrying `data`.
    fn ok(data: Value) -> Self {
        Self {
            ok: true,
            data: Some(data),
            error: None,
        }
    }

    /// A refusal carrying `code` and `message`.
    fn refused(code: &'static str, message: String) -> Self {
        Self {
            ok: false,
            data: None,
            error: Some(ErrorBody {
                code: code.to_owned(),
                message,
            }),
        }
    }
}

/// One Dispatcher request as it arrives on stdin: the verb rides as a
/// raw string so an out-of-allowlist verb gets `verb_not_allowed`
/// (distinct from a malformed envelope), and the arguments are checked
/// to be a JSON object before the typed dispatch.
#[derive(Debug, Deserialize)]
struct RawRequest {
    /// The verb name as sent (allowlist-checked after parsing).
    verb: String,
    /// Verb arguments as sent.
    #[serde(default)]
    args: Value,
}

/// Node-side refusal: the trust-boundary verdict, carried as the
/// response envelope's error.
#[derive(Debug, thiserror::Error)]
pub enum NodeError {
    /// Per-verb validation refused the arguments at the trust boundary.
    #[error("{0}")]
    Validation(String),
    /// The Node is not set up for this verb (missing config declaration).
    #[error("{0}")]
    Unconfigured(String),
    /// The verb's mechanism is unavailable on this Node (e.g. no /proc).
    #[error("{0}")]
    Unsupported(String),
    /// Filesystem or command failure.
    #[error("io: {0}")]
    Io(String),
    /// The Engine's own API refused or could not be reached (status and
    /// reason carried from the loopback call).
    #[error("engine: {0}")]
    Engine(String),
}

impl NodeError {
    /// The stable wire code for this refusal.
    fn code(&self) -> &'static str {
        match self {
            NodeError::Validation(_) => "validation",
            NodeError::Unconfigured(_) => "unconfigured",
            NodeError::Unsupported(_) => "unsupported",
            NodeError::Io(_) => "io",
            NodeError::Engine(_) => "engine",
        }
    }
}

/// Execute one request envelope against `ctx` (the Node-side protocol
/// seam: the exact stdin→stdout contract, testable by piping bytes).
///
/// The process always answers with one JSON response — a refusal exits
/// 0 like a success, so the Hub's transport keeps the stdout envelope
/// (a non-zero ssh exit would discard it).
pub fn dispatch_with(request: &[u8], ctx: &NodeContext) -> Response {
    let raw: RawRequest = match serde_json::from_slice(request) {
        Ok(r) => r,
        Err(e) => {
            return Response::refused(
                "bad_request",
                format!("request is not a Dispatcher envelope: {e}"),
            );
        }
    };
    let Some(verb) = Verb::parse(&raw.verb) else {
        return Response::refused(
            "verb_not_allowed",
            format!("verb {:?} is not in the closed allowlist", raw.verb),
        );
    };
    let args: Args = match raw.args {
        Value::Object(map) => map,
        Value::Null => Map::new(),
        other => {
            return Response::refused(
                "bad_request",
                format!("args must be a JSON object, got {other}"),
            );
        }
    };
    let result = match verb {
        Verb::Version => Ok(version_data()),
        Verb::List => handle_list(ctx),
        Verb::State => Ok(handle_state(ctx)),
        Verb::Kill => handle_kill(ctx, &args),
        Verb::Restart => handle_restart(ctx, &args),
        Verb::Configure => handle_configure(ctx, &args),
        Verb::Df => handle_df(ctx, &args),
        Verb::Load => handle_load(ctx, &args),
        Verb::Unload => handle_unload(ctx, &args),
        Verb::Download => handle_download(ctx, &args),
        Verb::Archive => handle_archive(ctx, &args),
        Verb::PullBack => handle_pull_back(ctx, &args),
        Verb::BoxCleanupDelete => handle_box_cleanup_delete(ctx, &args),
    };
    match result {
        Ok(data) => Response::ok(data),
        Err(e) => Response::refused(e.code(), e.to_string()),
    }
}

/// The version handshake payload: the pinned protocol version plus the
/// binary's version.
fn version_data() -> Value {
    json!({
        "protocol": PROTOCOL_VERSION,
        "app": env!("CARGO_PKG_VERSION"),
    })
}

/// Node facts the verbs execute against: the declared Engines (monitor
/// config), the models dir, and the per-Engine config paths
/// (dispatcher.toml).
#[derive(Debug, Clone)]
pub struct NodeContext {
    /// Declared Engines with their loopback URLs (monitor config).
    pub engines: Vec<crate::config::EngineEntry>,
    /// Per-request HTTP timeout toward an Engine (monitor config).
    pub http_timeout_s: f64,
    /// Resolved models dir — the containment root for path-carrying
    /// verbs.
    pub models_dir: PathBuf,
    /// Per-Engine config file paths declared in dispatcher.toml.
    pub engine_config_paths: HashMap<String, PathBuf>,
    /// Config-load failure(s), when any: verbs needing the missing
    /// facts refuse with it; `version` keeps working so the Hub can
    /// still handshake a misconfigured Node.
    pub config_error: Option<String>,
    /// Download verb: directory the native tools (`hf`, `ollama`) are
    /// resolved from by absolute path — the stub seam in tests;
    /// `None` → bare name on PATH.
    pub tools_dir: Option<PathBuf>,
    /// Download verb: the Node secrets root holding the HF_TOKEN store;
    /// `None` → the platform default store.
    pub secrets_base: Option<PathBuf>,
    /// archive/pull-back verbs (#102): the `[archive]` box designation —
    /// `None` when this Node designates no storage box.
    pub archive_box: Option<crate::ssh::SshTarget>,
    /// box-cleanup-delete (#102): receiving-enabled box only — the
    /// archive dir (models) + receive dir (snapshots); both `None` on a
    /// plain Node.
    pub box_archive_dir: Option<PathBuf>,
    /// box-cleanup-delete (#102): the box's snapshot receive dir.
    pub box_receive_dir: Option<PathBuf>,
}

/// dispatcher.toml — the Dispatcher's deployment facts (ticket #72):
/// the models dir and the per-Engine config file paths.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct DispatcherFile {
    /// Models dir (leading `~` expands); default `~/models`.
    models_dir: Option<String>,
    /// Per-Engine config file declarations.
    #[serde(default)]
    engines: Vec<DispatcherEngine>,
}

/// One `[[engines]]` entry of dispatcher.toml.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct DispatcherEngine {
    /// Engine id (registry vocabulary, case-normalized).
    id: String,
    /// The Engine's config file (leading `~` expands).
    config_path: String,
}

impl NodeContext {
    /// Load the Node facts: monitor config (declared Engines, HTTP
    /// timeout) plus dispatcher.toml (models dir, per-Engine config
    /// paths). Load failures degrade into [`NodeContext::config_error`]
    /// rather than bricking the handshake.
    pub fn load() -> Self {
        let mut errors: Vec<String> = Vec::new();
        let mut engines = Vec::new();
        let mut http_timeout_s = crate::config::DEFAULT_HTTP_TIMEOUT_S;
        let mut archive_box = None;
        let mut box_archive_dir = None;
        let mut box_receive_dir = None;
        match crate::config::load(&crate::config::Flags::default()) {
            Ok(resolution) => {
                engines = resolution.config.engines;
                http_timeout_s = resolution.config.http_timeout_s;
                archive_box = resolution.config.archive.box_target();
                if resolution.config.storage_box.receive {
                    // box-cleanup-delete (#102) runs on the receiving-enabled
                    // box only: the archive dir + the snapshot receive dir.
                    box_archive_dir =
                        crate::storage_box::archive_dir(&resolution.config.storage_box);
                    box_receive_dir = resolution
                        .config
                        .storage_box
                        .dir
                        .as_deref()
                        .and_then(crate::config::expand_tilde);
                }
            }
            Err(e) => errors.push(format!("config.toml: {e}")),
        }
        let mut models_dir = default_models_dir();
        let mut engine_config_paths = HashMap::new();
        if let Some(base) = crate::config::config_dir() {
            let path = base.join("dispatcher.toml");
            match std::fs::read_to_string(&path) {
                Ok(text) => match toml::from_str::<DispatcherFile>(&text) {
                    Ok(file) => {
                        if let Some(dir) = file.models_dir {
                            models_dir = expand_tilde(&dir);
                        }
                        for engine in file.engines {
                            engine_config_paths.insert(
                                engine.id.to_lowercase(),
                                expand_tilde(&engine.config_path),
                            );
                        }
                    }
                    Err(e) => errors.push(format!("dispatcher.toml: {e}")),
                },
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => errors.push(format!("dispatcher.toml: {e}")),
            }
        }
        Self {
            engines,
            http_timeout_s,
            models_dir,
            engine_config_paths,
            tools_dir: None,
            secrets_base: None,
            archive_box,
            box_archive_dir,
            box_receive_dir,
            config_error: if errors.is_empty() {
                None
            } else {
                Some(errors.join("; "))
            },
        }
    }
}

/// Default models dir: `~/models` (docs/node-ssh-setup.md documents the
/// override). Empty when the home dir is unknown — path-carrying verbs
/// then refuse honestly.
fn default_models_dir() -> PathBuf {
    std::env::home_dir().map_or_else(PathBuf::new, |home| home.join("models"))
}

/// Expand a leading `~` under the home dir; other paths verbatim.
fn expand_tilde(raw: &str) -> PathBuf {
    if let (Some(home), Some(rest)) = (std::env::home_dir(), raw.strip_prefix('~')) {
        return home.join(rest.trim_start_matches('/'));
    }
    PathBuf::from(raw)
}

/// The Node-side command entry (`home-lab-monitor dispatcher`): read one
/// request envelope from stdin, write one JSON response to stdout.
///
/// stdout is the protocol channel — no logging subscriber is installed
/// in this mode (a subscriber would corrupt the envelope); the response
/// envelope is the observability.
///
/// # Errors
/// Stdin read failure, an oversized envelope, or a stdout write failure.
pub fn cmd_dispatcher() -> Result<(), Box<dyn std::error::Error>> {
    let mut buf = Vec::new();
    std::io::stdin()
        .take(u64::try_from(MAX_REQUEST_BYTES + 1).unwrap_or(u64::MAX))
        .read_to_end(&mut buf)?;
    if buf.len() > MAX_REQUEST_BYTES {
        let response = Response::refused(
            "bad_request",
            format!("request exceeds the {MAX_REQUEST_BYTES}-byte cap"),
        );
        return write_response(&response);
    }
    let ctx = NodeContext::load();
    let response = dispatch_with(&buf, &ctx);
    write_response(&response)
}

/// Write one response envelope plus newline to stdout.
///
/// # Errors
/// A stdout write failure.
fn write_response(response: &Response) -> Result<(), Box<dyn std::error::Error>> {
    let mut line = serde_json::to_vec(response)?;
    line.push(b'\n');
    let mut stdout = std::io::stdout();
    stdout.write_all(&line)?;
    stdout.flush()?;
    Ok(())
}

/// `list`: declared Engines + on-disk Models inventory (names relative
/// to the models dir, byte sizes).
fn handle_list(ctx: &NodeContext) -> Result<Value, NodeError> {
    let engines: Vec<Value> = ctx
        .engines
        .iter()
        .map(|e| json!({ "id": e.id, "url": e.url }))
        .collect();
    let mut models = Vec::new();
    collect_models(&ctx.models_dir, &ctx.models_dir, &mut models)?;
    models.sort_by(|a, b| {
        a.get("name")
            .and_then(Value::as_str)
            .cmp(&b.get("name").and_then(Value::as_str))
    });
    let mut data = json!({
        "engines": engines,
        "models": models,
        "models_dir": ctx.models_dir.display().to_string(),
    });
    if let Some(config_error) = &ctx.config_error {
        data["config_error"] = json!(config_error);
    }
    Ok(data)
}

/// Recursive models-dir walk: regular files only (symlinks and dirs
/// never ride the inventory), names relative to the models dir. A
/// missing models dir is an empty inventory, not an error.
pub(crate) fn collect_models(
    root: &Path,
    dir: &Path,
    out: &mut Vec<Value>,
) -> Result<(), NodeError> {
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound && dir == root => return Ok(()),
        Err(e) => return Err(NodeError::Io(format!("{}: {e}", dir.display()))),
    };
    for entry in entries {
        let entry = entry.map_err(|e| NodeError::Io(format!("{}: {e}", dir.display())))?;
        let Ok(file_type) = entry.file_type() else {
            continue;
        };
        let path = entry.path();
        if file_type.is_dir() {
            collect_models(root, &path, out)?;
        }
        if file_type.is_file()
            && let Ok(meta) = entry.metadata()
        {
            let name = path.strip_prefix(root).unwrap_or(&path);
            out.push(json!({
                "name": name.display().to_string(),
                "size_bytes": meta.len(),
            }));
        }
    }
    Ok(())
}

/// `state`: live per-Engine state via each Engine's loopback liveness
/// endpoint ([`crate::collector::liveness_path`]). An unreachable Engine
/// is a per-Engine entry with the encoded error, never a whole-verb
/// failure.
fn handle_state(ctx: &NodeContext) -> Value {
    let timeout_s = if ctx.http_timeout_s.is_finite() && ctx.http_timeout_s > 0.0 {
        ctx.http_timeout_s
    } else {
        crate::config::DEFAULT_HTTP_TIMEOUT_S
    };
    let agent: ureq::Agent = ureq::Agent::config_builder()
        .timeout_global(Some(Duration::from_secs_f64(timeout_s)))
        .build()
        .into();
    let mut engines = Vec::with_capacity(ctx.engines.len());
    for engine in &ctx.engines {
        let entry = match crate::collector::liveness_path(&engine.id) {
            None => json!({
                "id": engine.id,
                "url": engine.url,
                "reachable": false,
                "error": "no liveness path for this engine id",
            }),
            Some(path) => {
                let url = format!("{}{path}", engine.url);
                match agent
                    .get(&url)
                    .call()
                    .and_then(|mut r| r.body_mut().read_to_string())
                {
                    Ok(text) => match serde_json::from_str::<Value>(&text) {
                        Ok(status) => json!({
                            "id": engine.id,
                            "url": engine.url,
                            "reachable": true,
                            "status": status,
                        }),
                        Err(_) => json!({
                            "id": engine.id,
                            "url": engine.url,
                            "reachable": true,
                            "status_text": crate::ssh::encode_remote_output(text.as_bytes()),
                        }),
                    },
                    Err(e) => json!({
                        "id": engine.id,
                        "url": engine.url,
                        "reachable": false,
                        "error": crate::ssh::encode_remote_output(e.to_string().as_bytes()),
                    }),
                }
            }
        };
        engines.push(entry);
    }
    json!({ "engines": engines })
}

/// `kill`: terminate the Engine's same-uid processes (SIGTERM — the
/// clean-restart path, docs/research/engine-management-surfaces.md).
/// Nothing running is an empty `killed` list, not an error.
fn handle_kill(ctx: &NodeContext, args: &Args) -> Result<Value, NodeError> {
    let engine = engine_arg(ctx, args)?;
    let pids = find_engine_pids(engine_tokens(&engine))?;
    for pid in &pids {
        signal_pid(*pid, "TERM")?;
    }
    Ok(json!({ "killed": pids }))
}

/// `restart`: SIGTERM the Engine's processes, wait them out (bounded),
/// and respawn each with its recorded argv/cwd/env. An Engine with no
/// running process is refused — restart cannot invent a start command.
fn handle_restart(ctx: &NodeContext, args: &Args) -> Result<Value, NodeError> {
    let engine = engine_arg(ctx, args)?;
    let pids = find_engine_pids(engine_tokens(&engine))?;
    if pids.is_empty() {
        return Err(NodeError::Validation(format!(
            "engine {engine:?} has no running process to restart"
        )));
    }
    let mut restarted = Vec::with_capacity(pids.len());
    for pid in pids {
        let argv = read_proc_cmdline(pid)?;
        let cwd = std::fs::read_link(format!("/proc/{pid}/cwd")).ok();
        let env = read_proc_environ(pid);
        signal_pid(pid, "TERM")?;
        let stopped = wait_exit(pid, RESTART_EXIT_TIMEOUT);
        let new_pid = if stopped && !argv.is_empty() {
            Some(respawn(&argv, cwd.as_deref(), &env)?)
        } else {
            None
        };
        restarted.push(json!({ "pid": pid, "stopped": stopped, "new_pid": new_pid }));
    }
    Ok(json!({ "restarted": restarted }))
}

/// `configure`: read mode (no `content`) returns the Engine config
/// file's drift hash + content + path (v3, #80); write mode (`content`)
/// replaces the file atomically and returns the new hash. The
/// drift-check workflow (history repo, rollback) sits above this verb
/// (#80).
fn handle_configure(ctx: &NodeContext, args: &Args) -> Result<Value, NodeError> {
    let engine = engine_arg(ctx, args)?;
    let path = ctx
        .engine_config_paths
        .get(&engine)
        .ok_or_else(|| {
            NodeError::Unconfigured(format!(
                "engine {engine:?} has no config_path in dispatcher.toml"
            ))
        })?
        .clone();
    match args.get("content") {
        None => {
            let content = std::fs::read_to_string(&path)
                .map_err(|e| NodeError::Io(format!("{}: {e}", path.display())))?;
            Ok(json!({
                "hash": sha256_hex(content.as_bytes()),
                "content": content,
                "path": path.display().to_string(),
            }))
        }
        Some(Value::String(content)) => {
            if content.len() > MAX_CONFIG_BYTES {
                return Err(NodeError::Validation(format!(
                    "content exceeds the {MAX_CONFIG_BYTES}-byte cap"
                )));
            }
            write_atomic(&path, content.as_bytes())?;
            Ok(json!({ "hash": sha256_hex(content.as_bytes()) }))
        }
        Some(other) => Err(NodeError::Validation(format!(
            "args: content must be a string, got {other}"
        ))),
    }
}

/// The nearest existing ancestor of `path` (the path itself when it
/// exists): df reports the filesystem a not-yet-created download target
/// would land on.
fn nearest_existing(path: &Path) -> PathBuf {
    let mut current = path;
    loop {
        if current.exists() {
            return current.to_path_buf();
        }
        match current.parent() {
            Some(parent) if parent != current => current = parent,
            _ => return path.to_path_buf(),
        }
    }
}

/// `df`: disk-space pre-flight — free bytes on the filesystem holding
/// `path` (default: the models dir; any carried path is
/// containment-checked under it). The Hub compares against the download
/// size (#81); HF's own check is warning-only, so this is the real gate.
fn handle_df(ctx: &NodeContext, args: &Args) -> Result<Value, NodeError> {
    if ctx.models_dir.as_os_str().is_empty() {
        return Err(NodeError::Unconfigured(
            "models dir unknown (home dir unavailable; set models_dir in dispatcher.toml)".into(),
        ));
    }
    let path = match args.get("path") {
        None => ctx.models_dir.clone(),
        Some(Value::String(s)) => resolve_under(&ctx.models_dir, s)?,
        Some(other) => {
            return Err(NodeError::Validation(format!(
                "args: path must be a string, got {other}"
            )));
        }
    };
    // df reports the filesystem of an existing path; a download target
    // need not exist yet, so the probe rides the nearest ancestor.
    let probe = nearest_existing(&path);
    let usage = crate::archive::df_usage(&probe).map_err(|e| NodeError::Io(e.to_string()))?;
    Ok(json!({
        "path": path.display().to_string(),
        "free_bytes": usage.free_bytes,
    }))
}

/// The `model` argument: a validated model name — the trust-boundary
/// charset ([`validate_model_name`]) wired for its #79 consumers.
fn model_arg(args: &Args) -> Result<String, NodeError> {
    let model = args
        .get("model")
        .and_then(Value::as_str)
        .ok_or_else(|| NodeError::Validation("args: model must be a string".into()))?;
    validate_model_name(model)?;
    Ok(model.to_owned())
}

/// Per-request ureq agent toward an Engine API: the `state` timeout
/// policy, with statuses read off the response (an Engine refusal is
/// data to carry back, not a transport error).
fn http_agent(ctx: &NodeContext) -> ureq::Agent {
    let timeout_s = if ctx.http_timeout_s.is_finite() && ctx.http_timeout_s > 0.0 {
        ctx.http_timeout_s
    } else {
        crate::config::DEFAULT_HTTP_TIMEOUT_S
    };
    ureq::Agent::config_builder()
        .timeout_global(Some(Duration::from_secs_f64(timeout_s)))
        .http_status_as_error(false)
        .build()
        .into()
}

/// The declared Engine a verb targets: its authorization-checked id
/// ([`engine_arg`]) plus the loopback base URL from the monitor config.
fn engine_target(ctx: &NodeContext, args: &Args) -> Result<(String, String), NodeError> {
    let engine = engine_arg(ctx, args)?;
    let url = ctx
        .engines
        .iter()
        .find(|e| e.id == engine)
        .map(|e| e.url.clone())
        .ok_or_else(|| {
            NodeError::Unconfigured(format!("engine {engine:?} is declared without a url"))
        })?;
    Ok((engine, url))
}

/// `load`: load a Model into the Engine — one uniform UX over the
/// per-engine adapters ([`crate::verb_adapters`]): dynamic Engines act
/// without restart; vLLM/SGLang translate the swap into a restart
/// sequence (stop → swap → start), #79.
fn handle_load(ctx: &NodeContext, args: &Args) -> Result<Value, NodeError> {
    let (engine, url) = engine_target(ctx, args)?;
    let model = model_arg(args)?;
    crate::verb_adapters::load(&http_agent(ctx), &engine, &url, &model)
}

/// `unload`: unload a Model from the Engine — the inverse of
/// [`handle_load`], same adapter seam.
fn handle_unload(ctx: &NodeContext, args: &Args) -> Result<Value, NodeError> {
    let (engine, url) = engine_target(ctx, args)?;
    let model = model_arg(args)?;
    crate::verb_adapters::unload(&http_agent(ctx), &engine, &url, &model)
}

/// The box transfer the archive/pull-back verbs ride (#102): the
/// `[archive]` designation + the Node's box key + pinned host keys.
fn box_transfer(ctx: &NodeContext) -> Result<crate::archive::BoxTransfer, NodeError> {
    let target = ctx.archive_box.as_ref().ok_or_else(|| {
        NodeError::Unconfigured(
            "no storage box designated ([archive] box_node/box_addr/box_user)".to_owned(),
        )
    })?;
    crate::archive::BoxTransfer::from_config(target).map_err(|e| match e {
        crate::archive::ArchiveError::Unconfigured(reason) => NodeError::Unconfigured(reason),
        other => NodeError::Io(other.to_string()),
    })
}

/// `archive`: move Models to the Storage box — the manual "archive now"
/// path (#102, spec #57 Family 6): an explicit model list rides the box
/// credential (push = archive, ADR-0007); the local copy goes only after
/// the sha256-verified arrival on the box. The automatic loop (LRU-first
/// until the bound is satisfied) runs Node-side
/// ([`crate::archive::archive_until_satisfied`]) — this verb is the
/// row-action seam #106 renders.
fn handle_archive(ctx: &NodeContext, args: &Args) -> Result<Value, NodeError> {
    let models = match args.get("models") {
        None => {
            return Err(NodeError::Validation(
                "args: models must be a string array".to_owned(),
            ));
        }
        Some(Value::Array(items)) => items,
        Some(other) => {
            return Err(NodeError::Validation(format!(
                "args: models must be a string array, got {other}"
            )));
        }
    };
    if models.is_empty() {
        return Err(NodeError::Validation(
            "args: models must not be empty".to_owned(),
        ));
    }
    let transfer = box_transfer(ctx)?;
    let mut moved = Vec::new();
    let mut failed = Vec::new();
    for model in models {
        let Some(name) = model.as_str() else {
            failed.push(json!({"model": model, "error": "not a string"}));
            continue;
        };
        match crate::archive::archive_model(&transfer, &ctx.models_dir, name) {
            Ok(m) => moved.push(json!({
                "model": m.model,
                "bytes": m.bytes,
                "sha256": m.sha256,
            })),
            Err(e) => failed.push(json!({"model": name, "error": e.to_string()})),
        }
    }
    Ok(json!({"moved": moved, "failed": failed}))
}

/// `pull-back`: return an archived Model to this Node (#102) — the box
/// streams it over the box credential (ADR-0007: both directions ride
/// the one credential), sha256-verified on arrival. A model already on
/// disk is a no-op ok (`pulled: false`): the Hub's load composition
/// ([`crate::archive::ModelLoads`]) rides this before every load.
fn handle_pull_back(ctx: &NodeContext, args: &Args) -> Result<Value, NodeError> {
    let model = model_arg(args)?;
    let transfer = box_transfer(ctx)?;
    let report =
        crate::archive::pull_back(&transfer, &ctx.models_dir, &model).map_err(|e| match e {
            crate::archive::ArchiveError::Validation(reason) => NodeError::Validation(reason),
            other => NodeError::Io(other.to_string()),
        })?;
    Ok(json!({
        "pulled": report.pulled,
        "bytes": report.bytes,
        "sha256": report.sha256,
        "duration_s": report.duration_s,
    }))
}

/// `box-cleanup-delete`: delete selected box-full rows ON THE BOX only
/// (#102, spec #57 §Box-full): archived models under the box's archive
/// dir + snapshots under its receive dir. Deletion never exists as a
/// Node-side verb — this verb runs on the receiving-enabled box and the
/// Hub drives it from the box-full prompt (#106); snapshot rotation
/// stays automatic (#93), this is the user-picked overflow removal.
fn handle_box_cleanup_delete(ctx: &NodeContext, args: &Args) -> Result<Value, NodeError> {
    let archive_dir = ctx.box_archive_dir.as_ref().ok_or_else(|| {
        NodeError::Unconfigured(
            "box-cleanup-delete runs on a receiving-enabled storage box only".to_owned(),
        )
    })?;
    let models = str_array_arg(args, "models")?;
    let snapshots = str_array_arg(args, "snapshots")?;
    if models.is_none() && snapshots.is_none() {
        return Err(NodeError::Validation(
            "args: models and/or snapshots must be present".to_owned(),
        ));
    }
    if snapshots.is_some() && ctx.box_receive_dir.is_none() {
        return Err(NodeError::Validation(
            "args: snapshots require a receiving-enabled box with storage_box.dir".to_owned(),
        ));
    }
    let mut deleted = Vec::new();
    let mut failed = Vec::new();
    if let Some(models) = models {
        for model in models {
            match delete_row(archive_dir, &model, false) {
                Ok(()) => deleted.push(json!({"kind": "model", "name": model})),
                Err(e) => failed.push(json!({"kind": "model", "name": model, "error": e})),
            }
        }
    }
    if let (Some(snapshots), Some(receive_dir)) = (snapshots, ctx.box_receive_dir.as_ref()) {
        for snapshot in snapshots {
            match delete_row(receive_dir, &snapshot, true) {
                Ok(()) => deleted.push(json!({"kind": "snapshot", "name": snapshot})),
                Err(e) => failed.push(json!({"kind": "snapshot", "name": snapshot, "error": e})),
            }
        }
    }
    Ok(json!({"deleted": deleted, "failed": failed}))
}

/// One box-full row deletion: charset/snapshot-pattern validation +
/// containment under the box's dir, then the remove.
fn delete_row(dir: &Path, name: &str, snapshot: bool) -> Result<(), String> {
    if snapshot {
        if !crate::storage_box::is_snapshot_name(name) {
            return Err(format!("{name:?} is not a snapshot name"));
        }
    } else if let Err(e) = validate_model_name(name) {
        return Err(e.to_string());
    }
    let path = resolve_under(dir, name).map_err(|e| e.to_string())?;
    std::fs::remove_file(&path).map_err(|e| format!("{}: {e}", path.display()))
}

/// An optional string-array argument.
fn str_array_arg(args: &Args, key: &str) -> Result<Option<Vec<String>>, NodeError> {
    match args.get(key) {
        None => Ok(None),
        Some(Value::Array(items)) => items
            .iter()
            .map(|v| {
                v.as_str().map(str::to_owned).ok_or_else(|| {
                    NodeError::Validation(format!("args: {key} entries must be strings"))
                })
            })
            .collect::<Result<Vec<_>, _>>()
            .map(Some),
        Some(other) => Err(NodeError::Validation(format!(
            "args: {key} must be a string array, got {other}"
        ))),
    }
}

/// `download`: fetch a Model from an allowlisted source — the per-target
/// native execution ([`crate::download`], #81): HF repos via `hf
/// download` (`.incomplete` + Range resume, LFS etag sha256 — both
/// native to the tool), the Ollama registry via `ollama pull` (layered;
/// Range resume + sha256 streamed during download), llama.cpp via the
/// router's resumable `POST /models` (+ `/models/sse` progress). The
/// Hub's df pre-flight gates the launch above the protocol; HF_TOKEN
/// rides the child env only (ADR-0007: never argv, never the envelope).
fn handle_download(ctx: &NodeContext, args: &Args) -> Result<Value, NodeError> {
    let source = source_arg(args)?;
    // The source set IS the download host allowlist, checked through
    // #72's validator so the mapping stays pinned to it: hf and the
    // llama.cpp router fetch from HuggingFace, ollama from its registry.
    let host = match source {
        "hf" | "llamacpp" => "huggingface.co",
        _ => "registry.ollama.ai",
    };
    validate_download_host(host)?;
    let engine_url = match source {
        "llamacpp" => {
            let (engine, url) = engine_target(ctx, args)?;
            if !matches!(engine.as_str(), "llama.cpp" | "llama.cpp-router") {
                return Err(NodeError::Validation(format!(
                    "source \"llamacpp\": the resumable download needs a llama.cpp engine, got {engine:?}"
                )));
            }
            Some(url)
        }
        _ => None,
    };
    let model = model_arg(args)?;
    crate::download::run(&http_agent(ctx), ctx, source, &model, engine_url.as_deref())
}

/// The `source` argument: one of the three allowlisted download sources
/// (the closed set — the trust boundary for what may be fetched).
fn source_arg(args: &Args) -> Result<&str, NodeError> {
    let source = args
        .get("source")
        .and_then(Value::as_str)
        .ok_or_else(|| NodeError::Validation("args: source must be a string".into()))?;
    match source {
        "hf" | "ollama" | "llamacpp" => Ok(source),
        other => Err(NodeError::Validation(format!(
            "source {other:?}: not one of hf, ollama, llamacpp"
        ))),
    }
}

/// The `engine` argument: a registry-charset id declared in this
/// Node's monitor config (the declared set is the authorization —
/// #38 blast radius: one verb, one declared Engine).
fn engine_arg(ctx: &NodeContext, args: &Args) -> Result<String, NodeError> {
    let engine = args
        .get("engine")
        .and_then(Value::as_str)
        .ok_or_else(|| NodeError::Validation("args: engine must be a string".into()))?;
    if engine.is_empty()
        || !engine
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '.' || c == '-')
    {
        return Err(NodeError::Validation(format!(
            "engine {engine:?}: outside the id charset [a-z0-9.-]"
        )));
    }
    if let Some(config_error) = &ctx.config_error {
        return Err(NodeError::Unconfigured(format!(
            "node config unavailable ({config_error}); engine {engine:?} cannot be checked"
        )));
    }
    if !ctx.engines.iter().any(|e| e.id == engine) {
        return Err(NodeError::Validation(format!(
            "engine {engine:?} is not declared in this node's monitor config"
        )));
    }
    Ok(engine.to_owned())
}

/// Process-name tokens per Engine id — the /proc cmdline vocabulary
/// (docs/research/engine-management-surfaces.md's process models: bare
/// `bin/basalt serve`, `llama-server`, `vllm serve`, `sglang serve`,
/// `ollama serve`).
pub(crate) fn engine_tokens(id: &str) -> &'static [&'static str] {
    match id {
        "basalt" => &["basalt"],
        "ollama" => &["ollama"],
        "llama.cpp" | "llama.cpp-router" => &["llama-server", "llama-service"],
        "vllm" => &["vllm"],
        "sglang" => &["sglang"],
        _ => &[],
    }
}

/// The calling process's uid, parsed from /proc/self/status (#38: verbs
/// signal only same-uid processes — no sudo, ever).
fn current_uid() -> Result<u32, NodeError> {
    let status = std::fs::read_to_string("/proc/self/status")
        .map_err(|e| NodeError::Unsupported(format!("/proc unavailable: {e}")))?;
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("Uid:") {
            let uid = rest.split_whitespace().next().ok_or_else(|| {
                NodeError::Unsupported("/proc/self/status carries no Uid value".into())
            })?;
            return uid
                .parse()
                .map_err(|e| NodeError::Unsupported(format!("uid parse: {e}")));
        }
    }
    Err(NodeError::Unsupported(
        "/proc/self/status carries no Uid line".into(),
    ))
}

/// Pids of the Engine's processes: same-uid processes whose cmdline
/// carries one of the Engine's binary tokens (basename match). Linux
/// only — /proc is the process table; other platforms answer
/// `unsupported` rather than pretending.
pub(crate) fn find_engine_pids(tokens: &[&str]) -> Result<Vec<i32>, NodeError> {
    if tokens.is_empty() {
        return Ok(Vec::new());
    }
    let uid = current_uid()?;
    let self_pid = std::process::id();
    let mut pids = Vec::new();
    let entries = std::fs::read_dir("/proc")
        .map_err(|e| NodeError::Unsupported(format!("/proc unavailable: {e}")))?;
    for entry in entries.flatten() {
        let Ok(pid) = entry.file_name().to_string_lossy().parse::<i32>() else {
            continue;
        };
        if pid == i32::try_from(self_pid).unwrap_or(-1) {
            continue;
        }
        let Ok(cmdline) = std::fs::read(format!("/proc/{pid}/cmdline")) else {
            continue;
        };
        if !cmdline_matches(&cmdline, tokens) {
            continue;
        }
        if process_uid(pid) == Some(uid) {
            pids.push(pid);
        }
    }
    pids.sort_unstable();
    Ok(pids)
}

/// True when any NUL-separated cmdline element's basename is one of
/// `tokens` (the recorded /proc cmdline shape: `argv\0argv\0...\0`).
fn cmdline_matches(cmdline: &[u8], tokens: &[&str]) -> bool {
    String::from_utf8_lossy(cmdline)
        .split('\0')
        .any(|arg| match arg.rsplit_once(['/', '\\']) {
            Some((_, last)) => tokens.contains(&last),
            None => tokens.contains(&arg),
        })
}

/// The uid owning `pid`, from /proc/<pid>/status; None when unreadable.
fn process_uid(pid: i32) -> Option<u32> {
    let status = std::fs::read_to_string(format!("/proc/{pid}/status")).ok()?;
    let line = status.lines().find(|l| l.starts_with("Uid:"))?;
    line.split_whitespace().nth(1)?.parse().ok()
}

/// Signal one pid (kill(1): the pid is numeric — no shell, no argv
/// interpolation surface).
pub(crate) fn signal_pid(pid: i32, sig: &str) -> Result<(), NodeError> {
    let pid_str = pid.to_string();
    // The signal flag carries its own `-`: `kill 0 <pid>` would signal
    // the caller's whole process group (PID 0), not send signal 0.
    let flag = format!("-{sig}");
    let out = Command::new("kill")
        .args([&flag, pid_str.as_str()])
        .output()
        .map_err(|e| NodeError::Io(format!("kill {sig} {pid}: {e}")))?;
    if out.status.success() {
        Ok(())
    } else {
        Err(NodeError::Io(format!(
            "kill {sig} {pid}: {}",
            crate::ssh::encode_remote_output(&out.stderr)
        )))
    }
}

/// The NUL-separated argv of `pid` as owned strings.
pub(crate) fn read_proc_cmdline(pid: i32) -> Result<Vec<String>, NodeError> {
    let raw = std::fs::read(format!("/proc/{pid}/cmdline"))
        .map_err(|e| NodeError::Io(format!("/proc/{pid}/cmdline: {e}")))?;
    Ok(String::from_utf8_lossy(&raw)
        .split('\0')
        .filter(|a| !a.is_empty())
        .map(str::to_owned)
        .collect())
}

/// The environment of `pid` (best effort: unreadable env degrades to
/// empty — the respawn still rides argv/cwd).
pub(crate) fn read_proc_environ(pid: i32) -> Vec<(String, String)> {
    match std::fs::read(format!("/proc/{pid}/environ")) {
        Ok(raw) => String::from_utf8_lossy(&raw)
            .split('\0')
            .filter_map(|item| {
                item.split_once('=')
                    .map(|(k, v)| (k.to_owned(), v.to_owned()))
            })
            .collect(),
        Err(_) => Vec::new(),
    }
}

/// Wait until `pid` no longer exists in /proc, bounded by `timeout`.
pub(crate) fn wait_exit(pid: i32, timeout: Duration) -> bool {
    let deadline = Instant::now() + timeout;
    loop {
        if !Path::new(&format!("/proc/{pid}")).exists() {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// Respawn one recorded process: argv verbatim, recorded cwd/env,
/// output to the null device (the engine daemonizes away from the
/// Dispatcher session).
pub(crate) fn respawn(
    argv: &[String],
    cwd: Option<&Path>,
    env: &[(String, String)],
) -> Result<u32, NodeError> {
    let (program, args) = argv
        .split_first()
        .ok_or_else(|| NodeError::Io("empty argv".into()))?;
    let mut command = Command::new(program);
    command
        .args(args)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null());
    if let Some(cwd) = cwd {
        command.current_dir(cwd);
    }
    if !env.is_empty() {
        command.env_clear();
        for (key, value) in env {
            command.env(key, value);
        }
    }
    let child = command
        .spawn()
        .map_err(|e| NodeError::Io(format!("respawn {program}: {e}")))?;
    Ok(child.id())
}

/// Write `bytes` to `path` atomically: pid-suffixed temp file in the
/// same dir, then rename (a failed write never leaves a half file).
fn write_atomic(path: &Path, bytes: &[u8]) -> Result<(), NodeError> {
    let tmp = path.with_extension(format!("tmp{}", std::process::id()));
    std::fs::write(&tmp, bytes).map_err(|e| NodeError::Io(format!("{}: {e}", tmp.display())))?;
    std::fs::rename(&tmp, path).map_err(|e| NodeError::Io(format!("{}: {e}", path.display())))
}

/// Canonical lowercase hex sha256 — the drift hash (the digest the
/// config-history repo records alongside, #80).
pub(crate) fn sha256_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    let digest = hasher.finalize();
    let mut out = String::with_capacity(digest.len() * 2);
    for b in digest {
        out.push(char::from(HEX[usize::from(b >> 4)]));
        out.push(char::from(HEX[usize::from(b & 0x0f)]));
    }
    out
}

/// Model-name charset validation (trust boundary, ADR-0008): the name
/// addresses a model artifact — registry ids (`org/model`), file names,
/// or relative paths under the models dir. Allowed: `[A-Za-z0-9._-:]`
/// within `/`-separated components (the colon covers registry tags and
/// quantization suffixes — `model:tag`, `user/repo:Q4_K_M`, #79);
/// refused: empty names, empty/`.`/
/// `..` components, leading/trailing `/`, `//`, control characters,
/// names beyond 256 bytes. Consumers: load/unload (#79), download
/// (#81), archive/pull-back (#102) — registered with their handlers.
///
/// # Errors
/// [`NodeError::Validation`] on any refused shape.
pub fn validate_model_name(name: &str) -> Result<(), NodeError> {
    if name.is_empty() || name.len() > 256 || name.chars().any(char::is_control) {
        return Err(NodeError::Validation(format!(
            "model name {name:?}: empty, over 256 bytes, or carries control characters"
        )));
    }
    if name.starts_with('/') || name.ends_with('/') || name.contains("//") {
        return Err(NodeError::Validation(format!(
            "model name {name:?}: leading, trailing, or doubled /"
        )));
    }
    for component in name.split('/') {
        if component.is_empty() || component == "." || component == ".." {
            return Err(NodeError::Validation(format!(
                "model name {name:?}: empty or . / .. component"
            )));
        }
        if !component
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-' | ':'))
        {
            return Err(NodeError::Validation(format!(
                "model name {name:?}: component {component:?} outside [A-Za-z0-9._-:]"
            )));
        }
    }
    Ok(())
}

/// Download host allowlist (trust boundary, ADR-0008): HuggingFace +
/// Ollama registry — exact hosts, no wildcards, no ports, no userinfo
/// (the `hf`/`ollama` tools resolve their own CDNs; the argument is the
/// host the user named). Consumer: download (#81).
///
/// # Errors
/// [`NodeError::Validation`] on any host outside the allowlist.
pub fn validate_download_host(host: &str) -> Result<(), NodeError> {
    const ALLOWED: &[&str] = &["huggingface.co", "registry.ollama.ai"];
    let lower = host.to_ascii_lowercase();
    if ALLOWED.contains(&lower.as_str()) {
        Ok(())
    } else {
        Err(NodeError::Validation(format!(
            "download host {host:?}: not in the allowlist ({})",
            ALLOWED.join(", ")
        )))
    }
}

/// Containment check: resolve `input` under `dir` and refuse anything
/// that escapes it — `..` components, absolute paths outside, and
/// symlinks resolving outside are all rejected (the trust-boundary
/// rule for path-carrying verbs: the models dir is the root).
///
/// # Errors
/// [`NodeError::Validation`] when the path escapes the models dir or
/// carries control characters.
pub fn resolve_under(dir: &Path, input: &str) -> Result<PathBuf, NodeError> {
    if input.is_empty() || input.contains('\0') || input.chars().any(char::is_control) {
        return Err(NodeError::Validation(format!(
            "path {input:?}: empty or carries control characters"
        )));
    }
    let candidate = if input.starts_with('/') {
        PathBuf::from(input)
    } else {
        dir.join(input)
    };
    if candidate
        .components()
        .any(|c| matches!(c, Component::ParentDir))
    {
        return Err(NodeError::Validation(format!(
            "path {input:?}: must not contain .."
        )));
    }
    let dir_real = canonicalize_existing(dir)?;
    let candidate_real = canonicalize_existing(&candidate)?;
    if !candidate_real.starts_with(&dir_real) {
        return Err(NodeError::Validation(format!(
            "path {input:?}: escapes the models dir"
        )));
    }
    Ok(candidate_real)
}

/// Canonicalize `path`, or its longest existing ancestor when the tail
/// does not exist yet (a download target need not exist); the returned
/// path keeps the uneaten tail verbatim.
fn canonicalize_existing(path: &Path) -> Result<PathBuf, NodeError> {
    if let Ok(real) = path.canonicalize() {
        return Ok(real);
    }
    let mut tail: Vec<&OsStr> = Vec::new();
    let mut current = path;
    let base = loop {
        if let Ok(real) = current.canonicalize() {
            break real;
        }
        match current.parent() {
            Some(parent) if parent != current => {
                if let Some(name) = current.file_name() {
                    tail.push(name);
                }
                current = parent;
            }
            _ => {
                return Err(NodeError::Validation(format!(
                    "{}: cannot be resolved",
                    path.display()
                )));
            }
        }
    };
    let mut out = base;
    for name in tail.iter().rev() {
        out.push(name);
    }
    Ok(out)
}

/// Hub-side Dispatcher error: transport, pin state, version skew, or a
/// refused verb.
#[derive(Debug, thiserror::Error)]
pub enum DispError {
    /// The ssh transport failed (#64 posture).
    #[error(transparent)]
    Transport(#[from] SshError),
    /// The Node has no pinned Dispatcher version — provisioning's
    /// version pin has not run.
    #[error(
        "node {node:?} has no pinned dispatcher version: run the provisioning version pin (HubDispatcher::pin_version)"
    )]
    NotPinned {
        /// The Node without a pin.
        node: String,
    },
    /// The Node's Dispatcher version does not match the pin: verbs are
    /// refused until the Node is re-provisioned.
    #[error(
        "node {node:?} dispatcher version mismatch: pinned {pinned}, node reports {reported} — verbs refused; re-provision the node"
    )]
    VersionMismatch {
        /// The Node whose answer diverged.
        node: String,
        /// The pinned protocol version.
        pinned: u32,
        /// The version the Node reported.
        reported: u32,
    },
    /// The Node answered with something that is not a response envelope.
    #[error("dispatcher answered a malformed response: {0}")]
    BadResponse(String),
    /// The Node refused the verb.
    #[error("verb {verb} refused by the node: {message} ({code})")]
    VerbRefused {
        /// The verb that was refused.
        verb: String,
        /// The refusal's stable code.
        code: String,
        /// The refusal's message.
        message: String,
    },
}

/// Hub-side Dispatcher: one request per SSH session over the #64
/// transport — fixed command template ([`DISPATCHER_COMMAND`]), the
/// envelope on stdin, the response envelope on stdout. Rooted at the
/// same base dir as [`HubSsh`]; the per-Node version pin lives at
/// `<base>/ssh/dispatcher_versions/<node>`.
#[derive(Debug, Clone)]
pub struct HubDispatcher {
    base: PathBuf,
    ssh: HubSsh,
}

impl HubDispatcher {
    /// Store rooted at `base` (a config-dir-like directory).
    pub fn open(base: &Path) -> Self {
        Self {
            base: base.to_path_buf(),
            ssh: HubSsh::open(base),
        }
    }

    /// Store under the platform config dir.
    ///
    /// # Errors
    /// [`SshError::NoConfigDir`] when the platform provides none.
    pub fn open_default() -> Result<Self, SshError> {
        Ok(Self::open(
            &crate::config::config_dir().ok_or(SshError::NoConfigDir)?,
        ))
    }

    /// Path of the pinned version file for `node`.
    ///
    /// # Errors
    /// Invalid node name.
    pub fn pin_path(&self, node: &str) -> Result<PathBuf, SshError> {
        crate::secrets::validate_name(node, "node name")?;
        Ok(self.base.join("ssh/dispatcher_versions").join(node))
    }

    /// Read the pinned protocol version for `node`; `None` when the
    /// Node was never pinned.
    ///
    /// # Errors
    /// Invalid node name or an unreadable pin file.
    pub fn read_pin(&self, node: &str) -> Result<Option<u32>, SshError> {
        let path = self.pin_path(node)?;
        match std::fs::read_to_string(&path) {
            Ok(text) => text
                .trim()
                .parse::<u32>()
                .map(Some)
                .map_err(|_| SshError::Refused {
                    what: "dispatcher version pin",
                    reason: "pin file does not carry a version number",
                }),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(source) => Err(SshError::Io { path, source }),
        }
    }

    /// Pin `node`'s Dispatcher version (provisioning's final step): the
    /// version handshake session, then the pin file.
    ///
    /// # Errors
    /// Transport failure, a malformed handshake answer, or pin-write
    /// failure.
    pub fn pin_version(&self, target: &SshTarget) -> Result<u32, DispError> {
        let response = self.session(target, Verb::Version, &Map::new())?;
        let protocol = version_from(&response)?;
        let path = self.pin_path(&target.node)?;
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).map_err(|source| SshError::Io {
                path: parent.to_path_buf(),
                source,
            })?;
        }
        std::fs::write(&path, protocol.to_string()).map_err(|source| SshError::Io {
            path: path.clone(),
            source,
        })?;
        tracing::info!(node = %target.node, protocol, "dispatcher: version pinned");
        Ok(protocol)
    }

    /// Invoke one verb on `target`: the connect-time version check (the
    /// pin exists and the Node reports the pinned protocol — a mismatch
    /// refuses before the verb session ever runs), then the verb
    /// session.
    ///
    /// # Errors
    /// [`DispError::NotPinned`] without a pin, [`DispError::VersionMismatch`]
    /// on skew, transport failure, or [`DispError::VerbRefused`] when the
    /// Node refuses.
    pub fn call(&self, target: &SshTarget, verb: Verb, args: &Args) -> Result<Value, DispError> {
        let pinned = self
            .read_pin(&target.node)?
            .ok_or_else(|| DispError::NotPinned {
                node: target.node.clone(),
            })?;
        if verb != Verb::Version {
            let reported = self.remote_protocol(target)?;
            check_version(&target.node, pinned, reported)?;
        }
        let response = self.session(target, verb, args)?;
        if response.ok {
            Ok(response.data.unwrap_or(Value::Null))
        } else {
            let error = response
                .error
                .ok_or_else(|| DispError::BadResponse("refusal without an error body".into()))?;
            Err(DispError::VerbRefused {
                verb: verb.wire().to_owned(),
                code: error.code,
                message: error.message,
            })
        }
    }

    /// One Dispatcher session: build the envelope, run the fixed
    /// command with it on stdin, parse the stdout response.
    fn session(&self, target: &SshTarget, verb: Verb, args: &Args) -> Result<Response, DispError> {
        let envelope = build_request(verb, args);
        let out = self.ssh.run(target, DISPATCHER_COMMAND, &envelope)?;
        parse_response(&out.stdout)
    }

    /// The protocol version the Node reports (one handshake session).
    fn remote_protocol(&self, target: &SshTarget) -> Result<u32, DispError> {
        let response = self.session(target, Verb::Version, &Map::new())?;
        version_from(&response)
    }
}

/// The connect-time version check: the Node's reported protocol must
/// equal the pin; a mismatch refuses with the re-provision prompt
/// (acceptance criterion 3).
fn check_version(node: &str, pinned: u32, reported: u32) -> Result<(), DispError> {
    if reported == pinned {
        Ok(())
    } else {
        Err(DispError::VersionMismatch {
            node: node.to_owned(),
            pinned,
            reported,
        })
    }
}

/// The protocol version out of a version-handshake response.
fn version_from(response: &Response) -> Result<u32, DispError> {
    response
        .data
        .as_ref()
        .and_then(|data| data.get("protocol"))
        .and_then(Value::as_u64)
        .and_then(|v| u32::try_from(v).ok())
        .ok_or_else(|| {
            DispError::BadResponse("version handshake carries no protocol version".to_owned())
        })
}

/// Build one stdin envelope: verb + JSON args — every dynamic value
/// rides the envelope (#38: data on stdin, never argv interpolation).
pub fn build_request(verb: Verb, args: &Args) -> Vec<u8> {
    let request = json!({ "verb": verb.wire(), "args": args });
    let mut line = serde_json::to_vec(&request).unwrap_or_default();
    line.push(b'\n');
    line
}

/// Parse one stdout response envelope.
pub fn parse_response(text: &str) -> Result<Response, DispError> {
    serde_json::from_str(text.trim()).map_err(|e| {
        DispError::BadResponse(format!(
            "{e}: {}",
            crate::ssh::encode_remote_output(text.as_bytes())
        ))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ctx() -> NodeContext {
        NodeContext {
            engines: Vec::new(),
            http_timeout_s: 1.0,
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

    // --- protocol seam: allowlist + envelope ---------------------------

    #[test]
    fn version_verb_executes_with_stdin_json() {
        let response = dispatch_with(b"{\"verb\":\"version\"}", &ctx());
        assert!(response.ok);
        let data = response.data.expect("data");
        assert_eq!(data["protocol"], PROTOCOL_VERSION);
        assert_eq!(data["app"], env!("CARGO_PKG_VERSION"));
    }

    #[test]
    fn non_allowlisted_verb_is_refused() {
        for verb in [
            "rm",
            "version; rm -rf /",
            "",
            "VERSION",
            " box-cleanup-delete",
            "$(id)",
            "`id`",
        ] {
            let request = format!("{{\"verb\":{}}}", json!(verb));
            let response = dispatch_with(request.as_bytes(), &ctx());
            assert!(!response.ok, "verb {verb:?} must be refused");
            assert_eq!(response.error.expect("error").code, "verb_not_allowed");
        }
    }

    #[test]
    fn malformed_envelope_is_refused_as_bad_request() {
        for raw in [
            "",
            "not json",
            "[]",
            "{\"verb\":42}",
            "{\"args\":{}}",
            "{\"verb\":\"version\",\"args\":[1]}",
        ] {
            let response = dispatch_with(raw.as_bytes(), &ctx());
            assert!(!response.ok, "{raw:?} must be refused");
            assert_eq!(response.error.expect("error").code, "bad_request");
        }
    }

    #[test]
    fn every_allowlisted_verb_reaches_its_handler() {
        // Every wire name parses, and no verb is silently refused as
        // out-of-allowlist: each answers with its own verdict (the
        // handlers' refusals carry validation/unconfigured/io codes).
        for verb in [
            Verb::Version,
            Verb::List,
            Verb::State,
            Verb::Kill,
            Verb::Restart,
            Verb::Configure,
            Verb::Df,
            Verb::Load,
            Verb::Unload,
            Verb::Download,
            Verb::Archive,
            Verb::PullBack,
            Verb::BoxCleanupDelete,
        ] {
            assert_eq!(Verb::parse(verb.wire()), Some(verb));
            let request = build_request(verb, &Map::new());
            let response = dispatch_with(&request, &ctx());
            let code = response.error.map(|e| e.code);
            assert_ne!(
                code.as_deref(),
                Some("verb_not_allowed"),
                "{} must be allowlisted",
                verb.wire()
            );
        }
    }

    #[test]
    fn archive_verbs_validate_their_arguments() {
        // archive: the models array is required — validation rides
        // before the box transfer even opens.
        let missing = dispatch_with(&build_request(Verb::Archive, &Map::new()), &ctx());
        assert_eq!(missing.error.map(|e| e.code).as_deref(), Some("validation"));
        let mut empty = Map::new();
        empty.insert("models".to_owned(), json!([]));
        let empty = dispatch_with(&build_request(Verb::Archive, &empty), &ctx());
        assert_eq!(empty.error.map(|e| e.code).as_deref(), Some("validation"));
        // A listed set without a designated box refuses unconfigured
        // (the ctx fixture designates none).
        let mut listed = Map::new();
        listed.insert("models".to_owned(), json!(["m1"]));
        let listed = dispatch_with(&build_request(Verb::Archive, &listed), &ctx());
        assert_eq!(
            listed.error.map(|e| e.code).as_deref(),
            Some("unconfigured")
        );
        // pull-back: the model argument is required + charset-validated.
        let no_model = dispatch_with(&build_request(Verb::PullBack, &Map::new()), &ctx());
        assert_eq!(
            no_model.error.map(|e| e.code).as_deref(),
            Some("validation")
        );
        let mut bad_model = Map::new();
        bad_model.insert("model".to_owned(), json!("../escape"));
        let bad_model = dispatch_with(&build_request(Verb::PullBack, &bad_model), &ctx());
        assert_eq!(
            bad_model.error.map(|e| e.code).as_deref(),
            Some("validation")
        );
    }

    #[test]
    fn box_cleanup_delete_runs_on_the_box_only() {
        // A plain Node (no receiving-enabled box dirs) refuses.
        let plain = dispatch_with(&build_request(Verb::BoxCleanupDelete, &Map::new()), &ctx());
        assert_eq!(plain.error.map(|e| e.code).as_deref(), Some("unconfigured"));
        // The box side: models + snapshots delete under their dirs; the
        // row validation refuses escapes + non-snapshot names.
        let dir = tempfile::tempdir().expect("tempdir");
        let archive_dir = dir.path().join("archive");
        let receive_dir = dir.path().join("receive");
        std::fs::create_dir_all(&archive_dir).expect("mkdir");
        std::fs::create_dir_all(&receive_dir).expect("mkdir");
        std::fs::write(archive_dir.join("m1"), b"x").expect("write");
        std::fs::write(receive_dir.join("snapshot-1766448000.db"), b"s").expect("write");
        let mut box_ctx = ctx();
        box_ctx.box_archive_dir = Some(archive_dir.clone());
        box_ctx.box_receive_dir = Some(receive_dir.clone());
        let mut args = Map::new();
        args.insert("models".to_owned(), json!(["m1", "../escape"]));
        args.insert(
            "snapshots".to_owned(),
            json!(["snapshot-1766448000.db", "not-a-snapshot"]),
        );
        let response = dispatch_with(&build_request(Verb::BoxCleanupDelete, &args), &box_ctx);
        let data = response.data.expect("data");
        let deleted = data["deleted"].as_array().expect("array");
        let failed = data["failed"].as_array().expect("array");
        // m1 + the snapshot delete; the escape + the bad name refuse.
        assert_eq!(deleted.len(), 2, "deleted: {deleted:?}");
        assert_eq!(failed.len(), 2, "failed: {failed:?}");
        assert!(!archive_dir.join("m1").exists());
        assert!(!receive_dir.join("snapshot-1766448000.db").exists());
        // Neither list present: validation.
        let none = dispatch_with(
            &build_request(Verb::BoxCleanupDelete, &Map::new()),
            &box_ctx,
        );
        assert_eq!(none.error.map(|e| e.code).as_deref(), Some("validation"));
    }

    // --- argv-injection structural rule --------------------------------

    #[test]
    fn injection_payloads_cannot_execute() {
        // The verb field never executes: metacharacter payloads are
        // refused as out-of-allowlist, and the Hub-side command is a
        // fixed template — data only ever rides the stdin envelope.
        let payloads = [
            "version; touch /tmp/pwned",
            "version && id",
            "version | id",
            "`id`",
            "$(id)",
        ];
        for payload in payloads {
            let response = dispatch_with(
                format!("{{\"verb\":{}}}", json!(payload)).as_bytes(),
                &ctx(),
            );
            assert!(!response.ok);
            assert_eq!(response.error.expect("error").code, "verb_not_allowed");
        }
        // The command template carries no interpolation surface.
        assert_eq!(DISPATCHER_COMMAND, "home-lab-monitor dispatcher");
        // Args data with metacharacters is refused by validation and
        // never reaches a command line: engine ids are charset-checked.
        let request = json!({"verb": "kill", "args": {"engine": "basalt; touch /tmp/pwned"}});
        let response = dispatch_with(request.to_string().as_bytes(), &ctx());
        assert!(!response.ok);
        assert_eq!(response.error.expect("error").code, "validation");
    }

    // --- per-verb validation -------------------------------------------

    #[test]
    fn model_name_charset_enforced() {
        for good in [
            "Qwen/Qwen3-8B-GGUF",
            "llama-3.2-1b.gguf",
            "org/model/file.gguf",
            "model_v2.safetensors",
            "a",
            "ggml-org/gemma-3-4b-it-GGUF:Q4_K_M",
            "llama3.2:latest",
        ] {
            assert!(validate_model_name(good).is_ok(), "{good:?} must pass");
        }
        for bad in [
            "",
            "../etc/passwd",
            "a/../b",
            "a//b",
            "/abs/path",
            "trailing/",
            "leading/./x",
            "semi; rm -rf /",
            "back`tick`",
            "dollar$(id)",
            "pipe|id",
            "na me",
            "emoji🦀",
            "null\0byte",
            &"x".repeat(257),
        ] {
            let err = validate_model_name(bad).expect_err("{bad:?} must be refused");
            assert!(matches!(err, NodeError::Validation(_)));
        }
        assert!(validate_model_name(&"x".repeat(256)).is_ok());
    }

    #[test]
    fn path_containment_under_models_dir_enforced() {
        let dir = tempfile::tempdir().expect("tmp dir");
        let models = dir.path().join("models");
        std::fs::create_dir(&models).expect("models dir");
        // Contained: existing dir, missing tail (download target).
        assert!(resolve_under(&models, "sub").is_ok());
        assert!(resolve_under(&models, "org/model/file.gguf").is_ok());
        assert!(resolve_under(&models, ".").is_ok());
        // Escapes: .., absolute outside, symlink pointing out.
        for bad in ["..", "../x", "sub/../../etc", "/etc/passwd", ""] {
            let err = resolve_under(&models, bad).expect_err("{bad:?} must be refused");
            assert!(matches!(err, NodeError::Validation(_)), "{bad:?}: {err}");
        }
        std::fs::create_dir(dir.path().join("outside")).expect("outside");
        std::os::unix::fs::symlink(dir.path().join("outside"), models.join("escape"))
            .expect("symlink");
        let err = resolve_under(&models, "escape").expect_err("symlink escape must be refused");
        assert!(matches!(err, NodeError::Validation(_)));
    }

    #[test]
    fn download_host_allowlist_enforced() {
        for good in ["huggingface.co", "registry.ollama.ai", "HuggingFace.co"] {
            assert!(validate_download_host(good).is_ok(), "{good:?} must pass");
        }
        for bad in [
            "evil.com",
            "huggingface.co.evil.com",
            "nothuggingface.co",
            "huggingface.co:8443",
            "user@huggingface.co",
            "ollama.com",
            "",
            "https://huggingface.co",
        ] {
            let err = validate_download_host(bad).expect_err("{bad:?} must be refused");
            assert!(matches!(err, NodeError::Validation(_)));
        }
    }

    // --- df pre-flight ---------------------------------------------------

    #[test]
    fn df_reports_free_space_and_refuses_escapes() {
        let dir = tempfile::tempdir().expect("tmp dir");
        let mut context = ctx();
        context.models_dir = dir.path().join("models");
        std::fs::create_dir(&context.models_dir).expect("models dir");
        let response = dispatch_with(&build_request(Verb::Df, &Map::new()), &context);
        assert!(response.ok, "{:?}", response.error);
        let data = response.data.expect("data");
        assert!(data["free_bytes"].as_u64().expect("free bytes") > 0);
        assert_eq!(data["path"], context.models_dir.display().to_string());
        // Carried path: contained subpath ok, escape refused, wrong type refused.
        let request = json!({"verb": "df", "args": {"path": "org/model.gguf"}});
        assert!(dispatch_with(request.to_string().as_bytes(), &context).ok);
        let request = json!({"verb": "df", "args": {"path": "../../etc"}});
        let response = dispatch_with(request.to_string().as_bytes(), &context);
        assert!(!response.ok);
        assert_eq!(response.error.expect("error").code, "validation");
        let request = json!({"verb": "df", "args": {"path": 42}});
        assert!(!dispatch_with(request.to_string().as_bytes(), &context).ok);
        // Unknown models dir (home unavailable): honest refusal.
        let mut empty = ctx();
        empty.models_dir = PathBuf::new();
        let response = dispatch_with(&build_request(Verb::Df, &Map::new()), &empty);
        assert!(!response.ok);
        assert_eq!(response.error.expect("error").code, "unconfigured");
    }

    // --- configure + drift hash -----------------------------------------

    #[test]
    fn configure_reads_hash_and_writes_verbatim() {
        let dir = tempfile::tempdir().expect("tmp dir");
        let config_path = dir.path().join("basalt_config.json");
        std::fs::write(&config_path, "hello\n").expect("write config");
        let mut context = ctx_with_engines(&[("basalt", "http://127.0.0.1:8080")]);
        context
            .engine_config_paths
            .insert("basalt".to_owned(), config_path.clone());

        // Read mode: hash + content. Known-good literal: sha256 of
        // "hello\n" via the system sha256sum.
        let request = json!({"verb": "configure", "args": {"engine": "basalt"}});
        let response = dispatch_with(request.to_string().as_bytes(), &context);
        assert!(response.ok, "{:?}", response.error);
        let data = response.data.expect("data");
        assert_eq!(
            data["hash"],
            "5891b5b522d5df086d0ff0b110fbd9d21bb4fc7163af34d08286a2e846f6be03"
        );
        assert_eq!(data["content"], "hello\n");
        // v3 (#80): read mode reports the config file path, so the Hub's
        // config history can name it in the commit message.
        assert_eq!(data["path"], config_path.display().to_string());

        // Write mode: content is data, never a command — shell
        // metacharacters ride verbatim into the file.
        let payload = "$(id); rm -rf / `id` | id & id";
        let request =
            json!({"verb": "configure", "args": {"engine": "basalt", "content": payload}});
        let response = dispatch_with(request.to_string().as_bytes(), &context);
        assert!(response.ok, "{:?}", response.error);
        assert_eq!(
            std::fs::read_to_string(&config_path).expect("read"),
            payload
        );
        let written = response.data.expect("data");
        assert_eq!(
            written["hash"],
            sha256_hex(payload.as_bytes()) // same digest the Hub records (#80)
        );

        // Refusals: undeclared engine, charset, missing config_path,
        // oversized content, wrong-typed content.
        let request = json!({"verb": "configure", "args": {"engine": "vllm"}});
        assert!(!dispatch_with(request.to_string().as_bytes(), &context).ok);
        let request = json!({"verb": "configure", "args": {"engine": "Basalt; rm"}});
        let response = dispatch_with(request.to_string().as_bytes(), &context);
        assert!(!response.ok);
        assert_eq!(response.error.expect("error").code, "validation");
        // Declared but unconfigured: no config_path entry.
        let no_path = ctx_with_engines(&[("basalt", "http://127.0.0.1:8080")]);
        let request = json!({"verb": "configure", "args": {"engine": "basalt"}});
        let response = dispatch_with(request.to_string().as_bytes(), &no_path);
        assert!(!response.ok);
        assert_eq!(response.error.expect("error").code, "unconfigured");
        let request = json!({"verb": "configure", "args": {"engine": "basalt", "content": "x".repeat(MAX_CONFIG_BYTES + 1)}});
        let response = dispatch_with(request.to_string().as_bytes(), &context);
        assert!(!response.ok);
        assert_eq!(response.error.expect("error").code, "validation");
        let request = json!({"verb": "configure", "args": {"engine": "basalt", "content": 42}});
        assert!(!dispatch_with(request.to_string().as_bytes(), &context).ok);
    }

    // --- list -------------------------------------------------------------

    #[test]
    fn list_inventories_engines_and_models() {
        let dir = tempfile::tempdir().expect("tmp dir");
        let models = dir.path().join("models");
        std::fs::create_dir_all(models.join("org/model")).expect("nested");
        std::fs::write(models.join("one.gguf"), "12345").expect("write");
        std::fs::write(models.join("org/model/two.gguf"), "1234567").expect("write");
        let mut context = ctx_with_engines(&[("basalt", "http://127.0.0.1:8080")]);
        context.models_dir = models;
        let response = dispatch_with(&build_request(Verb::List, &Map::new()), &context);
        assert!(response.ok, "{:?}", response.error);
        let data = response.data.expect("data");
        assert_eq!(data["engines"][0]["id"], "basalt");
        let names: Vec<&str> = data["models"]
            .as_array()
            .expect("array")
            .iter()
            .map(|m| m["name"].as_str().expect("name"))
            .collect();
        assert_eq!(names, ["one.gguf", "org/model/two.gguf"]);
        assert_eq!(data["models"][0]["size_bytes"], 5);
        // Missing models dir: empty inventory, not an error.
        let mut missing = ctx();
        missing.models_dir = dir.path().join("nope");
        let response = dispatch_with(&build_request(Verb::List, &Map::new()), &missing);
        assert!(response.ok);
        assert_eq!(response.data.expect("data")["models"], json!([]));
    }

    // --- state -------------------------------------------------------------

    #[test]
    fn state_reports_unreachable_engine_per_entry() {
        // Port 1 on loopback: connection refused, deterministically.
        let context = ctx_with_engines(&[("basalt", "http://127.0.0.1:1")]);
        let response = dispatch_with(&build_request(Verb::State, &Map::new()), &context);
        assert!(response.ok, "{:?}", response.error);
        let entry = &response.data.expect("data")["engines"][0];
        assert_eq!(entry["id"], "basalt");
        assert_eq!(entry["reachable"], false);
        assert!(entry["error"].as_str().expect("error").len() > 0);
    }

    // --- kill / restart ------------------------------------------------------

    #[test]
    fn engine_arg_validation_gates_kill_and_restart() {
        let context = ctx_with_engines(&[("basalt", "http://127.0.0.1:8080")]);
        for verb in [Verb::Kill, Verb::Restart] {
            // Missing engine.
            let response = dispatch_with(&build_request(verb, &Map::new()), &context);
            assert!(!response.ok);
            assert_eq!(response.error.expect("error").code, "validation");
            // Undeclared engine.
            let request = json!({"verb": verb.wire(), "args": {"engine": "vllm"}});
            let response = dispatch_with(request.to_string().as_bytes(), &context);
            assert!(!response.ok);
            assert_eq!(response.error.expect("error").code, "validation");
            // Injection-shaped engine id: charset refusal.
            let request = json!({"verb": verb.wire(), "args": {"engine": "basalt; id"}});
            let response = dispatch_with(request.to_string().as_bytes(), &context);
            assert!(!response.ok);
            assert_eq!(response.error.expect("error").code, "validation");
        }
    }

    #[test]
    fn cmdline_matcher_uses_recorded_proc_shape() {
        // Recorded /proc cmdline shape: NUL-separated argv.
        assert!(cmdline_matches(b"bin/basalt\0serve\0", &["basalt"]));
        assert!(cmdline_matches(
            b"/usr/bin/llama-server\0--port\08080\0",
            &["llama-server", "llama-service"]
        ));
        assert!(cmdline_matches(b"vllm\0serve\0", &["vllm"]));
        assert!(!cmdline_matches(b"mybasaltx\0", &["basalt"]));
        assert!(!cmdline_matches(b"/opt/basalt-old\0", &["basalt"]));
        assert!(!cmdline_matches(b"", &["basalt"]));
        assert!(!cmdline_matches(b"ollama\0serve\0", &["basalt"]));
    }

    #[test]
    fn find_engine_pids_walks_proc_without_matching_noise() {
        // A token no real process carries: the /proc walk answers empty
        // (deterministic — no engine by this name can exist).
        let pids = find_engine_pids(&["hlm-dispatcher-no-such-engine"]).expect("walk");
        assert!(pids.is_empty());
        // Unknown engine id: no tokens, no walk.
        assert!(
            find_engine_pids(engine_tokens("not-an-engine"))
                .expect("tokens")
                .is_empty()
        );
    }

    #[test]
    fn signal_helper_verifies_on_own_pid() {
        // kill -0 on the test process: existence check, no signal.
        let own = i32::try_from(std::process::id()).expect("pid fits");
        signal_pid(own, "0").expect("own pid answers");
        // A pid that cannot exist: honest refusal.
        assert!(signal_pid(i32::MAX, "0").is_err());
    }

    // --- hub side: envelope, pin, version check ------------------------------

    fn target(node: &str) -> SshTarget {
        SshTarget {
            node: node.to_owned(),
            addr: "10.0.0.5".to_owned(),
            user: "hlm".to_owned(),
        }
    }

    #[test]
    fn request_envelope_carries_data_on_stdin_shape() {
        let mut args = Map::new();
        args.insert("engine".to_owned(), json!("basalt; rm -rf /"));
        let envelope = build_request(Verb::Kill, &args);
        let parsed: Value = serde_json::from_slice(&envelope).expect("envelope is JSON");
        assert_eq!(parsed["verb"], "kill");
        // The payload rides inside the envelope's args — never in the
        // command template (DISPATCHER_COMMAND carries no data).
        assert_eq!(parsed["args"]["engine"], "basalt; rm -rf /");
        assert!(!DISPATCHER_COMMAND.contains("basalt"));
        // Every verb round-trips through parse.
        for verb in [
            Verb::Version,
            Verb::List,
            Verb::State,
            Verb::Kill,
            Verb::Restart,
            Verb::Configure,
            Verb::Df,
            Verb::Load,
            Verb::Unload,
        ] {
            let envelope = build_request(verb, &Map::new());
            let parsed: Value = serde_json::from_slice(&envelope).expect("JSON");
            assert_eq!(parsed["verb"], json!(verb.wire()));
        }
    }

    #[test]
    fn response_envelope_parses_both_verdicts() {
        let ok = parse_response(r#"{"ok":true,"data":{"protocol":1}}"#).expect("ok parses");
        assert!(ok.ok);
        assert_eq!(ok.data.expect("data")["protocol"], 1);
        let refused =
            parse_response(r#"{"ok":false,"error":{"code":"validation","message":"no"}}"#)
                .expect("refusal parses");
        assert!(!refused.ok);
        assert_eq!(refused.error.expect("error").code, "validation");
        assert!(parse_response("ssh: boom").is_err());
        assert!(parse_response("").is_err());
    }

    #[test]
    fn version_mismatch_refuses_and_prompts_reprovision() {
        let err = check_version("node-a", 1, 2).expect_err("skew refuses");
        assert!(matches!(
            err,
            DispError::VersionMismatch {
                pinned: 1,
                reported: 2,
                ..
            }
        ));
        assert!(err.to_string().contains("re-provision"));
        assert!(check_version("node-a", 1, 1).is_ok());
    }

    #[test]
    fn version_pin_roundtrips_through_the_store() {
        let base = tempfile::tempdir().expect("tmp base");
        let hub = HubDispatcher::open(base.path());
        assert!(hub.read_pin("node-a").expect("no pin").is_none());
        let path = hub.pin_path("node-a").expect("pin path");
        std::fs::create_dir_all(path.parent().expect("parent")).expect("mkdir");
        std::fs::write(&path, "3").expect("write pin");
        assert_eq!(hub.read_pin("node-a").expect("pin"), Some(3));
        std::fs::write(&path, "not-a-version").expect("write junk");
        assert!(hub.read_pin("node-a").is_err());
        // Invalid node names never touch the filesystem.
        assert!(hub.pin_path("../escape").is_err());
    }

    #[test]
    fn unpinned_node_refuses_before_any_session() {
        // No pin file: call() refuses without reaching the transport.
        let base = tempfile::tempdir().expect("tmp base");
        let hub = HubDispatcher::open(base.path());
        let err = hub
            .call(&target("node-a"), Verb::List, &Map::new())
            .expect_err("unpinned refuses");
        assert!(matches!(err, DispError::NotPinned { .. }));
        assert!(err.to_string().contains("pin"));
    }
}
