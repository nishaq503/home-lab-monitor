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

pub const PROTOCOL_VERSION: u32 = 5;

pub const DISPATCHER_COMMAND: &str = "home-lab-monitor dispatcher";

const MAX_REQUEST_BYTES: usize = 4 * 1024 * 1024;

const MAX_CONFIG_BYTES: usize = 1024 * 1024;

pub(crate) const RESTART_EXIT_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verb {
    Version,
    List,
    State,
    Kill,
    Restart,
    Configure,
    Df,
    Load,
    Unload,
    Download,
    Archive,
    PullBack,
    BoxCleanupDelete,
}

impl Verb {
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

pub type Args = Map<String, Value>;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Response {
    pub ok: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<ErrorBody>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ErrorBody {
    pub code: String,
    pub message: String,
}

impl Response {
    fn ok(data: Value) -> Self {
        Self {
            ok: true,
            data: Some(data),
            error: None,
        }
    }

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

#[derive(Debug, Deserialize)]
struct RawRequest {
    verb: String,
    #[serde(default)]
    args: Value,
}

#[derive(Debug, thiserror::Error)]
pub enum NodeError {
    #[error("{0}")]
    Validation(String),
    #[error("{0}")]
    Unconfigured(String),
    #[error("{0}")]
    Unsupported(String),
    #[error("io: {0}")]
    Io(String),
    #[error("engine: {0}")]
    Engine(String),
}

impl NodeError {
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

fn version_data() -> Value {
    json!({
        "protocol": PROTOCOL_VERSION,
        "app": env!("CARGO_PKG_VERSION"),
    })
}

#[derive(Debug, Clone)]
pub struct NodeContext {
    pub engines: Vec<crate::config::EngineEntry>,
    pub http_timeout_s: f64,
    pub models_dir: PathBuf,
    pub engine_config_paths: HashMap<String, PathBuf>,
    pub config_error: Option<String>,
    pub tools_dir: Option<PathBuf>,
    pub secrets_base: Option<PathBuf>,
    pub archive_box: Option<crate::ssh::SshTarget>,
    pub box_archive_dir: Option<PathBuf>,
    pub box_receive_dir: Option<PathBuf>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct DispatcherFile {
    models_dir: Option<String>,
    #[serde(default)]
    engines: Vec<DispatcherEngine>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct DispatcherEngine {
    id: String,
    config_path: String,
}

impl NodeContext {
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

fn default_models_dir() -> PathBuf {
    std::env::home_dir().map_or_else(PathBuf::new, |home| home.join("models"))
}

fn expand_tilde(raw: &str) -> PathBuf {
    if let (Some(home), Some(rest)) = (std::env::home_dir(), raw.strip_prefix('~')) {
        return home.join(rest.trim_start_matches('/'));
    }
    PathBuf::from(raw)
}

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

fn write_response(response: &Response) -> Result<(), Box<dyn std::error::Error>> {
    let mut line = serde_json::to_vec(response)?;
    line.push(b'\n');
    let mut stdout = std::io::stdout();
    stdout.write_all(&line)?;
    stdout.flush()?;
    Ok(())
}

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

fn handle_kill(ctx: &NodeContext, args: &Args) -> Result<Value, NodeError> {
    let engine = engine_arg(ctx, args)?;
    let pids = find_engine_pids(engine_tokens(&engine))?;
    for pid in &pids {
        signal_pid(*pid, "TERM")?;
    }
    Ok(json!({ "killed": pids }))
}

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
    let probe = nearest_existing(&path);
    let usage = crate::archive::df_usage(&probe).map_err(|e| NodeError::Io(e.to_string()))?;
    Ok(json!({
        "path": path.display().to_string(),
        "free_bytes": usage.free_bytes,
    }))
}

fn model_arg(args: &Args) -> Result<String, NodeError> {
    let model = args
        .get("model")
        .and_then(Value::as_str)
        .ok_or_else(|| NodeError::Validation("args: model must be a string".into()))?;
    validate_model_name(model)?;
    Ok(model.to_owned())
}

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

fn handle_load(ctx: &NodeContext, args: &Args) -> Result<Value, NodeError> {
    let (engine, url) = engine_target(ctx, args)?;
    let model = model_arg(args)?;
    crate::verb_adapters::load(&http_agent(ctx), &engine, &url, &model)
}

fn handle_unload(ctx: &NodeContext, args: &Args) -> Result<Value, NodeError> {
    let (engine, url) = engine_target(ctx, args)?;
    let model = model_arg(args)?;
    crate::verb_adapters::unload(&http_agent(ctx), &engine, &url, &model)
}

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

fn handle_download(ctx: &NodeContext, args: &Args) -> Result<Value, NodeError> {
    let source = source_arg(args)?;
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

fn cmdline_matches(cmdline: &[u8], tokens: &[&str]) -> bool {
    String::from_utf8_lossy(cmdline)
        .split('\0')
        .any(|arg| match arg.rsplit_once(['/', '\\']) {
            Some((_, last)) => tokens.contains(&last),
            None => tokens.contains(&arg),
        })
}

fn process_uid(pid: i32) -> Option<u32> {
    let status = std::fs::read_to_string(format!("/proc/{pid}/status")).ok()?;
    let line = status.lines().find(|l| l.starts_with("Uid:"))?;
    line.split_whitespace().nth(1)?.parse().ok()
}

pub(crate) fn signal_pid(pid: i32, sig: &str) -> Result<(), NodeError> {
    let pid_str = pid.to_string();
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

pub(crate) fn read_proc_cmdline(pid: i32) -> Result<Vec<String>, NodeError> {
    let raw = std::fs::read(format!("/proc/{pid}/cmdline"))
        .map_err(|e| NodeError::Io(format!("/proc/{pid}/cmdline: {e}")))?;
    Ok(String::from_utf8_lossy(&raw)
        .split('\0')
        .filter(|a| !a.is_empty())
        .map(str::to_owned)
        .collect())
}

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

fn write_atomic(path: &Path, bytes: &[u8]) -> Result<(), NodeError> {
    let tmp = path.with_extension(format!("tmp{}", std::process::id()));
    std::fs::write(&tmp, bytes).map_err(|e| NodeError::Io(format!("{}: {e}", tmp.display())))?;
    std::fs::rename(&tmp, path).map_err(|e| NodeError::Io(format!("{}: {e}", path.display())))
}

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

#[derive(Debug, thiserror::Error)]
pub enum DispError {
    #[error(transparent)]
    Transport(#[from] SshError),
    #[error(
        "node {node:?} has no pinned dispatcher version: run the provisioning version pin (HubDispatcher::pin_version)"
    )]
    NotPinned { node: String },
    #[error(
        "node {node:?} dispatcher version mismatch: pinned {pinned}, node reports {reported} — verbs refused; re-provision the node"
    )]
    VersionMismatch {
        node: String,
        pinned: u32,
        reported: u32,
    },
    #[error("dispatcher answered a malformed response: {0}")]
    BadResponse(String),
    #[error("verb {verb} refused by the node: {message} ({code})")]
    VerbRefused {
        verb: String,
        code: String,
        message: String,
    },
}

#[derive(Debug, Clone)]
pub struct HubDispatcher {
    base: PathBuf,
    ssh: HubSsh,
}

impl HubDispatcher {
    pub fn open(base: &Path) -> Self {
        Self {
            base: base.to_path_buf(),
            ssh: HubSsh::open(base),
        }
    }

    pub fn open_default() -> Result<Self, SshError> {
        Ok(Self::open(
            &crate::config::config_dir().ok_or(SshError::NoConfigDir)?,
        ))
    }

    pub fn pin_path(&self, node: &str) -> Result<PathBuf, SshError> {
        crate::secrets::validate_name(node, "node name")?;
        Ok(self.base.join("ssh/dispatcher_versions").join(node))
    }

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

    fn session(&self, target: &SshTarget, verb: Verb, args: &Args) -> Result<Response, DispError> {
        let envelope = build_request(verb, args);
        let out = self.ssh.run(target, DISPATCHER_COMMAND, &envelope)?;
        parse_response(&out.stdout)
    }

    fn remote_protocol(&self, target: &SshTarget) -> Result<u32, DispError> {
        let response = self.session(target, Verb::Version, &Map::new())?;
        version_from(&response)
    }
}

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

pub fn build_request(verb: Verb, args: &Args) -> Vec<u8> {
    let request = json!({ "verb": verb.wire(), "args": args });
    let mut line = serde_json::to_vec(&request).unwrap_or_default();
    line.push(b'\n');
    line
}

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
        let missing = dispatch_with(&build_request(Verb::Archive, &Map::new()), &ctx());
        assert_eq!(missing.error.map(|e| e.code).as_deref(), Some("validation"));
        let mut empty = Map::new();
        empty.insert("models".to_owned(), json!([]));
        let empty = dispatch_with(&build_request(Verb::Archive, &empty), &ctx());
        assert_eq!(empty.error.map(|e| e.code).as_deref(), Some("validation"));
        let mut listed = Map::new();
        listed.insert("models".to_owned(), json!(["m1"]));
        let listed = dispatch_with(&build_request(Verb::Archive, &listed), &ctx());
        assert_eq!(
            listed.error.map(|e| e.code).as_deref(),
            Some("unconfigured")
        );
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
        let plain = dispatch_with(&build_request(Verb::BoxCleanupDelete, &Map::new()), &ctx());
        assert_eq!(plain.error.map(|e| e.code).as_deref(), Some("unconfigured"));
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
        assert_eq!(deleted.len(), 2, "deleted: {deleted:?}");
        assert_eq!(failed.len(), 2, "failed: {failed:?}");
        assert!(!archive_dir.join("m1").exists());
        assert!(!receive_dir.join("snapshot-1766448000.db").exists());
        let none = dispatch_with(
            &build_request(Verb::BoxCleanupDelete, &Map::new()),
            &box_ctx,
        );
        assert_eq!(none.error.map(|e| e.code).as_deref(), Some("validation"));
    }

    #[test]
    fn injection_payloads_cannot_execute() {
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
        assert_eq!(DISPATCHER_COMMAND, "home-lab-monitor dispatcher");
        let request = json!({"verb": "kill", "args": {"engine": "basalt; touch /tmp/pwned"}});
        let response = dispatch_with(request.to_string().as_bytes(), &ctx());
        assert!(!response.ok);
        assert_eq!(response.error.expect("error").code, "validation");
    }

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
        assert!(resolve_under(&models, "sub").is_ok());
        assert!(resolve_under(&models, "org/model/file.gguf").is_ok());
        assert!(resolve_under(&models, ".").is_ok());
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
        let request = json!({"verb": "df", "args": {"path": "org/model.gguf"}});
        assert!(dispatch_with(request.to_string().as_bytes(), &context).ok);
        let request = json!({"verb": "df", "args": {"path": "../../etc"}});
        let response = dispatch_with(request.to_string().as_bytes(), &context);
        assert!(!response.ok);
        assert_eq!(response.error.expect("error").code, "validation");
        let request = json!({"verb": "df", "args": {"path": 42}});
        assert!(!dispatch_with(request.to_string().as_bytes(), &context).ok);
        let mut empty = ctx();
        empty.models_dir = PathBuf::new();
        let response = dispatch_with(&build_request(Verb::Df, &Map::new()), &empty);
        assert!(!response.ok);
        assert_eq!(response.error.expect("error").code, "unconfigured");
    }

    #[test]
    fn configure_reads_hash_and_writes_verbatim() {
        let dir = tempfile::tempdir().expect("tmp dir");
        let config_path = dir.path().join("basalt_config.json");
        std::fs::write(&config_path, "hello\n").expect("write config");
        let mut context = ctx_with_engines(&[("basalt", "http://127.0.0.1:8080")]);
        context
            .engine_config_paths
            .insert("basalt".to_owned(), config_path.clone());

        let request = json!({"verb": "configure", "args": {"engine": "basalt"}});
        let response = dispatch_with(request.to_string().as_bytes(), &context);
        assert!(response.ok, "{:?}", response.error);
        let data = response.data.expect("data");
        assert_eq!(
            data["hash"],
            "5891b5b522d5df086d0ff0b110fbd9d21bb4fc7163af34d08286a2e846f6be03"
        );
        assert_eq!(data["content"], "hello\n");
        assert_eq!(data["path"], config_path.display().to_string());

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
        assert_eq!(written["hash"], sha256_hex(payload.as_bytes()));

        let request = json!({"verb": "configure", "args": {"engine": "vllm"}});
        assert!(!dispatch_with(request.to_string().as_bytes(), &context).ok);
        let request = json!({"verb": "configure", "args": {"engine": "Basalt; rm"}});
        let response = dispatch_with(request.to_string().as_bytes(), &context);
        assert!(!response.ok);
        assert_eq!(response.error.expect("error").code, "validation");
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
        let mut missing = ctx();
        missing.models_dir = dir.path().join("nope");
        let response = dispatch_with(&build_request(Verb::List, &Map::new()), &missing);
        assert!(response.ok);
        assert_eq!(response.data.expect("data")["models"], json!([]));
    }

    #[test]
    fn state_reports_unreachable_engine_per_entry() {
        let context = ctx_with_engines(&[("basalt", "http://127.0.0.1:1")]);
        let response = dispatch_with(&build_request(Verb::State, &Map::new()), &context);
        assert!(response.ok, "{:?}", response.error);
        let entry = &response.data.expect("data")["engines"][0];
        assert_eq!(entry["id"], "basalt");
        assert_eq!(entry["reachable"], false);
        assert!(entry["error"].as_str().expect("error").len() > 0);
    }

    #[test]
    fn engine_arg_validation_gates_kill_and_restart() {
        let context = ctx_with_engines(&[("basalt", "http://127.0.0.1:8080")]);
        for verb in [Verb::Kill, Verb::Restart] {
            let response = dispatch_with(&build_request(verb, &Map::new()), &context);
            assert!(!response.ok);
            assert_eq!(response.error.expect("error").code, "validation");
            let request = json!({"verb": verb.wire(), "args": {"engine": "vllm"}});
            let response = dispatch_with(request.to_string().as_bytes(), &context);
            assert!(!response.ok);
            assert_eq!(response.error.expect("error").code, "validation");
            let request = json!({"verb": verb.wire(), "args": {"engine": "basalt; id"}});
            let response = dispatch_with(request.to_string().as_bytes(), &context);
            assert!(!response.ok);
            assert_eq!(response.error.expect("error").code, "validation");
        }
    }

    #[test]
    fn cmdline_matcher_uses_recorded_proc_shape() {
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
        let pids = find_engine_pids(&["hlm-dispatcher-no-such-engine"]).expect("walk");
        assert!(pids.is_empty());
        assert!(
            find_engine_pids(engine_tokens("not-an-engine"))
                .expect("tokens")
                .is_empty()
        );
    }

    #[test]
    fn signal_helper_verifies_on_own_pid() {
        let own = i32::try_from(std::process::id()).expect("pid fits");
        signal_pid(own, "0").expect("own pid answers");
        assert!(signal_pid(i32::MAX, "0").is_err());
    }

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
        assert_eq!(parsed["args"]["engine"], "basalt; rm -rf /");
        assert!(!DISPATCHER_COMMAND.contains("basalt"));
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
        assert!(hub.pin_path("../escape").is_err());
    }

    #[test]
    fn unpinned_node_refuses_before_any_session() {
        let base = tempfile::tempdir().expect("tmp base");
        let hub = HubDispatcher::open(base.path());
        let err = hub
            .call(&target("node-a"), Verb::List, &Map::new())
            .expect_err("unpinned refuses");
        assert!(matches!(err, DispError::NotPinned { .. }));
        assert!(err.to_string().contains("pin"));
    }
}
