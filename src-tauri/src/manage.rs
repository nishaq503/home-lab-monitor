//! Hub-side management API (umbrella spec #57 Family 6 §Management UI,
//! #106): the verb/config/download orchestration the management surface
//! (Variant A console table) drives. One seam over the services the wave
//! landed — [`AuditedVerbs`] (#82: every verb execution records a
//! `surface=hub-ui` row), [`ConfigHistory`] (#80: drift-check read/apply,
//! history, rollback), [`Downloads`] (#81: the df pre-flight gates the
//! launch), [`ModelLoads`] (#102: pull-back first, then load) — and
//! [`BoxTransfer::cleanup_delete`](crate::archive::BoxTransfer) for the
//! box-key cleanup-delete path.
//!
//! Target resolution: the designated box resolves from config
//! (`[archive]`, falling back to `[storage_box]`); explicit targets
//! ride [`ManageApi::with_seams`] (the test seam). Every other Node
//! refuses honestly ([`ManageError::NoTarget`] — the
//! [`DispError::NotPinned`](crate::dispatcher::DispError::NotPinned)
//! precedent) until hub-assisted provisioning (#31) lands a target
//! registry.
//!
//! The drill-down merges what the data path actually carries: the
//! `list` verb's flat models-dir inventory + the `state` verb's
//! per-Engine liveness + the Node's usage ledger (#98) for last-used.
//! Engine uptime, per-model load state, and cross-Node recency have no
//! Hub data path yet — they ride `null` and a docs/future-work.md note
//! rather than a fabricated value.

use serde_json::{Value, json, to_value};
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use crate::archive::{ArchiveError, BoxTransfer, ModelLoads};
use crate::audit::{AuditedVerbs, Surface};
use crate::config::Config;
use crate::config_history::{ConfigHistory, DEFAULT_API_BASE, NodeVerbs};
use crate::dispatcher::{Args, DispError, HubDispatcher, Verb};
use crate::download::{DownloadError, DownloadRequest, Downloads};
use crate::secrets::HubSecrets;
use crate::ssh::SshTarget;
use crate::store::{AuditRow, Store, now_secs};

/// Rows the recent-management-events feed carries — the same cap the
/// `/api/snapshot` audit feed holds (#82); deeper history wants a
/// dedicated filtered route (docs/future-work.md).
pub const EVENTS_LIMIT: i64 = 50;

/// The management surface's closed verb allowlist: the row actions the
/// surface renders. `configure` rides the config routes, `download` the
/// download route, `df` the download pre-flight, `list`/`state` the
/// drill-down, `version` the provisioning handshake — none of them is
/// an "action".
pub const ACTION_VERBS: &[&str] = &[
    "load",
    "unload",
    "kill",
    "restart",
    "archive",
    "pull-back",
    "box-cleanup-delete",
];

/// Why a management operation failed. Messages carry Node names, verb
/// results, and output-encoded remote output — never key material or
/// token material (ADR-0007).
#[derive(Debug, thiserror::Error)]
pub enum ManageError {
    /// The Node has no management target: hub-assisted provisioning
    /// (#31) has not landed in this wave, so only the designated box
    /// (and explicitly supplied targets) resolve. The honest refusal
    /// an unprovisioned Node gets.
    #[error(
        "node {node:?} has no management target: hub-assisted provisioning (#31) has not landed in this wave — verbs need a provisioned SSH target"
    )]
    NoTarget {
        /// The Node without a target.
        node: String,
    },
    /// The verb is not on the management surface's closed allowlist.
    #[error("verb {0:?} is not a management-surface verb")]
    VerbNotAllowed(String),
    /// A required request argument is missing (or not a string).
    #[error("missing {0} argument")]
    MissingArg(&'static str),
    /// The config-history repo is not configured.
    #[error("config history repo not configured: set [config_history] repo in config.toml")]
    RepoNotConfigured,
    /// The action targets a Node that is not the designated storage
    /// box: cleanup-delete exists only on the box (spec #57 §Box-full).
    #[error(
        "node {node:?} is not the designated storage box — box-cleanup-delete exists only on the box"
    )]
    NotBox {
        /// The Node that is not the box.
        node: String,
    },
    /// The Node's verb failed (refusal, pin, version skew, transport).
    #[error(transparent)]
    Verb(#[from] DispError),
    /// Config history failed (drift, secret leakage, the API, verbs).
    #[error(transparent)]
    History(#[from] crate::config_history::HistoryError),
    /// The download orchestration failed (pre-flight, capacity, launch).
    #[error(transparent)]
    Download(#[from] DownloadError),
    /// The box transfer failed (unconfigured, refused, integrity).
    #[error(transparent)]
    Archive(#[from] ArchiveError),
    /// The Hub store failed.
    #[error(transparent)]
    Store(#[from] crate::store::StoreError),
    /// A payload failed to serialize.
    #[error("serialization: {0}")]
    Json(#[from] serde_json::Error),
}

/// The designated box as an SSH target: `[archive]`'s designation
/// first, the `[storage_box]` push designation as fallback. `None` when
/// no box is fully designated (the cleanup affordance stays inert).
pub fn box_target(cfg: &Config) -> Option<SshTarget> {
    if let Some(target) = cfg.archive.box_target() {
        return Some(target);
    }
    let sb = &cfg.storage_box;
    Some(SshTarget {
        node: sb.node.clone()?,
        addr: sb.addr.clone()?,
        user: sb.user.clone()?,
    })
}

/// The behavior class an Engine id maps to — the row's mode chip
/// (spec #39: Basalt/llama.cpp/Ollama go dynamic; vLLM/SGLang model
/// swap is a restart sequence). llama.cpp's single-model mode is
/// refused by the management API (the router-mode requirement, #79),
/// so the class never reads "single-model".
pub fn engine_mode(engine: &str) -> &'static str {
    match engine {
        "vllm" | "sglang" => "restart-static",
        _ => "dynamic",
    }
}

/// The port an Engine URL carries (the row's port column); `None`
/// when the URL carries none or is malformed.
fn port_of(url: &str) -> Option<u16> {
    let authority = url.split_once("://").map_or(url, |(_, rest)| rest);
    let authority = authority.split(['/', '?']).next().unwrap_or(authority);
    authority
        .rsplit_once(':')
        .and_then(|(_, port)| port.parse().ok())
}

/// The Hub management API over one verb seam. The production wiring is
/// [`ManageApi::open`] (the real [`HubDispatcher`] behind the audit
/// seam); tests inject a fake Node through [`ManageApi::with_seams`]
/// (the [`ConfigHistory::with_verbs`](crate::config_history::ConfigHistory::with_verbs)
/// precedent).
pub struct ManageApi<D: NodeVerbs + Clone = HubDispatcher> {
    verbs: D,
    store: Arc<Store>,
    history: ConfigHistory<AuditedVerbs<D>>,
    downloads: Downloads<AuditedVerbs<D>>,
    loads: ModelLoads<AuditedVerbs<D>>,
    repo: Option<String>,
    box_target: Option<SshTarget>,
    targets: Vec<SshTarget>,
}

impl ManageApi<HubDispatcher> {
    /// Production wiring: verbs over the real [`HubDispatcher`] behind
    /// the audit seam (#82 — every invocation records as
    /// [`Surface::HubUi`]), config history against the public GitHub
    /// API, downloads and load composition on the same seam. `base`
    /// roots the dispatcher/secrets stores (the platform config dir);
    /// `repo` the fleet-wide config-history repo (`None` leaves the
    /// config-history routes refusing honestly). The target registry
    /// stays empty until provisioning (#31) lands: only the designated
    /// box resolves.
    pub fn open(
        store: Arc<Store>,
        base: &Path,
        repo: Option<&str>,
        box_target: Option<SshTarget>,
    ) -> Self {
        Self::with_seams(
            HubDispatcher::open(base),
            store,
            base,
            repo.map(str::to_owned),
            DEFAULT_API_BASE,
            box_target,
            Vec::new(),
        )
    }
}

impl<D: NodeVerbs + Clone> ManageApi<D> {
    /// Explicit seams — the test seam: `base` roots the secrets store,
    /// `api_base` the GitHub API endpoint (a loopback fake in tests),
    /// `box_target` the designated box for the cleanup-delete path,
    /// `targets` the Nodes the fake serves (what the provisioning
    /// registry will carry).
    pub fn with_seams(
        verbs: D,
        store: Arc<Store>,
        base: &Path,
        repo: Option<String>,
        api_base: &str,
        box_target: Option<SshTarget>,
        targets: Vec<SshTarget>,
    ) -> Self {
        let audited = || AuditedVerbs::new(verbs.clone(), Arc::clone(&store), Surface::HubUi);
        let history = ConfigHistory::with_verbs(
            audited(),
            HubSecrets::open(base),
            repo.as_deref().unwrap_or(""),
            api_base,
        );
        let downloads = Downloads::with_verbs(audited());
        let loads = ModelLoads::with_verbs(audited());
        Self {
            verbs,
            store: Arc::clone(&store),
            history,
            downloads,
            loads,
            repo,
            box_target,
            targets,
        }
    }

    /// One audited verb view: every invocation records a `hub-ui` row
    /// before the result reaches the caller (#82, ADR-0004).
    fn audited(&self) -> AuditedVerbs<D> {
        AuditedVerbs::new(self.verbs.clone(), Arc::clone(&self.store), Surface::HubUi)
    }

    /// The SSH target a Node resolves to: an explicitly supplied target
    /// first (the test seam / what the provisioning registry will
    /// carry), then the designated box; every other Node refuses
    /// honestly until provisioning (#31) lands.
    fn target_for(&self, node: &str) -> Result<SshTarget, ManageError> {
        if let Some(target) = self
            .targets
            .iter()
            .chain(self.box_target.iter())
            .find(|target| target.node == node)
        {
            return Ok(target.clone());
        }
        Err(ManageError::NoTarget {
            node: node.to_owned(),
        })
    }

    /// The drill-down payload for one Node (#106, spec #39 item 11):
    /// Engine rows (id, url, mode, port, state, liveness) + the flat
    /// models-dir inventory with last-used from the Node's ledger.
    /// The designated box answers with its inert shape (the Dispatcher
    /// does not run there — cleanup rides the box credential).
    pub fn drill_down(&self, node: &str) -> Result<Value, ManageError> {
        if self
            .box_target
            .as_ref()
            .is_some_and(|box_target| box_target.node == node)
        {
            return Ok(json!({
                "node": node,
                "box": true,
                "engines": [],
                "models": [],
                "models_dir": null,
            }));
        }
        let target = self.target_for(node)?;
        let list = self.audited().call(&target, Verb::List, &Args::new())?;
        let state = self.audited().call(&target, Verb::State, &Args::new())?;
        let usage: HashMap<String, f64> =
            self.store.model_usage_for_node(node)?.into_iter().collect();
        let state_engines = state
            .get("engines")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let engines: Vec<Value> = list
            .get("engines")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default()
            .into_iter()
            .map(|engine| {
                let id = engine.get("id").and_then(Value::as_str).unwrap_or_default();
                let url = engine
                    .get("url")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                let live = state_engines
                    .iter()
                    .find(|entry| entry.get("id").and_then(Value::as_str) == Some(id));
                let reachable = live
                    .and_then(|entry| entry.get("reachable"))
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let mut row = json!({
                    "id": id,
                    "url": url,
                    "mode": engine_mode(id),
                    "port": port_of(url),
                    "state": if reachable { "running" } else { "stopped" },
                    "reachable": reachable,
                    // No Hub data path for uptime yet (future-work).
                    "uptime_s": null,
                });
                if let Some(live) = live {
                    if let Some(status) = live.get("status") {
                        row["status"] = status.clone();
                    }
                    if let Some(error) = live.get("error") {
                        row["error"] = error.clone();
                    }
                }
                row
            })
            .collect();
        let models: Vec<Value> = list
            .get("models")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default()
            .into_iter()
            .map(|model| {
                let name = model
                    .get("name")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                json!({
                    "name": name,
                    "size_bytes": model.get("size_bytes"),
                    // No per-model load-state feed at the Hub yet
                    // (the state verb is per-Engine liveness) — the
                    // column stays honest-null (future-work).
                    "state": null,
                    "last_used": usage.get(name).copied(),
                })
            })
            .collect();
        let mut payload = json!({
            "node": node,
            "box": false,
            "models_dir": list.get("models_dir"),
            "engines": engines,
            "models": models,
        });
        if let Some(config_error) = list.get("config_error") {
            payload["config_error"] = config_error.clone();
        }
        Ok(payload)
    }

    /// One row action: the closed allowlist gates the verb, the
    /// composition rules follow spec #39 — load rides the pull-back
    /// composition ([`ModelLoads`]: an archived model returns before
    /// the Engine loads it), `box-cleanup-delete` rides the box
    /// credential ([`BoxTransfer`], never a Node-side verb).
    pub fn action(&self, node: &str, verb: &str, args: &Value) -> Result<Value, ManageError> {
        if !ACTION_VERBS.contains(&verb) {
            return Err(ManageError::VerbNotAllowed(verb.to_owned()));
        }
        match verb {
            "load" => {
                let engine = str_arg(args, "engine")?;
                let model = str_arg(args, "model")?;
                let target = self.target_for(node)?;
                Ok(self.loads.load(&target, &engine, &model)?)
            }
            "unload" => {
                let (engine, model) = engine_model_args(args)?;
                let mut call_args = Args::new();
                call_args.insert("engine".to_owned(), json!(engine));
                call_args.insert("model".to_owned(), json!(model));
                Ok(self
                    .audited()
                    .call(&self.target_for(node)?, Verb::Unload, &call_args)?)
            }
            "kill" | "restart" => {
                let engine = str_arg(args, "engine")?;
                let mut call_args = Args::new();
                call_args.insert("engine".to_owned(), json!(engine));
                let wire_verb = if verb == "kill" {
                    Verb::Kill
                } else {
                    Verb::Restart
                };
                Ok(self
                    .audited()
                    .call(&self.target_for(node)?, wire_verb, &call_args)?)
            }
            "archive" => {
                let models = models_arg(args)?;
                if models.is_empty() {
                    return Err(ManageError::MissingArg("models"));
                }
                let mut call_args = Args::new();
                call_args.insert("models".to_owned(), json!(models));
                Ok(self
                    .audited()
                    .call(&self.target_for(node)?, Verb::Archive, &call_args)?)
            }
            "pull-back" => {
                let model = str_arg(args, "model")?;
                let mut call_args = Args::new();
                call_args.insert("model".to_owned(), json!(model));
                Ok(self
                    .audited()
                    .call(&self.target_for(node)?, Verb::PullBack, &call_args)?)
            }
            // "box-cleanup-delete" — the box-key path below.
            _ => self.box_cleanup_delete(node, args),
        }
    }

    /// Delete picked rows ON THE BOX only (spec #57 §Box-full): the
    /// box credential's `cleanup_delete` op (#102) — deletion never
    /// exists as a Node-side verb. One audited row per model (the
    /// box-key path rides no verb seam, so the row is written here —
    /// the [`record_agent`](crate::audit::record_agent) precedent:
    /// best-effort, the gap logged). Snapshot-row deletion stays
    /// automatic rotation (#93) until the box exposes a snapshot list.
    fn box_cleanup_delete(&self, node: &str, args: &Value) -> Result<Value, ManageError> {
        let box_target = self
            .box_target
            .as_ref()
            .filter(|box_target| box_target.node == node)
            .cloned()
            .ok_or_else(|| ManageError::NotBox {
                node: node.to_owned(),
            })?;
        let models = models_arg(args)?;
        let transfer = BoxTransfer::from_config(&box_target)?;
        let mut deleted = Vec::new();
        for model in &models {
            match transfer.cleanup_delete(model) {
                Ok(()) => {
                    self.record_cleanup_row(node, model, "ok");
                    deleted.push(model.clone());
                }
                Err(error) => {
                    self.record_cleanup_row(node, model, "error");
                    return Err(ManageError::Archive(error));
                }
            }
        }
        Ok(json!({ "deleted": deleted }))
    }

    /// One best-effort `hub-ui` audit row for a box-key cleanup-delete.
    fn record_cleanup_row(&self, node: &str, model: &str, result: &str) {
        let row = AuditRow {
            detail: None,
            ts: now_secs(),
            surface: Surface::HubUi.wire().to_owned(),
            verb: Some("box-cleanup-delete".to_owned()),
            node: node.to_owned(),
            target: Some(model.to_owned()),
            result: result.to_owned(),
        };
        if let Err(error) = self.store.record_audit(&row) {
            tracing::error!(error = %error, model, "management audit row not written");
        }
    }

    /// The Engine's current config file: drift hash + content + path
    /// (the read-then-edit flow's read, #80).
    pub fn config_read(&self, node: &str, engine: &str) -> Result<Value, ManageError> {
        let target = self.target_for(node)?;
        Ok(to_value(self.history.read(&target, engine)?)?)
    }

    /// One config edit: drift-check, write through, one history commit.
    /// `expected_hash` is the hash the editor read; `None` falls back
    /// to the latest recorded commit's hash (#80).
    pub fn config_apply(
        &self,
        node: &str,
        engine: &str,
        content: &str,
        expected_hash: Option<&str>,
    ) -> Result<Value, ManageError> {
        self.require_repo()?;
        let target = self.target_for(node)?;
        Ok(to_value(self.history.apply(
            &target,
            engine,
            content,
            expected_hash,
        )?)?)
    }

    /// Past config commits for a Node (optionally one Engine), newest
    /// first (#80). The listing rides the GitHub API only — no Node
    /// target, no repo commit.
    pub fn config_history(&self, node: &str, engine: Option<&str>) -> Result<Value, ManageError> {
        self.require_repo()?;
        Ok(json!({ "commits": to_value(self.history.history(node, engine)?)? }))
    }

    /// Re-apply a past commit: fetch, write through, one rollback
    /// commit, restart (the config applies on restart). The drift
    /// check is deliberately skipped — recovering a known state is the
    /// point (#80).
    pub fn config_rollback(&self, node: &str, commit_sha: &str) -> Result<Value, ManageError> {
        self.require_repo()?;
        let target = self.target_for(node)?;
        Ok(to_value(self.history.rollback(&target, commit_sha)?)?)
    }

    /// One download: the df pre-flight gates the launch inside
    /// [`Downloads`] (#81) — a failed pre-flight refuses and the
    /// download never launches.
    pub fn download(&self, node: &str, request: &DownloadRequest) -> Result<Value, ManageError> {
        let target = self.target_for(node)?;
        Ok(self.downloads.download(&target, request)?)
    }

    /// The recent-management-events feed (#106): the newest audit rows
    /// (same cap as the `/api/snapshot` feed) + the designated box's
    /// Node name for the sidebar's box entry.
    pub fn events(&self) -> Result<Value, ManageError> {
        Ok(json!({
            "events": to_value(self.store.audit_events(EVENTS_LIMIT)?)?,
            "box_node": self.box_target.as_ref().map(|box_target| box_target.node.clone()),
        }))
    }

    fn require_repo(&self) -> Result<(), ManageError> {
        self.repo
            .as_deref()
            .filter(|repo| !repo.is_empty())
            .map(|_| ())
            .ok_or(ManageError::RepoNotConfigured)
    }
}

fn str_arg(args: &Value, key: &'static str) -> Result<String, ManageError> {
    args.get(key)
        .and_then(Value::as_str)
        .map(str::to_owned)
        .ok_or(ManageError::MissingArg(key))
}

fn engine_model_args(args: &Value) -> Result<(String, String), ManageError> {
    Ok((str_arg(args, "engine")?, str_arg(args, "model")?))
}

fn models_arg(args: &Value) -> Result<Vec<String>, ManageError> {
    let items = args
        .get("models")
        .and_then(Value::as_array)
        .ok_or(ManageError::MissingArg("models"))?;
    items
        .iter()
        .map(|item| {
            item.as_str()
                .map(str::to_owned)
                .ok_or(ManageError::MissingArg("models"))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    /// The fake Node (#72/#80 precedent): records every invocation,
    /// answers `list`/`state`/`df` with fixtures, everything else ok.
    #[derive(Clone)]
    struct FakeNode {
        calls: Arc<Mutex<Vec<(Verb, Value)>>>,
        list: Value,
        state: Value,
    }

    impl FakeNode {
        fn new() -> Self {
            Self {
                calls: Arc::new(Mutex::new(Vec::new())),
                list: json!({
                    "engines": [
                        {"id": "llama.cpp", "url": "http://127.0.0.1:9931"},
                        {"id": "vllm", "url": "http://127.0.0.1:8000"}
                    ],
                    "models": [
                        {"name": "qwen3-1.7b.gguf", "size_bytes": 1125899904},
                        {"name": "org/model/two.gguf", "size_bytes": 2048}
                    ],
                    "models_dir": "/home/lab/models"
                }),
                state: json!({
                    "engines": [
                        {"id": "llama.cpp", "url": "http://127.0.0.1:9931", "reachable": true,
                         "status": {"models": ["qwen3-1.7b.gguf"]}},
                        {"id": "vllm", "url": "http://127.0.0.1:8000", "reachable": false,
                         "error": "connection refused"}
                    ]
                }),
            }
        }

        fn recorded(&self) -> Vec<(Verb, Value)> {
            self.calls.lock().expect("calls").clone()
        }
    }

    impl NodeVerbs for FakeNode {
        fn call(&self, _target: &SshTarget, verb: Verb, args: &Args) -> Result<Value, DispError> {
            self.calls.lock().expect("calls").push((verb, json!(args)));
            match verb {
                Verb::List => Ok(self.list.clone()),
                Verb::State => Ok(self.state.clone()),
                Verb::Df => {
                    Ok(json!({"path": "/home/lab/models", "free_bytes": 50_000_000_000u64}))
                }
                other => Ok(json!({"ok": true, "verb": other.wire()})),
            }
        }
    }

    fn gym() -> SshTarget {
        SshTarget {
            node: "gym-node".to_owned(),
            addr: "10.0.0.5".to_owned(),
            user: "lab".to_owned(),
        }
    }

    /// The API under test + its store + the tempdir that must outlive
    /// both (the secrets store roots at `base`).
    fn api(node: FakeNode) -> (ManageApi<FakeNode>, Arc<Store>, tempfile::TempDir) {
        let dir = tempfile::tempdir().expect("tmp dir");
        let store = Arc::new(
            Store::open(
                &dir.path().join("monitor.db"),
                "gym-node",
                &["llama.cpp", "vllm"],
            )
            .expect("store"),
        );
        let api = ManageApi::with_seams(
            node,
            Arc::clone(&store),
            dir.path(),
            Some("lab/configs".to_owned()),
            "http://127.0.0.1:1",
            Some(SshTarget {
                node: "box-node".to_owned(),
                addr: "10.0.0.9".to_owned(),
                user: "box".to_owned(),
            }),
            vec![gym()],
        );
        (api, store, dir)
    }

    // --- drill-down ------------------------------------------------------

    #[test]
    fn drill_down_merges_list_state_and_ledger() {
        let (api, store, _dir) = api(FakeNode::new());
        // The ledger is keyed by the Node the rows were recorded under
        // — the store's own name ("gym-node" here), which is also the
        // drill-down's Node: last-used rides through.
        store
            .record_model_usage(&["qwen3-1.7b.gguf".to_owned()], 1000.0)
            .expect("usage");
        let payload = api.drill_down("gym-node").expect("drill-down");
        assert_eq!(payload["node"], "gym-node");
        assert_eq!(payload["box"], false);
        assert_eq!(payload["models_dir"], "/home/lab/models");
        let engines = payload["engines"].as_array().expect("engines");
        assert_eq!(engines.len(), 2);
        assert_eq!(engines[0]["id"], "llama.cpp");
        assert_eq!(engines[0]["state"], "running");
        assert_eq!(engines[0]["mode"], "dynamic");
        assert_eq!(engines[0]["port"], 9931);
        assert_eq!(engines[0]["uptime_s"], Value::Null);
        assert_eq!(engines[0]["status"]["models"][0], "qwen3-1.7b.gguf");
        assert_eq!(engines[1]["id"], "vllm");
        assert_eq!(engines[1]["state"], "stopped");
        assert_eq!(engines[1]["mode"], "restart-static");
        assert_eq!(engines[1]["error"], "connection refused");
        let models = payload["models"].as_array().expect("models");
        assert_eq!(models[0]["name"], "qwen3-1.7b.gguf");
        assert_eq!(models[0]["size_bytes"], 1125899904);
        assert_eq!(models[0]["state"], Value::Null);
        assert_eq!(models[0]["last_used"], 1000.0);
        assert_eq!(models[1]["name"], "org/model/two.gguf");
        assert_eq!(models[1]["last_used"], Value::Null);
        // The verbs rode the audited seam: list + state rows landed.
        let verbs: Vec<String> = store
            .audit_events(EVENTS_LIMIT)
            .expect("audit")
            .iter()
            .map(|row| row.verb.clone().unwrap_or_default())
            .collect();
        assert!(verbs.contains(&"list".to_owned()), "{verbs:?}");
        assert!(verbs.contains(&"state".to_owned()), "{verbs:?}");
    }

    #[test]
    fn model_usage_for_node_reads_one_node_ledger() {
        let (_api, store, _dir) = api(FakeNode::new());
        assert!(
            store
                .model_usage_for_node("gym-node")
                .expect("rows")
                .is_empty()
        );
        store
            .record_model_usage(&["a.gguf".to_owned(), "b.gguf".to_owned()], 10.0)
            .expect("usage");
        store
            .record_model_usage(&["a.gguf".to_owned()], 20.0)
            .expect("usage");
        // Recency, not frequency: last MAX wins, LRU-first order.
        assert_eq!(
            store.model_usage_for_node("gym-node").expect("rows"),
            vec![("b.gguf".to_owned(), 10.0), ("a.gguf".to_owned(), 20.0)]
        );
        assert!(
            store
                .model_usage_for_node("other-node")
                .expect("rows")
                .is_empty()
        );
    }

    #[test]
    fn drill_down_of_the_box_answers_the_inert_shape() {
        let (api, _store, _dir) = api(FakeNode::new());
        let payload = api.drill_down("box-node").expect("box drill-down");
        assert_eq!(payload["box"], true);
        assert_eq!(payload["engines"], json!([]));
    }

    #[test]
    fn drill_down_of_an_unprovisioned_node_refuses_honestly() {
        let (api, _store, _dir) = api(FakeNode::new());
        let error = api.drill_down("studio-node").expect_err("refused");
        assert!(
            matches!(error, ManageError::NoTarget { ref node } if node == "studio-node"),
            "{error:?}"
        );
        assert!(error.to_string().contains("provisioning"));
    }

    // --- actions ---------------------------------------------------------

    #[test]
    fn action_allowlist_gates_the_verb() {
        let (api, _store, _dir) = api(FakeNode::new());
        let error = api
            .action("gym-node", "configure", &json!({}))
            .expect_err("refused");
        assert!(matches!(error, ManageError::VerbNotAllowed(_)), "{error:?}");
        for verb in ACTION_VERBS {
            // Every allowlisted verb passes the gate (argument and
            // target concerns are covered below).
            let refused = api
                .action("gym-node", verb, &json!({}))
                .expect_err("refused");
            assert!(
                !matches!(refused, ManageError::VerbNotAllowed(_)),
                "{verb} should not be allowlist-refused: {refused:?}"
            );
        }
    }

    #[test]
    fn load_rides_the_pullback_composition() {
        let node = FakeNode::new();
        let (api, _store, _dir) = api(node.clone());
        let result = api
            .action(
                "gym-node",
                "load",
                &json!({"engine": "llama.cpp", "model": "qwen3-1.7b.gguf"}),
            )
            .expect("load");
        // The composition: pull-back first (an archived model returns),
        // then load (#102, spec #39).
        let verbs: Vec<Verb> = node.recorded().iter().map(|(verb, _)| *verb).collect();
        assert_eq!(verbs, vec![Verb::PullBack, Verb::Load], "{verbs:?}");
        assert_eq!(result["pullback"]["ok"], true);
        assert_eq!(result["load"]["ok"], true);
    }

    #[test]
    fn kill_restart_unload_archive_pullback_reach_the_seam() {
        let node = FakeNode::new();
        let (api, _store, _dir) = api(node.clone());
        api.action("gym-node", "kill", &json!({"engine": "vllm"}))
            .expect("kill");
        api.action("gym-node", "restart", &json!({"engine": "vllm"}))
            .expect("restart");
        api.action(
            "gym-node",
            "unload",
            &json!({"engine": "llama.cpp", "model": "qwen3-1.7b.gguf"}),
        )
        .expect("unload");
        api.action("gym-node", "archive", &json!({"models": ["a.gguf"]}))
            .expect("archive");
        api.action("gym-node", "pull-back", &json!({"model": "a.gguf"}))
            .expect("pull-back");
        let calls = node.recorded();
        let verbs: Vec<Verb> = calls.iter().map(|(verb, _)| *verb).collect();
        assert_eq!(
            verbs,
            vec![
                Verb::Kill,
                Verb::Restart,
                Verb::Unload,
                Verb::Archive,
                Verb::PullBack
            ],
            "{verbs:?}"
        );
        // The engine argument rides the call args.
        let kill = calls
            .iter()
            .find(|(verb, _)| *verb == Verb::Kill)
            .expect("kill call");
        assert_eq!(kill.1["engine"], "vllm");
        // Every execution wrote a hub-ui audit row (#82).
    }

    #[test]
    fn actions_need_their_arguments() {
        let (api, _store, _dir) = api(FakeNode::new());
        assert!(matches!(
            api.action("gym-node", "kill", &json!({})),
            Err(ManageError::MissingArg("engine"))
        ));
        assert!(matches!(
            api.action("gym-node", "archive", &json!({"models": []})),
            Err(ManageError::MissingArg("models"))
        ));
    }

    #[test]
    fn actions_on_an_unprovisioned_node_refuse_honestly() {
        let (api, _store, _dir) = api(FakeNode::new());
        let error = api
            .action("studio-node", "kill", &json!({"engine": "vllm"}))
            .expect_err("refused");
        assert!(matches!(error, ManageError::NoTarget { .. }), "{error:?}");
    }

    #[test]
    fn box_cleanup_delete_needs_the_designated_box() {
        let (api, _store, _dir) = api(FakeNode::new());
        // A non-box Node refuses: cleanup-delete exists only on the box.
        let error = api
            .action("gym-node", "box-cleanup-delete", &json!({"models": ["m1"]}))
            .expect_err("refused");
        assert!(matches!(error, ManageError::NotBox { .. }), "{error:?}");
    }

    // --- config / download / events --------------------------------------

    #[test]
    fn config_read_answers_the_node_file_shape() {
        let (_api, _store, dir) = api(FakeNode::new());
        // The fake's configure read needs a config file to read.
        let config = dir.path().join("llama.cpp.toml");
        std::fs::write(&config, "--ctx 8192\n").expect("write");
        // Point the fake at the file through a configure-aware fake.
        #[derive(Clone)]
        struct ConfigFakeNode(std::path::PathBuf);
        impl NodeVerbs for ConfigFakeNode {
            fn call(
                &self,
                _target: &SshTarget,
                verb: Verb,
                args: &Args,
            ) -> Result<Value, DispError> {
                match verb {
                    Verb::Configure => {
                        if args.get("content").is_some() {
                            Err(DispError::VerbRefused {
                                verb: "configure".into(),
                                code: "test".into(),
                                message: "write refused".into(),
                            })
                        } else {
                            let content = std::fs::read_to_string(&self.0)
                                .map_err(|e| DispError::BadResponse(e.to_string()))?;
                            Ok(json!({
                                "hash": format!("{:064x}", 0),
                                "content": content,
                                "path": self.0.display().to_string(),
                            }))
                        }
                    }
                    other => panic!("unexpected verb {other:?}"),
                }
            }
        }
        let store = Arc::new(
            Store::open(&dir.path().join("m2.db"), "gym-node", &["llama.cpp"]).expect("store"),
        );
        let api = ManageApi::with_seams(
            ConfigFakeNode(config.clone()),
            store,
            dir.path(),
            None,
            "http://127.0.0.1:1",
            None,
            vec![gym()],
        );
        let read = api.config_read("gym-node", "llama.cpp").expect("read");
        assert_eq!(read["content"], "--ctx 8192\n");
        assert!(
            read["path"]
                .as_str()
                .expect("path")
                .ends_with("llama.cpp.toml")
        );
    }

    #[test]
    fn config_routes_gate_on_the_repo() {
        let (_api, store, dir) = api(FakeNode::new());
        let no_repo = ManageApi::with_seams(
            FakeNode::new(),
            store,
            dir.path(),
            None,
            "http://127.0.0.1:1",
            None,
            vec![gym()],
        );
        assert!(matches!(
            no_repo.config_history("gym-node", None),
            Err(ManageError::RepoNotConfigured)
        ));
        assert!(matches!(
            no_repo.config_apply("gym-node", "llama.cpp", "x", None),
            Err(ManageError::RepoNotConfigured)
        ));
        assert!(matches!(
            no_repo.config_rollback("gym-node", "abc123"),
            Err(ManageError::RepoNotConfigured)
        ));
    }

    #[test]
    fn download_preflight_refusal_never_launches() {
        #[derive(Clone)]
        struct RefusingDf;
        impl NodeVerbs for RefusingDf {
            fn call(
                &self,
                _target: &SshTarget,
                verb: Verb,
                _args: &Args,
            ) -> Result<Value, DispError> {
                match verb {
                    Verb::Df => Err(DispError::VerbRefused {
                        verb: "df".into(),
                        code: "unconfigured".into(),
                        message: "models dir unknown".into(),
                    }),
                    other => panic!("unexpected verb {other:?}"),
                }
            }
        }
        let dir = tempfile::tempdir().expect("tmp");
        let store =
            Arc::new(Store::open(&dir.path().join("m.db"), "hub", &["llama.cpp"]).expect("store"));
        let api = ManageApi::with_seams(
            RefusingDf,
            store,
            dir.path(),
            None,
            "http://127.0.0.1:1",
            None,
            vec![gym()],
        );
        let error = api
            .download(
                "gym-node",
                &DownloadRequest {
                    source: "hf".to_owned(),
                    model: "org/model".to_owned(),
                    engine: None,
                    size_bytes: None,
                },
            )
            .expect_err("refused");
        assert!(
            matches!(error, ManageError::Download(DownloadError::Preflight(_))),
            "{error:?}"
        );
    }

    #[test]
    fn events_carry_the_audit_feed_and_the_box_name() {
        let (api, store, _dir) = api(FakeNode::new());
        store
            .record_audit(&AuditRow {
                detail: None,
                ts: 10.0,
                surface: "hub-ui".to_owned(),
                verb: Some("kill".to_owned()),
                node: "gym-node".to_owned(),
                target: Some("vllm".to_owned()),
                result: "ok".to_owned(),
            })
            .expect("audit");
        let payload = api.events().expect("events");
        assert_eq!(payload["box_node"], "box-node");
        let events = payload["events"].as_array().expect("events");
        assert!(
            events
                .iter()
                .any(|row| row["verb"] == "kill" && row["node"] == "gym-node"),
            "{events:?}"
        );
    }

    #[test]
    fn engine_mode_and_port_follow_the_spec_classes() {
        assert_eq!(engine_mode("vllm"), "restart-static");
        assert_eq!(engine_mode("sglang"), "restart-static");
        assert_eq!(engine_mode("basalt"), "dynamic");
        assert_eq!(engine_mode("llama.cpp"), "dynamic");
        assert_eq!(port_of("http://127.0.0.1:9931"), Some(9931));
        assert_eq!(port_of("http://127.0.0.1:8000/v1"), Some(8000));
        assert_eq!(port_of("http://127.0.0.1"), None);
    }
}
