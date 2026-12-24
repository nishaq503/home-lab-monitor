//! Runtime configuration: one loader shared by desktop app and headless
//! CLI (ADR-0003; `[[engines]]` per the ADR-0005 amendment, spec #57).
//!
//! `config.toml` in per-platform config dir is source of truth; CLI flags
//! override file, file overrides defaults. Every key mirrors a CLI flag
//! (kebab-case of key, with Python-era parity names `tick_s` → `--tick`
//! and `db_path` → `--db`):
//!
//! | key | flag | default |
//! |-----|------|---------|
//! | `node_name` | `--node-name` | machine hostname |
//! | `tick_s` | `--tick` | `1.0` |
//! | `db_path` | `--db` | per-platform data dir + `monitor.db` |
//! | `port` | `--port` | `8090` |
//! | `host` | `--host` | `127.0.0.1` |
//! | `cors_origin` | `--cors-origin` | unset (opt-in) |
//! | `http_timeout_s` | `--http-timeout` | `3.0` |
//! | `hub_url` | `--hub-url` | unset (Node-push inert) |
//! | `hub_token` | `--hub-token` | unset |
//! | `flush_interval_s` | — | `30.0` |
//! | `failover_after_s` | — | `300.0` |
//! | `failover_buffer_ticks` | — | `1000` |
//!
//! Engines are declared as an `[[engines]]` array of tables — `id`
//! validated against [`crate::collector::ENGINES`], per-entry `url`, no
//! duplicate ids:
//!
//! ```toml
//! [[engines]]
//! id = "basalt"
//! url = "http://127.0.0.1:8080"
//! ```
//!
//! The legacy `engine` (`--engine`) / `basalt_url` (`--basalt-url`) keys
//! still load, translated to a single entry with a warning; the flags
//! stay shorthand for a sole entry (overriding the first entry). An
//! unknown engine id, duplicate entry, or empty url in `[[engines]]` is a
//! hard error — the run is refused; invalid legacy/flag values still
//! degrade per ADR-0003.
//!
//! The `[storage_box]` section (spec #57 §Hub, #93) carries the Storage
//! box designation in one shape for both roles: the box side
//! (`receive = true` + `dir`) runs the same binary receiving-enabled —
//! a storage-only Node (`engines = []`) is legitimate — and the hub
//! side (`node`/`addr`/`user`/`dir` + `keep`/`interval_s`) pushes
//! consistent `VACUUM INTO` snapshots to the designated box over SFTP.
//! `url` is the box's data-path HTTP listener: Nodes failover-push to
//! it past `failover_after_s` and a revived Hub gap-pulls it (#100).
//! A half-designated push section refuses.
//!
//! The `[delivery]` section (#95) carries alert delivery: `webhook_url`
//! / `ntfy_url` (JSON POST endpoints), the quiet-hours window
//! (`quiet_start` / `quiet_end`, "HH:MM" local), and `deadman_interval_s`
//! (default 60). Maintenance mode is a tray toggle — no config key.
//!
//! Deliberately **no `autostart` key**: OS autostart plugin's state is truth
//! (ADR-0003). Bad values degrade — key falls back to default, warning returned
//! for entry point to log — instead of bricking startup. Non-loopback `host`
//! honored but raises persistent warning signal
//! ([`Resolution::non_loopback_host`]) for tray tooltip + settings banner.

use std::net::{Ipv4Addr, Ipv6Addr};
use std::path::{Path, PathBuf};

use crate::collector::ENGINES;
use crate::delivery::{DEFAULT_DEADMAN_INTERVAL_S, DeliveryConfig, QuietHours};
use crate::rules::{AlertsConfig, RULES, RuleConfig, RuleSpec};
use std::collections::BTreeMap;

/// Default Basalt base URL.
pub const DEFAULT_BASALT_URL: &str = "http://127.0.0.1:8080";
/// Default seconds between Basalt polls.
pub const DEFAULT_TICK_S: f64 = 1.0;
/// Floor for `tick_s`: polling faster than this is never useful.
pub const MIN_TICK_S: f64 = 0.2;
/// Default dashboard port.
pub const DEFAULT_PORT: u16 = 8090;
/// Default dashboard bind address: loopback — the no-Basic posture
/// (ADR-0003); an exposed bind demands HTTP Basic (#92).
pub const DEFAULT_HOST: &str = "127.0.0.1";
/// Default per-request HTTP timeout toward Basalt, in seconds.
pub const DEFAULT_HTTP_TIMEOUT_S: f64 = 3.0;
/// Default engine id when no Engine is declared.
pub const DEFAULT_ENGINE: &str = "basalt";
/// Default Node-push flush interval in seconds (ADR-0005): the outage
/// cadence and the Hub's no-presence directive value.
pub const DEFAULT_FLUSH_INTERVAL_S: f64 = 30.0;

/// Outage duration past which a Node failover-pushes to the Storage box
/// (#100, ADR-0005): short blips stay absorbed by the bounded replay
/// buffer instead.
pub const DEFAULT_FAILOVER_AFTER_S: f64 = 300.0;
/// Bound on the Hub replay backlog per Engine (#100): the newest ticks
/// ride a flush; a longer blip's overflow drops from the replay (the
/// local store keeps every tick).
pub const DEFAULT_FAILOVER_BUFFER_TICKS: usize = 1000;
/// Default harness binary for the Bridge: `omp` on PATH (pin per Node
/// with `agent.omp_bin`, #52 §6).
pub const DEFAULT_OMP_BIN: &str = "omp";

/// Snapshots kept on the Storage box (spec #57 §Hub: "keep last N").
pub const DEFAULT_BOX_KEEP: usize = 24;
/// Storage-box snapshot push cadence in seconds.
pub const DEFAULT_BOX_INTERVAL_S: f64 = 3600.0;
/// Default archive bound (#102, spec #57 Family 6): 85% of disk used —
/// the pct bound is the default of the exactly-one pair the user enables.
pub const DEFAULT_ARCHIVE_BOUND_PCT: f64 = 85.0;
/// Default idle-timeout spin-down window (#107, spec #57 Family 7):
/// ~4 h without activity spins a served session down (session saved).
pub const DEFAULT_IDLE_TIMEOUT_S: f64 = 4.0 * 60.0 * 60.0;
/// Default Spin-up proposal expiry (#107): 1 hour, configurable.
pub const DEFAULT_PROPOSAL_TTL_S: f64 = 60.0 * 60.0;
/// One declared Engine: registry-validated id plus its base URL.
#[derive(Debug, Clone, PartialEq)]
pub struct EngineEntry {
    /// Engine id, lowercased, member of [`crate::collector::ENGINES`].
    pub id: String,
    /// Engine base URL, no trailing slash.
    pub url: String,
}

/// Engine entry as entered through the shell UI (ticket #67): raw id +
/// url, validated by [`validate_engines`] into an [`EngineEntry`].
#[derive(Debug, Clone, PartialEq, serde::Deserialize)]
pub struct EngineInput {
    /// Engine id as picked in the UI (registry vocabulary).
    pub id: String,
    /// Engine base URL as typed.
    pub url: String,
}

/// Agent-control gate + harness pin (`[agent]`, ADR-0009). Inert by
/// default: a Node runs the Bridge only with `enabled = true`, and only
/// headless — the Bridge rides `--headless`.
#[derive(Debug, Clone, PartialEq)]
pub struct AgentConfig {
    /// `agent.enabled` — run the Node-side Bridge.
    pub enabled: bool,
    /// `agent.omp_bin` — harness binary, pinned per Node (#52 §6).
    pub omp_bin: String,
    /// `agent.slack_user_id` — the reply-auth pin: the one Slack user
    /// id whose inbound messages and reactions the Bridge accepts
    /// (#103, spec #57 Family 7 §Safety & auth). Not a secret — the
    /// bot token stays in the 0600 store. Unset: every inbound is
    /// rejected (fail-closed).
    pub slack_user_id: Option<String>,
    /// `agent.slack_team_id` — the pin's team half: an inbound naming
    /// a different team is rejected. Unset: the team dimension is
    /// unconstrained (a warned misconfiguration).
    pub slack_team_id: Option<String>,
    /// `agent.hooks_spool` — the hooks spool JSONL path for
    /// observe-only TUI-run sessions (#105): a pending question or
    /// `blocked: true` line soft-pings `#alerts`. Unset: TUI sessions
    /// stay unobserved (the Bridge cannot attach RPC to them anyway).
    pub hooks_spool: Option<PathBuf>,
    /// `agent.home_repo` — the home-repo orchestrator: the fleet
    /// manager (#107, spec #57 Family 7). Auto-start, exempt from the
    /// idle timeout; a post in an unserved repo's channel wakes it.
    /// Unset: unserved-repo posts spool only (no wake path).
    pub home_repo: Option<String>,
    /// `agent.idle_timeout_s` — the idle-timeout spin-down window
    /// (#107): a served session with no activity for this long is
    /// spun down (session saved; the next post `--resume`s it). The
    /// fleet manager is exempt. Default ~4 h.
    pub idle_timeout_s: f64,
    /// `agent.proposal_ttl_s` — a Spin-up proposal (#107) expires
    /// unacted after this long, with an expiry note. Default 1 h.
    pub proposal_ttl_s: f64,
}

/// One declared Repo (`[[repos]]`): the Bridge spawns or resumes its
/// Orchestrator session from it.
#[derive(Debug, Clone, PartialEq)]
pub struct RepoDecl {
    /// Repo name — unique, a safe single path component (it suffixes the
    /// repo's chat channel, #73).
    pub name: String,
    /// Submodule path under the umbrella home-repo; the session's cwd.
    pub path: PathBuf,
    /// Spawn fresh at app start when no session id is persisted yet.
    pub auto_start: bool,
    /// `model` — the default model a `#fleet` spin-up names for this
    /// repo when the command leaves it unnamed (#107).
    pub model: Option<String>,
    /// `engine` — the default Engine a spin-up names, like `model`.
    pub engine: Option<String>,
}

/// Resolved runtime configuration: every schema key with valid value.
#[derive(Debug, Clone, PartialEq)]
pub struct Config {
    /// Declared Engines — never empty, unique registry-validated ids, in
    /// file order. A single-Engine config (the common case) carries one
    /// entry; the collector fan-out per entry lands with #85–88.
    pub engines: Vec<EngineEntry>,
    /// Stable identifier of this Node; defaults to machine hostname.
    pub node_name: String,
    /// Seconds between polls, clamped to ≥ [`MIN_TICK_S`].
    pub tick_s: f64,
    /// SQLite database path.
    pub db_path: PathBuf,
    /// Dashboard bind port.
    pub port: u16,
    /// Dashboard bind address.
    pub host: String,
    /// Opt-in CORS origin for six-route API; `None` disables CORS.
    pub cors_origin: Option<String>,
    /// Per-request HTTP timeout toward an Engine, in seconds.
    pub http_timeout_s: f64,
    /// Hub ingest base URL (`hub_url` / `--hub-url`); `None` disables
    /// the Node-push client — inert by default (ADR-0005).
    pub hub_url: Option<String>,
    /// Per-Node ingest token presented as `Authorization: Bearer`
    /// (`hub_token` / `--hub-token`); #91's pairing mints it.
    pub hub_token: Option<String>,
    /// Default Node-push flush interval in seconds: the outage cadence
    /// and the Hub's no-presence directive.
    pub flush_interval_s: f64,
    /// Outage duration past which flushes fail over to the Storage box
    /// (#100); blips below it stay absorbed by the bounded replay.
    pub failover_after_s: f64,
    /// Bound on the Hub replay backlog per Engine (#100).
    pub failover_buffer_ticks: usize,
    /// Agent-control gate (`[agent]`); inert by default.
    pub agent: AgentConfig,
    /// Declared repos (`[[repos]]`), in file order; may be empty.
    pub repos: Vec<RepoDecl>,
    /// Resolved alert-rule config (`[alerts.<rule>]`): the 11-signal
    /// registry at its defaults when no section is present.
    pub alerts: AlertsConfig,
    /// Resolved delivery config (`[delivery]`, #95): endpoints, quiet
    /// hours, dead-man cadence; inert by default.
    pub delivery: DeliveryConfig,
    /// Storage box designation (`[storage_box]`); inert by default.
    pub storage_box: StorageBoxConfig,
    /// Archive config (`[archive]`, #102): the Node-side automatic
    /// archive bound + box designation; inert by default.
    pub archive: ArchiveConfig,
    /// Config-history repo (`[config_history] repo`, #106): the
    /// fleet-wide GitHub repo (owner/repo) every config change commits
    /// to (#80); `None` leaves the config-history surface refusing
    /// honestly until the operator sets it.
    pub config_history_repo: Option<String>,
}

/// Storage box designation (spec #57 §Hub, ADR-0005): one
/// `[storage_box]` section, two roles. The box side (`receive = true`)
/// runs the same binary receiving-enabled — snapshots land as SFTP
/// file placement: no remote command, no Dispatcher — and a
/// storage-only Node is legitimate. The hub side
/// (`node`/`addr`/`user`/`dir`) pushes consistent `VACUUM INTO`
/// snapshots to the designated box, keeping the last `keep`. `url` is
/// the box's data-path HTTP listener — the Nodes' failover-push target
/// and the Hub's gap-pull source (#100). Inert by default.
#[derive(Debug, Clone, PartialEq)]
pub struct StorageBoxConfig {
    /// `storage_box.receive` — receiving enabled on this Node.
    pub receive: bool,
    /// `storage_box.dir` — the snapshot directory: the box's local
    /// receive directory when receiving; the remote directory on the
    /// box (relative to the SSH user's home, or absolute) when pushing.
    pub dir: Option<String>,
    /// `storage_box.node` — the designated box Node's name: its ssh key
    /// and pinned host keys come from the #64 stores.
    pub node: Option<String>,
    /// `storage_box.addr` — the box's reachable address (tailnet name,
    /// hostname, or IP literal).
    pub addr: Option<String>,
    /// `storage_box.user` — the dedicated ssh user on the box.
    pub user: Option<String>,
    /// `storage_box.keep` — snapshots kept on the box.
    pub keep: usize,
    /// `storage_box.interval_s` — push cadence in seconds.
    pub interval_s: f64,
    /// `storage_box.url` — the box's data-path HTTP listener base URL:
    /// the Nodes' failover-push target and the Hub's gap-pull source
    /// (#100); `None` keeps both inert.
    pub url: Option<String>,
    /// `storage_box.archive_dir` — box-side: the directory archived
    /// models land in (the archive-receive endpoint and box-cleanup
    /// delete resolve under it); default `~/archive`. The hub-side
    /// roles ignore it.
    pub archive_dir: Option<String>,
}

/// Which of the two archive bounds is active (#102, spec #57 Family 6):
/// the user enables EXACTLY ONE — percent of disk used or GB of disk
/// used. The default is [`DEFAULT_ARCHIVE_BOUND_PCT`].
#[derive(Debug, Clone, PartialEq)]
pub enum ArchiveBound {
    /// Percent of the filesystem used (the crossing point).
    Pct(f64),
    /// GB (decimal, 1e9 bytes) of the filesystem used.
    Gb(u64),
}

/// Archive configuration (`[archive]`, #102): the Node-side automatic
/// archive bound + the Node-side storage-box designation the archive
/// loop pushes to. Inert by default: the bound exists (85% pct) but the
/// loop stays inert until a box is fully designated AND the box key +
/// pinned host keys are provisioned on this Node.
#[derive(Debug, Clone, PartialEq)]
pub struct ArchiveConfig {
    /// The one enabled bound (exactly one — config refuses a pair).
    pub bound: ArchiveBound,
    /// `archive.box_node` — the storage box's Node name.
    pub box_node: Option<String>,
    /// `archive.box_addr` — the box's reachable address.
    pub box_addr: Option<String>,
    /// `archive.box_user` — the dedicated ssh user on the box.
    pub box_user: Option<String>,
}

impl ArchiveConfig {
    /// The designated box as an ssh target; `None` when the designation
    /// is absent (the loop stays inert — "only when a Storage box is
    /// configured", spec #57). Partial designations never resolve: the
    /// config boundary refuses them.
    pub fn box_target(&self) -> Option<crate::ssh::SshTarget> {
        Some(crate::ssh::SshTarget {
            node: self.box_node.clone()?,
            addr: self.box_addr.clone()?,
            user: self.box_user.clone()?,
        })
    }
}

/// CLI flags overriding config file; every field mirrors [`Config`] key
/// (see module table for flag names). Typed fields parsed at CLI boundary,
/// so only string flags can carry invalid value.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Flags {
    /// `--basalt-url`
    pub basalt_url: Option<String>,
    /// `--node-name`
    pub node_name: Option<String>,
    /// `--tick`
    pub tick_s: Option<f64>,
    /// `--db`
    pub db_path: Option<String>,
    /// `--port`
    pub port: Option<u16>,
    /// `--host`
    pub host: Option<String>,
    /// `--cors-origin`
    pub cors_origin: Option<String>,
    /// `--http-timeout`
    pub http_timeout_s: Option<f64>,
    /// `--hub-url`
    pub hub_url: Option<String>,
    /// `--hub-token`
    pub hub_token: Option<String>,
    /// `--engine`
    pub engine: Option<String>,
}

/// Platform-dependent defaults caller supplies: data-dir DB path and
/// hostname-derived node name. Other defaults are constants.
#[derive(Debug, Clone, PartialEq)]
pub struct Defaults {
    /// Default `db_path`: per-platform data dir plus `monitor.db`.
    pub db_path: PathBuf,
    /// Default `node_name`: machine hostname.
    pub node_name: String,
}

/// Resolved configuration plus what entry point must act on:
/// [`Resolution::warnings`] logged at startup,
/// [`Resolution::non_loopback_host`] persistent warning signal for tray
/// tooltip + settings banner.
#[derive(Debug, Clone, PartialEq)]
pub struct Resolution {
    /// Resolved configuration.
    pub config: Config,
    /// One human-readable line per degradation or exposure, for logging.
    pub warnings: Vec<String>,
    /// True when `host` not loopback: the bind is exposed and the
    /// dashboard demands HTTP Basic (#92).
    pub non_loopback_host: bool,
}

/// Resolve configuration: TOML contents (as read from platform config dir)
/// over [`Flags`] over defaults, collecting warning for every value that
/// degrades. Pure — no OS, GUI, or file access.
///
/// # Errors
///
/// A human-readable reason for refusing the config: an `[[engines]]` entry
/// with an unknown id, duplicate id, or empty url, an empty engines
/// array, or a `[[repos]]` entry with an unsafe/duplicate name or an
/// empty/missing path, or a malformed `[storage_box]` section.
/// Degrading values never error — they warn
/// (ADR-0003).
///
/// # Examples
///
/// ```
/// use home_lab_monitor::config::{resolve, Defaults, Flags};
/// let defaults = Defaults {
///     db_path: "/tmp/monitor.db".into(),
///     node_name: "node-1".into(),
/// };
/// let r = resolve(Some("tick_s = 0.05"), &Flags::default(), &defaults)
///     .expect("a degrading value, not a refusal");
/// assert_eq!(r.config.tick_s, 0.2); // below the floor: clamped
/// assert!(!r.warnings.is_empty());
/// ```
pub fn resolve(
    toml: Option<&str>,
    flags: &Flags,
    defaults: &Defaults,
) -> Result<Resolution, String> {
    let mut warnings = Vec::new();
    let file = match toml {
        None => FileConfig::default(),
        Some(text) => match toml::from_str::<FileConfig>(text) {
            Ok(f) => f,
            Err(e) => {
                warnings.push(format!("config.toml ignored ({e}); using defaults"));
                FileConfig::default()
            }
        },
    };
    // Storage box (#93): resolved before engines — receiving enabled
    // admits the storage-only `engines = []` shape.
    let storage_box = resolve_storage_box(file.storage_box.as_ref(), &mut warnings)?;
    // Archive (#102): the Node-side bound + box designation.
    let archive = resolve_archive(file.archive.as_ref(), &mut warnings)?;
    // Config history (#80/#106): the fleet-wide repo the management
    // surface commits config changes to.
    let config_history_repo = file
        .config_history
        .as_ref()
        .and_then(|s| s.repo.as_deref())
        .map(str::trim)
        .filter(|repo| !repo.is_empty())
        .map(|repo| {
            if !repo.contains('/') {
                warnings.push(format!(
                    "config_history.repo {repo:?} is not owner/repo shaped; the GitHub API will refuse the commits"
                ));
            }
            repo.to_owned()
        });
    let legacy_keys = file.engine.is_some() || file.basalt_url.is_some();
    let mut engines = match file.engines.as_deref() {
        // A storage-only Node is legitimate (spec #57 §Hub Node
        // redefinition): receiving enabled admits the empty array.
        Some([]) if storage_box.receive => Vec::new(),
        Some([]) => {
            return Err("engines: empty array; declare at least one [[engines]] entry".to_owned());
        }
        Some(entries) => {
            if legacy_keys {
                warnings.push(
                    "config.toml declares both [[engines]] and legacy engine/basalt_url keys; \
                     legacy keys ignored"
                        .to_owned(),
                );
            }
            let pairs: Vec<(&str, &str)> = entries
                .iter()
                .map(|e| (e.id.as_str(), e.url.as_str()))
                .collect();
            validate_engine_pairs(&pairs)?
        }
        None => {
            if legacy_keys {
                warnings.push(
                    "config.toml uses legacy engine/basalt_url keys; translated to a single \
                     [[engines]] entry"
                        .to_owned(),
                );
            }
            let id = normalize_engine(
                &str_key(
                    None,
                    file.engine.as_deref(),
                    DEFAULT_ENGINE,
                    "engine",
                    &mut warnings,
                ),
                &mut warnings,
            );
            let url = str_key(
                None,
                file.basalt_url.as_deref(),
                DEFAULT_BASALT_URL,
                "basalt_url",
                &mut warnings,
            );
            vec![EngineEntry {
                id,
                url: url.trim_end_matches('/').to_owned(),
            }]
        }
    };
    // CLI flags stay shorthand for a sole entry (ticket #60): they override
    // the first entry; an invalid flag value degrades to the default, not
    // the file's (ADR-0003).
    if flags.engine.is_some() && !engines.is_empty() {
        engines[0].id = normalize_engine(
            &str_key(
                flags.engine.as_deref(),
                None,
                DEFAULT_ENGINE,
                "engine",
                &mut warnings,
            ),
            &mut warnings,
        );
    }
    if flags.basalt_url.is_some() && !engines.is_empty() {
        engines[0].url = str_key(
            flags.basalt_url.as_deref(),
            None,
            DEFAULT_BASALT_URL,
            "basalt_url",
            &mut warnings,
        )
        .trim_end_matches('/')
        .to_owned();
    }
    refuse_duplicate_engines(&engines)?;
    let agent = match file.agent.as_ref() {
        Some(section) => AgentConfig {
            enabled: section.enabled.unwrap_or(false),
            omp_bin: str_key(
                None,
                section.omp_bin.as_deref(),
                DEFAULT_OMP_BIN,
                "omp_bin",
                &mut warnings,
            ),
            slack_user_id: non_empty_opt(
                section.slack_user_id.as_deref(),
                "slack_user_id",
                "unset",
                &mut warnings,
            ),
            slack_team_id: non_empty_opt(
                section.slack_team_id.as_deref(),
                "slack_team_id",
                "unset",
                &mut warnings,
            ),
            hooks_spool: section
                .hooks_spool
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(PathBuf::from),
            home_repo: non_empty_opt(
                section.home_repo.as_deref(),
                "home_repo",
                "unset",
                &mut warnings,
            ),
            idle_timeout_s: float_key(
                None,
                section.idle_timeout_s,
                DEFAULT_IDLE_TIMEOUT_S,
                "idle_timeout_s",
                positive_secs,
                &mut warnings,
            ),
            proposal_ttl_s: float_key(
                None,
                section.proposal_ttl_s,
                DEFAULT_PROPOSAL_TTL_S,
                "proposal_ttl_s",
                positive_secs,
                &mut warnings,
            ),
        },
        None => AgentConfig {
            enabled: false,
            omp_bin: DEFAULT_OMP_BIN.to_owned(),
            slack_user_id: None,
            slack_team_id: None,
            hooks_spool: None,
            home_repo: None,
            idle_timeout_s: DEFAULT_IDLE_TIMEOUT_S,
            proposal_ttl_s: DEFAULT_PROPOSAL_TTL_S,
        },
    };
    if agent.enabled {
        // Reply auth is fail-closed (#103): an unset user pin rejects
        // every inbound; an unset team pin leaves that dimension open.
        if agent.slack_user_id.is_none() {
            warnings.push(
                "agent enabled without agent.slack_user_id; every inbound message and reaction is rejected until the pin is set (#103)".to_owned(),
            );
        } else if agent.slack_team_id.is_none() {
            warnings.push(
                "agent reply-auth pin lacks agent.slack_team_id; any team's sender id is accepted (#103)".to_owned(),
            );
        }
    }
    let repos = match file.repos.as_deref() {
        Some(entries) => validate_repo_entries(entries)?,
        None => Vec::new(),
    };
    if agent.enabled {
        // The fleet manager (#107) must name a declared repo; an
        // undeclared one leaves the wake path inert (a warning, not a
        // hard error — monitoring stands, the agent plane degrades).
        if let Some(home) = agent.home_repo.as_deref() {
            match repos.iter().find(|r| r.name == home) {
                None => warnings.push(format!(
                    "agent.home_repo \"{home}\" does not name a declared repo; the fleet-manager wake path is inert (#107)"
                )),
                Some(decl) if !decl.auto_start => warnings.push(format!(
                    "agent.home_repo \"{home}\" is not auto-start; the fleet manager may be down when an unserved repo needs it (#107)"
                )),
                Some(_) => {}
            }
        }
    }
    let alerts = resolve_alerts(file.alerts.as_ref(), &mut warnings)?;
    let delivery = resolve_delivery(file.delivery.as_ref(), &mut warnings);
    let tick_s = float_key(
        flags.tick_s,
        file.tick_s,
        DEFAULT_TICK_S,
        "tick_s",
        |t| {
            if t.is_finite() {
                None
            } else {
                Some("not a finite number")
            }
        },
        &mut warnings,
    );
    let tick_s = if tick_s < MIN_TICK_S {
        warnings.push(format!(
            "tick_s: {tick_s} below minimum {MIN_TICK_S}; using {MIN_TICK_S}"
        ));
        MIN_TICK_S
    } else {
        tick_s
    };
    let host = str_key(
        flags.host.as_deref(),
        file.host.as_deref(),
        DEFAULT_HOST,
        "host",
        &mut warnings,
    );
    let non_loopback_host = !is_loopback(&host);
    if non_loopback_host {
        warnings.push(format!(
            "host {host} is not loopback; the dashboard is exposed on the network and requires HTTP Basic (#92)"
        ));
    }
    let hub_url = non_empty_opt(
        flags.hub_url.as_deref().or(file.hub_url.as_deref()),
        "hub_url",
        "(unset)",
        &mut warnings,
    );
    let hub_token = non_empty_opt(
        flags.hub_token.as_deref().or(file.hub_token.as_deref()),
        "hub_token",
        "(unset)",
        &mut warnings,
    );
    // A flag-passed token rides argv: readable from /proc/<pid>/cmdline
    // by every local reader. The config file is the quieter home — the
    // spec's paste-into-config posture (#91/#83; ADR-0007's recorded
    // exception).
    if flags
        .hub_token
        .as_deref()
        .is_some_and(|t| !t.trim().is_empty())
    {
        warnings.push(
            "hub_token was passed via --hub-token: the value is readable from the process \
             cmdline (/proc/<pid>/cmdline); prefer the config file (ADR-0007)"
                .to_owned(),
        );
    }
    if hub_token.is_some() && hub_url.is_none() {
        warnings.push("hub_token is set without hub_url; Node-push ingest is inert".to_owned());
    }
    if hub_url.is_some() && hub_token.is_none() {
        warnings.push(
            "hub_url is set without hub_token; the Hub will refuse unpaired ingest (#91)"
                .to_owned(),
        );
    }
    let flush_interval_s = float_key(
        None,
        file.flush_interval_s,
        DEFAULT_FLUSH_INTERVAL_S,
        "flush_interval_s",
        |t| {
            if t.is_finite() && t > 0.0 {
                None
            } else {
                Some("must be positive and finite")
            }
        },
        &mut warnings,
    );
    let failover_after_s = float_key(
        None,
        file.failover_after_s,
        DEFAULT_FAILOVER_AFTER_S,
        "failover_after_s",
        |t| {
            if t.is_finite() && t > 0.0 {
                None
            } else {
                Some("must be positive and finite")
            }
        },
        &mut warnings,
    );
    let failover_buffer_ticks = match file.failover_buffer_ticks {
        Some(0) => {
            warnings.push(format!(
                "failover_buffer_ticks: 0 would drop the whole replay backlog; \
                 using default {DEFAULT_FAILOVER_BUFFER_TICKS}"
            ));
            DEFAULT_FAILOVER_BUFFER_TICKS
        }
        Some(n) => n,
        None => DEFAULT_FAILOVER_BUFFER_TICKS,
    };
    Ok(Resolution {
        config: Config {
            engines,
            node_name: str_key(
                flags.node_name.as_deref(),
                file.node_name.as_deref(),
                &defaults.node_name,
                "node_name",
                &mut warnings,
            ),
            tick_s,
            db_path: path_key(
                flags.db_path.as_deref(),
                file.db_path.as_deref(),
                &defaults.db_path,
                "db_path",
                &mut warnings,
            ),
            port: flags.port.or(file.port).unwrap_or(DEFAULT_PORT),
            host,
            cors_origin: non_empty_opt(
                flags.cors_origin.as_deref().or(file.cors_origin.as_deref()),
                "cors_origin",
                "(unset)",
                &mut warnings,
            ),
            http_timeout_s: float_key(
                flags.http_timeout_s,
                file.http_timeout_s,
                DEFAULT_HTTP_TIMEOUT_S,
                "http_timeout_s",
                |t| {
                    if t.is_finite() && t > 0.0 {
                        None
                    } else {
                        Some("must be positive and finite")
                    }
                },
                &mut warnings,
            ),
            hub_url,
            hub_token,
            flush_interval_s,
            failover_after_s,
            failover_buffer_ticks,
            agent,
            repos,
            alerts,
            delivery,
            storage_box,
            archive,
            config_history_repo,
        },
        warnings,
        non_loopback_host,
    })
}

/// Resolve the `[storage_box]` section (spec #57 §Hub, #93): the box-side
/// receiving gate and the hub-side snapshot-push target. Boundary-strict:
/// a half-designated push section would silently disable backups, and the
/// push fields ride an ssh target and sftp batch lines, so their charsets
/// are whitelisted here (the pusher re-checks at spawn time).
fn resolve_storage_box(
    section: Option<&StorageBoxFileSection>,
    warnings: &mut Vec<String>,
) -> Result<StorageBoxConfig, String> {
    let (receive, dir, node, addr, user, keep, url, archive_dir) = match section {
        Some(s) => (
            s.receive.unwrap_or(false),
            s.dir.clone(),
            s.node.clone(),
            s.addr.clone(),
            s.user.clone(),
            s.keep,
            s.url.clone(),
            s.archive_dir.clone(),
        ),
        None => (false, None, None, None, None, None, None, None),
    };
    if let Some(dir) = &dir {
        // The dir rides sftp batch lines (space-separated, no quoting)
        // and the ssh target text: control characters, whitespace, glob
        // characters, and a leading `-` can never ride it.
        let bad = dir.is_empty()
            || dir
                .chars()
                .any(|c| c.is_control() || c.is_whitespace() || matches!(c, '*' | '?' | '['))
            || dir.starts_with('-');
        if bad {
            return Err(
                "storage_box.dir: expected a non-empty path without control \
                 characters, whitespace, glob characters, or a leading `-`"
                    .to_owned(),
            );
        }
    }

    if let Some(archive_dir) = &archive_dir {
        // The archive dir resolves the box-side landing path: the same
        // charset discipline as `dir` (no control characters, whitespace,
        // glob characters, or a leading `-`).
        let bad = archive_dir.is_empty()
            || archive_dir
                .chars()
                .any(|c| c.is_control() || c.is_whitespace() || matches!(c, '*' | '?' | '['))
            || archive_dir.starts_with('-');
        if bad {
            return Err(
                "storage_box.archive_dir: expected a non-empty path without control \
                 characters, whitespace, glob characters, or a leading `-`"
                    .to_owned(),
            );
        }
    }

    // The data-path URL (#100): the same non-empty discipline as hub_url.
    let url = non_empty_opt(url.as_deref(), "storage_box.url", "(unset)", warnings);
    // Box side: receiving enabled requires the receive directory.
    if receive && dir.is_none() {
        return Err("storage_box.receive requires storage_box.dir".to_owned());
    }
    // Hub side: the push role is all-or-nothing — `dir` is shared with
    // the receive role, so the designation fields carry the check.
    let push = [node.is_some(), addr.is_some(), user.is_some()];
    if push.iter().any(|&p| p) && (!push.iter().all(|&p| p) || dir.is_none()) {
        return Err(
            "storage_box: the push role needs node, addr, user and dir together".to_owned(),
        );
    }
    // A dir that neither receives nor pushes does nothing — say so
    // rather than sit on it silently (the hub_token precedent).
    if dir.is_some() && !receive && node.is_none() {
        warnings.push(
            "storage_box.dir is set but neither receive nor a push designation is active; inert"
                .to_owned(),
        );
    }
    if let (Some(node), Some(addr), Some(user)) = (&node, &addr, &user) {
        crate::secrets::validate_name(node, "storage_box.node")
            .map_err(|e| format!("storage_box.node: {e}"))?;
        crate::ssh::validate_addr(addr).map_err(|e| format!("storage_box.addr: {e}"))?;
        crate::ssh::validate_user(user).map_err(|e| format!("storage_box.user: {e}"))?;
    }
    let keep = match keep {
        Some(0) => {
            warnings.push(format!(
                "storage_box.keep: 0 would prune the box empty each push; \
                 using default {DEFAULT_BOX_KEEP}"
            ));
            DEFAULT_BOX_KEEP
        }
        Some(k) => k,
        None => DEFAULT_BOX_KEEP,
    };
    let interval_s = float_key(
        None,
        section.and_then(|s| s.interval_s),
        DEFAULT_BOX_INTERVAL_S,
        "storage_box.interval_s",
        |t| {
            if t.is_finite() && t > 0.0 {
                None
            } else {
                Some("must be positive and finite")
            }
        },
        warnings,
    );
    Ok(StorageBoxConfig {
        receive,
        dir,
        node,
        addr,
        user,
        keep,
        interval_s,
        url,
        archive_dir,
    })
}

/// Resolve the `[archive]` section (#102, spec #57 Family 6): the one
/// enabled archive bound + the Node-side box designation. Boundary-strict
/// on both: the user enables EXACTLY ONE bound (a pair is refused, none
/// defaults to [`DEFAULT_ARCHIVE_BOUND_PCT`]), and the box designation
/// is all-or-nothing (a partial designation would silently disable
/// archiving).
fn resolve_archive(
    section: Option<&ArchiveFileSection>,
    warnings: &mut Vec<String>,
) -> Result<ArchiveConfig, String> {
    let (bound_pct, bound_gb, box_node, box_addr, box_user) = match section {
        Some(s) => (
            s.bound_pct,
            s.bound_gb,
            s.box_node.clone(),
            s.box_addr.clone(),
            s.box_user.clone(),
        ),
        None => (None, None, None, None, None),
    };
    // Exactly one bound (spec #57: "the user enables exactly one").
    let bound = match (bound_pct, bound_gb) {
        (Some(_), Some(_)) => {
            return Err(
                "archive: enable exactly one bound — bound_pct and bound_gb \
                 are mutually exclusive"
                    .to_owned(),
            );
        }
        (Some(pct), None) => {
            if !pct.is_finite() || pct <= 0.0 || pct > 100.0 {
                return Err("archive.bound_pct: must be finite and in (0, 100]".to_owned());
            }
            ArchiveBound::Pct(pct)
        }
        (None, Some(gb)) => {
            if gb == 0 {
                return Err("archive.bound_gb: must be positive".to_owned());
            }
            ArchiveBound::Gb(gb)
        }
        (None, None) => ArchiveBound::Pct(DEFAULT_ARCHIVE_BOUND_PCT),
    };
    // The box designation is all-or-nothing (the push-role precedent).
    let desig = [box_node.is_some(), box_addr.is_some(), box_user.is_some()];
    if desig.iter().any(|&p| p) && !desig.iter().all(|&p| p) {
        return Err(
            "archive: the box designation needs box_node, box_addr and box_user together"
                .to_owned(),
        );
    }
    if let (Some(node), Some(addr), Some(user)) = (&box_node, &box_addr, &box_user) {
        crate::secrets::validate_name(node, "archive.box_node")
            .map_err(|e| format!("archive.box_node: {e}"))?;
        crate::ssh::validate_addr(addr).map_err(|e| format!("archive.box_addr: {e}"))?;
        crate::ssh::validate_user(user).map_err(|e| format!("archive.box_user: {e}"))?;
    }
    if section.is_some() && box_node.is_none() {
        warnings
            .push("archive: no box designated — the automatic archive loop stays inert".to_owned());
    }
    Ok(ArchiveConfig {
        bound,
        box_node,
        box_addr,
        box_user,
    })
}

/// Lowercase an engine id and validate against the registry; unknown
/// degrades to [`DEFAULT_ENGINE`] with a warning (ADR-0003 invalid-value
/// rule).
fn normalize_engine(raw: &str, warnings: &mut Vec<String>) -> String {
    let id = raw.to_lowercase();
    if ENGINES.contains(&id.as_str()) {
        id
    } else {
        warnings.push(format!(
            "engine: unknown \"{id}\"; using default \"{DEFAULT_ENGINE}\""
        ));
        DEFAULT_ENGINE.to_owned()
    }
}

/// Validate engine entries from either source — `[[engines]]` file
/// entries or shell-UI input (ticket #67): registry ids
/// (case-normalized), non-empty urls. A declared Engine the monitor
/// cannot collect must not be silently dropped (ticket #60) — hence hard
/// errors. Duplicate ids are checked separately (in [`resolve`] after
/// flag overrides, in [`validate_engines`] for UI input).
fn validate_engine_pairs(entries: &[(&str, &str)]) -> Result<Vec<EngineEntry>, String> {
    let mut engines = Vec::with_capacity(entries.len());
    for (i, (raw_id, raw_url)) in entries.iter().enumerate() {
        let id = raw_id.to_lowercase();
        if !ENGINES.contains(&id.as_str()) {
            return Err(format!(
                "engines[{i}]: unknown engine \"{id}\"; known ids: {}",
                ENGINES.join(", ")
            ));
        }
        let url = raw_url.trim();
        if url.is_empty() {
            return Err(format!("engines[{i}] (\"{id}\"): url is empty"));
        }
        engines.push(EngineEntry {
            id,
            url: url.trim_end_matches('/').to_owned(),
        });
    }
    Ok(engines)
}

/// Refuse duplicate engine ids — the file path checks after flag
/// overrides ([`resolve`]), the UI path right away ([`validate_engines`]).
fn refuse_duplicate_engines(engines: &[EngineEntry]) -> Result<(), String> {
    if let Some(dup) = engines.iter().enumerate().find_map(|(i, e)| {
        engines[i + 1..]
            .iter()
            .any(|other| other.id == e.id)
            .then(|| e.id.clone())
    }) {
        return Err(format!("engines: duplicate entry \"{dup}\""));
    }
    Ok(())
}

/// Validate engine entries entered through the shell UI (settings save,
/// wizard finish — ticket #67): the `[[engines]]` file rules, shared so
/// the UI never grows a second validation vocabulary — at least one
/// engine, registry ids, non-empty urls, no duplicates.
///
/// # Errors
///
/// Human-readable reason naming the offending entry, like the file path.
pub fn validate_engines(entries: &[EngineInput]) -> Result<Vec<EngineEntry>, String> {
    if entries.is_empty() {
        return Err("engines: empty; declare at least one engine".to_owned());
    }
    let pairs: Vec<(&str, &str)> = entries
        .iter()
        .map(|e| (e.id.as_str(), e.url.as_str()))
        .collect();
    let engines = validate_engine_pairs(&pairs)?;
    refuse_duplicate_engines(&engines)?;
    Ok(engines)
}

/// First non-empty string among candidates; empty or whitespace-only value
/// degrades to `None` with warning. `None` candidate silent — missing key
/// falls through to default.
fn non_empty_opt(
    v: Option<&str>,
    key: &str,
    shown_default: &str,
    warnings: &mut Vec<String>,
) -> Option<String> {
    match v {
        None => None,
        Some(s) if s.trim().is_empty() => {
            warnings.push(format!("{key}: empty value; using default {shown_default}"));
            None
        }
        Some(s) => Some(s.to_owned()),
    }
}

/// String key with flag > file > default.
fn str_key(
    flag: Option<&str>,
    file: Option<&str>,
    default: &str,
    key: &str,
    warnings: &mut Vec<String>,
) -> String {
    match non_empty_opt(flag.or(file), key, default, warnings) {
        Some(v) => v,
        None => default.to_owned(),
    }
}

/// Path key with flag > file > default; leading `~` expands under home
/// directory, degrading with warning when none known.
fn path_key(
    flag: Option<&str>,
    file: Option<&str>,
    default: &Path,
    key: &str,
    warnings: &mut Vec<String>,
) -> PathBuf {
    let picked = non_empty_opt(flag.or(file), key, &default.to_string_lossy(), warnings);
    if let Some(v) = picked {
        if let Some(expanded) = expand_tilde(&v) {
            return expanded;
        }
        warnings.push(format!(
            "{key}: {v} starts with ~ but the home directory is unknown; using default"
        ));
    }
    default.to_path_buf()
}

/// Expand leading `~` to home directory; `None` when path starts with `~`
/// but no home directory known.
pub(crate) fn expand_tilde(path: &str) -> Option<PathBuf> {
    if path == "~" {
        std::env::home_dir()
    } else if let Some(rest) = path.strip_prefix("~/") {
        Some(std::env::home_dir()?.join(rest))
    } else {
        Some(PathBuf::from(path))
    }
}

/// f64 key with flag > file > default; value for which `check` returns reason
/// degrades to default with warning.
fn float_key(
    flag: Option<f64>,
    file: Option<f64>,
    default: f64,
    key: &str,
    check: impl Fn(f64) -> Option<&'static str>,
    warnings: &mut Vec<String>,
) -> f64 {
    match flag.or(file) {
        None => default,
        Some(v) => match check(v) {
            None => v,
            Some(why) => {
                warnings.push(format!("{key}: {v} {why}; using default {default}"));
                default
            }
        },
    }
}

/// A duration key must be a positive, finite number of seconds; anything
/// else degrades to the default with a warning (the `float_key` rule).
fn positive_secs(v: f64) -> Option<&'static str> {
    if v.is_finite() && v > 0.0 {
        None
    } else {
        Some("not a positive finite number of seconds")
    }
}

/// Loopback means `localhost` or IPv4/IPv6 loopback address; anything else
/// — including host that does not parse — counts as exposed.
pub fn is_loopback(host: &str) -> bool {
    host.eq_ignore_ascii_case("localhost")
        || host.parse::<Ipv4Addr>().is_ok_and(|ip| ip.is_loopback())
        || host.parse::<Ipv6Addr>().is_ok_and(|ip| ip.is_loopback())
}

/// Name of config file inside platform config dir.
const CONFIG_FILE_NAME: &str = "config.toml";
/// Application directory name under platform config/data bases.
const APP_DIR_NAME: &str = "home-lab-monitor";

/// Per-platform config dir: where `config.toml` lives (ADR-0003).
pub fn config_dir() -> Option<PathBuf> {
    config_base().map(|base| base.join(APP_DIR_NAME))
}

/// Path to `config.toml` inside the per-platform config dir; `None` when
/// the platform provides no config base. The first-run wizard gate and the
/// settings merge-save both key off this file (ADR-0003).
pub fn config_file_path() -> Option<PathBuf> {
    config_dir().map(|dir| dir.join(CONFIG_FILE_NAME))
}

/// Per-platform secrets dir: root of the 0600 store (ADR-0007); role
/// subdirs (`hub/`, `node/`, `box/`) live under it.
pub fn secrets_dir() -> Option<PathBuf> {
    config_dir().map(|dir| dir.join("secrets"))
}

/// Per-platform data dir: where default `db_path` lives.
pub fn data_dir() -> Option<PathBuf> {
    data_base().map(|base| base.join(APP_DIR_NAME))
}

/// Platform-dependent defaults: data-dir DB path + hostname node name.
/// Degrades to cwd-relative `monitor.db` + `unknown` when platform
/// provides neither.
pub fn platform_defaults() -> Defaults {
    Defaults {
        db_path: data_dir()
            .map_or_else(|| PathBuf::from("monitor.db"), |dir| dir.join("monitor.db")),
        node_name: hostname::get().map_or_else(
            |_| "unknown".to_owned(),
            |name| name.to_string_lossy().into_owned(),
        ),
    }
}

/// Shared loader both entry points use (desktop app, headless CLI):
/// `config.toml` from per-platform config dir over [`platform_defaults`],
/// resolved with `flags`.
///
/// # Errors
///
/// The reason [`resolve`] refused the config.
pub fn load(flags: &Flags) -> Result<Resolution, String> {
    let defaults = platform_defaults();
    if let Some(dir) = config_dir() {
        return load_from(&dir, flags, &defaults);
    }
    let mut resolution = resolve(None, flags, &defaults)?;
    resolution
        .warnings
        .push("config directory could not be determined; using defaults".to_owned());
    Ok(resolution)
}

/// Resolve `config.toml` from explicit config dir — testable seam behind
/// [`load`]. Missing file silent defaults; unreadable file degrades with
/// warning.
///
/// # Errors
///
/// The reason [`resolve`] refused the config.
pub fn load_from(
    config_dir: &Path,
    flags: &Flags,
    defaults: &Defaults,
) -> Result<Resolution, String> {
    let path = config_dir.join(CONFIG_FILE_NAME);
    let mut io_warnings = Vec::new();
    let toml = match std::fs::read_to_string(&path) {
        Ok(text) => Some(text),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => {
            io_warnings.push(format!(
                "{} is unreadable ({e}); using defaults",
                path.display()
            ));
            None
        }
    };
    let resolution = resolve(toml.as_deref(), flags, defaults)?;
    Ok(Resolution {
        config: resolution.config,
        warnings: io_warnings.into_iter().chain(resolution.warnings).collect(),
        non_loopback_host: resolution.non_loopback_host,
    })
}

/// Merge the general tier (Node name + the `[[engines]]` block) into
/// existing `config.toml` text (ticket #19, ADR-0003: "saves merge into
/// the file, preserving hand-edited advanced keys"; ticket #67: the
/// `[[engines]]` block replaces the legacy `engine`/`basalt_url` keys,
/// which a save drops — keeping them would load as "legacy keys ignored").
/// Line-based text surgery, not a re-serialize: `node_name` is replaced in
/// place (canonical `key = "value"` form) or inserted at the end of the
/// top-level region — before the first table header — so advanced keys,
/// comments, and layout survive verbatim; the `[[engines]]` block (only
/// the canonical `[[engines]]` header form is recognized) is replaced in
/// place or inserted the same way. Comments inside a replaced block do
/// not survive. A missing or blank file becomes a fresh document.
pub fn merge_general(existing: Option<&str>, engines: &[EngineEntry], node_name: &str) -> String {
    let mut lines: Vec<String> = match existing {
        Some(text) if !text.trim().is_empty() => {
            let mut v: Vec<String> = text.lines().map(str::to_owned).collect();
            // Trailing-newline slot so joins never eat the file's last break.
            if !text.ends_with('\n') {
                v.push(String::new());
            }
            v
        }
        _ => Vec::new(),
    };
    // Top-level region ends at the first table header, else at the end.
    let mut region_end = lines
        .iter()
        .position(|l| l.trim_start().starts_with('['))
        .unwrap_or(lines.len());
    // Legacy keys die with the [[engines]] block that replaces them.
    for key in ["engine", "basalt_url"] {
        if let Some(at) = lines
            .iter()
            .take(region_end)
            .position(|l| is_key_line(l, key))
        {
            lines.remove(at);
            region_end -= 1;
        }
    }
    let node_line = format!("node_name = {}", toml_string(node_name));
    if let Some(at) = lines
        .iter()
        .take(region_end)
        .position(|l| is_key_line(l, "node_name"))
    {
        lines[at] = node_line;
    } else {
        lines.insert(region_end, node_line);
        region_end += 1;
    }
    let block = engines_block(engines);
    // An inline `engines = [...]` declaration counts as the old block too.
    let header_at = lines
        .iter()
        .position(|l| l.trim_start().starts_with("[[engines]]"));
    let inline_at = lines
        .iter()
        .take(region_end)
        .position(|l| is_key_line(l, "engines"));
    let at = match (header_at, inline_at) {
        (Some(start), _) => {
            let end = lines[start + 1..]
                .iter()
                .position(|l| {
                    let t = l.trim_start();
                    t.starts_with('[') && !t.starts_with("[[engines]]")
                })
                .map_or(lines.len(), |p| start + 1 + p);
            lines.splice(start..end, block.iter().cloned());
            start + block.len()
        }
        (None, Some(at)) => {
            lines.splice(at..at + 1, block.iter().cloned());
            at + block.len()
        }
        (None, None) => {
            if region_end > 0 && !lines[region_end - 1].trim().is_empty() {
                lines.insert(region_end, String::new());
                region_end += 1;
            }
            lines.splice(region_end..region_end, block.iter().cloned());
            region_end + block.len()
        }
    };
    // Keep a blank line between the block and whatever follows it.
    if at < lines.len() && !lines[at].trim().is_empty() {
        lines.insert(at, String::new());
    }
    let mut out = lines.join("\n");
    if !out.ends_with('\n') {
        out.push('\n');
    }
    out
}

/// The `[[engines]]` block text for `engines`: canonical table form,
/// entries separated by a blank line.
fn engines_block(engines: &[EngineEntry]) -> Vec<String> {
    let mut block = Vec::with_capacity(engines.len() * 4);
    for (i, e) in engines.iter().enumerate() {
        if i > 0 {
            block.push(String::new());
        }
        block.push("[[engines]]".to_owned());
        block.push(format!("id = {}", toml_string(&e.id)));
        block.push(format!("url = {}", toml_string(&e.url)));
    }
    block
}

/// True when `line` assigns top-level `key` (`key = ...`, any indent or
/// spacing, comment lines never match).
fn is_key_line(line: &str, key: &str) -> bool {
    line.trim_start()
        .strip_prefix(key)
        .and_then(|rest| rest.trim_start().strip_prefix('='))
        .is_some()
}

/// TOML basic string: quotes and backslashes escaped, everything else
/// verbatim (UI text fields carry no control characters).
fn toml_string(value: &str) -> String {
    let mut out = String::with_capacity(value.len() + 2);
    out.push('"');
    for c in value.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

/// Save the general tier to `config.toml` at `path`: read the existing
/// text (missing file → fresh document), [`merge_general`], write back,
/// creating parent directories.
///
/// # Errors
///
/// Read or write failure — message names the path and the OS error.
pub fn save_general(path: &Path, engines: &[EngineEntry], node_name: &str) -> Result<(), String> {
    let existing = match std::fs::read_to_string(path) {
        Ok(text) => Some(text),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => return Err(format!("cannot read {}: {e}", path.display())),
    };
    let merged = merge_general(existing.as_deref(), engines, node_name);
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)
            .map_err(|e| format!("cannot create {}: {e}", parent.display()))?;
    }
    std::fs::write(path, merged).map_err(|e| format!("cannot write {}: {e}", path.display()))
}

/// Parse raw argv into [`Flags`]: `--flag value` or `--flag=value` for every
/// key of module table. Mode flags (`--headless` and friends) belong to
/// entry point, which strips them before this call. Unknown flags,
/// positional arguments, missing values, unparseable typed values are hard
/// errors: explicitly given flag honored or run rejected (argparse semantics
/// — no default to degrade to).
///
/// # Errors
///
/// Human-readable message naming first bad argument.
pub fn parse_flags(args: &[String]) -> Result<Flags, String> {
    let mut flags = Flags::default();
    let mut i = 0;
    while i < args.len() {
        let arg = &args[i];
        let (name, inline) = match arg.split_once('=') {
            Some((n, v)) => (n, Some(v)),
            None => (arg.as_str(), None),
        };
        if !name.starts_with("--") {
            return Err(format!("unexpected argument '{arg}'"));
        }
        let value = if let Some(v) = inline {
            (*v).to_owned()
        } else {
            i += 1;
            args.get(i)
                .cloned()
                .ok_or_else(|| format!("{name} requires a value"))?
        };
        match name {
            "--basalt-url" => flags.basalt_url = Some(value),
            "--node-name" => flags.node_name = Some(value),
            "--tick" => flags.tick_s = Some(parse_float("--tick", &value)?),
            "--db" => flags.db_path = Some(value),
            "--port" => {
                flags.port = Some(
                    value
                        .parse()
                        .map_err(|_| format!("--port: '{value}' is not a valid port"))?,
                );
            }
            "--host" => flags.host = Some(value),
            "--cors-origin" => flags.cors_origin = Some(value),
            "--http-timeout" => {
                flags.http_timeout_s = Some(parse_float("--http-timeout", &value)?);
            }
            "--hub-url" => flags.hub_url = Some(value),
            "--hub-token" => flags.hub_token = Some(value),
            "--engine" => flags.engine = Some(value),
            other => return Err(format!("unknown flag '{other}'")),
        }
        i += 1;
    }
    Ok(flags)
}

/// Parse float-typed flag value; message names flag.
fn parse_float(flag: &str, value: &str) -> Result<f64, String> {
    value
        .parse()
        .map_err(|_| format!("{flag}: '{value}' is not a number"))
}

#[cfg(windows)]
fn config_base() -> Option<PathBuf> {
    std::env::var_os("APPDATA").map(PathBuf::from)
}

/// macOS keeps config and data in same Application Support tree.
#[cfg(target_os = "macos")]
fn config_base() -> Option<PathBuf> {
    std::env::home_dir().map(|home| home.join("Library/Application Support"))
}

#[cfg(all(unix, not(target_os = "macos")))]
fn config_base() -> Option<PathBuf> {
    xdg_dir("XDG_CONFIG_HOME").or_else(|| std::env::home_dir().map(|home| home.join(".config")))
}

#[cfg(windows)]
fn data_base() -> Option<PathBuf> {
    std::env::var_os("LOCALAPPDATA").map(PathBuf::from)
}

#[cfg(target_os = "macos")]
fn data_base() -> Option<PathBuf> {
    std::env::home_dir().map(|home| home.join("Library/Application Support"))
}

#[cfg(all(unix, not(target_os = "macos")))]
fn data_base() -> Option<PathBuf> {
    xdg_dir("XDG_DATA_HOME").or_else(|| std::env::home_dir().map(|home| home.join(".local/share")))
}

/// XDG base-dir env var when set and non-empty.
#[cfg(all(unix, not(target_os = "macos")))]
fn xdg_dir(var: &str) -> Option<PathBuf> {
    std::env::var_os(var)
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
}

/// On-disk shape of `config.toml`: every key optional, unknown keys rejected
/// (schema closed — no `autostart` key). `engines` is the spec-#57
/// replacement for `engine`/`basalt_url` — both old keys still load,
/// translated with a warning (ticket #60).
#[derive(Debug, Default, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct FileConfig {
    basalt_url: Option<String>,
    node_name: Option<String>,
    tick_s: Option<f64>,
    db_path: Option<String>,
    port: Option<u16>,
    host: Option<String>,
    cors_origin: Option<String>,
    http_timeout_s: Option<f64>,
    hub_url: Option<String>,
    hub_token: Option<String>,
    flush_interval_s: Option<f64>,
    failover_after_s: Option<f64>,
    failover_buffer_ticks: Option<usize>,
    engine: Option<String>,
    engines: Option<Vec<EngineFileEntry>>,
    agent: Option<AgentFileSection>,
    repos: Option<Vec<RepoFileEntry>>,
    alerts: Option<BTreeMap<String, AlertRuleFile>>,
    delivery: Option<DeliveryFileSection>,
    storage_box: Option<StorageBoxFileSection>,
    archive: Option<ArchiveFileSection>,
    config_history: Option<ConfigHistoryFileSection>,
}

/// One `[[engines]]` table: `id` and `url` both required, unknown keys
/// rejected. A missing field fails the parse — the whole file degrades
/// like any malformed file.
#[derive(Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct EngineFileEntry {
    id: String,
    url: String,
}

/// One `[agent]` table: every key optional, unknown keys rejected (the
/// whole file degrades like any malformed one).
#[derive(Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct AgentFileSection {
    enabled: Option<bool>,
    omp_bin: Option<String>,
    slack_user_id: Option<String>,
    slack_team_id: Option<String>,
    hooks_spool: Option<String>,
    home_repo: Option<String>,
    idle_timeout_s: Option<f64>,
    proposal_ttl_s: Option<f64>,
}

/// One `[[repos]]` table: `name`/`path` required (validated with a
/// precise error, engines-style), `auto_start` defaults false, and the
/// spin-up defaults (`model`/`engine`, #107) optional.
#[derive(Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct RepoFileEntry {
    name: Option<String>,
    path: Option<String>,
    auto_start: Option<bool>,
    model: Option<String>,
    engine: Option<String>,
}

/// One `[storage_box]` table: every key optional, unknown keys rejected
/// (the whole file degrades like any malformed one).
#[derive(Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct StorageBoxFileSection {
    receive: Option<bool>,
    dir: Option<String>,
    node: Option<String>,
    addr: Option<String>,
    user: Option<String>,
    keep: Option<usize>,
    interval_s: Option<f64>,
    url: Option<String>,
    archive_dir: Option<String>,
}

/// One `[archive]` table (#102): every key optional, unknown keys
/// rejected (the whole file degrades like any malformed one).
#[derive(Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ArchiveFileSection {
    bound_pct: Option<f64>,
    bound_gb: Option<u64>,
    box_node: Option<String>,
    box_addr: Option<String>,
    box_user: Option<String>,
}

/// One `[config_history]` table (#106): every key optional, unknown
/// keys rejected (the whole file degrades like any malformed one).
#[derive(Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ConfigHistoryFileSection {
    repo: Option<String>,
}

/// One `[alerts.<rule>]` table: every key optional (a missing key takes
/// the rule default), unknown keys rejected. `warn`/`bad`/`crit` are the
/// ladder stops a value-ladder rule reads; fixed-tier rules ignore them.
#[derive(Debug, Default, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct AlertRuleFile {
    enabled: Option<bool>,
    warn: Option<f64>,
    bad: Option<f64>,
    crit: Option<f64>,
    hold_s: Option<f64>,
}

/// One `[delivery]` table (#95): every key optional, unknown keys
/// rejected (the whole file degrades like any malformed one).
#[derive(Debug, Default, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct DeliveryFileSection {
    webhook_url: Option<String>,
    ntfy_url: Option<String>,
    quiet_start: Option<String>,
    quiet_end: Option<String>,
    deadman_interval_s: Option<f64>,
}

/// An optional free-text value: trimmed, and empty-or-whitespace counts
/// as unset (the `non_empty_opt` shape, without the warning — spin-up
/// defaults are pure conveniences).
fn optional_trimmed(v: Option<&str>) -> Option<String> {
    v.map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

/// Validate `[[repos]]` file entries: unique safe names, non-empty
/// tilde-expanded paths. A declared repo the Bridge cannot spawn must
/// not be silently dropped (ticket #60's engines rule) — hard errors.
fn validate_repo_entries(entries: &[RepoFileEntry]) -> Result<Vec<RepoDecl>, String> {
    let mut repos = Vec::with_capacity(entries.len());
    for (i, entry) in entries.iter().enumerate() {
        let Some(name) = entry
            .name
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            return Err(format!("repos[{i}]: name is empty or missing"));
        };
        crate::secrets::validate_name(name, "repo name").map_err(|e| e.to_string())?;
        if repos.iter().any(|r: &RepoDecl| r.name == name) {
            return Err(format!("repos: duplicate entry \"{name}\""));
        }
        let Some(path) = entry
            .path
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            return Err(format!("repos[{i}] (\"{name}\"): path is empty or missing"));
        };
        let Some(path) = expand_tilde(path) else {
            return Err(format!(
                "repos[{i}] (\"{name}\"): path starts with ~ but the home directory is unknown"
            ));
        };
        repos.push(RepoDecl {
            name: name.to_owned(),
            path,
            auto_start: entry.auto_start.unwrap_or(false),
            model: optional_trimmed(entry.model.as_deref()),
            engine: optional_trimmed(entry.engine.as_deref()),
        });
    }
    Ok(repos)
}

/// Merge `[alerts.<rule>]` file sections over the 11-rule defaults. An
/// unknown rule name is a hard error — a declared rule the engine does not
/// know must not be silently dropped (the `[[engines]]` rule, ticket #60);
/// invalid values degrade to the rule's default with a warning (ADR-0003).
/// Fixed-tier rules (engine-down, preemptions, refusals, conv_evictions,
/// saturation) ignore the ladder stops — their tier is inherent — but the
/// keys still parse so the schema stays uniform.
fn resolve_alerts(
    file: Option<&BTreeMap<String, AlertRuleFile>>,
    warnings: &mut Vec<String>,
) -> Result<AlertsConfig, String> {
    let mut config = AlertsConfig::with_defaults();
    let Some(sections) = file else {
        return Ok(config);
    };
    for (name, section) in sections {
        let spec = RuleSpec::by_name(name).ok_or_else(|| {
            let known: Vec<&str> = RULES.iter().map(|rule| rule.name).collect();
            format!(
                "alerts: unknown rule \"{name}\"; known rules: {}",
                known.join(", ")
            )
        })?;
        let base = RuleConfig::from_spec(spec);
        let hold_s = match section.hold_s {
            None => base.hold_s,
            Some(h) if h.is_finite() && h >= 0.0 => h,
            Some(h) => {
                warnings.push(format!(
                    "alerts.{name}.hold_s: {h} must be finite and >= 0; using default {}",
                    base.hold_s
                ));
                base.hold_s
            }
        };
        config.set(
            name.clone(),
            RuleConfig {
                enabled: section.enabled.unwrap_or(base.enabled),
                warn: opt_stop(
                    section.warn,
                    base.warn,
                    &format!("alerts.{name}.warn"),
                    warnings,
                ),
                bad: opt_stop(
                    section.bad,
                    base.bad,
                    &format!("alerts.{name}.bad"),
                    warnings,
                ),
                crit: opt_stop(
                    section.crit,
                    base.crit,
                    &format!("alerts.{name}.crit"),
                    warnings,
                ),
                hold_s,
            },
        );
    }
    Ok(config)
}

/// One optional ladder stop: absent keeps the default, a non-finite value
/// degrades to the default with a warning.
fn opt_stop(
    file: Option<f64>,
    default: Option<f64>,
    key: &str,
    warnings: &mut Vec<String>,
) -> Option<f64> {
    match file {
        None => default,
        Some(v) if v.is_finite() => Some(v),
        Some(v) => {
            warnings.push(format!(
                "{key}: {v} is not finite; using default {default:?}"
            ));
            default
        }
    }
}

/// Resolve the `[delivery]` section (#95): the webhook/ntfy endpoints,
/// the quiet-hours window, and the dead-man cadence. Every invalid
/// value degrades to its default with a warning (ADR-0003); absent keys
/// default silently.
fn resolve_delivery(
    section: Option<&DeliveryFileSection>,
    warnings: &mut Vec<String>,
) -> DeliveryConfig {
    let mut config = DeliveryConfig::default();
    let Some(section) = section else {
        return config;
    };
    config.webhook_url = url_key(
        section.webhook_url.as_deref(),
        "delivery.webhook_url",
        warnings,
    );
    config.ntfy_url = url_key(section.ntfy_url.as_deref(), "delivery.ntfy_url", warnings);
    // Quiet hours: one recurring daily window; a half-set, malformed, or
    // equal-stop pair disables it with a warning.
    match (section.quiet_start.as_deref(), section.quiet_end.as_deref()) {
        (Some(start), Some(end)) => match (parse_hh_mm(start), parse_hh_mm(end)) {
            (Some(s), Some(e)) if s == e => warnings.push(format!(
                "delivery.quiet_hours: start equals end ({start}); quiet hours disabled"
            )),
            (Some(s), Some(e)) => {
                config.quiet_hours = Some(QuietHours {
                    start_min: s,
                    end_min: e,
                })
            }
            _ => warnings.push(format!(
                "delivery.quiet_start/quiet_end: \"{start}\"/\"{end}\" must be HH:MM (24-hour); quiet hours disabled"
            )),
        },
        (Some(_), None) | (None, Some(_)) => warnings.push(
            "delivery.quiet_hours: quiet_start and quiet_end must both be set; quiet hours disabled"
                .to_owned(),
        ),
        (None, None) => {}
    }
    config.deadman_interval_s = match section.deadman_interval_s {
        None => DEFAULT_DEADMAN_INTERVAL_S,
        Some(v) if v.is_finite() && v > 0.0 => v,
        Some(v) => {
            warnings.push(format!(
                "delivery.deadman_interval_s: {v} must be positive and finite; using {DEFAULT_DEADMAN_INTERVAL_S}"
            ));
            DEFAULT_DEADMAN_INTERVAL_S
        }
    };
    config
}

/// A configured URL: trimmed; an empty value degrades to unset with a
/// warning.
fn url_key(value: Option<&str>, key: &str, warnings: &mut Vec<String>) -> Option<String> {
    let value = value?.trim();
    if value.is_empty() {
        warnings.push(format!("{key}: empty URL; treated as unset"));
        return None;
    }
    Some(value.to_owned())
}

/// Parse "HH:MM" (24-hour) to minutes since midnight; `None` when the
/// shape or range is wrong.
fn parse_hh_mm(value: &str) -> Option<u32> {
    let (hour, minute) = value.split_once(':')?;
    let (hour, minute) = (hour.parse::<u32>().ok()?, minute.parse::<u32>().ok()?);
    (hour <= 23 && minute <= 59).then(|| hour * 60 + minute)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn defaults() -> Defaults {
        Defaults {
            db_path: "/var/lib/home-lab-monitor/monitor.db".into(),
            node_name: "test-node".into(),
        }
    }

    fn eng(id: &str, url: &str) -> EngineEntry {
        EngineEntry {
            id: id.to_owned(),
            url: url.to_owned(),
        }
    }

    #[test]
    fn no_file_no_flags_yields_defaults() {
        let r = resolve(None, &Flags::default(), &defaults()).expect("resolve");
        assert_eq!(
            r.config,
            Config {
                engines: vec![EngineEntry {
                    id: "basalt".into(),
                    url: "http://127.0.0.1:8080".into(),
                }],
                node_name: "test-node".into(),
                tick_s: 1.0,
                db_path: "/var/lib/home-lab-monitor/monitor.db".into(),
                port: 8090,
                host: "127.0.0.1".into(),
                cors_origin: None,
                http_timeout_s: 3.0,
                hub_url: None,
                hub_token: None,
                flush_interval_s: 30.0,
                failover_after_s: DEFAULT_FAILOVER_AFTER_S,
                failover_buffer_ticks: DEFAULT_FAILOVER_BUFFER_TICKS,
                agent: AgentConfig {
                    enabled: false,
                    omp_bin: "omp".into(),
                    slack_user_id: None,
                    slack_team_id: None,
                    hooks_spool: None,
                    home_repo: None,
                    idle_timeout_s: DEFAULT_IDLE_TIMEOUT_S,
                    proposal_ttl_s: DEFAULT_PROPOSAL_TTL_S,
                },
                repos: vec![],
                alerts: AlertsConfig::with_defaults(),
                delivery: DeliveryConfig::default(),
                archive: ArchiveConfig {
                    bound: ArchiveBound::Pct(DEFAULT_ARCHIVE_BOUND_PCT),
                    box_node: None,
                    box_addr: None,
                    box_user: None,
                },
                storage_box: StorageBoxConfig {
                    receive: false,
                    dir: None,
                    node: None,
                    addr: None,
                    user: None,
                    keep: DEFAULT_BOX_KEEP,
                    interval_s: DEFAULT_BOX_INTERVAL_S,
                    url: None,
                    archive_dir: None,
                },
                config_history_repo: None,
            }
        );
        assert!(r.warnings.is_empty());
        assert!(!r.non_loopback_host);
    }

    #[test]
    fn config_history_repo_parses_empty_drops_and_malformed_warns() {
        let d = defaults();
        // Absent → None: the history routes refuse honestly.
        let r = resolve(Some("node_name = \"x\""), &Flags::default(), &d).expect("resolve");
        assert_eq!(r.config.config_history_repo, None);
        // Set → kept.
        let r = resolve(
            Some("[config_history]\nrepo = \"nishaq503/configs\"\n"),
            &Flags::default(),
            &d,
        )
        .expect("resolve");
        assert_eq!(
            r.config.config_history_repo.as_deref(),
            Some("nishaq503/configs")
        );
        assert!(r.warnings.is_empty());
        // Whitespace-only → None (inert, not an empty repo).
        let r = resolve(
            Some("[config_history]\nrepo = \"  \"\n"),
            &Flags::default(),
            &d,
        )
        .expect("resolve");
        assert_eq!(r.config.config_history_repo, None);
        // Not owner/repo shaped → kept, with a warning.
        let r = resolve(
            Some("[config_history]\nrepo = \"justone\"\n"),
            &Flags::default(),
            &d,
        )
        .expect("resolve");
        assert_eq!(r.config.config_history_repo.as_deref(), Some("justone"));
        assert!(
            r.warnings.iter().any(|w| w.contains("owner/repo")),
            "{:?}",
            r.warnings
        );
    }

    #[test]
    fn agent_section_is_inert_by_default() {
        let r = resolve(None, &Flags::default(), &defaults()).expect("resolve");
        assert!(!r.config.agent.enabled);
        assert_eq!(r.config.agent.omp_bin, "omp");
        assert!(r.config.repos.is_empty());
    }

    #[test]
    fn agent_and_repos_sections_parse() {
        let toml = r#"
            [agent]
            enabled = true
            omp_bin = "/opt/omp-19.8.6"

            [[repos]]
            name = "home"
            path = "/srv/home"
            auto_start = true

            [[repos]]
            name = "lab"
            path = "~/Projects/lab"
        "#;
        let r = resolve(Some(toml), &Flags::default(), &defaults()).expect("resolve");
        assert!(r.config.agent.enabled);
        assert_eq!(r.config.agent.omp_bin, "/opt/omp-19.8.6");
        assert_eq!(r.config.repos.len(), 2);
        assert!(r.config.repos[0].auto_start);
        assert!(!r.config.repos[1].auto_start);
        assert_eq!(
            r.config.repos[1].path,
            std::env::home_dir().expect("home").join("Projects/lab")
        );
    }

    #[test]
    fn repo_entries_refuse_unsafe_duplicate_and_missing_values() {
        for toml in [
            "[[repos]]\nname = \"a\"\npath = \"/x\"\n\n[[repos]]\nname = \"a\"\npath = \"/y\"\n",
            "[[repos]]\nname = \"\"\npath = \"/x\"\n",
            "[[repos]]\nname = \"a/b\"\npath = \"/x\"\n",
            "[[repos]]\nname = \"a\"\n",
            "[[repos]]\nname = \"a\"\npath = \"  \"\n",
        ] {
            assert!(
                resolve(Some(toml), &Flags::default(), &defaults()).is_err(),
                "refused: {toml:?}"
            );
        }
    }

    #[test]
    fn unknown_agent_key_degrades_the_whole_file() {
        let toml = "[agent]\nenabled = true\nbogus = 1\n";
        let r = resolve(Some(toml), &Flags::default(), &defaults()).expect("resolve");
        assert!(!r.config.agent.enabled);
        assert!(!r.warnings.is_empty());
    }

    #[test]
    fn file_values_override_defaults() {
        let toml = r#"
            basalt_url = "http://basalt.lan:8080"
            node_name = "lab-node"
            tick_s = 2
            db_path = "/srv/monitor.db"
            port = 9000
            host = "127.0.0.2"
            cors_origin = "http://hub.example"
            http_timeout_s = 5.5
            engine = "basalt"
        "#;
        let r = resolve(Some(toml), &Flags::default(), &defaults()).expect("resolve");
        assert_eq!(r.config.engines[0].url, "http://basalt.lan:8080");
        assert_eq!(r.config.node_name, "lab-node");
        assert_eq!(r.config.tick_s, 2.0);
        assert_eq!(r.config.db_path, PathBuf::from("/srv/monitor.db"));
        assert_eq!(r.config.port, 9000);
        assert_eq!(r.config.host, "127.0.0.2");
        assert_eq!(r.config.cors_origin.as_deref(), Some("http://hub.example"));
        assert_eq!(r.config.http_timeout_s, 5.5);
        assert_eq!(r.config.engines[0].id, "basalt");
        // Legacy keys load translated, with their warning (ticket #60).
        assert!(r.warnings.iter().any(|w| w.contains("legacy")));
    }

    #[test]
    fn partial_file_leaves_missing_keys_at_defaults_silently() {
        let r = resolve(
            Some("tick_s = 2.0\nport = 9001"),
            &Flags::default(),
            &defaults(),
        )
        .expect("resolve");
        assert_eq!(r.config.tick_s, 2.0);
        assert_eq!(r.config.port, 9001);
        assert_eq!(r.config.node_name, "test-node");
        assert_eq!(r.config.engines[0].id, "basalt");
        assert_eq!(r.config.engines[0].url, "http://127.0.0.1:8080");
        assert_eq!(r.config.cors_origin, None);
        assert!(r.warnings.is_empty());
    }

    #[test]
    fn flags_override_file_which_overrides_defaults() {
        let toml = "basalt_url = \"http://file.example\"\ntick_s = 3.0\nport = 9000\nhost = \"127.0.0.3\"\n";
        let flags = Flags {
            basalt_url: Some("http://flag.example".into()),
            tick_s: Some(4.0),
            ..Flags::default()
        };
        let r = resolve(Some(toml), &flags, &defaults()).expect("resolve");
        assert_eq!(r.config.engines[0].url, "http://flag.example");
        assert_eq!(r.config.tick_s, 4.0);
        assert_eq!(r.config.port, 9000);
        assert_eq!(r.config.host, "127.0.0.3");

        let r = resolve(
            None,
            &Flags {
                node_name: Some("flag-node".into()),
                ..Flags::default()
            },
            &defaults(),
        )
        .expect("resolve");
        assert_eq!(r.config.node_name, "flag-node");
        assert!(r.warnings.is_empty());
    }

    #[test]
    fn invalid_values_fall_back_to_defaults_with_warnings() {
        let d = defaults();

        // Empty strings on every string key: default + warning, valid keys in
        // same file survive.
        let toml = "basalt_url = \"\"\nnode_name = \"\"\ndb_path = \"\"\nhost = \"\"\ncors_origin = \"\"\nport = 9000\n";
        let r = resolve(Some(toml), &Flags::default(), &d).expect("resolve");
        assert_eq!(r.config.engines[0].url, "http://127.0.0.1:8080");
        assert_eq!(r.config.node_name, "test-node");
        assert_eq!(
            r.config.db_path,
            PathBuf::from("/var/lib/home-lab-monitor/monitor.db")
        );
        assert_eq!(r.config.host, "127.0.0.1");
        assert_eq!(r.config.cors_origin, None);
        assert_eq!(r.config.port, 9000);
        for key in ["basalt_url", "node_name", "db_path", "host", "cors_origin"] {
            assert!(
                r.warnings.iter().any(|w| w.contains(key)),
                "no warning for {key}: {:?}",
                r.warnings
            );
        }

        // Invalid flag degrades to default, not to file's value.
        let r = resolve(
            Some("host = \"127.0.0.9\""),
            &Flags {
                host: Some(String::new()),
                ..Flags::default()
            },
            &d,
        )
        .expect("resolve");
        assert_eq!(r.config.host, "127.0.0.1");
        assert!(r.warnings.iter().any(|w| w.contains("host")));

        // Engine: unknown ids degrade; case normalized.
        let r = resolve(Some("engine = \"nvidia\""), &Flags::default(), &d).expect("resolve");
        assert_eq!(r.config.engines[0].id, "basalt");
        assert!(r.warnings.iter().any(|w| w.contains("engine")));
        let r = resolve(Some("engine = \"Basalt\""), &Flags::default(), &d).expect("resolve");
        assert_eq!(r.config.engines[0].id, "basalt");
        assert!(!r.warnings.iter().any(|w| w.contains("unknown")));

        // Numerics: non-positive or non-finite timeout and tick degrade.
        let r = resolve(Some("http_timeout_s = 0\n"), &Flags::default(), &d).expect("resolve");
        assert_eq!(r.config.http_timeout_s, 3.0);
        assert!(r.warnings.iter().any(|w| w.contains("http_timeout_s")));
        let r = resolve(
            None,
            &Flags {
                http_timeout_s: Some(f64::NAN),
                ..Flags::default()
            },
            &d,
        )
        .expect("resolve");
        assert_eq!(r.config.http_timeout_s, 3.0);
        assert!(r.warnings.iter().any(|w| w.contains("http_timeout_s")));
        let r = resolve(
            None,
            &Flags {
                tick_s: Some(f64::NAN),
                ..Flags::default()
            },
            &d,
        )
        .expect("resolve");
        assert_eq!(r.config.tick_s, 1.0);
        assert!(r.warnings.iter().any(|w| w.contains("tick_s")));
    }

    #[test]
    fn tick_s_clamps_to_the_floor() {
        let d = defaults();
        let r = resolve(Some("tick_s = 0.1"), &Flags::default(), &d).expect("resolve");
        assert_eq!(r.config.tick_s, 0.2);
        assert!(r.warnings.iter().any(|w| w.contains("tick_s")));
        let r = resolve(Some("tick_s = -1"), &Flags::default(), &d).expect("resolve");
        assert_eq!(r.config.tick_s, 0.2);
        assert!(r.warnings.iter().any(|w| w.contains("tick_s")));
        let r = resolve(Some("tick_s = 5.0"), &Flags::default(), &d).expect("resolve");
        assert_eq!(r.config.tick_s, 5.0);
        assert!(r.warnings.is_empty());
        let r = resolve(
            None,
            &Flags {
                tick_s: Some(0.05),
                ..Flags::default()
            },
            &d,
        )
        .expect("resolve");
        assert_eq!(r.config.tick_s, 0.2);
        assert!(r.warnings.iter().any(|w| w.contains("tick_s")));
    }

    #[test]
    fn malformed_or_unschemaled_files_fall_back_entirely() {
        let d = defaults();
        // Malformed TOML: whole file ignored.
        let r = resolve(Some("this is not [ toml"), &Flags::default(), &d).expect("resolve");
        assert_eq!(r.config.engines[0].url, "http://127.0.0.1:8080");
        assert_eq!(r.config.tick_s, 1.0);
        assert!(r.warnings.iter().any(|w| w.contains("config.toml")));
        // Unknown keys rejected — schema closed (no autostart key).
        let r = resolve(
            Some("basalt_url = \"http://x.example\"\nautostart = true\n"),
            &Flags::default(),
            &d,
        )
        .expect("resolve");
        assert_eq!(r.config.engines[0].url, "http://127.0.0.1:8080");
        assert!(r.warnings.iter().any(|w| w.contains("autostart")));
        // Type mismatch: whole file ignored, with serde's reason.
        let r = resolve(Some("tick_s = \"fast\"\n"), &Flags::default(), &d).expect("resolve");
        assert_eq!(r.config.tick_s, 1.0);
        assert!(r.warnings.iter().any(|w| w.contains("config.toml")));
        // Out-of-range port: same whole-file path.
        let r = resolve(Some("port = 99999\n"), &Flags::default(), &d).expect("resolve");
        assert_eq!(r.config.port, 8090);
        assert!(r.warnings.iter().any(|w| w.contains("config.toml")));
        // [[engines]] entry missing `id`: parse failure, whole file degrades.
        let r = resolve(
            Some("[[engines]]\nurl = \"http://x.example\"\n"),
            &Flags::default(),
            &d,
        )
        .expect("resolve");
        assert_eq!(r.config.engines[0].id, "basalt");
        assert!(r.warnings.iter().any(|w| w.contains("config.toml")));
    }

    #[test]
    fn non_loopback_host_raises_the_persistent_signal() {
        let d = defaults();
        for host in ["127.0.0.1", "localhost", "LOCALHOST", "::1", "127.5.5.5"] {
            let r = resolve(Some(&format!("host = \"{host}\"")), &Flags::default(), &d)
                .expect("resolve");
            assert!(!r.non_loopback_host, "{host} should count as loopback");
            assert!(r.warnings.is_empty());
        }
        for host in ["0.0.0.0", "192.168.1.7", "monitor.lan"] {
            let r = resolve(Some(&format!("host = \"{host}\"")), &Flags::default(), &d)
                .expect("resolve");
            assert!(r.non_loopback_host, "{host} should not count as loopback");
            assert!(r.warnings.iter().any(|w| w.contains("host")));
        }
        // Flags raise signal too.
        let r = resolve(
            None,
            &Flags {
                host: Some("0.0.0.0".into()),
                ..Flags::default()
            },
            &d,
        )
        .expect("resolve");
        assert!(r.non_loopback_host);
    }

    #[test]
    fn values_are_normalized() {
        let d = defaults();
        // Trailing slashes on the engine url stripped (Python-era parity).
        let r = resolve(
            Some("basalt_url = \"http://basalt.lan:8080/\""),
            &Flags::default(),
            &d,
        )
        .expect("resolve");
        assert_eq!(r.config.engines[0].url, "http://basalt.lan:8080");
        let r = resolve(
            None,
            &Flags {
                basalt_url: Some("http://flag.example/".into()),
                ..Flags::default()
            },
            &d,
        )
        .expect("resolve");
        assert_eq!(r.config.engines[0].url, "http://flag.example");
        // Leading ~ in db_path expands under home directory.
        if let Some(home) = std::env::home_dir() {
            let r = resolve(Some("db_path = \"~/monitor.db\""), &Flags::default(), &d)
                .expect("resolve");
            assert_eq!(r.config.db_path, home.join("monitor.db"));
        }
    }

    #[test]
    fn load_from_reads_the_config_file() {
        let dir = tempfile::TempDir::new().expect("tempdir");
        std::fs::write(
            dir.path().join("config.toml"),
            "tick_s = 7.0\nnode_name = \"file-node\"\n",
        )
        .expect("write config");
        let r = load_from(dir.path(), &Flags::default(), &defaults()).expect("load_from");
        assert_eq!(r.config.tick_s, 7.0);
        assert_eq!(r.config.node_name, "file-node");
        assert!(r.warnings.is_empty());
    }

    #[test]
    fn load_from_missing_file_is_silent_defaults() {
        let dir = tempfile::TempDir::new().expect("tempdir");
        let r = load_from(dir.path(), &Flags::default(), &defaults()).expect("load_from");
        assert_eq!(r.config.engines[0].url, "http://127.0.0.1:8080");
        assert_eq!(r.config.node_name, "test-node");
        assert!(r.warnings.is_empty());
    }

    #[test]
    fn load_from_unreadable_file_warns_and_degrades() {
        let dir = tempfile::TempDir::new().expect("tempdir");
        std::fs::create_dir(dir.path().join("config.toml")).expect("mkdir");
        let r = load_from(dir.path(), &Flags::default(), &defaults()).expect("load_from");
        assert_eq!(r.config.engines[0].url, "http://127.0.0.1:8080");
        assert!(r.warnings.iter().any(|w| w.contains("config.toml")));
    }

    #[test]
    fn platform_paths_and_defaults_resolve() {
        let dir = config_dir().expect("config dir resolvable in the test env");
        assert!(dir.ends_with("home-lab-monitor"));
        let d = platform_defaults();
        assert!(d.db_path.ends_with("monitor.db"));
        assert!(!d.node_name.is_empty());
    }

    fn args(items: &[&str]) -> Vec<String> {
        items.iter().map(|s| (*s).to_owned()).collect()
    }

    #[test]
    fn hub_push_keys_resolve_inert_by_default_and_degrade_per_adr3() {
        // Inert by default: no hub_url, no token, default flush interval.
        let r = resolve(None, &Flags::default(), &defaults()).expect("resolve");
        assert!(r.config.hub_url.is_none());
        assert!(r.config.hub_token.is_none());
        assert_eq!(r.config.flush_interval_s, DEFAULT_FLUSH_INTERVAL_S);
        // File keys load; flags override the file.
        let r = resolve(
            Some("hub_url = \"http://100.1.2.3:8090\"\nhub_token = \"tok\"\nflush_interval_s = 15.0\n"),
            &Flags::default(),
            &defaults(),
        )
        .expect("resolve");
        assert_eq!(r.config.hub_url.as_deref(), Some("http://100.1.2.3:8090"));
        assert_eq!(r.config.hub_token.as_deref(), Some("tok"));
        assert_eq!(r.config.flush_interval_s, 15.0);
        let flags = Flags {
            hub_url: Some("http://flag-host:1".into()),
            ..Flags::default()
        };
        let r = resolve(
            Some("hub_url = \"http://file-host:2\"\n"),
            &flags,
            &defaults(),
        )
        .expect("resolve");
        assert_eq!(r.config.hub_url.as_deref(), Some("http://flag-host:1"));
        // Degrades: a token without a url warns (push stays inert); a
        // non-positive flush interval falls back to the default.
        let r = resolve(
            Some("hub_token = \"tok\"\nflush_interval_s = 0\n"),
            &Flags::default(),
            &defaults(),
        )
        .expect("resolve");
        assert!(r.config.hub_token.is_some());
        assert_eq!(r.config.flush_interval_s, DEFAULT_FLUSH_INTERVAL_S);
        assert!(r.warnings.iter().any(|w| w.contains("hub_token")));
        assert!(r.warnings.iter().any(|w| w.contains("flush_interval_s")));
    }

    #[test]
    fn a_flag_passed_hub_token_warns_about_cmdline_exposure() {
        // The flag form rides argv (/proc/<pid>/cmdline); the config file
        // is the spec's paste-into-config home (#91/#83, ADR-0007).
        let flags = Flags {
            hub_token: Some("tok".into()),
            ..Flags::default()
        };
        let r = resolve(
            Some("hub_url = \"http://100.1.2.3:8090\"\n"),
            &flags,
            &defaults(),
        )
        .expect("resolve");
        assert!(
            r.warnings
                .iter()
                .any(|w| w.contains("--hub-token") && w.contains("/proc")),
            "a flag-passed token must warn about cmdline exposure: {:?}",
            r.warnings
        );
        // The file form is the quiet home: no exposure warning.
        let r = resolve(
            Some("hub_url = \"http://100.1.2.3:8090\"\nhub_token = \"tok\"\n"),
            &Flags::default(),
            &defaults(),
        )
        .expect("resolve");
        assert!(
            !r.warnings.iter().any(|w| w.contains("--hub-token")),
            "a file-passed token must not warn: {:?}",
            r.warnings
        );
    }

    #[test]
    fn parse_flags_reads_every_key_in_both_forms() {
        let f = parse_flags(&args(&[
            "--basalt-url",
            "http://basalt.lan:8080",
            "--node-name=lab-node",
            "--tick",
            "0.5",
            "--db",
            "/srv/monitor.db",
            "--port=9000",
            "--host",
            "127.0.0.2",
            "--cors-origin",
            "http://hub.example",
            "--http-timeout",
            "5.5",
            "--engine",
            "basalt",
            "--hub-url",
            "http://100.9.8.7:8090",
            "--hub-token=hub-tok",
        ]))
        .expect("parse");
        assert_eq!(f.basalt_url.as_deref(), Some("http://basalt.lan:8080"));
        assert_eq!(f.node_name.as_deref(), Some("lab-node"));
        assert_eq!(f.tick_s, Some(0.5));
        assert_eq!(f.db_path.as_deref(), Some("/srv/monitor.db"));
        assert_eq!(f.port, Some(9000));
        assert_eq!(f.host.as_deref(), Some("127.0.0.2"));
        assert_eq!(f.cors_origin.as_deref(), Some("http://hub.example"));
        assert_eq!(f.http_timeout_s, Some(5.5));
        assert_eq!(f.engine.as_deref(), Some("basalt"));
        assert_eq!(f.hub_url.as_deref(), Some("http://100.9.8.7:8090"));
        assert_eq!(f.hub_token.as_deref(), Some("hub-tok"));
    }

    #[test]
    fn parse_flags_empty_yields_all_none() {
        assert_eq!(parse_flags(&args(&[])).expect("empty"), Flags::default());
    }

    #[test]
    fn parse_flags_last_occurrence_wins() {
        let f = parse_flags(&args(&["--port", "1", "--port", "2"])).expect("parse");
        assert_eq!(f.port, Some(2));
    }

    #[test]
    fn parse_flags_values_may_contain_equals() {
        // Space form: value is next argument, '=' and all.
        let f = parse_flags(&args(&["--db", "a=b.db"])).expect("parse");
        assert_eq!(f.db_path.as_deref(), Some("a=b.db"));
        // Inline form: only first '=' splits name from value.
        let f = parse_flags(&args(&["--basalt-url=http://x/v1?a=b"])).expect("parse");
        assert_eq!(f.basalt_url.as_deref(), Some("http://x/v1?a=b"));
    }

    #[test]
    fn parse_flags_rejects_malformed_arguments() {
        // Mode flags belong to entry point, which strips them first.
        assert!(parse_flags(&args(&["--headless"])).is_err());
        assert!(parse_flags(&args(&["--nope", "x"])).is_err());
        assert!(parse_flags(&args(&["positional"])).is_err());
        assert!(parse_flags(&args(&["--port"])).is_err()); // missing value
        assert!(parse_flags(&args(&["--port", "99999"])).is_err()); // out of u16
        assert!(parse_flags(&args(&["--tick", "abc"])).is_err());
        assert!(parse_flags(&args(&["--http-timeout", "nan-x"])).is_err());
    }

    // --- ticket #19 + #67: settings merge-save (general tier → file) ---

    #[test]
    fn merge_general_creates_document_when_no_file() {
        let engines = vec![eng("basalt", "http://basalt.lan:8080")];
        assert_eq!(
            merge_general(None, &engines, "lab-node"),
            "node_name = \"lab-node\"\n\n[[engines]]\nid = \"basalt\"\nurl = \"http://basalt.lan:8080\"\n"
        );
    }

    #[test]
    fn merge_general_replaces_general_keys_in_place_preserving_the_rest() {
        let existing =
            "# hand-edited\nbasalt_url = \"http://old:1\"\ntick_s = 2\n# tail\nnode_name=\"x\"\n";
        let merged = merge_general(Some(existing), &[eng("basalt", "http://new:2")], "lab-node");
        assert_eq!(
            merged,
            "# hand-edited\ntick_s = 2\n# tail\nnode_name = \"lab-node\"\n\n[[engines]]\nid = \"basalt\"\nurl = \"http://new:2\"\n"
        );
    }

    #[test]
    fn merge_general_inserts_missing_keys_before_first_table() {
        let existing = "tick_s = 1.5\n[extra]\nx = 1\n";
        let merged = merge_general(Some(existing), &[eng("basalt", "http://b:8080")], "n");
        assert_eq!(
            merged,
            "tick_s = 1.5\nnode_name = \"n\"\n\n[[engines]]\nid = \"basalt\"\nurl = \"http://b:8080\"\n\n[extra]\nx = 1\n"
        );
    }

    #[test]
    fn merge_general_treats_blank_file_as_new() {
        assert_eq!(
            merge_general(Some("  \n"), &[eng("basalt", "http://b:8080")], "n"),
            "node_name = \"n\"\n\n[[engines]]\nid = \"basalt\"\nurl = \"http://b:8080\"\n"
        );
    }

    #[test]
    fn merge_general_escapes_quotes_and_backslashes() {
        let merged = merge_general(None, &[eng("basalt", "http://a\"b")], "n\\ode");
        assert_eq!(
            merged,
            "node_name = \"n\\\\ode\"\n\n[[engines]]\nid = \"basalt\"\nurl = \"http://a\\\"b\"\n"
        );
    }

    #[test]
    fn merge_general_replaces_an_existing_engines_block_in_place() {
        let existing = "# engines below\ntick_s = 2\n\n[[engines]]\nid = \"basalt\"\nurl = \"http://old:1\"\n\n[[engines]]\nid = \"ollama\"\nurl = \"http://old:2\"\n\n[agent]\nenabled = true\n";
        let merged = merge_general(Some(existing), &[eng("vllm", "http://new:8000")], "n");
        assert_eq!(
            merged,
            "# engines below\ntick_s = 2\n\nnode_name = \"n\"\n[[engines]]\nid = \"vllm\"\nurl = \"http://new:8000\"\n\n[agent]\nenabled = true\n"
        );
    }

    #[test]
    fn merge_general_drops_legacy_keys_when_saving_engines() {
        let existing = "engine = \"basalt\"\nbasalt_url = \"http://basalt.lan:8080\"\ntick_s = 2\n";
        let merged = merge_general(
            Some(existing),
            &[eng("basalt", "http://basalt.lan:8080")],
            "n",
        );
        assert!(!merged.contains("basalt_url"), "{merged}");
        assert!(!merged.contains("engine ="), "{merged}");
        // The written file reads back as the declared engines, warning-free.
        let r = resolve(Some(&merged), &Flags::default(), &defaults()).expect("resolve");
        assert_eq!(
            r.config.engines,
            vec![eng("basalt", "http://basalt.lan:8080")]
        );
        assert!(
            r.warnings.iter().all(|w| !w.contains("legacy")),
            "{:?}",
            r.warnings
        );
    }

    #[test]
    fn config_file_path_joins_config_dir() {
        if let Some(dir) = config_dir() {
            assert_eq!(
                config_file_path().as_deref(),
                Some(dir.join(CONFIG_FILE_NAME).as_path())
            );
        }
    }

    #[test]
    fn secrets_dir_joins_config_dir() {
        if let Some(dir) = config_dir() {
            assert_eq!(
                secrets_dir().as_deref(),
                Some(dir.join("secrets").as_path())
            );
        }
    }

    #[test]
    fn save_general_writes_merged_file_creating_parents() {
        let dir = tempfile::tempdir().expect("tmp");
        let path = dir.path().join("nested").join(CONFIG_FILE_NAME);
        save_general(&path, &[eng("basalt", "http://b:8080")], "n").expect("save");
        // Second save replaces the engines block, not the file.
        let engines = vec![
            eng("basalt", "http://b2:1"),
            eng("ollama", "http://127.0.0.1:11434"),
        ];
        save_general(&path, &engines, "n").expect("save again");
        let text = std::fs::read_to_string(&path).expect("read");
        let r = resolve(Some(&text), &Flags::default(), &defaults()).expect("resolve");
        assert_eq!(r.config.engines, engines);
        assert_eq!(r.config.node_name, "n");
    }

    #[test]
    fn validate_engines_applies_the_file_rules_to_ui_entries() {
        let ok = validate_engines(&[
            EngineInput {
                id: "Basalt".into(),
                url: "http://127.0.0.1:8080/".into(),
            },
            EngineInput {
                id: "ollama".into(),
                url: "http://127.0.0.1:11434".into(),
            },
        ])
        .expect("valid entries");
        assert_eq!(
            ok,
            vec![
                eng("basalt", "http://127.0.0.1:8080"),
                eng("ollama", "http://127.0.0.1:11434")
            ]
        );
        let e = validate_engines(&[EngineInput {
            id: "nvidia".into(),
            url: "http://127.0.0.1:1".into(),
        }])
        .expect_err("unknown id refuses");
        assert!(e.contains("nvidia") && e.contains("known ids"), "{e}");
        let e = validate_engines(&[EngineInput {
            id: "vllm".into(),
            url: "  ".into(),
        }])
        .expect_err("empty url refuses");
        assert!(e.contains("vllm"), "{e}");
        let e = validate_engines(&[
            EngineInput {
                id: "ollama".into(),
                url: "http://127.0.0.1:11434".into(),
            },
            EngineInput {
                id: "Ollama".into(),
                url: "http://127.0.0.1:11435".into(),
            },
        ])
        .expect_err("duplicate refuses");
        assert!(e.contains("ollama"), "{e}");
        let e = validate_engines(&[]).expect_err("empty list refuses");
        assert!(e.contains("at least one"), "{e}");
    }

    // --- ticket #60: [[engines]] array of tables ---

    #[test]
    fn engines_array_declares_several_engines_in_file_order() {
        let toml = r#"
            [[engines]]
            id = "basalt"
            url = "http://basalt.lan:8080/"

            [[engines]]
            id = "Ollama"
            url = "http://127.0.0.1:11434"
        "#;
        let r = resolve(Some(toml), &Flags::default(), &defaults()).expect("resolve");
        assert_eq!(
            r.config.engines,
            vec![
                EngineEntry {
                    id: "basalt".into(),
                    url: "http://basalt.lan:8080".into(),
                },
                EngineEntry {
                    id: "ollama".into(),
                    url: "http://127.0.0.1:11434".into(),
                },
            ]
        );
        assert!(r.warnings.is_empty());
    }

    #[test]
    fn engines_entry_unknown_id_refuses_the_config() {
        let toml = "[[engines]]\nid = \"nvidia\"\nurl = \"http://127.0.0.1:1\"\n";
        let e = resolve(Some(toml), &Flags::default(), &defaults())
            .expect_err("unknown engine id refuses");
        assert!(e.contains("nvidia"), "{e}");
    }

    #[test]
    fn engines_duplicate_entry_refuses_the_config() {
        let toml = r#"
            [[engines]]
            id = "ollama"
            url = "http://127.0.0.1:11434"

            [[engines]]
            id = "Ollama"
            url = "http://127.0.0.1:11435"
        "#;
        let e = resolve(Some(toml), &Flags::default(), &defaults())
            .expect_err("duplicate engine entry refuses");
        assert!(e.contains("ollama"), "{e}");
    }

    #[test]
    fn engines_entry_empty_url_refuses_the_config() {
        let toml = "[[engines]]\nid = \"vllm\"\nurl = \"  \"\n";
        let e = resolve(Some(toml), &Flags::default(), &defaults()).expect_err("empty url refuses");
        assert!(e.contains("vllm"), "{e}");
    }

    #[test]
    fn engines_empty_array_refuses_the_config() {
        let e = resolve(Some("engines = []"), &Flags::default(), &defaults())
            .expect_err("empty engines array refuses");
        assert!(e.contains("engines"), "{e}");
    }

    #[test]
    fn legacy_keys_translate_to_a_single_entry_with_a_warning() {
        let toml = "engine = \"basalt\"\nbasalt_url = \"http://basalt.lan:8080\"\n";
        let r = resolve(Some(toml), &Flags::default(), &defaults()).expect("resolve");
        assert_eq!(
            r.config.engines,
            vec![EngineEntry {
                id: "basalt".into(),
                url: "http://basalt.lan:8080".into(),
            }]
        );
        assert!(r.warnings.iter().any(|w| w.contains("legacy")));
    }

    #[test]
    fn engines_array_wins_over_legacy_keys_with_a_warning() {
        let toml =
            "engine = \"basalt\"\n[[engines]]\nid = \"ollama\"\nurl = \"http://127.0.0.1:11434\"\n";
        let r = resolve(Some(toml), &Flags::default(), &defaults()).expect("resolve");
        assert_eq!(r.config.engines.len(), 1);
        assert_eq!(r.config.engines[0].id, "ollama");
        assert!(r.warnings.iter().any(|w| w.contains("legacy")));
    }

    #[test]
    fn engine_flags_are_shorthand_for_a_sole_entry() {
        // Flags alone: one entry from flags over defaults.
        let r = resolve(
            None,
            &Flags {
                engine: Some("ollama".into()),
                basalt_url: Some("http://127.0.0.1:11434".into()),
                ..Flags::default()
            },
            &defaults(),
        )
        .expect("resolve");
        assert_eq!(
            r.config.engines,
            vec![EngineEntry {
                id: "ollama".into(),
                url: "http://127.0.0.1:11434".into(),
            }]
        );
        assert!(r.warnings.is_empty());

        // Flags override the first entry of a file-declared array.
        let toml = "[[engines]]\nid = \"basalt\"\nurl = \"http://127.0.0.1:8080\"\n[[engines]]\nid = \"ollama\"\nurl = \"http://127.0.0.1:11434\"\n";
        let r = resolve(
            Some(toml),
            &Flags {
                basalt_url: Some("http://basalt.lan:9999".into()),
                ..Flags::default()
            },
            &defaults(),
        )
        .expect("resolve");
        assert_eq!(r.config.engines[0].url, "http://basalt.lan:9999");
        assert_eq!(r.config.engines[1].url, "http://127.0.0.1:11434");

        // A flag colliding with another entry refuses like a file duplicate.
        let e = resolve(
            Some(toml),
            &Flags {
                engine: Some("ollama".into()),
                ..Flags::default()
            },
            &defaults(),
        )
        .expect_err("flag-induced duplicate refuses");
        assert!(e.contains("ollama"), "{e}");
    }

    #[test]
    fn storage_box_push_section_resolves_with_defaults() {
        let toml = "\
[storage_box]
node = \"nas\"
addr = \"10.0.0.20\"
user = \"boxuser\"
dir = \"snapshots\"
";
        let r = resolve(Some(toml), &Flags::default(), &defaults()).expect("resolve");
        let sb = &r.config.storage_box;
        assert!(!sb.receive);
        assert_eq!(sb.node.as_deref(), Some("nas"));
        assert_eq!(sb.addr.as_deref(), Some("10.0.0.20"));
        assert_eq!(sb.user.as_deref(), Some("boxuser"));
        assert_eq!(sb.dir.as_deref(), Some("snapshots"));
        assert_eq!(sb.keep, DEFAULT_BOX_KEEP);
        assert_eq!(sb.interval_s, DEFAULT_BOX_INTERVAL_S);
        assert!(r.warnings.is_empty());
    }

    #[test]
    fn storage_box_partial_push_section_refuses() {
        // A half-designated push would silently disable backups.
        let toml = "[storage_box]\nnode = \"nas\"\n";
        let e = resolve(Some(toml), &Flags::default(), &defaults())
            .expect_err("half-designated push refuses");
        assert!(e.contains("node, addr, user and dir"), "{e}");
    }

    #[test]
    fn storage_box_receive_requires_dir() {
        let toml = "[storage_box]\nreceive = true\n";
        let e = resolve(Some(toml), &Flags::default(), &defaults())
            .expect_err("receive without dir refuses");
        assert!(e.contains("dir"), "{e}");
    }

    #[test]
    fn storage_box_receive_admits_the_storage_only_shape() {
        // A storage-only Node is legitimate (spec #57 §Hub Node
        // redefinition): receiving enabled admits `engines = []`.
        let toml = "engines = []\n[storage_box]\nreceive = true\ndir = \"snapshots\"\n";
        let r = resolve(Some(toml), &Flags::default(), &defaults()).expect("resolve");
        assert!(r.config.engines.is_empty());
        assert!(r.config.storage_box.receive);
    }

    #[test]
    fn storage_box_bad_values_refuse() {
        // Shell metacharacters can never ride the ssh target...
        let toml = "[storage_box]\nnode = \"nas\"\naddr = \"10.0.0.20; rm -rf /\"\nuser = \"u\"\ndir = \"d\"\n";
        assert!(resolve(Some(toml), &Flags::default(), &defaults()).is_err());
        // ...nor a newline in the dir (it rides sftp batch lines).
        let toml = "[storage_box]\nreceive = true\ndir = \"snap\\nshots\"\n";
        assert!(resolve(Some(toml), &Flags::default(), &defaults()).is_err());
        // ...nor an unsafe node name.
        let toml =
            "[storage_box]\nnode = \"../etc\"\naddr = \"10.0.0.20\"\nuser = \"u\"\ndir = \"d\"\n";
        assert!(resolve(Some(toml), &Flags::default(), &defaults()).is_err());
    }

    #[test]
    fn storage_box_keep_zero_degrades_to_default() {
        let toml = "[storage_box]\nnode = \"nas\"\naddr = \"10.0.0.20\"\nuser = \"u\"\ndir = \"d\"\nkeep = 0\n";
        let r = resolve(Some(toml), &Flags::default(), &defaults()).expect("resolve");
        assert_eq!(r.config.storage_box.keep, DEFAULT_BOX_KEEP);
        assert!(
            r.warnings.iter().any(|w| w.contains("keep")),
            "{:?}",
            r.warnings
        );
    }

    #[test]
    fn archive_defaults_to_the_85_pct_bound() {
        let r = resolve(None, &Flags::default(), &defaults()).expect("resolve");
        assert_eq!(
            r.config.archive.bound,
            ArchiveBound::Pct(DEFAULT_ARCHIVE_BOUND_PCT)
        );
        assert_eq!(r.config.archive.box_target(), None);
        assert!(r.warnings.is_empty());
    }

    #[test]
    fn archive_bounds_are_exactly_one() {
        // Both bounds refuse (spec #57: "the user enables exactly one").
        let toml = "[archive]\nbound_pct = 80.0\nbound_gb = 500\n";
        let e =
            resolve(Some(toml), &Flags::default(), &defaults()).expect_err("both bounds refuse");
        assert!(e.contains("exactly one bound"), "{e}");
        // Neither bound: the default rides.
        let toml = "[archive]\n";
        let r = resolve(Some(toml), &Flags::default(), &defaults()).expect("resolve");
        assert_eq!(
            r.config.archive.bound,
            ArchiveBound::Pct(DEFAULT_ARCHIVE_BOUND_PCT)
        );
        // The GB bound + the range validation.
        let toml = "[archive]\nbound_gb = 500\n";
        let r = resolve(Some(toml), &Flags::default(), &defaults()).expect("resolve");
        assert_eq!(r.config.archive.bound, ArchiveBound::Gb(500));
        let toml = "[archive]\nbound_pct = 0.0\n";
        assert!(resolve(Some(toml), &Flags::default(), &defaults()).is_err());
        let toml = "[archive]\nbound_pct = 101.0\n";
        assert!(resolve(Some(toml), &Flags::default(), &defaults()).is_err());
        let toml = "[archive]\nbound_gb = 0\n";
        assert!(resolve(Some(toml), &Flags::default(), &defaults()).is_err());
    }

    #[test]
    fn archive_box_designation_is_all_or_nothing() {
        // A partial designation refuses (the push-role precedent).
        let toml = "[archive]\nbox_node = \"nas\"\n";
        let e = resolve(Some(toml), &Flags::default(), &defaults())
            .expect_err("partial designation refuses");
        assert!(e.contains("box_node, box_addr and box_user"), "{e}");
        // The full designation resolves the target.
        let toml =
            "[archive]\nbox_node = \"nas\"\nbox_addr = \"10.0.0.20\"\nbox_user = \"boxuser\"\n";
        let r = resolve(Some(toml), &Flags::default(), &defaults()).expect("resolve");
        let target = r.config.archive.box_target().expect("target");
        assert_eq!(target.node, "nas");
        assert_eq!(target.addr, "10.0.0.20");
        assert_eq!(target.user, "boxuser");
        // A section without a box: the loop stays inert, with a warning.
        let toml = "[archive]\nbound_pct = 80.0\n";
        let r = resolve(Some(toml), &Flags::default(), &defaults()).expect("resolve");
        assert!(r.config.archive.box_target().is_none());
        assert!(
            r.warnings.iter().any(|w| w.contains("no box designated")),
            "{:?}",
            r.warnings
        );
    }

    #[test]
    fn storage_box_archive_dir_validates_the_charset() {
        // The archive dir resolves the box-side landing path: shell
        // metacharacters never ride it (the #93 dir rule).
        let toml =
            "[storage_box]\nreceive = true\ndir = \"snapshots\"\narchive_dir = \"my/archive\"\n";
        let r = resolve(Some(toml), &Flags::default(), &defaults()).expect("resolve");
        assert_eq!(
            r.config.storage_box.archive_dir.as_deref(),
            Some("my/archive")
        );
        let toml =
            "[storage_box]\nreceive = true\ndir = \"snapshots\"\narchive_dir = \"a; rm -rf /\"\n";
        assert!(resolve(Some(toml), &Flags::default(), &defaults()).is_err());
    }

    #[test]
    fn delivery_section_defaults_when_absent() {
        let r = resolve(None, &Flags::default(), &defaults()).expect("resolve");
        assert_eq!(r.config.delivery, DeliveryConfig::default());
        assert!(r.warnings.is_empty());
    }

    #[test]
    fn delivery_section_parses_every_key() {
        let toml = "[delivery]\nwebhook_url = \"https://hook.example/x\"\nntfy_url = \"https://ntfy.sh/t\"\nquiet_start = \"22:00\"\nquiet_end = \"07:00\"\ndeadman_interval_s = 30\n";
        let r = resolve(Some(toml), &Flags::default(), &defaults()).expect("resolve");
        assert_eq!(
            r.config.delivery,
            DeliveryConfig {
                webhook_url: Some("https://hook.example/x".to_owned()),
                ntfy_url: Some("https://ntfy.sh/t".to_owned()),
                quiet_hours: Some(QuietHours {
                    start_min: 1320,
                    end_min: 420
                }),
                deadman_interval_s: 30.0,
            }
        );
        assert!(r.warnings.is_empty(), "{:?}", r.warnings);
    }

    #[test]
    fn delivery_invalid_values_degrade_with_warnings() {
        let toml = "[delivery]\nwebhook_url = \"  \"\nquiet_start = \"25:00\"\nquiet_end = \"07:00\"\ndeadman_interval_s = 0\n";
        let r = resolve(Some(toml), &Flags::default(), &defaults()).expect("resolve");
        let d = &r.config.delivery;
        assert_eq!(d.webhook_url, None);
        assert_eq!(d.quiet_hours, None);
        assert_eq!(d.deadman_interval_s, DEFAULT_DEADMAN_INTERVAL_S);
        assert!(r.warnings.len() >= 3, "{:?}", r.warnings);
    }

    #[test]
    fn delivery_half_set_quiet_hours_disable_with_warning() {
        let toml = "[delivery]\nquiet_start = \"22:00\"\n";
        let r = resolve(Some(toml), &Flags::default(), &defaults()).expect("resolve");
        assert_eq!(r.config.delivery.quiet_hours, None);
        assert!(r.warnings.iter().any(|w| w.contains("both be set")));
    }

    #[test]
    fn delivery_equal_quiet_stops_disable_with_warning() {
        let toml = "[delivery]\nquiet_start = \"22:00\"\nquiet_end = \"22:00\"\n";
        let r = resolve(Some(toml), &Flags::default(), &defaults()).expect("resolve");
        assert_eq!(r.config.delivery.quiet_hours, None);
        assert!(r.warnings.iter().any(|w| w.contains("start equals end")));
    }

    #[test]
    fn failover_keys_resolve_inert_by_default_and_degrade() {
        // Defaults: a 300 s threshold and a 1000-tick replay bound.
        let r = resolve(None, &Flags::default(), &defaults()).expect("resolve");
        assert_eq!(r.config.failover_after_s, DEFAULT_FAILOVER_AFTER_S);
        assert_eq!(
            r.config.failover_buffer_ticks,
            DEFAULT_FAILOVER_BUFFER_TICKS
        );
        // File keys load; invalid values degrade per ADR-0003.
        let r = resolve(
            Some("failover_after_s = 45.0\nfailover_buffer_ticks = 250\n"),
            &Flags::default(),
            &defaults(),
        )
        .expect("resolve");
        assert_eq!(r.config.failover_after_s, 45.0);
        assert_eq!(r.config.failover_buffer_ticks, 250);
        let r = resolve(
            Some("failover_after_s = -1.0\nfailover_buffer_ticks = 0\n"),
            &Flags::default(),
            &defaults(),
        )
        .expect("resolve");
        assert_eq!(r.config.failover_after_s, DEFAULT_FAILOVER_AFTER_S);
        assert_eq!(
            r.config.failover_buffer_ticks,
            DEFAULT_FAILOVER_BUFFER_TICKS
        );
        assert!(r.warnings.iter().any(|w| w.contains("failover_after_s")));
        assert!(
            r.warnings
                .iter()
                .any(|w| w.contains("failover_buffer_ticks"))
        );
    }

    #[test]
    fn storage_box_url_is_the_data_path_address() {
        let toml = "\
[storage_box]
url = \"http://100.1.2.40:8090\"
";
        let r = resolve(Some(toml), &Flags::default(), &defaults()).expect("resolve");
        // A url-only section is the Node-side failover shape: neither
        // the receive nor the push role fires, nothing warns.
        assert_eq!(
            r.config.storage_box.url.as_deref(),
            Some("http://100.1.2.40:8090")
        );
        assert!(r.warnings.is_empty());
        // An empty url degrades to unset.
        let r = resolve(
            Some("[storage_box]\nurl = \"\"\n"),
            &Flags::default(),
            &defaults(),
        )
        .expect("resolve");
        assert!(r.config.storage_box.url.is_none());
        assert!(r.warnings.iter().any(|w| w.contains("storage_box.url")));
    }

    #[test]
    fn agent_hooks_spool_parses_to_the_observe_only_watcher() {
        let toml = r#"
            [agent]
            enabled = true
            hooks_spool = "/var/spool/omp-hooks.jsonl"
        "#;
        let r = resolve(Some(toml), &Flags::default(), &defaults()).expect("resolve");
        assert_eq!(
            r.config.agent.hooks_spool,
            Some(PathBuf::from("/var/spool/omp-hooks.jsonl"))
        );
        // Unset: TUI sessions stay unobserved.
        let r = resolve(
            Some("[agent]\nenabled = true\n"),
            &Flags::default(),
            &defaults(),
        )
        .expect("resolve");
        assert_eq!(r.config.agent.hooks_spool, None);
    }
    #[test]
    fn agent_reply_auth_pin_parses_and_warns_when_incomplete() {
        // The full pin: both keys resolve, no reply-auth warning.
        let toml = r#"
            [agent]
            enabled = true
            slack_user_id = "U123"
            slack_team_id = "T456"
        "#;
        let r = resolve(Some(toml), &Flags::default(), &defaults()).expect("resolve");
        assert_eq!(r.config.agent.slack_user_id.as_deref(), Some("U123"));
        assert_eq!(r.config.agent.slack_team_id.as_deref(), Some("T456"));
        assert!(
            !r.warnings.iter().any(|w| w.contains("slack_")),
            "a complete pin draws no warning: {:?}",
            r.warnings
        );
        // No user pin: fail-closed — every inbound is rejected until set.
        let r = resolve(
            Some("[agent]\nenabled = true\n"),
            &Flags::default(),
            &defaults(),
        )
        .expect("resolve");
        assert!(r.config.agent.slack_user_id.is_none());
        assert!(
            r.warnings
                .iter()
                .any(|w| w.contains("slack_user_id") && w.contains("rejected")),
            "the fail-closed warning: {:?}",
            r.warnings
        );
        // A user pin without the team half: the team dimension is open.
        let r = resolve(
            Some("[agent]\nenabled = true\nslack_user_id = \"U1\"\n"),
            &Flags::default(),
            &defaults(),
        )
        .expect("resolve");
        assert!(
            r.warnings.iter().any(|w| w.contains("slack_team_id")),
            "the incomplete-pin warning: {:?}",
            r.warnings
        );
        // An empty value degrades to unset (the warning fires on it).
        let r = resolve(
            Some("[agent]\nenabled = true\nslack_user_id = \"  \"\n"),
            &Flags::default(),
            &defaults(),
        )
        .expect("resolve");
        assert!(r.config.agent.slack_user_id.is_none());
        assert!(r.warnings.iter().any(|w| w.contains("slack_user_id")));
        // Disabled: the pin keys stay inert, no warnings.
        let r = resolve(
            Some("[agent]\nenabled = false\n"),
            &Flags::default(),
            &defaults(),
        )
        .expect("resolve");
        assert!(
            !r.warnings.iter().any(|w| w.contains("slack_")),
            "a disabled agent draws no pin warning"
        );
    }

    #[test]
    fn fleet_manager_keys_parse_with_defaults_and_warn_on_misconfiguration() {
        // Defaults: ~4 h idle, 1 h proposal expiry, no home repo.
        let r = resolve(
            Some("[agent]\nenabled = true\n"),
            &Flags::default(),
            &defaults(),
        )
        .expect("resolve");
        assert_eq!(r.config.agent.idle_timeout_s, DEFAULT_IDLE_TIMEOUT_S);
        assert_eq!(r.config.agent.proposal_ttl_s, DEFAULT_PROPOSAL_TTL_S);
        assert_eq!(r.config.agent.home_repo, None);
        // Explicit values ride through.
        let toml = r#"
            [agent]
            enabled = true
            home_repo = "home"
            idle_timeout_s = 60.0
            proposal_ttl_s = 120.0
            [[repos]]
            name = "home"
            path = "/home/home"
            auto_start = true
            model = "qwen3"
            engine = "vllm"
        "#;
        let r = resolve(Some(toml), &Flags::default(), &defaults()).expect("resolve");
        assert_eq!(r.config.agent.home_repo.as_deref(), Some("home"));
        assert_eq!(r.config.agent.idle_timeout_s, 60.0);
        assert_eq!(r.config.agent.proposal_ttl_s, 120.0);
        let home = r
            .config
            .repos
            .iter()
            .find(|r| r.name == "home")
            .expect("home");
        assert_eq!(home.model.as_deref(), Some("qwen3"));
        assert_eq!(home.engine.as_deref(), Some("vllm"));
        // A non-positive duration degrades to the default with a warning.
        let r = resolve(
            Some("[agent]\nenabled = true\nidle_timeout_s = 0\n"),
            &Flags::default(),
            &defaults(),
        )
        .expect("resolve");
        assert_eq!(r.config.agent.idle_timeout_s, DEFAULT_IDLE_TIMEOUT_S);
        assert!(
            r.warnings.iter().any(|w| w.contains("idle_timeout_s")),
            "the non-positive warning: {:?}",
            r.warnings
        );
        // A home repo that names nothing declared draws the inert-wake warning.
        let r = resolve(
            Some("[agent]\nenabled = true\nhome_repo = \"ghost\"\n"),
            &Flags::default(),
            &defaults(),
        )
        .expect("resolve");
        assert!(
            r.warnings
                .iter()
                .any(|w| w.contains("home_repo") && w.contains("inert")),
            "the undeclared-home warning: {:?}",
            r.warnings
        );
        // A declared but non-auto-start home repo draws the down-when-needed warning.
        let r = resolve(
            Some("[agent]\nenabled = true\nhome_repo = \"home\"\n[[repos]]\nname = \"home\"\npath = \"/home/home\"\n"),
            &Flags::default(),
            &defaults(),
        )
        .expect("resolve");
        assert!(
            r.warnings
                .iter()
                .any(|w| w.contains("home_repo") && w.contains("auto-start")),
            "the non-auto-start-home warning: {:?}",
            r.warnings
        );
    }
}
