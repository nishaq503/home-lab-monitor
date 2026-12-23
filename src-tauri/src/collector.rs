//! Engine collectors: Engine seam of ADR-0002 (reservation 3).
//!
//! All engine-specific knowledge — Basalt's Prometheus families,
//! `/v1/status`, `/slots`, `/api/monitor` ring; Ollama's `/api/ps`,
//! `/api/tags`, `/api/version` — lives here; store and future server
//! stay engine-agnostic. [`EngineCollector`] is the trait runtime
//! registry ([`create`]) selects from; registered impls:
//! [`BasaltCollector`], [`OllamaCollector`], [`LlamaCollector`],
//! [`VllmCollector`], [`SglangCollector`].

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use regex::Regex;
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Value, json};
use thiserror::Error;

use crate::config::DEFAULT_HTTP_TIMEOUT_S;
use crate::delivery::Delivery;
use crate::rules::{AlertsConfig, RuleEngine};
use crate::secrets::Secret;
use crate::store::{Store, Tick, Turn, now_secs, round3};

/// One poll pass's output: gauge Tick, turn records harvested same pass
/// (best-effort: empty when engine's request ring unavailable), raw
/// `/v1/status` payload whose fields poll loop exposes through
/// [`Poller::snapshot`], the models observed this pass (usage ledger
/// feed, #98), and meta-table entries the poll loop records.
#[derive(Debug)]
pub struct Harvest {
    /// Gauge tick, `ts` stamped at harvest time.
    pub tick: Tick,
    /// Turns from engine's request ring; empty when ring unavailable.
    pub turns: Vec<Turn>,
    /// Models observed loaded or in use this pass — the usage
    /// ledger's feed (#98, spec #57 Family 6): Basalt's request-ring
    /// `model`, Ollama's `/api/ps`, llama.cpp's loaded models. The
    /// poll loop records them through [`Store::record_model_usage`];
    /// duplicates are fine (the ledger upserts to the max timestamp).
    /// Empty when the pass observed no model.
    pub models: Vec<String>,
    /// Raw engine-status payload of successful pass.
    pub status: Value,
    /// Meta-table entries to record this pass (spec #57 churn guard:
    /// engine version lives in meta, #85): `(key, value)` pairs the
    /// poll loop persists through [`Store::set_meta`]; key convention
    /// `engine_version:<engine-id>`. Empty when an Engine records
    /// nothing.
    pub meta: Vec<(String, String)>,
}

/// Engine-collector trait (ADR-0002 seam 3): one impl per engine, selected
/// at runtime from registry by [`create`]. `Send + Sync`: poll loop and
/// server's handler threads share collector's home through [`Poller`], so
/// impls must be thread-safe (the collectors' ureq agents and strings
/// are).
pub trait EngineCollector: Send + Sync {
    /// Registry name; [`ENGINES`] is the `--engine` and `[[engines]]` vocabulary.
    fn name(&self) -> &'static str;

    /// One poll pass: fetch engine surface, build Tick and Turns.
    ///
    /// # Errors
    ///
    /// [`CollectorError`] when engine surface unreachable, answers error
    /// status, or returns malformed payload. Best-effort sources (slots,
    /// request ring) never fail the pass.
    fn harvest(&self) -> Result<Harvest, CollectorError>;
}

/// Why harvest (or construction) failed.
#[derive(Debug, Error)]
pub enum CollectorError {
    /// Engine's HTTP surface unreachable or answered error status.
    #[error("http error: {0}")]
    Http(#[from] ureq::Error),
    /// Response body not valid JSON for its endpoint.
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
    /// `/v1/status` returned non-object payload.
    #[error("unexpected /v1/status payload")]
    BadStatus,
    /// Prometheus pattern failed to compile; patterns are const, so this is
    /// unreachable in practice.
    #[error("prometheus pattern: {0}")]
    Pattern(#[from] regex::Error),
    /// Engine id outside registry vocabulary.
    #[error("unknown engine \"{0}\"")]
    UnknownEngine(String),
    /// Known engine id whose collector has not landed yet: the run
    /// refuses at startup naming the Engine — a declared Engine is
    /// never silently dropped (ticket #60's rule).
    #[error("collector for engine \"{0}\" has not landed yet")]
    NotImplemented(String),
}

/// Known engine ids (spec #57 registry): the `--engine` and `[[engines]]`
/// vocabulary. The config layer validates against this list; every id
/// here has a registered collector (#85–#88).
pub const ENGINES: &[&str] = &[
    "basalt",
    "ollama",
    "llama.cpp",
    "llama.cpp-router",
    "vllm",
    "sglang",
];

/// Liveness probe path per engine id for the shell's "Test connection"
/// (ticket #67): the cheapest always-on endpoint from the spec #57 poll
/// plan. shortcut: the per-engine collectors (#85-88) own engine
/// endpoints — fold this map into them when they land.
pub fn liveness_path(engine: &str) -> Option<&'static str> {
    match engine {
        "basalt" => Some("/health"),
        "ollama" => Some("/api/version"),
        "llama.cpp" => Some("/health"),
        "llama.cpp-router" => Some("/models"),
        "vllm" => Some("/health"),
        "sglang" => Some("/health"),
        _ => None,
    }
}

/// Construct registered collector for `engine` (ADR-0002 seam 3: runtime
/// registry; [`BasaltCollector`], [`OllamaCollector`], [`LlamaCollector`],
/// [`VllmCollector`] and [`SglangCollector`] registered).
///
/// # Errors
///
/// [`CollectorError::UnknownEngine`] for ids outside [`ENGINES`],
/// [`CollectorError::NotImplemented`] for a known id whose collector
/// has not landed (none today — every [`ENGINES`] id is registered),
/// or pattern compilation failure (const patterns — unreachable in
/// practice).
pub fn create(
    engine: &str,
    url: &str,
    http_timeout_s: f64,
) -> Result<Box<dyn EngineCollector>, CollectorError> {
    match engine {
        "basalt" => Ok(Box::new(BasaltCollector::new(url, http_timeout_s)?)),
        "ollama" => Ok(Box::new(OllamaCollector::new(url, http_timeout_s))),
        "llama.cpp" => Ok(Box::new(LlamaCollector::new(url, http_timeout_s, false)?)),
        "llama.cpp-router" => Ok(Box::new(LlamaCollector::new(url, http_timeout_s, true)?)),
        "vllm" => Ok(Box::new(VllmCollector::new(
            url,
            http_timeout_s,
            engine_read_token("vllm"),
        )?)),
        "sglang" => Ok(Box::new(SglangCollector::new(
            url,
            http_timeout_s,
            engine_read_token("sglang"),
        )?)),
        other if ENGINES.contains(&other) => Err(CollectorError::NotImplemented(other.to_owned())),
        other => Err(CollectorError::UnknownEngine(other.to_owned())),
    }
}

/// The Node-local 0600 store's read token for `engine` (ADR-0007):
/// present = the Engine runs with `--api-key`. An absent store or
/// token — or a read failure — degrades to no Bearer header (an
/// Engine without the flag never asks for one: vLLM's poll endpoints
/// stay auth-exempt even with it, #50; SGLang's `/v1/loads` +
/// `/server_info` only guard when it is set, #51), with a warn so a
/// misprovisioned store is visible, never silent.
fn engine_read_token(engine: &str) -> Option<Secret> {
    match crate::secrets::NodeSecrets::open_default() {
        Ok(store) => match store.engine_token(engine) {
            Ok(token) => token,
            Err(e) => {
                tracing::warn!(
                    engine,
                    "engine read token store: {e}; polling without Bearer"
                );
                None
            }
        },
        Err(e) => {
            tracing::warn!(
                engine,
                "secrets store unavailable: {e}; polling without Bearer"
            );
            None
        }
    }
}

/// Per-engine poll state, read by [`Poller::snapshot`] while loops run:
/// liveness plus last fully successful pass's status payload.
#[derive(Default)]
struct PollerState {
    up: bool,
    last_ok_at: Option<f64>,
    last_error: Option<String>,
    status: Option<Value>,
    /// Last detected engine-version change (#94): sticky [from, to]
    /// until the next one — rides the snapshot's liveness entry.
    version_change: Option<(String, String)>,
}

/// One Engine's poll loop: its collector, the store to persist through,
/// the cadence, and liveness state. Shared as `Arc` so [`Poller::run`]
/// gives each Engine its own thread — one slow or hanging Engine never
/// starves the others (HTTP waits are bounded by the ureq timeout).
struct EnginePoller {
    collector: Box<dyn EngineCollector>,
    store: Arc<Store>,
    tick_s: f64,
    state: Mutex<PollerState>,
    rules: Mutex<RuleEngine>,
    /// #95: shared dead-man liveness flag — drops when this loop unwinds.
    alive: Arc<AtomicBool>,
}

impl EnginePoller {
    /// One pass: harvest, persist, record outcome. Failures never
    /// propagate — surface as `up: false` plus error text, Python-era
    /// run-loop bookkeeping (an Engine outage or DB write failure
    /// degrades this Engine's liveness signal instead of killing the
    /// loop — and never another Engine's).
    fn poll_once(&self) {
        // Churn guard (spec #57, #94): the recorded version is the
        // comparison base — a change warns here once and rides the
        // snapshot's additive `version_change` field.
        let mut version_change: Option<(String, String)> = None;
        let result = self
            .collector
            .harvest()
            .map_err(|e| e.to_string())
            .and_then(|h| {
                self.store
                    .record_tick(self.collector.name(), &h.tick)
                    .map_err(|e| e.to_string())?;
                self.store
                    .upsert_turns(&h.turns)
                    .map_err(|e| e.to_string())?;
                // Usage ledger (#98): the pass's observed models ride
                // the existing harvest path — no extra polling.
                self.store
                    .record_model_usage(&h.models, h.tick.ts)
                    .map_err(|e| e.to_string())?;
                for (key, value) in &h.meta {
                    if let Ok(Some(previous)) = self.store.meta_value(key) {
                        if previous != *value {
                            tracing::warn!(
                                engine = self.collector.name(),
                                "engine version changed: {previous} → {value}"
                            );
                            version_change = Some((previous, value.clone()));
                        }
                    }
                    self.store.set_meta(key, value).map_err(|e| e.to_string())?;
                }
                Ok(h)
            });
        let up = result.is_ok();
        // Evaluate the 11 signals against this pass's harvest before the
        // liveness bookkeeping moves the payload (spec #57 Family 2).
        {
            let mut rules = self.lock_rules();
            match &result {
                Ok(h) => rules.evaluate(up, Some(&h.tick), &h.turns, now_secs()),
                Err(_) => rules.evaluate(up, None, &[], now_secs()),
            }
        }
        let mut g = self.lock_state();
        match result {
            Ok(h) => {
                g.up = true;
                g.last_ok_at = Some(now_secs());
                g.last_error = None;
                g.status = Some(h.status);
                if let Some(change) = version_change {
                    g.version_change = Some(change);
                }
            }
            Err(error) => {
                g.up = false;
                g.last_error = Some(error);
            }
        }
    }
    /// Poll loop: one pass per `tick_s`, minus pass's own elapsed time
    /// (floored at 50 ms — Python-era wait). Blocks until process ends;
    /// that is stop signal. Desktop shell keeps polling while dashboard
    /// window hidden (close ≠ quit).
    fn run(&self) {
        // #95 dead-man: the shared alive flag drops when this loop ends
        // by unwinding (a panic) — pings stop, which is the dead-man's
        // alarm. Process exit kills threads without unwinding; pings stop
        // with the process either way. Any Engine's death marks the poller
        // compromised — per-Engine liveness still rides the engine-down rule.
        struct AliveGuard<'a>(&'a AtomicBool);
        impl Drop for AliveGuard<'_> {
            fn drop(&mut self) {
                self.0.store(false, Ordering::Relaxed);
            }
        }
        let _guard = AliveGuard(&*self.alive);
        loop {
            let t0 = now_secs();
            self.poll_once();
            let elapsed = now_secs() - t0;
            std::thread::sleep(Duration::from_secs_f64((self.tick_s - elapsed).max(0.05)));
        }
    }

    /// The frozen `/api/snapshot` `monitor` payload's fields from this
    /// Engine's state: liveness plus last fully successful pass's
    /// status fields — the Python-era `Collector.snapshot()` keys plus
    /// the additive `metrics_disabled` (spec #57 §Degradation: an
    /// Engine whose metrics endpoint is off surfaces the hint here;
    /// null for Engines that report nothing); status fields absent
    /// from the payload are null.
    fn monitor_fields(&self) -> Value {
        let g = self.lock_state();
        let age_s = g.last_ok_at.map(|t| now_secs() - t);
        let field = |key: &str| g.status.as_ref().and_then(|s| s.get(key)).cloned();
        json!({
            "up": g.up,
            "last_ok_at": g.last_ok_at,
            "age_s": age_s,
            "error": g.last_error,
            "model": field("model"),
            "engine": field("engine"),
            "loaded": field("loaded"),
            "loading": field("loading"),
            "asleep": field("asleep"),
            "uptime_s": field("uptime_s"),
            "concurrency": field("concurrency"),
            "activity": field("activity"),
            "context": field("context"),
            "metrics_disabled": field("metrics_disabled"),
        })
    }

    /// This Engine's entry in the additive `engines` liveness map
    /// (ADR-0005: liveness is per-engine — an Engine whose metrics
    /// endpoint is disabled degrades in its own state, never another's).
    /// Status fields stay with the primary Engine's frozen keys;
    /// per-engine status surfaces ride the per-engine collector tickets.
    fn liveness(&self) -> Value {
        let g = self.lock_state();
        let age_s = g.last_ok_at.map(|t| now_secs() - t);
        json!({
            "up": g.up,
            "last_ok_at": g.last_ok_at,
            "age_s": age_s,
            "error": g.last_error,
            // Additive (spec #57 churn guard, #94): the last detected
            // engine-version change [from, to], sticky until the next
            // one — fleet-visible through the snapshot.
            "version_change": g
                .version_change
                .as_ref()
                .map(|(from, to)| json!([from, to])),
        })
    }

    /// State lock. Guarded fields are plain data, so poisoned lock
    /// (reachable only through panic elsewhere in process) still holds
    /// consistent snapshot; recovering is safe.
    fn lock_state(&self) -> MutexGuard<'_, PollerState> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Lock the rule engine, surviving a poisoned sibling lock.
    fn lock_rules(&self) -> MutexGuard<'_, RuleEngine> {
        self.rules
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// Poll fan-out (spec #57 foundation): one process, N Engines — one
/// [`EnginePoller`] per configured Engine, in config order (the first is
/// the primary Engine the frozen `monitor` payload keys describe).
/// Drives each [`EngineCollector`] once per tick, persists every pass
/// through store stamped with its Engine id, serves live liveness/status
/// state as `/api/snapshot` `monitor` payload — Python-era `Collector`,
/// split from Engine trait so seam stays harvest-only.
pub struct Poller {
    engines: Vec<Arc<EnginePoller>>,
    /// Resolved alert-rule config, for the snapshot `alerts` payload.
    alerts: AlertsConfig,
    /// #95 dead-man seam: drops when any Engine poll loop ends by
    /// unwinding — the dead-man stops pinging on silence.
    alive: Arc<AtomicBool>,
}

impl Poller {
    /// Assemble the fan-out from registered collectors — one per
    /// configured Engine, in config order — the store to persist
    /// through, the resolved tick interval in seconds (uniform cadence
    /// across Engines), and the alert delivery layer each Engine's rule
    /// engine drives when present (#95).
    pub fn new(
        collectors: Vec<Box<dyn EngineCollector>>,
        store: Arc<Store>,
        tick_s: f64,
        alerts: AlertsConfig,
        delivery: Option<Arc<Delivery>>,
    ) -> Self {
        let alive = Arc::new(AtomicBool::new(true));
        let engines = collectors
            .into_iter()
            .map(|collector| {
                let name = collector.name();
                Arc::new(EnginePoller {
                    collector,
                    store: Arc::clone(&store),
                    tick_s,
                    state: Mutex::new(PollerState::default()),
                    alive: Arc::clone(&alive),
                    rules: Mutex::new(RuleEngine::new(
                        name.to_owned(),
                        alerts.clone(),
                        Arc::clone(&store),
                        delivery.clone(),
                    )),
                })
            })
            .collect();
        Self {
            engines,
            alerts,
            alive,
        }
    }

    /// One pass per Engine: harvest, persist, record outcome, and
    /// evaluate the alert rules. Engines are independent — one failing
    /// never touches another's state.
    pub fn poll_once(&self) {
        for engine in &self.engines {
            engine.poll_once();
        }
    }

    /// Start the poll loops: one thread per Engine, each passing once
    /// per `tick_s`. Returns immediately — the loops run for the life
    /// of the process; process ending is the stop signal.
    pub fn run(&self) {
        for engine in &self.engines {
            let engine = Arc::clone(engine);
            std::thread::spawn(move || engine.run());
        }
    }

    /// The dead-man's liveness flag (#95): every Engine poll loop drops
    /// it when its loop ends by unwinding.
    pub fn alive(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.alive)
    }

    /// `/api/snapshot` `monitor` payload: the frozen keys describe the
    /// primary (first configured) Engine — a single-Engine config's
    /// payload is exactly the pre-fan-out one — plus the additive
    /// engine-keyed `engines` liveness map (ADR-0005).
    pub fn snapshot(&self) -> Value {
        let mut engines = serde_json::Map::with_capacity(self.engines.len());
        for engine in &self.engines {
            engines.insert(engine.collector.name().to_owned(), engine.liveness());
        }
        let mut payload = self
            .engines
            .first()
            .map_or_else(|| json!({}), |engine| engine.monitor_fields());
        if let Some(map) = payload.as_object_mut() {
            map.insert("engines".to_owned(), json!(engines));
        }
        payload
    }

    /// The resolved alert-rule config (snapshot `alerts.thresholds` /
    /// `alerts.rules` for #95/#96 consumers).
    pub fn alerts_config(&self) -> &AlertsConfig {
        &self.alerts
    }
}

/// Prometheus sample line (name, optional labels, value); Python-era
/// `_PROM_LINE`.
const PROM_LINE_PATTERN: &str =
    r#"^([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{([^}]*)\})?\s+("[^"]*"|\'[^\']*\'|[^\s]+)\s*$"#;
/// Prometheus label pair `name="value"`; Python-era `_PROM_LABEL`.
const PROM_LABEL_PATTERN: &str = r#"(\w+)="([^"]*)""#;

/// Shared ureq agent: per-request global timeout. Config validates the
/// timeout (finite, > 0); the guard keeps public constructors panic-free
/// for out-of-contract values.
fn http_agent(http_timeout_s: f64) -> ureq::Agent {
    let timeout_s = if http_timeout_s.is_finite() && http_timeout_s > 0.0 {
        http_timeout_s
    } else {
        DEFAULT_HTTP_TIMEOUT_S
    };
    ureq::Agent::config_builder()
        .timeout_global(Some(Duration::from_secs_f64(timeout_s)))
        .build()
        .into()
}

/// Basalt's collector: Prometheus families + `/v1/status`, `/slots`,
/// `/api/monitor` ring polling.
pub struct BasaltCollector {
    agent: ureq::Agent,
    base_url: String,
    line_re: Regex,
    label_re: Regex,
}

impl BasaltCollector {
    /// Construct collector for Basalt at `basalt_url` (no trailing slash),
    /// with per-request HTTP timeout.
    ///
    /// # Errors
    ///
    /// Pattern compilation failure — const patterns, unreachable in practice.
    pub fn new(basalt_url: &str, http_timeout_s: f64) -> Result<Self, CollectorError> {
        let agent = http_agent(http_timeout_s);
        Ok(Self {
            agent,
            base_url: basalt_url.to_owned(),
            line_re: Regex::new(PROM_LINE_PATTERN)?,
            label_re: Regex::new(PROM_LABEL_PATTERN)?,
        })
    }

    fn get_text(&self, path: &str, accept: &str) -> Result<String, CollectorError> {
        let base = &self.base_url;
        Ok(self
            .agent
            .get(format!("{base}{path}"))
            .header("Accept", accept)
            .call()?
            .body_mut()
            .read_to_string()?)
    }

    fn get_json(&self, path: &str) -> Result<Value, CollectorError> {
        Ok(serde_json::from_str(
            &self.get_text(path, "application/json")?,
        )?)
    }
}

impl EngineCollector for BasaltCollector {
    fn name(&self) -> &'static str {
        "basalt"
    }

    fn harvest(&self) -> Result<Harvest, CollectorError> {
        let text = self.get_text("/metrics?format=prometheus", "text/plain")?;
        let metrics = parse_prometheus(&text, &self.line_re, &self.label_re);

        let status = self.get_json("/v1/status")?;
        if !status.is_object() {
            return Err(CollectorError::BadStatus);
        }

        // Slots are a bonus: never fail tick over them.
        let slot: Option<Value> = self
            .get_json("/slots")
            .ok()
            .and_then(|got| got.as_array()?.iter().find(|s| s.is_object()).cloned());

        let tick = build_tick(&metrics, &status, slot.as_ref());

        // Turn harvest best-effort too.
        let ring: Vec<Value> = self
            .get_json("/api/monitor")
            .ok()
            .and_then(|mon| mon.get("requests").and_then(Value::as_array).cloned())
            .map_or_default(|requests| requests.into_iter().filter(|r| r.is_object()).collect());
        let turns: Vec<Turn> = ring.iter().map(turn_row).collect();
        // Usage ledger feed (#98): the ring's requests name the model
        // they served — recent requests are the recency signal.
        let models: Vec<String> = ring
            .iter()
            .filter_map(|r| r.get("model").and_then(Value::as_str))
            .map(str::to_owned)
            .collect();

        // Version meta (spec #57 churn guard, #94): /v1/status's
        // `engine` field carries the version (ADR-0002 convention).
        let meta = version_meta(self.name(), str_field(Some(&status), "engine"));
        Ok(Harvest {
            tick,
            turns,
            models,
            status,
            meta,
        })
    }
}

/// Parsed Prometheus families: metric name → rows, in exposition order. A
/// row is label map plus sample value.
type Series = HashMap<String, Vec<(HashMap<String, String>, f64)>>;

/// Parsed Prometheus families: metric name → (labels, value) rows.
struct Metrics {
    series: Series,
}

/// Parse Prometheus text exposition into name → (labels, value) rows,
/// Python-era `parse_prometheus`: comments and malformed lines skipped,
/// values must parse as floats.
fn parse_prometheus(text: &str, line_re: &Regex, label_re: &Regex) -> Metrics {
    let mut series: Series = Series::new();
    for line in text.lines() {
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let Some(caps) = line_re.captures(line) else {
            continue;
        };
        let (Some(name), Some(raw)) = (caps.get(1), caps.get(3)) else {
            continue;
        };
        let Ok(value) = raw.as_str().parse::<f64>() else {
            continue;
        };
        let labels = caps.get(2).map_or_else(HashMap::new, |m| {
            label_re
                .captures_iter(m.as_str())
                .filter_map(|lc| {
                    Some((
                        lc.get(1)?.as_str().to_owned(),
                        lc.get(2)?.as_str().to_owned(),
                    ))
                })
                .collect()
        });
        series
            .entry(name.as_str().to_owned())
            .or_default()
            .push((labels, value));
    }
    Metrics { series }
}

impl Metrics {
    /// Sum over label sets (single-GPU, single-model: just value); None
    /// when family absent.
    fn total(&self, name: &str) -> Option<f64> {
        self.series
            .get(name)
            .map(|rows| rows.iter().map(|(_, v)| *v).sum())
    }

    /// Label value → sample value for labeled family; later rows win
    /// (Python dict semantics).
    fn by_label(&self, name: &str, label: &str) -> HashMap<String, f64> {
        self.series.get(name).map_or_else(HashMap::new, |rows| {
            rows.iter()
                .map(|(labels, v)| (labels.get(label).cloned().unwrap_or_default(), *v))
                .collect()
        })
    }
}

/// Derive load state from status plus optional live slot, Python-era
/// `_derive_state`.
fn derive_state(status: &Value, slot: Option<&Value>) -> String {
    let loading = truthy(status.get("loading"));
    if loading || !truthy(status.get("loaded")) {
        return if loading { "loading" } else { "unloaded" }.to_owned();
    }
    if truthy(status.get("asleep")) {
        return "asleep".to_owned();
    }
    if let Some(state) = slot.and_then(|s| s.get("state")).and_then(Value::as_str)
        && matches!(state, "prefill" | "decoding" | "reading" | "generating")
    {
        return state.to_owned();
    }
    let running = status
        .get("concurrency")
        .and_then(|c| c.get("running"))
        .and_then(Value::as_f64)
        .unwrap_or(0.0);
    if running > 0.0 {
        return "busy".to_owned();
    }
    "idle".to_owned()
}

/// Percent of whole rounded to 3 decimals, Python-era `_pct`: None part
/// or zero/missing whole gives None.
fn pct(part: Option<f64>, whole: Option<f64>) -> Option<f64> {
    let whole = whole.filter(|w| *w != 0.0)?;
    let part = part?;
    Some(round3(part / whole * 100.0))
}

/// Build Tick from parsed metrics, status, optional live slot, Python-era
/// `_build_tick`; `ts` stamped at harvest time.
fn build_tick(metrics: &Metrics, status: &Value, slot: Option<&Value>) -> Tick {
    let mut tick = Tick {
        ts: now_secs(),
        // live speeds
        prefill_tok_s: metrics.total("basalt_prefill_tokens_per_second"),
        decode_tok_s: metrics.total("basalt_decode_tokens_per_second"),
        // context / KV
        kv_used: metrics.total("basalt_kv_cache_used_tokens"),
        kv_capacity: metrics.total("basalt_kv_cache_capacity_tokens"),
        kv_peak: metrics.total("basalt_kv_cache_used_tokens_peak"),
        max_context: metrics.total("basalt_max_context_tokens"),
        cache_pct: pct(
            metrics.total("basalt_prefix_cache_hit_tokens_total"),
            metrics.total("basalt_prefix_cache_query_tokens_total"),
        ),
        // VRAM
        gpu_used: metrics.total("basalt_gpu_memory_used_bytes"),
        gpu_total: metrics.total("basalt_gpu_memory_total_bytes"),
        gpu_peak: metrics.total("basalt_gpu_memory_used_bytes_peak"),
        gpu_util: metrics.total("basalt_gpu_utilization_ratio"),
        gpu_temp: metrics.total("basalt_gpu_temperature_celsius"),
        gpu_power: metrics.total("basalt_gpu_power_watts"),
        // system RAM
        ram_used: metrics.total("basalt_ram_used_bytes"),
        ram_total: metrics.total("basalt_ram_total_bytes"),
        // expert tiers
        expert_slots: metrics.total("basalt_gpu_expert_slots"),
        // health
        preemptions_total: metrics.total("basalt_preemptions_total"),
        preempted_now: metrics.total("basalt_requests_preempted"),
        running: metrics.total("basalt_requests_running"),
        waiting: metrics.total("basalt_requests_waiting"),
        slots: metrics.total("basalt_request_slots"),
        conv_parked: metrics.total("basalt_conversation_cache_parked"),
        conv_bytes: metrics.total("basalt_conversation_cache_bytes"),
        conv_restores: metrics.total("basalt_conversation_cache_restores_total"),
        conv_evictions: metrics.total("basalt_conversation_cache_evictions_total"),
        // drafting + token totals
        draft_total: metrics.total("basalt_draft_tokens_total"),
        draft_accepted: metrics.total("basalt_draft_tokens_accepted_total"),
        prompt_tokens_total: metrics.total("basalt_prompt_tokens_total"),
        generation_tokens_total: metrics.total("basalt_generation_tokens_total"),
        // state
        model_state: Some(derive_state(status, slot)),
        uptime_s: status.get("uptime_s").and_then(Value::as_f64),
        requests_total: status
            .get("activity")
            .and_then(|a| a.get("requests"))
            .and_then(Value::as_f64),
        in_flight: status
            .get("activity")
            .and_then(|a| a.get("in_flight"))
            .and_then(Value::as_f64),
        ..Tick::default()
    };

    // live slot rows
    if let Some(slot) = slot {
        tick.slot_tok_s = opt_f64(slot.get("tok_s"));
        tick.slot_ctx = opt_f64(slot.get("ctx_used"));
        tick.slot_reused = opt_f64(slot.get("reused"));
    }

    let gpu_parts = metrics.by_label("basalt_gpu_memory_part_bytes", "part");
    tick.gpu_experts = gpu_parts.get("experts").copied();
    tick.gpu_kv = gpu_parts.get("kv").copied();
    tick.gpu_other = gpu_parts.get("other").copied();
    let ram_parts = metrics.by_label("basalt_ram_part_bytes", "part");
    tick.ram_experts = ram_parts.get("experts").copied();
    tick.ram_page_cache = ram_parts.get("page_cache").copied();
    tick.ram_other = ram_parts.get("other").copied();

    let looks = metrics.by_label("basalt_expert_lookups_total", "tier");
    tick.look_vram = looks.get("vram").copied();
    tick.look_ram = looks.get("ram").copied();
    tick.look_ssd = looks.get("ssd").copied();
    tick.look_peer = looks.get("peer").copied();
    let look_total = looks.values().copied().filter(|v| *v != 0.0).sum::<f64>();
    tick.expert_hit_pct = pct(
        looks.get("vram").copied(),
        if look_total == 0.0 {
            None
        } else {
            Some(look_total)
        },
    );

    let kv_ref = metrics.by_label("basalt_kv_refused_total", "reason");
    tick.kv_refused_admit = kv_ref.get("admit").copied();
    tick.kv_refused_grow = kv_ref.get("grow").copied();
    let q_ref = metrics.by_label("basalt_queue_refused_total", "reason");
    tick.queue_refused_full = q_ref.get("full").copied();
    tick.queue_refused_timeout = q_ref.get("timeout").copied();

    tick.draft_acc_pct = pct(tick.draft_accepted, tick.draft_total);
    tick
}

/// Map one `/api/monitor` request object to a Turn, Python-era
/// `_turn_row`.
fn turn_row(r: &Value) -> Turn {
    let usage = r.get("usage");
    let details = usage.and_then(|u| u.get("prompt_tokens_details"));
    let cdetails = usage.and_then(|u| u.get("completion_tokens_details"));
    let timings = r.get("timings");
    Turn {
        id: r
            .get("id")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned(),
        started_at: opt_f64(r.get("started_at")),
        finished_at: opt_f64(r.get("finished_at")),
        state: r.get("state").and_then(Value::as_str).map(str::to_owned),
        http_status: opt_i64(r.get("http_status")),
        path: r.get("path").and_then(Value::as_str).map(str::to_owned),
        stream: Some(i64::from(truthy(r.get("stream")))),
        error: r.get("error").and_then(Value::as_str).map(str::to_owned),
        prompt_tokens: opt_i64(usage.and_then(|u| u.get("prompt_tokens"))),
        cached_tokens: opt_i64(details.and_then(|d| d.get("cached_tokens"))),
        completion_tokens: opt_i64(usage.and_then(|u| u.get("completion_tokens"))),
        reasoning_tokens: opt_i64(cdetails.and_then(|d| d.get("reasoning_tokens"))),
        prompt_n: opt_i64(timings.and_then(|t| t.get("prompt_n"))),
        cache_n: opt_i64(timings.and_then(|t| t.get("cache_n"))),
        prompt_ms: opt_f64(timings.and_then(|t| t.get("prompt_ms"))),
        prompt_per_second: opt_f64(timings.and_then(|t| t.get("prompt_per_second"))),
        predicted_n: opt_i64(timings.and_then(|t| t.get("predicted_n"))),
        predicted_ms: opt_f64(timings.and_then(|t| t.get("predicted_ms"))),
        predicted_per_second: opt_f64(timings.and_then(|t| t.get("predicted_per_second"))),
        wallclock_s: opt_f64(r.get("wallclock_s")),
        first_token_s: opt_f64(r.get("first_token_s")),
        draft_n: opt_i64(timings.and_then(|t| t.get("draft_n"))),
        draft_n_accepted: opt_i64(timings.and_then(|t| t.get("draft_n_accepted"))),
    }
}

/// Python truthiness for optional JSON value: missing/null/false/0/""/[]/{}
/// are false.
fn truthy(v: Option<&Value>) -> bool {
    match v {
        None | Some(Value::Null | Value::Bool(false)) => false,
        Some(Value::Bool(true)) => true,
        Some(Value::Number(n)) => n.as_f64().is_some_and(|f| f != 0.0),
        Some(Value::String(s)) => !s.is_empty(),
        Some(Value::Array(a)) => !a.is_empty(),
        Some(Value::Object(o)) => !o.is_empty(),
    }
}

/// Optional float from JSON value.
fn opt_f64(v: Option<&Value>) -> Option<f64> {
    v.and_then(Value::as_f64)
}

/// Optional integer from JSON value. Basalt sends integers for every
/// integer-typed field; float here would mean wire-format change.
fn opt_i64(v: Option<&Value>) -> Option<i64> {
    v.and_then(Value::as_i64)
}

/// Ollama's collector: `/api/ps` + `/api/tags` + `/api/version` — the
/// entire shipping surface (spec #57 poll plan, source #48). No
/// `/metrics` exists (PR ollama/ollama#16998 unmerged — standalone
/// watch #56), so throughput/latency columns stay NULL: a documented
/// gap, never an error. GPU state is whatever Ollama discovered at its
/// own startup (`size_vram`); a backend install needs an Ollama restart
/// to take effect (#48) — the monitor polls passively, never probes.
pub struct OllamaCollector {
    agent: ureq::Agent,
    base_url: String,
}

/// `/api/version` payload: the server's version string.
#[derive(Deserialize)]
struct OllamaVersion {
    version: String,
}

/// `/api/ps` payload: models loaded in memory right now.
#[derive(Deserialize)]
struct OllamaPs {
    models: Vec<OllamaLoadedModel>,
}

/// One loaded model: name plus the VRAM it occupies — Ollama's own
/// startup GPU discovery (#48), read passively.
#[derive(Deserialize)]
struct OllamaLoadedModel {
    name: String,
    /// VRAM bytes; f64 matches the tick column, JSON integers exact below 2^53.
    #[serde(default)]
    size_vram: Option<f64>,
}

/// `/api/tags` payload: models installed on disk.
#[derive(Deserialize)]
struct OllamaTags {
    models: Vec<OllamaTaggedModel>,
}

#[derive(Deserialize)]
struct OllamaTaggedModel {
    name: String,
}

impl OllamaCollector {
    /// Construct collector for Ollama at `base_url` (no trailing slash),
    /// with per-request HTTP timeout.
    pub fn new(base_url: &str, http_timeout_s: f64) -> Self {
        Self {
            agent: http_agent(http_timeout_s),
            base_url: base_url.to_owned(),
        }
    }

    fn get_json<T: DeserializeOwned>(&self, path: &str) -> Result<T, CollectorError> {
        let base = &self.base_url;
        Ok(serde_json::from_str(
            &self
                .agent
                .get(format!("{base}{path}"))
                .header("Accept", "application/json")
                .call()?
                .body_mut()
                .read_to_string()?,
        )?)
    }
}

impl EngineCollector for OllamaCollector {
    fn name(&self) -> &'static str {
        "ollama"
    }

    fn harvest(&self) -> Result<Harvest, CollectorError> {
        // Version is the liveness probe (the shell's connection test
        // probes the same path): an unreachable server fails the pass
        // here, never silently.
        let version: OllamaVersion = self.get_json("/api/version")?;
        let ps: OllamaPs = self.get_json("/api/ps")?;
        // Installed models are inventory: a broken listing never fails
        // the pass (Basalt's slots/ring bonus pattern).
        let tags: Option<Vec<String>> = self
            .get_json::<OllamaTags>("/api/tags")
            .ok()
            .map(|t| t.models.into_iter().map(|m| m.name).collect());

        // gpu_used = the VRAM loaded models occupy (`size_vram`, bytes);
        // device-level totals are not exposed, so gpu_total and friends
        // stay NULL.
        let vram: Vec<f64> = ps.models.iter().filter_map(|m| m.size_vram).collect();
        let gpu_used = (!vram.is_empty()).then(|| vram.iter().copied().sum());
        let loaded: Vec<String> = ps.models.into_iter().map(|m| m.name).collect();
        let first_model = loaded.first().map(String::as_str);

        // Usage ledger feed (#98): loaded models are the recency
        // signal — Ollama keeps recently used models loaded (#48).
        let models = loaded.clone();

        let tick = Tick {
            ts: now_secs(),
            // Ollama exposes no request activity: loaded models read
            // idle, none read unloaded — never "busy" (no visibility).
            model_state: Some(
                (if loaded.is_empty() {
                    "unloaded"
                } else {
                    "idle"
                })
                .to_owned(),
            ),
            gpu_used,
            ..Tick::default()
        };

        let status = json!({
            // Frozen monitor keys: what the dashboard reads. `engine`
            // carries the version (ADR-0002's Basalt convention).
            "model": first_model,
            "engine": version.version.as_str(),
            "loaded": !loaded.is_empty(),
            // Additive keys: the full listings for per-engine consumers.
            "models": loaded,
            "tags": tags,
        });

        Ok(Harvest {
            tick,
            turns: Vec::new(),
            models,
            status,
            // Version into meta (spec #57 churn guard): the store's
            // meta table records it; the status payload surfaces it.
            meta: vec![("engine_version:ollama".to_owned(), version.version)],
        })
    }
}

/// llama.cpp's collector, both modes of one Engine (#86, spec #57 poll
/// plan, source #49): **standalone** (`--metrics`' `/metrics`, `/props`,
/// `/health`) and **router** (`GET /models` catalog, then per loaded
/// model `/metrics?model={id}&autoload=false` + `/props?model={id}`).
/// The mode is the configured engine id — `llama.cpp` vs
/// `llama.cpp-router` (#79's process-cmdline marker rule stays in the
/// verb adapters, where the management plane needs it; the collector's
/// seam is HTTP, and the registry vocabulary already names the mode).
///
/// Live-verified facts baked in (build 12977, #49 + upstream source):
/// the registry prefixes every family with `llamacpp:` (15 families,
/// no histograms); metrics are **off by default** — `/metrics` answers
/// 501, a degradation (state gauge + NULL metrics + hint), never a
/// CRITICAL; the router **autoloads on GET** (#23096), so EVERY
/// router scrape carries `?autoload=false` and a 400 means the model
/// is not loaded → skip it. A scrape of a *sleeping* child still
/// wakes it (the wake rides the child's task queue, past the router's
/// autoload check) — docs/future-work.md.
pub struct LlamaCollector {
    agent: ureq::Agent,
    base_url: String,
    /// Configured as `llama.cpp-router`: catalog + per-model scraping.
    router: bool,
    line_re: Regex,
    label_re: Regex,
    /// Last observed metrics-disabled state; the hint logs only on
    /// transition (a 1 Hz warn would be log spam — the additive
    /// snapshot field carries the steady state).
    metrics_off: Mutex<Option<bool>>,
    /// Family churn guard (#94): required-family absence counting.
    /// llama.cpp exposes no histograms (#49), so no reset guard.
    churn: Mutex<ChurnGuard>,
}

/// The llama-server flag that enables the metrics endpoint — the hint
///'s "engine flag to enable" (spec #57 §Degradation).
const LLAMA_METRICS_FLAG: &str = "--metrics";

/// The exposition namespace build 12977's registry prefixes every
/// family with (`llamacpp:prompt_tokens_total`, pinned by upstream's
/// `test_metrics.py`); stripped at parse so bare registry spellings
/// match too.
const LLAMA_NAMESPACE: &str = "llamacpp:";

/// GET outcome: the 2xx body, or the response's status code — ureq
/// surfaces 4xx/5xx as `Error::StatusCode` and drops the body, and the
/// code is the whole signal here (llama.cpp: 400 = model not loaded,
/// 501 = metrics off; vLLM: 5xx on /metrics = degraded).
enum Fetch {
    Body(String),
    Status(u16),
}

impl LlamaCollector {
    /// Construct collector for llama.cpp at `base_url` (no trailing
    /// slash), with per-request HTTP timeout; `router` selects the
    /// router-mode plan (`llama.cpp-router` id).
    ///
    /// # Errors
    ///
    /// Pattern compilation failure — const patterns, unreachable in practice.
    pub fn new(base_url: &str, http_timeout_s: f64, router: bool) -> Result<Self, CollectorError> {
        let agent = http_agent(http_timeout_s);
        Ok(Self {
            agent,
            base_url: base_url.to_owned(),
            router,
            line_re: Regex::new(PROM_LINE_PATTERN)?,
            label_re: Regex::new(PROM_LABEL_PATTERN)?,
            metrics_off: Mutex::new(None),
            churn: Mutex::new(ChurnGuard::default()),
        })
    }

    fn get(&self, path: &str) -> Result<Fetch, CollectorError> {
        // Model ids ride the query raw: HF-style ids (`org/repo:quant`)
        // use only query-legal characters, the way the router's own
        // clients address them.
        let url = format!("{}{}", self.base_url, path);
        match self.agent.get(url).call() {
            Ok(mut response) => Ok(Fetch::Body(response.body_mut().read_to_string()?)),
            Err(ureq::Error::StatusCode(code)) => Ok(Fetch::Status(code)),
            Err(e) => Err(CollectorError::Http(e)),
        }
    }

    /// Required GET: a non-2xx answer fails the pass (Basalt's
    /// required-endpoint rule); the status becomes the error.
    fn get_required(&self, path: &str) -> Result<String, CollectorError> {
        match self.get(path)? {
            Fetch::Body(body) => Ok(body),
            Fetch::Status(code) => Err(CollectorError::Http(ureq::Error::StatusCode(code))),
        }
    }

    fn get_json_required<T: DeserializeOwned>(&self, path: &str) -> Result<T, CollectorError> {
        Ok(serde_json::from_str(&self.get_required(path)?)?)
    }

    /// Best-effort JSON GET: any failure (status or malformed body) is
    /// `None` — the bonus-endpoint rule never fails the tick.
    fn get_json(&self, path: &str) -> Result<Option<Value>, CollectorError> {
        match self.get(path)? {
            Fetch::Body(body) => Ok(serde_json::from_str(&body).ok()),
            Fetch::Status(_) => Ok(None),
        }
    }

    /// Parse one exposition and strip the namespace prefix, so family
    /// lookups match either spelling.
    fn parse_metrics(&self, text: &str) -> Metrics {
        let mut metrics = parse_prometheus(text, &self.line_re, &self.label_re);
        metrics.series = metrics
            .series
            .into_iter()
            .map(|(name, rows)| {
                (
                    name.strip_prefix(LLAMA_NAMESPACE)
                        .unwrap_or(&name)
                        .to_owned(),
                    rows,
                )
            })
            .collect();
        metrics
    }

    /// The metrics-off hint, logged only on the transition into the
    /// disabled state (the steady state rides the additive snapshot
    /// field; a 1 Hz warn would be log spam); a poisoned lock degrades
    /// the hint, never the pass.
    fn log_metrics_hint(&self, disabled: Option<bool>) {
        let mut last = self
            .metrics_off
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if disabled == Some(true) && *last != Some(true) {
            tracing::warn!(
                engine = self.name(),
                "llama.cpp metrics endpoint disabled; start llama-server with {LLAMA_METRICS_FLAG} to enable"
            );
        }
        *last = disabled;
    }

    fn harvest_standalone(&self) -> Result<Harvest, CollectorError> {
        // Liveness first — the shell's connection test probes the same
        // path; an unreachable server fails the pass here.
        self.get_required("/health")?;
        // Identity and version are bonus (never fail the tick).
        let props = self.get_json("/props")?;
        let model_path = str_field(props.as_ref(), "model_path");
        let version = str_field(props.as_ref(), "build_info");

        let mut models = Vec::new();
        let metrics_disabled = match self.get("/metrics")? {
            Fetch::Body(text) => {
                models.push(self.parse_metrics(&text));
                Some(false)
            }
            // 501: metrics off by default — degrade, never fail (#49).
            Fetch::Status(501) => Some(true),
            Fetch::Status(code) => {
                return Err(CollectorError::Http(ureq::Error::StatusCode(code)));
            }
        };
        self.log_metrics_hint(metrics_disabled);
        // Churn guard (#94): required-family absence over the scraped
        // exposition; metrics off (no scrape) stays silent — the hint
        // carries that state.
        churn_pass(self.name(), &self.churn, &LLAMA_REQUIRED_FAMILIES, &models);

        let state = if total_sum(&models, "requests_processing").is_some_and(|v| v > 0.0) {
            "busy"
        } else {
            // Metrics off (or quiet): the server serves its model with
            // no activity visibility — idle, the Ollama convention.
            "idle"
        };
        let tick = build_llama_tick(&models, state);

        // Usage ledger feed (#98): the standalone server's identity is
        // its launch model path — the plane's identification of it.
        let observed: Vec<String> = model_path.iter().cloned().collect();

        let mut status = json!({
            // A standalone server that answers /health serves its model.
            "model": model_path,
            "engine": version,
            "loaded": true,
        });
        add_metrics_hint(&mut status, metrics_disabled, LLAMA_METRICS_FLAG);

        Ok(Harvest {
            tick,
            turns: Vec::new(),
            models: observed,
            status,
            meta: version_meta(self.name(), version),
        })
    }

    fn harvest_router(&self) -> Result<Harvest, CollectorError> {
        // The catalog is the liveness probe — the shell's connection
        // test probes the same path.
        let catalog: Value = self.get_json_required("/models")?;
        // Lenient catalog: entries without a usable id/state are
        // dropped; a 200 with an unexpected shape reads as no models.
        let catalog_models: Vec<(String, String)> = catalog
            .get("data")
            .and_then(Value::as_array)
            .map_or_default(|entries| {
                entries
                    .iter()
                    .filter_map(|m| {
                        let id = m.get("id").and_then(Value::as_str)?.to_owned();
                        let state = m
                            .get("status")
                            .and_then(|s| s.get("value"))
                            .and_then(Value::as_str)
                            .unwrap_or("unloaded")
                            .to_owned();
                        Some((id, state))
                    })
                    .collect()
            });

        let mut scraped: Vec<Metrics> = Vec::new();
        let mut rows: Vec<Value> = Vec::with_capacity(catalog_models.len());
        let mut any_loaded = false;
        let mut any_loading = false;
        let mut metrics_off = false;
        let mut version = None;
        for (id, state) in &catalog_models {
            let mut row = json!({ "id": id, "state": state });
            if state == "loaded" {
                any_loaded = true;
                // EVERY router scrape carries ?autoload=false: a scrape
                // must never load a model (autoload-on-GET, #23096).
                match self.get(&format!("/metrics?model={id}&autoload=false"))? {
                    Fetch::Body(text) => {
                        scraped.push(self.parse_metrics(&text));
                        // The child's props: identity + context, bonus.
                        if let Some(props) =
                            self.get_json(&format!("/props?model={id}&autoload=false"))?
                        {
                            if let Some(path) = str_field(Some(&props), "model_path") {
                                row["model_path"] = json!(path);
                            }
                            if let Some(ctx) = props.get("n_ctx") {
                                row["n_ctx"] = ctx.clone();
                            }
                            if version.is_none() {
                                version = str_field(Some(&props), "build_info");
                            }
                        }
                    }
                    // 400: not loaded (raced an unload, or gone from
                    // the catalog) — skip; 501: metrics off engine-wide.
                    Fetch::Status(400) => {}
                    Fetch::Status(501) => metrics_off = true,
                    // A sick child degrades its own row, never the pass.
                    Fetch::Status(_) => {}
                }
            } else if state == "loading" {
                any_loading = true;
            }
            rows.push(row);
        }

        let metrics_disabled = if metrics_off {
            Some(true)
        } else if scraped.is_empty() {
            // No loaded model scraped: no evidence either way.
            None
        } else {
            Some(false)
        };
        self.log_metrics_hint(metrics_disabled);
        // Churn guard (#94): required-family absence over the scraped
        // models; nothing loaded/off stays silent — the hint carries it.
        churn_pass(self.name(), &self.churn, &LLAMA_REQUIRED_FAMILIES, &scraped);

        let state = if any_loaded {
            if total_sum(&scraped, "requests_processing").is_some_and(|v| v > 0.0) {
                "busy"
            } else {
                "idle"
            }
        } else if any_loading {
            "loading"
        } else {
            "unloaded"
        };
        let tick = build_llama_tick(&scraped, state);

        let mut status = json!({
            "model": catalog_models.iter().find(|(_, s)| s == "loaded").map(|(id, _)| id.as_str()),
            "engine": version,
            "loaded": any_loaded,
            // Additive: per-loaded-model state, catalog order.
            "models": rows,
        });
        add_metrics_hint(&mut status, metrics_disabled, LLAMA_METRICS_FLAG);

        // Usage ledger feed (#98): the catalog's loaded models are
        // the recency signal.
        let models: Vec<String> = catalog_models
            .iter()
            .filter(|(_, s)| s == "loaded")
            .map(|(id, _)| id.clone())
            .collect();

        Ok(Harvest {
            tick,
            turns: Vec::new(),
            models,
            status,
            meta: version_meta(self.name(), version),
        })
    }
}

impl EngineCollector for LlamaCollector {
    fn name(&self) -> &'static str {
        if self.router {
            "llama.cpp-router"
        } else {
            "llama.cpp"
        }
    }

    fn harvest(&self) -> Result<Harvest, CollectorError> {
        if self.router {
            self.harvest_router()
        } else {
            self.harvest_standalone()
        }
    }
}

/// Cross-model total: the sum of each scraped model's family value
/// (every llama.cpp family is unlabeled); None when no model exposed it.
fn total_sum(models: &[Metrics], family: &str) -> Option<f64> {
    let values: Vec<f64> = models.iter().filter_map(|m| m.total(family)).collect();
    (!values.is_empty()).then(|| values.iter().copied().sum())
}

/// Cross-model high-water: the maximum — `n_tokens_max` is a per-model
/// high-water mark, and summing those would mean nothing.
fn total_max(models: &[Metrics], family: &str) -> Option<f64> {
    models
        .iter()
        .filter_map(|m| m.total(family))
        .max_by(f64::total_cmp)
}

/// Build the llama.cpp Tick from the scraped models (standalone: one,
/// router: the loaded ones). Mapping per
/// `docs/research/engine-metric-surfaces.md`: throughput gauges, token
/// totals, cache hit ratio via cached/(cached+total), queue gauges,
/// high-water KV, draft family; the GAP families have no Basalt
/// column, and everything unexposed stays NULL. `ts` stamped at
/// harvest time.
fn build_llama_tick(models: &[Metrics], model_state: &str) -> Tick {
    let cached = total_sum(models, "prompt_tokens_cached_total");
    let prompt_total = total_sum(models, "prompt_tokens_total");
    let cache_whole = match (cached, prompt_total) {
        (Some(cached), Some(total)) => Some(cached + total),
        _ => None,
    };
    let draft_total = total_sum(models, "spec_decode_num_draft_tokens_total");
    let draft_accepted = total_sum(models, "spec_decode_num_accepted_tokens_total");
    Tick {
        ts: now_secs(),
        // live speeds (average-throughput gauges)
        prefill_tok_s: total_sum(models, "prompt_tokens_seconds"),
        decode_tok_s: total_sum(models, "predicted_tokens_seconds"),
        // KV high-water only: llama.cpp exposes no used/capacity gauge
        kv_peak: total_max(models, "n_tokens_max"),
        cache_pct: pct(cached, cache_whole),
        // queue
        running: total_sum(models, "requests_processing"),
        in_flight: total_sum(models, "requests_processing"),
        waiting: total_sum(models, "requests_deferred"),
        // preemption: newer builds only (absent in 12977 → NULL)
        preemptions_total: total_sum(models, "kv_preemptions_total"),
        // token totals
        prompt_tokens_total: prompt_total,
        generation_tokens_total: total_sum(models, "tokens_predicted_total"),
        // drafting
        draft_total,
        draft_accepted,
        draft_acc_pct: pct(draft_accepted, draft_total),
        // state
        model_state: Some(model_state.to_owned()),
        ..Tick::default()
    }
}

/// Non-empty string field of an optional JSON object.
fn str_field(obj: Option<&Value>, key: &str) -> Option<String> {
    obj.and_then(|o| o.get(key))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

/// The metrics-off hint's additive status keys: `metrics_disabled`
/// whenever known, the enable flag alongside it when disabled.
fn add_metrics_hint(status: &mut Value, disabled: Option<bool>, flag: &str) {
    if let Some(off) = disabled {
        status["metrics_disabled"] = json!(off);
        if off {
            status["metrics_enable_flag"] = json!(flag);
        }
    }
}

/// The version meta entry (spec #57 churn guard), when a version was
/// read this pass.
fn version_meta(engine: &str, version: Option<String>) -> Vec<(String, String)> {
    version
        .map(|v| vec![(format!("engine_version:{engine}"), v)])
        .unwrap_or_default()
}

/// The nine quantile columns' histogram inputs per Engine (spec #57
/// Foundation): the #50/#51-exact latency-histogram families in
/// TTFT/TPOT/e2e order. Phase families + true windowed quantiles are
/// deferred (histogram wave 2).
const VLLM_QUANTILE_FAMILIES: [&'static str; 3] = [
    "vllm:time_to_first_token_seconds",
    "vllm:request_time_per_output_token_seconds",
    "vllm:e2e_request_latency_seconds",
];
const SGLANG_QUANTILE_FAMILIES: [&'static str; 3] = [
    "time_to_first_token_seconds",
    "request_time_per_output_token_seconds",
    "e2e_request_latency_seconds",
];

/// One cumulative histogram family's buckets + sample total: `_bucket`
/// rows aggregated by `le` across label sets (the `Metrics::total`
/// convention — counts add, boundaries are shared), sorted ascending;
/// the total from `_count`, falling back to the widest bucket. None
/// when the family is absent.
fn family_histogram(metrics: &Metrics, family: &str) -> Option<(Vec<(f64, f64)>, f64)> {
    // Bucket counts per family are small; a linear scan beats the
    // f64-keyed maps (f64 is neither Ord nor Hash + Eq).
    let mut buckets: Vec<(f64, f64)> = Vec::new();
    for (labels, v) in metrics.series.get(&format!("{family}_bucket"))?.iter() {
        let Some(le) = labels.get("le").and_then(|le| le.parse::<f64>().ok()) else {
            continue;
        };
        match buckets.iter_mut().find(|(boundary, _)| *boundary == le) {
            Some((_, cum)) => *cum += v,
            None => buckets.push((le, *v)),
        }
    }
    let total = metrics
        .series
        .get(&format!("{family}_count"))
        .map(|rows| rows.iter().map(|(_, v)| *v).sum())
        .or_else(|| buckets.iter().map(|(_, cum)| *cum).max_by(f64::total_cmp))?;
    buckets.sort_by(|a, b| a.0.total_cmp(&b.0));
    Some((buckets, total))
}

/// Prometheus `histogram_quantile` semantics: linear interpolation
/// inside the bucket holding the φ quantile of the cumulative counts
/// (the first bucket's lower bound is 0); estimates round to 3 dp like
/// the other derived columns.
///
/// shortcut: a quantile landing in the `+Inf` bucket clamps to the
/// widest finite boundary — SQLite REAL cannot carry infinity;
/// Prometheus itself returns +Inf there.
fn histogram_quantile(phi: f64, buckets: &[(f64, f64)], total: f64) -> Option<f64> {
    if total <= 0.0 {
        return None;
    }
    let target = phi * total;
    let mut prev_le = 0.0;
    let mut prev_count = 0.0;
    for &(le, cum) in buckets {
        if le.is_infinite() {
            return Some(round3(prev_le));
        }
        if cum >= target {
            let in_bucket = cum - prev_count;
            let frac = if in_bucket > 0.0 {
                (target - prev_count) / in_bucket
            } else {
                1.0
            };
            return Some(round3(prev_le + (le - prev_le) * frac));
        }
        prev_le = le;
        prev_count = cum;
    }
    None
}

/// Cumulative-histogram reset guard (spec #57: the nine quantile
/// columns are cumulative-since-start; #47/#75's mechanism applies —
/// a family whose sample total drops below its previous observation
/// estimates nothing on that pass (the straddling window never counts
/// from zero) and re-baselines. Absence ends the series: a
/// reappearance is a first observation again, never a reset.
#[derive(Default)]
struct HistogramGuard {
    prev: HashMap<String, f64>,
}

impl HistogramGuard {
    /// The family's cumulative-since-start p50/p90/p99 this pass,
    /// applying the reset guard.
    fn quantiles(&mut self, metrics: Option<&Metrics>, family: &str) -> [Option<f64>; 3] {
        let Some((buckets, total)) = metrics.and_then(|m| family_histogram(m, family)) else {
            self.prev.remove(family);
            return [None, None, None];
        };
        let reset = self.prev.get(family).is_some_and(|prev| total < *prev);
        self.prev.insert(family.to_owned(), total);
        if reset {
            return [None, None, None];
        }
        [
            histogram_quantile(0.5, &buckets, total),
            histogram_quantile(0.9, &buckets, total),
            histogram_quantile(0.99, &buckets, total),
        ]
    }
}

/// The nine cumulative-since-start quantile estimates (spec #57
/// Foundation): TTFT/TPOT/e2e × p50/p90/p99, one latency-histogram
/// family each; per family NULL when absent, sample-less, or the
/// reset guard flagged a reset this pass.
#[derive(Clone, Copy, Default)]
struct Quantiles {
    ttft_p50: Option<f64>,
    ttft_p90: Option<f64>,
    ttft_p99: Option<f64>,
    tpot_p50: Option<f64>,
    tpot_p90: Option<f64>,
    tpot_p99: Option<f64>,
    e2e_p50: Option<f64>,
    e2e_p90: Option<f64>,
    e2e_p99: Option<f64>,
}

impl Quantiles {
    /// One pass's estimates for an Engine's quantile families, under
    /// the reset guard.
    fn harvest(
        metrics: Option<&Metrics>,
        guard: &mut HistogramGuard,
        families: [&'static str; 3],
    ) -> Self {
        let [ttft_p50, ttft_p90, ttft_p99] = guard.quantiles(metrics, families[0]);
        let [tpot_p50, tpot_p90, tpot_p99] = guard.quantiles(metrics, families[1]);
        let [e2e_p50, e2e_p90, e2e_p99] = guard.quantiles(metrics, families[2]);
        Self {
            ttft_p50,
            ttft_p90,
            ttft_p99,
            tpot_p50,
            tpot_p90,
            tpot_p99,
            e2e_p50,
            e2e_p90,
            e2e_p99,
        }
    }
}

/// Churn guard (spec #57 Foundation): a REQUIRED family absent N
/// consecutive ticks → one rate-limited warn per absence episode —
/// the crossing tick warns, further absent ticks stay silent, and a
/// reappearance re-arms. No new alert tier: #33's rule engine stays
/// 11 signals. Required/optional marks per
/// `docs/research/engine-metric-surfaces.md` §churn-guard family
/// marks; optional families (SGLang's lazy trio, build-conditional
/// families) are silent by design.
const CHURN_ABSENT_TICKS: usize = 3;

/// Required families per Engine (#94): the consumed families the live
/// explorations verified unconditionally present (#50's idle vLLM
/// exposition, #51's non-lazy SGLang families, #49/#86's 15-family
/// llama.cpp build).
const VLLM_REQUIRED_FAMILIES: [&'static str; 9] = [
    "vllm:time_to_first_token_seconds",
    "vllm:request_time_per_output_token_seconds",
    "vllm:e2e_request_latency_seconds",
    "vllm:num_requests_running",
    "vllm:num_requests_waiting",
    "vllm:prompt_tokens_total",
    "vllm:generation_tokens_total",
    "vllm:prompt_tokens_cached_total",
    "vllm:engine_sleep_state",
];
const SGLANG_REQUIRED_FAMILIES: [&'static str; 11] = [
    "time_to_first_token_seconds",
    "request_time_per_output_token_seconds",
    "e2e_request_latency_seconds",
    "num_running_reqs",
    "num_queue_reqs",
    "prompt_tokens_total",
    "generation_tokens_total",
    "num_requests_total",
    "kv_used_tokens",
    "max_total_num_tokens",
    "gen_throughput",
];
const LLAMA_REQUIRED_FAMILIES: [&'static str; 10] = [
    "prompt_tokens_total",
    "prompt_tokens_cached_total",
    "prompt_tokens_seconds",
    "predicted_tokens_seconds",
    "n_tokens_max",
    "requests_processing",
    "requests_deferred",
    "tokens_predicted_total",
    "spec_decode_num_draft_tokens_total",
    "spec_decode_num_accepted_tokens_total",
];

#[derive(Default)]
struct ChurnGuard {
    absent: HashMap<&'static str, usize>,
}

impl ChurnGuard {
    /// Record one tick's family presence against `required`; returns
    /// the families that just crossed the N-consecutive absence
    /// threshold (the count keeps climbing while absent, so each
    /// episode warns exactly once).
    fn evaluate(
        &mut self,
        required: &[&'static str],
        present: impl Fn(&str) -> bool,
    ) -> Vec<&'static str> {
        let mut crossed = Vec::new();
        for &family in required {
            if present(family) {
                self.absent.remove(family);
                continue;
            }
            let count = {
                let entry = self.absent.entry(family).or_insert(0);
                *entry += 1;
                *entry
            };
            if count == CHURN_ABSENT_TICKS {
                crossed.push(family);
            }
        }
        crossed
    }
}

/// A family's presence in an exposition: counters/gauges under the
/// bare name, histogram families under their `_bucket`/`_sum`/`_count`
/// children (the base name never appears for a histogram).
fn family_present(metrics: &Metrics, family: &str) -> bool {
    ["", "_bucket", "_sum", "_count"]
        .iter()
        .any(|suffix| metrics.series.contains_key(&format!("{family}{suffix}")))
}

/// One Engine's churn-guard pass over its scraped expositions: no
/// exposition (metrics off/degraded) → the degradation hint carries
/// that state, stay silent.
fn churn_pass(
    engine: &str,
    churn: &Mutex<ChurnGuard>,
    required: &[&'static str],
    metrics: &[Metrics],
) {
    if metrics.is_empty() {
        return;
    }
    let crossed = churn
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .evaluate(required, |family| {
            metrics.iter().any(|m| family_present(m, family))
        });
    for family in crossed {
        tracing::warn!(
            engine,
            family,
            "required metric family absent {CHURN_ABSENT_TICKS} consecutive ticks — engine exposition churn?"
        );
    }
}

/// vLLM's collector: `/metrics` (the default-on Prometheus exposition)
/// + `/health` liveness + `/version` (spec #57 poll plan, source #50).
///
/// Live-verified facts baked in (0.34.0, #50): every family carries
/// the `vllm:` prefix; `--api-key` covers only the `/v1`, `/v2`,
/// `/inference` and `/cohere` prefixes — the poll endpoints stay
/// auth-exempt even with the flag, but a stored token rides every
/// request uniformly (ADR-0007: the Node-local 0600 store holds it,
/// never config). The model name rides the families' `model_name`
/// label; while idle no sample exists yet, so `model` stays null —
/// never fabricated. Sleep is the one-hot `engine_sleep_state`
/// gauge; `/health` + `/metrics` stay 200 while asleep, and polling
/// never wakes (passive — #79's sleep/wake verbs are the management
/// plane's, dev-mode-gated).
pub struct VllmCollector {
    agent: ureq::Agent,
    base_url: String,
    /// The Bearer credential from the Node-local 0600 store
    /// (ADR-0007), present when the Engine runs with `--api-key`.
    /// Read once at construction; `Secret`'s redacted Debug keeps it
    /// out of logs, and it never rides a tick.
    api_token: Option<Secret>,
    line_re: Regex,
    label_re: Regex,
    /// Last observed metrics-disabled state; the hint logs only on
    /// transition (a 1 Hz warn would be log spam — the additive
    /// snapshot field carries the steady state).
    metrics_off: Mutex<Option<bool>>,
    /// Cumulative-histogram reset guard + family churn guard (#94).
    hist: Mutex<HistogramGuard>,
    churn: Mutex<ChurnGuard>,
}

/// `/version` payload: the server's version string (#50:
/// `{"version":"0.34.0"}`).
#[derive(Deserialize)]
struct VllmVersion {
    version: String,
}

impl VllmCollector {
    /// Construct collector for vLLM at `base_url` (no trailing
    /// slash), with per-request HTTP timeout and the store-held
    /// Bearer token (`None` when no token is stored).
    ///
    /// # Errors
    ///
    /// Pattern compilation failure — const patterns, unreachable in
    /// practice.
    pub fn new(
        base_url: &str,
        http_timeout_s: f64,
        api_token: Option<Secret>,
    ) -> Result<Self, CollectorError> {
        Ok(Self {
            agent: http_agent(http_timeout_s),
            base_url: base_url.to_owned(),
            api_token,
            line_re: Regex::new(PROM_LINE_PATTERN)?,
            label_re: Regex::new(PROM_LABEL_PATTERN)?,
            metrics_off: Mutex::new(None),
            hist: Mutex::new(HistogramGuard::default()),
            churn: Mutex::new(ChurnGuard::default()),
        })
    }

    fn get(&self, path: &str) -> Result<Fetch, CollectorError> {
        let url = format!("{}{}", self.base_url, path);
        let mut request = self.agent.get(url);
        if let Some(token) = &self.api_token {
            // Uniform Bearer: the poll endpoints are auth-exempt even
            // with --api-key (#50), so the header is harmless there
            // and required wherever the flag does cover.
            request = request.header("Authorization", format!("Bearer {}", token.expose()));
        }
        match request.call() {
            Ok(mut response) => Ok(Fetch::Body(response.body_mut().read_to_string()?)),
            Err(ureq::Error::StatusCode(code)) => Ok(Fetch::Status(code)),
            Err(e) => Err(CollectorError::Http(e)),
        }
    }

    /// Required GET: a non-2xx answer fails the pass (the liveness
    /// rule); the status becomes the error.
    fn get_required(&self, path: &str) -> Result<String, CollectorError> {
        match self.get(path)? {
            Fetch::Body(body) => Ok(body),
            Fetch::Status(code) => Err(CollectorError::Http(ureq::Error::StatusCode(code))),
        }
    }

    /// The metrics-failure hint, logged only on the transition into
    /// the disabled state; a poisoned lock degrades the hint, never
    /// the pass.
    fn log_metrics_hint(&self, disabled: bool) {
        let mut last = self
            .metrics_off
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if disabled && *last != Some(true) {
            tracing::warn!(
                engine = self.name(),
                "vllm /metrics is default-on (#50) and has no enable flag: \
                 a failing endpoint degrades the tick (metrics NULL) until it answers"
            );
        }
        *last = Some(disabled);
    }
}

impl EngineCollector for VllmCollector {
    fn name(&self) -> &'static str {
        "vllm"
    }

    fn harvest(&self) -> Result<Harvest, CollectorError> {
        // Liveness first — /health is the shell's connection-test
        // probe (liveness_path); an unreachable server fails the pass
        // here, never silently.
        self.get_required("/health")?;
        // Version is bonus (never fails the tick).
        let version = match self.get("/version")? {
            Fetch::Body(body) => serde_json::from_str::<VllmVersion>(&body)
                .ok()
                .map(|v| v.version)
                .filter(|v| !v.is_empty()),
            Fetch::Status(_) => None,
        };
        // /metrics is default-on with no enable flag (#50): a failing
        // endpoint degrades — tick persists, metrics NULL, liveness
        // up (spec #57 §Degradation) — never fails the pass.
        let (metrics, metrics_disabled) = match self.get("/metrics")? {
            Fetch::Body(text) => (
                Some(parse_prometheus(&text, &self.line_re, &self.label_re)),
                false,
            ),
            Fetch::Status(_) => (None, true),
        };
        self.log_metrics_hint(metrics_disabled);
        // Quantiles (#94): cumulative-since-start estimates from the
        // #50-exact latency histograms under the reset guard; phase
        // families + windowed quantiles are deferred (wave 2).
        let quantiles = {
            let mut guard = self
                .hist
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            Quantiles::harvest(metrics.as_ref(), &mut guard, VLLM_QUANTILE_FAMILIES)
        };
        // Churn guard (#94): required-family absence, silent while
        // metrics are degraded — the hint carries that state.
        let scraped: &[Metrics] = match metrics.as_ref() {
            Some(m) => std::slice::from_ref(m),
            None => &[],
        };
        churn_pass(self.name(), &self.churn, &VLLM_REQUIRED_FAMILIES, scraped);

        // Sleep: one-hot gauge (awake | weights_offloaded |
        // discard_all), registered even without the sleep flag (#50).
        let sleep_states: HashMap<String, f64> = metrics.as_ref().map_or_else(HashMap::new, |m| {
            m.by_label("vllm:engine_sleep_state", "sleep_state")
        });
        let asleep = (!sleep_states.is_empty())
            .then(|| sleep_states.get("awake").copied().unwrap_or(0.0) < 1.0);
        let running = metrics
            .as_ref()
            .and_then(|m| m.total("vllm:num_requests_running"));
        let model_state = if asleep == Some(true) {
            "asleep"
        } else if running.is_some_and(|v| v > 0.0) {
            "busy"
        } else {
            // No activity visibility (metrics degraded, or quiet):
            // idle, the Ollama convention.
            "idle"
        };
        let tick = build_vllm_tick(metrics.as_ref(), model_state, &quantiles);

        // The model name rides the families' model_name label (#50);
        // absent while idle (no samples yet) — null then.
        let model = metrics.as_ref().and_then(|m| {
            m.series
                .values()
                .flatten()
                .find_map(|(labels, _)| labels.get("model_name").map(String::as_str))
        });

        let status = json!({
            // Frozen monitor keys: what the dashboard reads. `engine`
            // carries the version (ADR-0002's Basalt convention).
            "model": model,
            "engine": version,
            // A server answering /health serves its single restart-
            // static model (#50: model swap = restart).
            "loaded": true,
            "asleep": asleep,
            // Additive: vLLM always knows its metrics state.
            "metrics_disabled": metrics_disabled,
        });

        Ok(Harvest {
            tick,
            // No request ring exists (#50): turns stay empty.
            turns: Vec::new(),
            // Single-model engine — no usage ledger feed (#98).
            models: Vec::new(),
            status,
            meta: version_meta(self.name(), version),
        })
    }
}

/// Build the vLLM Tick from the scraped exposition. Mapping per #50's
/// live-verified names and `docs/research/engine-metric-surfaces.md`
/// §4: queue gauges, token totals, cache share (cached ⊆ prompt
/// total — vllm/v1/metrics/stats.py asserts it), preemptions,
/// spec-decode drafts. The #50-exact latency histograms feed the nine
/// additive quantile columns (#94): TTFT/TPOT/e2e populate
/// cumulative-since-start under the reset guard; the phase families
/// (queue/prefill/decode/inference/render) stay deferred (wave 2).
/// Everything vLLM does not expose — hardware, KV token counts (only
/// the % gauge), request slots, throughput gauges (absent in 0.34.0's
/// exposition), the outcome counter `request_success_total` (GAP per
/// the mapping doc) — stays NULL, never fabricated;
/// `admission_rejections_total`' reasons (max_num_queued_reqs |
/// max_num_queued_tokens) do not map 1:1 onto Basalt's four refused
/// columns, so they stay NULL rather than guessed. `ts` stamped at
/// harvest time.
fn build_vllm_tick(metrics: Option<&Metrics>, model_state: &str, quantiles: &Quantiles) -> Tick {
    let family = |name: &str| metrics.and_then(|m| m.total(name));
    let cached = family("vllm:prompt_tokens_cached_total");
    let prompt_total = family("vllm:prompt_tokens_total");
    let draft_total = family("vllm:spec_decode_num_draft_tokens_total");
    let draft_accepted = family("vllm:spec_decode_num_accepted_tokens_total");
    Tick {
        ts: now_secs(),
        cache_pct: pct(cached, prompt_total),
        preemptions_total: family("vllm:num_preemptions_total"),
        running: family("vllm:num_requests_running"),
        // In-flight = running (llama.cpp's convention: one gauge).
        in_flight: family("vllm:num_requests_running"),
        waiting: family("vllm:num_requests_waiting"),
        draft_total,
        draft_accepted,
        draft_acc_pct: pct(draft_accepted, draft_total),
        prompt_tokens_total: prompt_total,
        generation_tokens_total: family("vllm:generation_tokens_total"),
        // Quantiles (#94): cumulative-since-start, reset-guarded.
        ttft_p50: quantiles.ttft_p50,
        ttft_p90: quantiles.ttft_p90,
        ttft_p99: quantiles.ttft_p99,
        tpot_p50: quantiles.tpot_p50,
        tpot_p90: quantiles.tpot_p90,
        tpot_p99: quantiles.tpot_p99,
        e2e_p50: quantiles.e2e_p50,
        e2e_p90: quantiles.e2e_p90,
        e2e_p99: quantiles.e2e_p99,
        model_state: Some(model_state.to_owned()),
        ..Tick::default()
    }
}

/// SGLang's collector: `/metrics` (opt-in `--enable-metrics`) +
/// `/v1/loads` (the always-on JSON poll surface) + `/server_info`
/// (spec #57 poll plan, source #51).
///
/// Live-verified facts baked in (1.0.1, #51): families carry the
/// `sglang:` prefix; `/metrics` is **default-off** — the route is
/// unregistered without the flag and answers 404, a degradation
/// (state gauges from the always-on `/v1/loads` + NULL metrics +
/// hint), never a CRITICAL; lazily-created families
/// (`cached_tokens_total`, `num_aborted_requests_total`, …) appear
/// only after the triggering event — an idle scrape missing them is
/// normal, never an error. `/metrics` + `/health` are probe-exempt
/// (open even with keys set, #51); `/v1/loads` + `/server_info`
/// carry the stored Bearer only when `--api-key` is set (ADR-0007).
/// `frontend_queue_depth` does not exist; the real per-stage signals
/// are the `num_*_queue_reqs` gauges (mapped additively below) plus
/// `per_stage_req_latency_seconds{stage}` — the latter is a quantile
/// input #94 populates the nine additive columns from.
pub struct SglangCollector {
    agent: ureq::Agent,
    base_url: String,
    /// The Bearer credential from the Node-local 0600 store
    /// (ADR-0007), present when the Engine runs with `--api-key`.
    /// Read once at construction; `Secret`'s redacted Debug keeps it
    /// out of logs, and it never rides a tick. Rides `/v1/loads` +
    /// `/server_info` only — `/metrics` + `/health` are probe-exempt.
    api_token: Option<Secret>,
    line_re: Regex,
    label_re: Regex,
    /// Last observed metrics-disabled state; the hint logs only on
    /// transition (a 1 Hz warn would be log spam — the additive
    /// snapshot field carries the steady state).
    metrics_off: Mutex<Option<bool>>,
    /// Cumulative-histogram reset guard + family churn guard (#94).
    hist: Mutex<HistogramGuard>,
    churn: Mutex<ChurnGuard>,
}

/// The launch flag that enables the metrics endpoint — the hint's
/// "engine flag to enable" (spec #57 §Degradation).
const SGLANG_METRICS_FLAG: &str = "--enable-metrics";

/// The exposition namespace SGLang prefixes every family with
/// (`sglang:num_running_reqs`, #51); stripped at parse so bare
/// spellings match too.
const SGLANG_NAMESPACE: &str = "sglang:";

impl SglangCollector {
    /// Construct collector for SGLang at `base_url` (no trailing
    /// slash), with per-request HTTP timeout and the store-held
    /// Bearer token (`None` when no token is stored).
    ///
    /// # Errors
    ///
    /// Pattern compilation failure — const patterns, unreachable in
    /// practice.
    pub fn new(
        base_url: &str,
        http_timeout_s: f64,
        api_token: Option<Secret>,
    ) -> Result<Self, CollectorError> {
        Ok(Self {
            agent: http_agent(http_timeout_s),
            base_url: base_url.to_owned(),
            api_token,
            line_re: Regex::new(PROM_LINE_PATTERN)?,
            label_re: Regex::new(PROM_LABEL_PATTERN)?,
            metrics_off: Mutex::new(None),
            hist: Mutex::new(HistogramGuard::default()),
            churn: Mutex::new(ChurnGuard::default()),
        })
    }

    fn get(&self, path: &str, bearer: bool) -> Result<Fetch, CollectorError> {
        let url = format!("{}{}", self.base_url, path);
        let mut request = self.agent.get(url);
        if bearer {
            // The token exists only when the Engine runs with
            // `--api-key` (#51's auth model: the flag guards the
            // regular API, and `/v1/loads` + `/server_info` are
            // regular routes). `/metrics` + `/health` stay
            // probe-exempt and never carry it.
            if let Some(token) = &self.api_token {
                request = request.header("Authorization", format!("Bearer {}", token.expose()));
            }
        }
        match request.call() {
            Ok(mut response) => Ok(Fetch::Body(response.body_mut().read_to_string()?)),
            Err(ureq::Error::StatusCode(code)) => Ok(Fetch::Status(code)),
            Err(e) => Err(CollectorError::Http(e)),
        }
    }

    /// Required GET: a non-2xx answer fails the pass (the liveness
    /// rule); the status becomes the error.
    fn get_required(&self, path: &str) -> Result<String, CollectorError> {
        match self.get(path, false)? {
            Fetch::Body(body) => Ok(body),
            Fetch::Status(code) => Err(CollectorError::Http(ureq::Error::StatusCode(code))),
        }
    }

    /// Best-effort JSON GET: any failure (status or malformed body) is
    /// `None` — the bonus-endpoint rule never fails the tick.
    fn get_json(&self, path: &str, bearer: bool) -> Result<Option<Value>, CollectorError> {
        match self.get(path, bearer)? {
            Fetch::Body(body) => Ok(serde_json::from_str(&body).ok()),
            Fetch::Status(_) => Ok(None),
        }
    }

    /// Parse one exposition and strip the namespace prefix, so family
    /// lookups match either spelling.
    fn parse_metrics(&self, text: &str) -> Metrics {
        let mut metrics = parse_prometheus(text, &self.line_re, &self.label_re);
        metrics.series = metrics
            .series
            .into_iter()
            .map(|(name, rows)| {
                (
                    name.strip_prefix(SGLANG_NAMESPACE)
                        .unwrap_or(&name)
                        .to_owned(),
                    rows,
                )
            })
            .collect();
        metrics
    }

    /// The metrics-off hint, logged only on the transition into the
    /// disabled state (the steady state rides the additive snapshot
    /// field; a 1 Hz warn would be log spam); a poisoned lock degrades
    /// the hint, never the pass.
    fn log_metrics_hint(&self, disabled: bool) {
        let mut last = self
            .metrics_off
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if disabled && *last != Some(true) {
            tracing::warn!(
                engine = self.name(),
                "sglang /metrics is default-off; start the server with {SGLANG_METRICS_FLAG} to enable"
            );
        }
        *last = Some(disabled);
    }
}

impl EngineCollector for SglangCollector {
    fn name(&self) -> &'static str {
        "sglang"
    }

    fn harvest(&self) -> Result<Harvest, CollectorError> {
        // Liveness first — /health is the shell's connection-test
        // probe (liveness_path) and probe-exempt (#51); an
        // unreachable server fails the pass here, never silently.
        self.get_required("/health")?;
        // /v1/loads: the always-on JSON poll surface (#51) — version
        // (churn-guard meta) plus the per-rank state gauges that keep
        // the tick alive when /metrics is off. Bonus: never fails the
        // pass.
        let loads = self.get_json("/v1/loads", true)?;
        let version = str_field(loads.as_ref(), "version");
        // /server_info: the server-args dump (keys redacted, #51) —
        // the launch model path is the identity of this restart-
        // static server. Bonus: never fails the pass.
        let server_info = self.get_json("/server_info", true)?;
        let model = str_field(server_info.as_ref(), "model_path");
        // /metrics is default-off (the route is unregistered without
        // --enable-metrics and answers 404, #51): any non-2xx answer
        // degrades — tick persists, metrics NULL, liveness up (spec
        // #57 §Degradation) — never fails the pass. Probe-exempt.
        let (metrics, metrics_disabled) = match self.get("/metrics", false)? {
            Fetch::Body(text) => (Some(self.parse_metrics(&text)), false),
            Fetch::Status(_) => (None, true),
        };
        self.log_metrics_hint(metrics_disabled);
        // Quantiles (#94): cumulative-since-start estimates from the
        // #51-exact latency histograms under the reset guard; phase
        // families + windowed quantiles are deferred (wave 2).
        let quantiles = {
            let mut guard = self
                .hist
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            Quantiles::harvest(metrics.as_ref(), &mut guard, SGLANG_QUANTILE_FAMILIES)
        };
        // Churn guard (#94): required-family absence, silent while
        // metrics are degraded — the hint carries that state; SGLang's
        // lazy trio is optional by mark.
        let scraped: &[Metrics] = match metrics.as_ref() {
            Some(m) => std::slice::from_ref(m),
            None => &[],
        };
        churn_pass(self.name(), &self.churn, &SGLANG_REQUIRED_FAMILIES, scraped);

        // State gauges: the metrics exposition first; the always-on
        // /v1/loads ranks are the fallback that keeps them alive when
        // metrics are off (spec #57 §Degradation: the tick persists
        // with state gauges).
        let running = metrics
            .as_ref()
            .and_then(|m| m.total("num_running_reqs"))
            .or_else(|| sum_loads(loads.as_ref(), "num_running_reqs"));
        let waiting = metrics
            .as_ref()
            .and_then(|m| m.total("num_queue_reqs"))
            .or_else(|| sum_loads(loads.as_ref(), "num_waiting_reqs"));
        let model_state = if running.is_some_and(|v| v > 0.0) {
            "busy"
        } else {
            // No activity visibility (metrics degraded, or quiet):
            // idle, the Ollama convention.
            "idle"
        };
        let tick = build_sglang_tick(metrics.as_ref(), running, waiting, model_state, &quantiles);

        let mut status = json!({
            // Frozen monitor keys: what the dashboard reads. `engine`
            // carries the version (ADR-0002's Basalt convention).
            "model": model,
            "engine": version,
            // A server answering /health serves its single restart-
            // static model (#51: model swap = restart).
            "loaded": true,
        });
        add_metrics_hint(&mut status, Some(metrics_disabled), SGLANG_METRICS_FLAG);
        // The real per-stage queue signals (#51: the `num_*_queue_reqs`
        // gauges — `frontend_queue_depth` does not exist). Additive:
        // exposed families only; an idle scrape maps none, and an
        // engine without metrics has no expositions at all.
        if let Some(queues) = stage_queues(metrics.as_ref()) {
            status["stage_queues"] = queues;
        }

        Ok(Harvest {
            tick,
            // No request ring exists (#51): turns stay empty.
            turns: Vec::new(),
            // Single-model engine — no usage ledger feed (#98).
            models: Vec::new(),
            status,
            meta: version_meta(self.name(), version),
        })
    }
}

/// Sum one per-dp-rank `/v1/loads` field across ranks (the ranks are
/// the multi-DP expositions' rows; the monitor is single-model, so
/// ranks sum — the `Metrics::total` convention).
fn sum_loads(loads: Option<&Value>, field: &str) -> Option<f64> {
    let values: Vec<f64> = loads?
        .get("loads")
        .and_then(Value::as_array)?
        .iter()
        .filter_map(|rank| rank.get(field).and_then(Value::as_f64))
        .collect();
    (!values.is_empty()).then(|| values.iter().copied().sum())
}

/// The `num_*_queue_reqs` gauges as one map (family name → value),
/// None when the scrape exposes none — the lazy-feature rule reads
/// absence as no signal, never an error (#51).
fn stage_queues(metrics: Option<&Metrics>) -> Option<Value> {
    let mut queues = serde_json::Map::new();
    for (name, rows) in &metrics?.series {
        if name.starts_with("num_") && name.ends_with("_queue_reqs") {
            queues.insert(
                name.clone(),
                json!(rows.iter().map(|(_, v)| *v).sum::<f64>()),
            );
        }
    }
    (!queues.is_empty()).then(|| Value::Object(queues))
}

/// Build the SGLang Tick from the scraped exposition plus the state
/// gauges (metrics-first, `/v1/loads` fallback). Mapping per #51's
/// live-verified names and `docs/research/engine-metric-surfaces.md`
/// §5: queue gauges, token totals, KV used/capacity, generation
/// throughput, the request counter; cache share via cached ⊆ prompt.
/// The latency histograms feed the nine additive quantile columns
/// (#94): TTFT/TPOT/e2e populate cumulative-since-start under the
/// reset guard; per-stage latency stays deferred (wave 2). Lazily-
/// created families (`cached_tokens_total`, …) absent from an idle
/// scrape stay NULL — never fabricated. What SGLang does not expose
/// — GPU memory/temp/power/util, RAM, slots, a prefill-rate gauge,
/// cumulative draft counters (only active-config gauges) — stays NULL
/// too. `ts` stamped at harvest time.
fn build_sglang_tick(
    metrics: Option<&Metrics>,
    running: Option<f64>,
    waiting: Option<f64>,
    model_state: &str,
    quantiles: &Quantiles,
) -> Tick {
    let family = |name: &str| metrics.and_then(|m| m.total(name));
    let cached = family("cached_tokens_total");
    let prompt_total = family("prompt_tokens_total");
    Tick {
        ts: now_secs(),
        // The one throughput gauge SGLang has (no prefill-rate gauge).
        decode_tok_s: family("gen_throughput"),
        kv_used: family("kv_used_tokens"),
        kv_capacity: family("max_total_num_tokens"),
        cache_pct: pct(cached, prompt_total),
        running,
        // In-flight = running (llama.cpp's convention: one gauge).
        in_flight: running,
        waiting,
        requests_total: family("num_requests_total"),
        prompt_tokens_total: prompt_total,
        generation_tokens_total: family("generation_tokens_total"),
        // Quantiles (#94): cumulative-since-start, reset-guarded.
        ttft_p50: quantiles.ttft_p50,
        ttft_p90: quantiles.ttft_p90,
        ttft_p99: quantiles.ttft_p99,
        tpot_p50: quantiles.tpot_p50,
        tpot_p90: quantiles.tpot_p90,
        tpot_p99: quantiles.tpot_p99,
        e2e_p50: quantiles.e2e_p50,
        e2e_p90: quantiles.e2e_p90,
        e2e_p99: quantiles.e2e_p99,
        model_state: Some(model_state.to_owned()),
        ..Tick::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::MIN_TICK_S;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tiny_http::{Response, Server};
    #[test]
    fn parse_prometheus_reads_names_labels_and_values() {
        let text = "# HELP basalt_decode_tokens_per_second tok/s\n\
basalt_decode_tokens_per_second 12.5\n\
basalt_gpu_memory_part_bytes{part=\"experts\",kind=\"x\"} 7\n\
basalt_gpu_memory_part_bytes{part=\"kv\"} 3\n\
this is not a prometheus line\n\
basalt_broken abc\n\
basalt_quoted \"5\"\n";
        let line_re = regex::Regex::new(PROM_LINE_PATTERN).expect("line pattern");
        let label_re = regex::Regex::new(PROM_LABEL_PATTERN).expect("label pattern");
        let m = parse_prometheus(text, &line_re, &label_re);
        assert_eq!(m.total("basalt_decode_tokens_per_second"), Some(12.5));
        assert_eq!(m.total("basalt_gpu_memory_part_bytes"), Some(10.0));
        let parts = m.by_label("basalt_gpu_memory_part_bytes", "part");
        assert_eq!(parts.get("experts"), Some(&7.0));
        assert_eq!(parts.get("kv"), Some(&3.0));
        assert_eq!(m.total("basalt_missing"), None);
        assert!(m.by_label("basalt_missing", "part").is_empty());
        assert_eq!(m.total("basalt_broken"), None);
        assert_eq!(m.total("basalt_quoted"), None);
    }

    #[test]
    fn derive_state_covers_the_python_ladder() {
        let loaded = serde_json::json!({"loaded": true});
        let decoding = serde_json::json!({"state": "decoding"});
        assert_eq!(
            derive_state(&serde_json::json!({"loading": true}), None),
            "loading"
        );
        assert_eq!(
            derive_state(
                &serde_json::json!({"loading": false, "loaded": false}),
                None
            ),
            "unloaded"
        );
        assert_eq!(derive_state(&serde_json::json!({}), None), "unloaded");
        assert_eq!(
            derive_state(&serde_json::json!({"asleep": true, "loaded": true}), None),
            "asleep"
        );
        assert_eq!(derive_state(&loaded, Some(&decoding)), "decoding");
        assert_eq!(
            derive_state(
                &serde_json::json!({"loaded": true, "concurrency": {"running": 1}}),
                Some(&serde_json::json!({"state": "queued"}))
            ),
            "busy"
        );
        assert_eq!(derive_state(&loaded, None), "idle");
    }

    #[test]
    fn pct_matches_python_rounding() {
        assert_eq!(pct(None, Some(10.0)), None);
        assert_eq!(pct(Some(1.0), None), None);
        assert_eq!(pct(Some(1.0), Some(0.0)), None);
        assert_eq!(pct(Some(1.0), Some(3.0)), Some(33.333));
        assert_eq!(pct(Some(2.0), Some(3.0)), Some(66.667));
    }

    #[test]
    fn turn_row_maps_the_monitor_request_shape() {
        let r = serde_json::json!({
            "id": "req-9",
            "started_at": 1.5,
            "finished_at": 2.5,
            "state": "done",
            "http_status": 200,
            "path": "/v1/chat/completions",
            "stream": true,
            "error": null,
            "usage": {
                "prompt_tokens": 10,
                "completion_tokens": 5,
                "prompt_tokens_details": {"cached_tokens": 4},
                "completion_tokens_details": {"reasoning_tokens": 2}
            },
            "timings": {
                "prompt_n": 10,
                "cache_n": 4,
                "prompt_ms": 100.5,
                "prompt_per_second": 99.5,
                "predicted_n": 5,
                "predicted_ms": 50.25,
                "predicted_per_second": 100.0,
                "draft_n": 3,
                "draft_n_accepted": 2
            },
            "wallclock_s": 3.0,
            "first_token_s": 0.5
        });
        let t = turn_row(&r);
        assert_eq!(t.id, "req-9");
        assert_eq!(t.started_at, Some(1.5));
        assert_eq!(t.finished_at, Some(2.5));
        assert_eq!(t.state.as_deref(), Some("done"));
        assert_eq!(t.http_status, Some(200));
        assert_eq!(t.path.as_deref(), Some("/v1/chat/completions"));
        assert_eq!(t.stream, Some(1));
        assert_eq!(t.error, None);
        assert_eq!(t.prompt_tokens, Some(10));
        assert_eq!(t.cached_tokens, Some(4));
        assert_eq!(t.completion_tokens, Some(5));
        assert_eq!(t.reasoning_tokens, Some(2));
        assert_eq!(t.prompt_n, Some(10));
        assert_eq!(t.cache_n, Some(4));
        assert_eq!(t.prompt_ms, Some(100.5));
        assert_eq!(t.prompt_per_second, Some(99.5));
        assert_eq!(t.predicted_n, Some(5));
        assert_eq!(t.predicted_ms, Some(50.25));
        assert_eq!(t.predicted_per_second, Some(100.0));
        assert_eq!(t.draft_n, Some(3));
        assert_eq!(t.draft_n_accepted, Some(2));
        assert_eq!(t.wallclock_s, Some(3.0));
        assert_eq!(t.first_token_s, Some(0.5));

        // Missing fields stay None; falsy stream flag stores 0.
        let t2 = turn_row(&serde_json::json!({"id": "req-10", "stream": false}));
        assert_eq!(t2.stream, Some(0));
        assert_eq!(t2.started_at, None);
        assert_eq!(t2.state, None);
    }

    #[test]
    fn registry_constructs_the_registered_collectors() {
        assert_eq!(
            ENGINES,
            [
                "basalt",
                "ollama",
                "llama.cpp",
                "llama.cpp-router",
                "vllm",
                "sglang"
            ]
        );
        assert!(ENGINES.contains(&crate::config::DEFAULT_ENGINE));
        let c = create("basalt", "http://127.0.0.1:9", 3.0).expect("basalt");
        assert_eq!(c.name(), "basalt");
        let o = create("ollama", "http://127.0.0.1:9", 3.0).expect("ollama");
        assert_eq!(o.name(), "ollama");
        let l = create("llama.cpp", "http://127.0.0.1:9", 3.0).expect("llama.cpp");
        assert_eq!(l.name(), "llama.cpp");
        let r = create("llama.cpp-router", "http://127.0.0.1:9", 3.0).expect("router");
        assert_eq!(r.name(), "llama.cpp-router");
        let v = create("vllm", "http://127.0.0.1:9", 3.0).expect("vllm");
        assert_eq!(v.name(), "vllm");
        let s = create("sglang", "http://127.0.0.1:9", 3.0).expect("sglang");
        assert_eq!(s.name(), "sglang");
        assert!(matches!(
            create("not-an-engine", "http://127.0.0.1:9", 3.0),
            Err(CollectorError::UnknownEngine(_))
        ));
    }

    /// Test double for Engine seam: fails the first `fail_times`
    /// harvests with [`CollectorError::BadStatus`], delays each
    /// successful pass by `delay`, then serves a fixed status payload.
    /// `Clone` shares the attempt counter, so a test can observe a
    /// spawned loop's cadence through the clone.
    #[derive(Clone)]
    struct FakeEngine {
        name: &'static str,
        fail_times: Arc<AtomicUsize>,
        attempts: Arc<AtomicUsize>,
        delay: Duration,
    }

    impl FakeEngine {
        fn new(name: &'static str, fail_times: usize, delay: Duration) -> Self {
            Self {
                name,
                fail_times: Arc::new(AtomicUsize::new(fail_times)),
                attempts: Arc::new(AtomicUsize::new(0)),
                delay,
            }
        }
    }

    impl EngineCollector for FakeEngine {
        fn name(&self) -> &'static str {
            self.name
        }

        fn harvest(&self) -> Result<Harvest, CollectorError> {
            let n = self.attempts.fetch_add(1, Ordering::SeqCst);
            if n < self.fail_times.load(Ordering::SeqCst) {
                return Err(CollectorError::BadStatus);
            }
            std::thread::sleep(self.delay);
            Ok(Harvest {
                tick: Tick {
                    ts: 1.0,
                    ..Tick::default()
                },
                turns: Vec::new(),
                models: Vec::new(),
                status: serde_json::json!({
                    "model": "m1",
                    "engine": "0.10.0",
                    "loaded": true,
                    "loading": false,
                    "asleep": false,
                    "uptime_s": 42,
                    "concurrency": {"running": 0},
                    "activity": {"requests": 7},
                    "context": {"native": 1024},
                }),
                meta: Vec::new(),
            })
        }
    }

    #[test]
    fn poller_records_liveness_and_status_transitions() {
        let dir = tempfile::TempDir::new().expect("tempdir");
        let store = Arc::new(
            Store::open(&dir.path().join("monitor.db"), "test-node", &["basalt"]).expect("open"),
        );
        let poller = Poller::new(
            vec![Box::new(FakeEngine::new("fake", 2, Duration::ZERO))],
            store.clone(),
            1.0,
            AlertsConfig::with_defaults(),
            None,
        );

        // Before any pass: down, no status, every snapshot key present.
        let s = poller.snapshot();
        assert_eq!(s["up"], json!(false));
        assert_eq!(s["last_ok_at"], Value::Null);
        assert_eq!(s["age_s"], Value::Null);
        assert_eq!(s["error"], Value::Null);
        assert_eq!(s["model"], Value::Null);
        assert_eq!(s["concurrency"], Value::Null);

        // Failed pass: still down, error recorded, nothing persisted.
        poller.poll_once();
        let s = poller.snapshot();
        assert_eq!(s["up"], json!(false));
        assert!(s["error"].as_str().is_some_and(|e| !e.is_empty()));
        assert_eq!(store.db_info().expect("db info").ticks, 0);

        // Succeeding pass: up, error cleared, status exposed, tick persisted.
        poller.poll_once();
        poller.poll_once();
        let s = poller.snapshot();
        assert_eq!(s["up"], json!(true));
        assert_eq!(s["error"], Value::Null);
        assert!(s["last_ok_at"].as_f64().is_some());
        assert!(s["age_s"].as_f64().is_some());
        assert_eq!(s["model"], json!("m1"));
        assert_eq!(s["engine"], json!("0.10.0"));
        assert_eq!(s["loaded"], json!(true));
        assert_eq!(s["loading"], json!(false));
        assert_eq!(s["asleep"], json!(false));
        assert_eq!(s["uptime_s"], json!(42));
        assert_eq!(s["concurrency"], json!({"running": 0}));
        assert_eq!(s["activity"], json!({"requests": 7}));
        assert_eq!(s["context"], json!({"native": 1024}));
        assert_eq!(store.db_info().expect("db info").ticks, 1);
    }

    #[test]
    fn fanout_stamps_ticks_and_liveness_per_engine() {
        let dir = tempfile::TempDir::new().expect("tempdir");
        let store = Arc::new(
            Store::open(
                &dir.path().join("monitor.db"),
                "test-node",
                &["fake-a", "fake-b", "fake-c"],
            )
            .expect("open"),
        );
        // fake-b fails every pass: its outage must not touch the others.
        let poller = Poller::new(
            vec![
                Box::new(FakeEngine::new("fake-a", 0, Duration::ZERO)),
                Box::new(FakeEngine::new("fake-b", usize::MAX, Duration::ZERO)),
                Box::new(FakeEngine::new("fake-c", 0, Duration::ZERO)),
            ],
            Arc::clone(&store),
            1.0,
            AlertsConfig::with_defaults(),
            None,
        );

        poller.poll_once();

        // Both healthy Engines' ticks persisted, stamped with their
        // engine id (the store's engine-keyed read proves the stamp);
        // the failing Engine persisted nothing.
        assert!(store.latest_tick("fake-a").expect("read").is_some());
        assert!(store.latest_tick("fake-b").expect("read").is_none());
        assert!(store.latest_tick("fake-c").expect("read").is_some());
        // Frozen `monitor` keys keep the primary (first) Engine; the
        // additive `engines` map carries every Engine's liveness —
        // one Engine's outage never downgrades another's (ADR-0005).
        let s = poller.snapshot();
        assert_eq!(s["up"], json!(true));
        assert_eq!(s["engines"]["fake-a"]["up"], json!(true));
        assert_eq!(s["engines"]["fake-b"]["up"], json!(false));
        assert!(
            s["engines"]["fake-b"]["error"]
                .as_str()
                .is_some_and(|e| !e.is_empty())
        );
        assert_eq!(s["engines"]["fake-c"]["up"], json!(true));
    }

    #[test]
    fn fanout_cadence_is_uniform_and_a_slow_engine_starves_nobody() {
        let dir = tempfile::TempDir::new().expect("tempdir");
        let store = Arc::new(
            Store::open(
                &dir.path().join("monitor.db"),
                "test-node",
                &["fast", "slow"],
            )
            .expect("open"),
        );
        let fast = FakeEngine::new("fast", 0, Duration::ZERO);
        // The slow Engine's 600 ms harvest models a hanging endpoint
        // within the HTTP timeout.
        let slow = FakeEngine::new("slow", 0, Duration::from_millis(600));
        let poller = Poller::new(
            vec![Box::new(fast.clone()), Box::new(slow.clone())],
            Arc::clone(&store),
            MIN_TICK_S,
            AlertsConfig::with_defaults(),
            None,
        );

        poller.run();
        std::thread::sleep(Duration::from_millis(1500));

        // Uniform `tick_s` cadence: the fast Engine passes every
        // MIN_TICK_S (~7 in the window). A scheduled-sequential loop
        // coupled to the slow Engine's harvests would land near 2 —
        // the per-Engine thread keeps cadences independent.
        let fast_passes = fast.attempts.load(Ordering::SeqCst);
        let slow_passes = slow.attempts.load(Ordering::SeqCst);
        assert!(fast_passes >= 4, "fast Engine starved: {fast_passes}");
        assert!(slow_passes >= 1, "slow Engine never passed: {slow_passes}");
    }

    /// Test double carrying usage-ledger observations (#98): the
    /// ledger rides the harvest path — the poll loop persists
    /// `Harvest.models` and nothing else feeds it. This double makes
    /// no HTTP calls at all: a fed ledger proves the feed added no
    /// polling.
    struct LedgerEngine {
        models: Vec<String>,
        ts: f64,
    }

    impl EngineCollector for LedgerEngine {
        fn name(&self) -> &'static str {
            "ledger-fake"
        }

        fn harvest(&self) -> Result<Harvest, CollectorError> {
            Ok(Harvest {
                tick: Tick {
                    ts: self.ts,
                    ..Tick::default()
                },
                turns: Vec::new(),
                models: self.models.clone(),
                status: serde_json::json!({}),
                meta: Vec::new(),
            })
        }
    }

    #[test]
    fn poller_feeds_the_usage_ledger_from_the_harvest_path() {
        let dir = tempfile::TempDir::new().expect("tempdir");
        let store = Arc::new(
            Store::open(
                &dir.path().join("monitor.db"),
                "test-node",
                &["ledger-fake"],
            )
            .expect("open"),
        );
        let poller = Poller::new(
            vec![Box::new(LedgerEngine {
                // m1 twice: two ring requests in one pass — one row,
                // one ts (recency, never frequency).
                models: vec!["m1".to_owned(), "m1".to_owned(), "m2".to_owned()],
                ts: 10.0,
            })],
            store.clone(),
            1.0,
            AlertsConfig::with_defaults(),
            None,
        );
        poller.poll_once();
        assert_eq!(
            store.model_usage().expect("ledger"),
            vec![("m1".to_owned(), 10.0), ("m2".to_owned(), 10.0)]
        );
    }

    /// Basalt's request ring names the model each request served —
    /// the ledger's recency signal for Basalt (#98). The ring is the
    /// pass's existing `/api/monitor` fetch: no new request.
    #[test]
    fn basalt_harvest_feeds_the_ledger_from_ring_models() {
        let fake = FakeLlama::start(&[
            ("/metrics?format=prometheus", 200, ""),
            ("/v1/status", 200, "{}"),
            ("/slots", 200, "[]"),
            (
                "/api/monitor",
                200,
                r#"{"requests": [
                    {"id": "r1", "model": "qwen4"},
                    {"id": "r2", "model": "qwen4"},
                    {"id": "r3", "model": "smollm2"}
                ]}"#,
            ),
        ]);
        let collector = BasaltCollector::new(&fake.url, 3.0).expect("collector");
        let h = collector.harvest().expect("harvest");
        // Duplicates ride through (the ledger upserts to max ts);
        // turns still map from the same ring.
        assert_eq!(h.models, ["qwen4", "qwen4", "smollm2"]);
        assert_eq!(h.turns.len(), 3);
    }

    /// Ollama's `/api/ps` loaded models feed the ledger (#98) — the
    /// pass's existing fetch; the request set stays the three plan
    /// endpoints (`ollama_harvest_polls_only_the_three_plan_endpoints`).
    #[test]
    fn ollama_harvest_feeds_the_ledger_with_loaded_models() {
        let fake = FakeOllama::start(&[
            ("/api/version", 200, version_fixture()),
            ("/api/ps", 200, ps_loaded_fixture()),
            ("/api/tags", 200, tags_fixture()),
        ]);
        let collector = OllamaCollector::new(&fake.url, 3.0);
        let h = collector.harvest().expect("harvest");
        assert_eq!(h.models, ["qwen3:1.7b", "llama3.2:3b"]);
    }

    /// The router catalog's loaded models feed the ledger (#98);
    /// unloaded and loading rows do not.
    #[test]
    fn llama_router_feeds_the_ledger_with_loaded_models_only() {
        let fake = FakeLlama::start(&[
            ("/models", 200, &router_models_fixture().to_string()),
            (
                "/metrics?model=qwen3-1.7b&autoload=false",
                200,
                &metrics_fixture(1.0, 0.0),
            ),
            (
                "/props?model=qwen3-1.7b&autoload=false",
                200,
                &router_props_fixture().to_string(),
            ),
        ]);
        let collector = LlamaCollector::new(&fake.url, 3.0, true).expect("collector");
        let h = collector.harvest().expect("harvest");
        assert_eq!(h.models, ["qwen3-1.7b"]);
    }

    /// Standalone llama.cpp's identity is its launch model path —
    /// the ledger's feed for the single-model mode (#98).
    #[test]
    fn llama_standalone_feeds_the_ledger_with_its_model_path() {
        let fake = FakeLlama::start(&[
            ("/health", 200, r#"{"status":"ok"}"#),
            ("/props", 200, &props_fixture().to_string()),
            ("/metrics", 200, &metrics_fixture(2.0, 1.0)),
        ]);
        let collector = LlamaCollector::new(&fake.url, 3.0, false).expect("collector");
        let h = collector.harvest().expect("harvest");
        assert_eq!(h.models, ["/srv/models/qwen3-1.7b-q4_k_m.gguf"]);
    }

    /// Fake Ollama HTTP surface: routes (path → status + JSON body) served
    /// from an ephemeral-port server; every requested path is recorded so
    /// a test can prove what a pass polled. Paths without a route answer
    /// 404 — `/metrics` stays absent exactly as the real server's does
    /// (PR ollama/ollama#16998 unmerged; #48).
    struct FakeOllama {
        url: String,
        paths: Arc<Mutex<Vec<String>>>,
    }

    impl FakeOllama {
        fn start(routes: &[(&str, u16, Value)]) -> Self {
            let server = Server::http("127.0.0.1:0").expect("bind fake ollama");
            let port = match server.server_addr() {
                tiny_http::ListenAddr::IP(addr) => addr.port(),
                tiny_http::ListenAddr::Unix(_) => panic!("unix listen address"),
            };
            let url = format!("http://127.0.0.1:{port}");
            let routes: Vec<(String, u16, Value)> = routes
                .iter()
                .map(|(path, status, body)| ((*path).to_owned(), *status, body.clone()))
                .collect();
            let paths = Arc::new(Mutex::new(Vec::new()));
            let logged = Arc::clone(&paths);
            std::thread::spawn(move || {
                for request in server.incoming_requests() {
                    let path = request
                        .url()
                        .split_once('?')
                        .map_or(request.url(), |(p, _)| p)
                        .to_owned();
                    logged.lock().expect("paths lock").push(path.clone());
                    let response = match routes.iter().find(|(p, _, _)| *p == path) {
                        Some((_, status, body)) => {
                            Response::from_data(serde_json::to_vec(body).expect("fixture body"))
                                .with_status_code(*status)
                        }
                        None => Response::from_data(Vec::new()).with_status_code(404),
                    };
                    let _ = request.respond(response);
                }
            });
            Self { url, paths }
        }

        /// Requested paths, in order.
        fn paths(&self) -> Vec<String> {
            self.paths.lock().expect("paths lock").clone()
        }
    }

    /// `/api/version` fixture (docs.ollama.com/api/version shape).
    fn version_fixture() -> Value {
        json!({"version": "0.14.5"})
    }

    /// `/api/ps` fixture: two loaded models with per-model VRAM
    /// (docs.ollama.com/api/ps shape; the #48 live capture's fields).
    fn ps_loaded_fixture() -> Value {
        json!({"models": [
            {
                "name": "qwen3:1.7b",
                "model": "qwen3:1.7b",
                "size": 1123710976,
                "digest": "a80c4f17acd5516948290ca633ae177b26c8b44b1e8c5064286dc",
                "details": {
                    "format": "gguf",
                    "family": "qwen3",
                    "families": ["qwen3"],
                    "parameter_size": "1.7B",
                    "quantization_level": "Q4_K_M"
                },
                "expires_at": "2026-12-23T14:32:15.935358-07:00",
                "size_vram": 1782579200
            },
            {
                "name": "llama3.2:3b",
                "model": "llama3.2:3b",
                "size": 2039924320,
                "digest": "500a1f067a90d644bfd293e11a5b0e2fdc9190a6c7b6e8f9d0c1b2a39485766f",
                "details": {
                    "format": "gguf",
                    "family": "llama",
                    "families": ["llama"],
                    "parameter_size": "3.2B",
                    "quantization_level": "Q4_K_M"
                },
                "expires_at": "2026-12-23T14:40:02.118244-07:00",
                "size_vram": 537265168
            }
        ]})
    }

    /// `/api/tags` fixture: installed models (docs.ollama.com/api/tags shape).
    fn tags_fixture() -> Value {
        json!({"models": [
            {
                "name": "qwen3:1.7b",
                "modified_at": "2026-12-01T18:32:15.935358-07:00",
                "size": 1123710976,
                "digest": "a80c4f17acd5516948290ca633ae177b26c8b44b1e8c5064286dc",
                "details": {"format": "gguf", "family": "qwen3"}
            },
            {
                "name": "llama3.2:3b",
                "modified_at": "2026-11-14T18:32:15.935358-07:00",
                "size": 2039924320,
                "digest": "500a1f067a90d644bfd293e11a5b0e2fdc9190a6c7b6e8f9d0c1b2a39485766f",
                "details": {"format": "gguf", "family": "llama"}
            },
            {
                "name": "nomic-embed-text:latest",
                "modified_at": "2026-10-02T09:12:44.118244-07:00",
                "size": 274226560,
                "digest": "b85506f86fce2a4c1dcbf7de437c9ba6bbf1e4ee0d276f2d2c8ba4db64e50640",
                "details": {"format": "gguf", "family": "nomic-bert"}
            }
        ]})
    }

    /// The three-endpoint pass maps onto the tick superset: loaded models
    /// and their VRAM populate `model_state`/`gpu_used`; the surface
    /// Ollama does not expose (throughput, latency, KV, hardware,
    /// counters — no `/metrics` exists, #48/#56) reads NULL, never
    /// fabricated. The status payload carries the listings.
    #[test]
    fn ollama_harvest_maps_the_superset_and_nulls_the_gaps() {
        let fake = FakeOllama::start(&[
            ("/api/version", 200, version_fixture()),
            ("/api/ps", 200, ps_loaded_fixture()),
            ("/api/tags", 200, tags_fixture()),
        ]);
        let collector = OllamaCollector::new(&fake.url, 3.0);
        let h = collector.harvest().expect("harvest");

        assert!(h.tick.ts > 0.0);
        assert_eq!(h.tick.model_state.as_deref(), Some("idle"));
        assert_eq!(h.tick.gpu_used, Some(1782579200.0 + 537265168.0));

        // Documented gaps: NULL, never an error.
        assert_eq!(h.tick.prefill_tok_s, None);
        assert_eq!(h.tick.decode_tok_s, None);
        assert_eq!(h.tick.slot_tok_s, None);
        assert_eq!(h.tick.kv_used, None);
        assert_eq!(h.tick.kv_capacity, None);
        assert_eq!(h.tick.kv_peak, None);
        assert_eq!(h.tick.max_context, None);
        assert_eq!(h.tick.cache_pct, None);
        assert_eq!(h.tick.gpu_total, None);
        assert_eq!(h.tick.gpu_util, None);
        assert_eq!(h.tick.gpu_temp, None);
        assert_eq!(h.tick.gpu_power, None);
        assert_eq!(h.tick.ram_used, None);
        assert_eq!(h.tick.ram_total, None);
        assert_eq!(h.tick.running, None);
        assert_eq!(h.tick.waiting, None);
        assert_eq!(h.tick.slots, None);
        assert_eq!(h.tick.prompt_tokens_total, None);
        assert_eq!(h.tick.generation_tokens_total, None);
        assert_eq!(h.tick.uptime_s, None);
        assert_eq!(h.tick.requests_total, None);
        assert_eq!(h.tick.in_flight, None);

        // Status: frozen monitor keys carry model + version (ADR-0002:
        // Basalt's `engine` field is its version); additive keys carry
        // the full listings.
        assert_eq!(h.status["model"], json!("qwen3:1.7b"));
        assert_eq!(h.status["engine"], json!("0.14.5"));
        assert_eq!(h.status["loaded"], json!(true));
        assert_eq!(h.status["models"], json!(["qwen3:1.7b", "llama3.2:3b"]));
        assert_eq!(
            h.status["tags"],
            json!(["qwen3:1.7b", "llama3.2:3b", "nomic-embed-text:latest"])
        );
        assert!(h.turns.is_empty());
    }

    /// Nothing loaded: "unloaded" state, no VRAM, null model — the
    /// engine is up (version answered), the memory is empty.
    #[test]
    fn ollama_harvest_with_nothing_loaded_reads_unloaded() {
        let fake = FakeOllama::start(&[
            ("/api/version", 200, version_fixture()),
            ("/api/ps", 200, json!({"models": []})),
            ("/api/tags", 200, tags_fixture()),
        ]);
        let collector = OllamaCollector::new(&fake.url, 3.0);
        let h = collector.harvest().expect("harvest");
        assert_eq!(h.tick.model_state.as_deref(), Some("unloaded"));
        assert_eq!(h.tick.gpu_used, None);
        assert_eq!(h.status["model"], Value::Null);
        assert_eq!(h.status["loaded"], json!(false));
        assert_eq!(h.status["models"], json!([]));
    }

    /// GPU discovery is Ollama's own startup business (#48) — the
    /// monitor never probes for it: a pass polls exactly the three
    /// plan endpoints, and the absent `/metrics` surface (PR #16998
    /// unmerged, watch #56) is a documented gap, never an error.
    #[test]
    fn ollama_harvest_polls_only_the_three_plan_endpoints() {
        let fake = FakeOllama::start(&[
            ("/api/version", 200, version_fixture()),
            ("/api/ps", 200, ps_loaded_fixture()),
            ("/api/tags", 200, tags_fixture()),
        ]);
        let collector = OllamaCollector::new(&fake.url, 3.0);
        collector.harvest().expect("first pass");
        collector.harvest().expect("second pass");

        let mut paths = fake.paths();
        paths.sort();
        assert_eq!(
            paths,
            vec![
                "/api/ps",
                "/api/ps",
                "/api/tags",
                "/api/tags",
                "/api/version",
                "/api/version",
            ]
        );
    }

    /// A broken tags listing is inventory noise, never a failed pass
    /// (Basalt's bonus-endpoint pattern): state and version still land.
    #[test]
    fn ollama_tags_failure_never_fails_the_pass() {
        let fake = FakeOllama::start(&[
            ("/api/version", 200, version_fixture()),
            ("/api/ps", 200, ps_loaded_fixture()),
            ("/api/tags", 500, Value::Null),
        ]);
        let collector = OllamaCollector::new(&fake.url, 3.0);
        let h = collector
            .harvest()
            .expect("harvest survives a tags failure");
        assert_eq!(h.tick.model_state.as_deref(), Some("idle"));
        assert_eq!(h.status["tags"], Value::Null);
    }

    /// Engine-down detection: an unreachable server fails the pass, and
    /// the poller records liveness-down with the error text — no tick
    /// persists, and another Engine's state is never touched.
    #[test]
    fn ollama_engine_down_is_detected_by_the_poller() {
        // Bind an ephemeral port, then release it: connections refuse.
        let port = {
            let server = Server::http("127.0.0.1:0").expect("bind");
            match server.server_addr() {
                tiny_http::ListenAddr::IP(addr) => addr.port(),
                tiny_http::ListenAddr::Unix(_) => panic!("unix listen address"),
            }
        };
        let dir = tempfile::TempDir::new().expect("tempdir");
        let store = Arc::new(
            Store::open(&dir.path().join("monitor.db"), "test-node", &["ollama"]).expect("open"),
        );
        let collector = OllamaCollector::new(&format!("http://127.0.0.1:{port}"), 0.5);
        let poller = Poller::new(
            vec![Box::new(collector)],
            store.clone(),
            1.0,
            AlertsConfig::with_defaults(),
            None,
        );

        poller.poll_once();
        let s = poller.snapshot();
        assert_eq!(s["up"], json!(false));
        assert!(s["error"].as_str().is_some_and(|e| !e.is_empty()));
        assert_eq!(store.db_info().expect("db info").ticks, 0);
    }

    /// The pass records the engine version in the store's meta table
    /// (`engine_version:<id>`, spec #57 churn guard), and the frozen
    /// monitor keys surface it in the snapshot.
    #[test]
    fn ollama_poll_records_engine_version_in_meta() {
        let fake = FakeOllama::start(&[
            ("/api/version", 200, version_fixture()),
            ("/api/ps", 200, ps_loaded_fixture()),
            ("/api/tags", 200, tags_fixture()),
        ]);
        let dir = tempfile::TempDir::new().expect("tempdir");
        let db_path = dir.path().join("monitor.db");
        let store = Arc::new(Store::open(&db_path, "test-node", &["ollama"]).expect("open"));
        let poller = Poller::new(
            vec![Box::new(OllamaCollector::new(&fake.url, 3.0))],
            Arc::clone(&store),
            1.0,
            AlertsConfig::with_defaults(),
            None,
        );
        poller.poll_once();

        // Meta table: the version row landed (read directly — the table
        // is the observable seam; parity whitelists it, ADR-0002).
        let conn = rusqlite::Connection::open(&db_path).expect("open db");
        let version: String = conn
            .query_row(
                "SELECT value FROM meta WHERE key = 'engine_version:ollama'",
                [],
                |row| row.get(0),
            )
            .expect("version row");
        assert_eq!(version, "0.14.5");

        // Snapshot: the frozen monitor keys carry Ollama's state.
        let s = poller.snapshot();
        assert_eq!(s["engine"], json!("0.14.5"));
        assert_eq!(s["model"], json!("qwen3:1.7b"));
        assert_eq!(s["loaded"], json!(true));
        assert_eq!(store.db_info().expect("db info").ticks, 1);
    }
    /// Fake llama.cpp HTTP surface: routes by exact request URL (path +
    /// query — router scrapes are query-routed) from an ephemeral-port
    /// server; every requested URL is recorded so a test can prove what
    /// a pass polled and what each scrape carried. Unrouted paths answer
    /// 404 — the absent `/metrics` of a metrics-off engine is a 501
    /// route, never a missing one.
    struct FakeLlama {
        url: String,
        urls: Arc<Mutex<Vec<String>>>,
    }

    impl FakeLlama {
        fn start(routes: &[(&str, u16, &str)]) -> Self {
            let server = Server::http("127.0.0.1:0").expect("bind fake llama.cpp");
            let port = match server.server_addr() {
                tiny_http::ListenAddr::IP(addr) => addr.port(),
                tiny_http::ListenAddr::Unix(_) => panic!("unix listen address"),
            };
            let url = format!("http://127.0.0.1:{port}");
            let routes: Vec<(String, u16, String)> = routes
                .iter()
                .map(|(u, status, body)| ((*u).to_owned(), *status, (*body).to_owned()))
                .collect();
            let urls = Arc::new(Mutex::new(Vec::new()));
            let logged = Arc::clone(&urls);
            std::thread::spawn(move || {
                for request in server.incoming_requests() {
                    let url = request.url().to_owned();
                    logged.lock().expect("urls lock").push(url.clone());
                    let response = match routes.iter().find(|(u, _, _)| *u == url) {
                        Some((_, status, body)) => {
                            Response::from_data(body.as_bytes().to_vec()).with_status_code(*status)
                        }
                        None => Response::from_data(Vec::new()).with_status_code(404),
                    };
                    let _ = request.respond(response);
                }
            });
            Self { url, urls }
        }

        /// Requested URLs (path + query), in order.
        fn urls(&self) -> Vec<String> {
            self.urls.lock().expect("urls lock").clone()
        }
    }

    /// The 15-family `/metrics` exposition of build 12977 — the family
    /// list upstream's `tools/server/tests/unit/test_metrics.py` pins,
    /// spelled as the running registry emits them (`llamacpp:` prefix).
    /// Values chosen so every mapped column has an obvious expectation.
    fn metrics_fixture(processing: f64, deferred: f64) -> String {
        format!(
            "# HELP llamacpp:prompt_tokens_total Number of prompt tokens processed.\n\
             # TYPE llamacpp:prompt_tokens_total counter\n\
             llamacpp:prompt_tokens_total 1000\n\
             llamacpp:prompt_tokens_cached_total 250\n\
             llamacpp:prompt_seconds_total 12.5\n\
             llamacpp:tokens_predicted_total 500\n\
             llamacpp:tokens_predicted_seconds_total 40\n\
             llamacpp:n_decode_total 120\n\
             llamacpp:n_tokens_max 2048\n\
             llamacpp:spec_decode_num_draft_tokens_total 80\n\
             llamacpp:spec_decode_num_accepted_tokens_total 60\n\
             llamacpp:spec_decode_num_drafts_total 30\n\
             llamacpp:prompt_tokens_seconds 80\n\
             llamacpp:predicted_tokens_seconds 12.5\n\
             llamacpp:requests_processing {processing}\n\
             llamacpp:requests_deferred {deferred}\n\
             llamacpp:n_busy_slots_per_decode 1.75\n"
        )
    }

    /// Standalone `/props` fixture (build_info + model identity).
    fn props_fixture() -> Value {
        json!({
            "build_info": "b12977-1579b02545",
            "model_path": "/srv/models/qwen3-1.7b-q4_k_m.gguf",
            "endpoint_metrics": true,
            "n_ctx": 40960,
            "total_slots": 4
        })
    }

    /// Router `GET /models` catalog fixture: one loaded, one unloaded,
    /// one loading — the live shape's `data[]` wrapper with per-model
    /// `status.value`.
    fn router_models_fixture() -> Value {
        json!({"data": [
            {"id": "qwen3-1.7b", "status": {"value": "loaded",
                "args": ["/usr/bin/llama-server", "--port", "0", "--alias", "qwen3-1.7b"]}},
            {"id": "smollm2-135m", "status": {"value": "unloaded"}},
            {"id": "qwen4-35b", "status": {"value": "loading"}}
        ]})
    }

    /// Per-loaded-model `/props?model=` fixture (the proxied child's
    /// props: identity, context, build).
    fn router_props_fixture() -> Value {
        json!({
            "build_info": "b12977-1579b02545",
            "model_path": "/srv/models/qwen3-1.7b.gguf",
            "n_ctx": 4096,
            "endpoint_metrics": true
        })
    }

    /// Standalone maps the 15 families onto the superset (spec #57 poll
    /// plan, `docs/research/engine-metric-surfaces.md`): the two
    /// throughput gauges, token totals, the cache hit ratio via the
    /// documented cached/(cached+total) derivation, queue gauges,
    /// high-water KV, draft family. The GAP families
    /// (prompt_seconds_total, tokens_predicted_seconds_total,
    /// n_decode_total, n_busy_slots_per_decode, spec_decode_num_drafts_total)
    /// have no Basalt column and land nowhere; everything the engine
    /// does not expose stays NULL.
    #[test]
    fn llama_standalone_maps_the_fifteen_families() {
        let fake = FakeLlama::start(&[
            ("/health", 200, r#"{"status":"ok"}"#),
            ("/props", 200, &props_fixture().to_string()),
            ("/metrics", 200, &metrics_fixture(2.0, 1.0)),
        ]);
        let collector = LlamaCollector::new(&fake.url, 3.0, false).expect("collector");
        let h = collector.harvest().expect("harvest");

        assert!(h.tick.ts > 0.0);
        assert_eq!(h.tick.prefill_tok_s, Some(80.0));
        assert_eq!(h.tick.decode_tok_s, Some(12.5));
        assert_eq!(h.tick.prompt_tokens_total, Some(1000.0));
        assert_eq!(h.tick.generation_tokens_total, Some(500.0));
        // 250 cached of 250 + 1000 processed.
        assert_eq!(h.tick.cache_pct, Some(20.0));
        assert_eq!(h.tick.running, Some(2.0));
        assert_eq!(h.tick.in_flight, Some(2.0));
        assert_eq!(h.tick.waiting, Some(1.0));
        assert_eq!(h.tick.kv_peak, Some(2048.0));
        assert_eq!(h.tick.draft_total, Some(80.0));
        assert_eq!(h.tick.draft_accepted, Some(60.0));
        assert_eq!(h.tick.draft_acc_pct, Some(75.0));
        assert_eq!(h.tick.model_state.as_deref(), Some("busy"));

        // GAP families and every unexposed column: NULL, never fabricated.
        assert_eq!(h.tick.max_context, None);
        assert_eq!(h.tick.kv_used, None);
        assert_eq!(h.tick.kv_capacity, None);
        assert_eq!(h.tick.gpu_used, None);
        assert_eq!(h.tick.slots, None);
        assert_eq!(h.tick.uptime_s, None);
        assert_eq!(h.tick.requests_total, None);
        // kv_preemptions_total exists only on newer builds: absent here.
        assert_eq!(h.tick.preemptions_total, None);

        // Status: frozen keys from /props; metrics known and enabled.
        assert_eq!(
            h.status["model"],
            json!("/srv/models/qwen3-1.7b-q4_k_m.gguf")
        );
        assert_eq!(h.status["engine"], json!("b12977-1579b02545"));
        assert_eq!(h.status["loaded"], json!(true));
        assert_eq!(h.status["metrics_disabled"], json!(false));
        assert_eq!(
            h.meta,
            vec![(
                "engine_version:llama.cpp".to_owned(),
                "b12977-1579b02545".to_owned()
            )]
        );
        assert!(h.turns.is_empty());
    }

    /// Metrics off by default (build 12977 answers `/metrics` with 501,
    /// "Start it with `--metrics`"): the pass still lands — state gauge,
    /// metrics NULL, liveness up — and the degradation hint rides the
    /// additive status keys with the engine flag to enable. Never an
    /// error, never a CRITICAL (spec #57 §Degradation).
    #[test]
    fn llama_standalone_metrics_off_degrades_with_a_hint() {
        let fake = FakeLlama::start(&[
            ("/health", 200, r#"{"status":"ok"}"#),
            ("/props", 200, &props_fixture().to_string()),
            (
                "/metrics",
                501,
                r#"{"error":{"message":"This server does not support metrics endpoint. Start it with `--metrics`"}}"#,
            ),
        ]);
        let collector = LlamaCollector::new(&fake.url, 3.0, false).expect("collector");
        let h = collector.harvest().expect("harvest survives metrics-off");

        // State gauge lands (server serves its model; no activity
        // visibility reads idle — the Ollama convention), metrics NULL.
        assert_eq!(h.tick.model_state.as_deref(), Some("idle"));
        assert_eq!(h.tick.prefill_tok_s, None);
        assert_eq!(h.tick.decode_tok_s, None);
        assert_eq!(h.tick.prompt_tokens_total, None);
        assert_eq!(h.tick.kv_peak, None);

        // The hint: additive snapshot keys + the flag to enable.
        assert_eq!(h.status["metrics_disabled"], json!(true));
        assert_eq!(h.status["metrics_enable_flag"], json!("--metrics"));
        // Identity still lands from /props.
        assert_eq!(h.status["engine"], json!("b12977-1579b02545"));
        assert_eq!(
            h.status["model"],
            json!("/srv/models/qwen3-1.7b-q4_k_m.gguf")
        );
    }

    /// The degradation hint surfaces as an additive snapshot field: the
    /// monitor payload carries `metrics_disabled`, and the degraded
    /// Engine still reads up with its tick persisted.
    #[test]
    fn llama_metrics_disabled_surfaces_in_the_snapshot() {
        let fake = FakeLlama::start(&[
            ("/health", 200, r#"{"status":"ok"}"#),
            ("/props", 200, &props_fixture().to_string()),
            ("/metrics", 501, "{}"),
        ]);
        let dir = tempfile::TempDir::new().expect("tempdir");
        let store = Arc::new(
            Store::open(&dir.path().join("monitor.db"), "test-node", &["llama.cpp"]).expect("open"),
        );
        let collector = LlamaCollector::new(&fake.url, 3.0, false).expect("collector");
        let poller = Poller::new(
            vec![Box::new(collector)],
            Arc::clone(&store),
            1.0,
            AlertsConfig::with_defaults(),
            None,
        );
        poller.poll_once();

        let s = poller.snapshot();
        assert_eq!(s["up"], json!(true)); // degraded, never down
        assert_eq!(s["metrics_disabled"], json!(true));
        assert_eq!(store.db_info().expect("db info").ticks, 1);
    }

    /// Router mode (AC1 + AC3): `GET /models` catalog, then per loaded
    /// model `/metrics?model={id}&autoload=false` + `/props?model={id}`.
    /// EVERY scrape carrying a `model=` param also carries
    /// `autoload=false` — a scrape must never load a model (autoload-on-
    /// GET, upstream #23096) — proven on every recorded request;
    /// unloaded/loading catalog entries are never scraped at all. The
    /// merged tick reflects the loaded model's families; the per-model
    /// state listing rides the additive status.
    #[test]
    fn llama_router_scrapes_only_loaded_models_with_autoload_false() {
        let fake = FakeLlama::start(&[
            ("/models", 200, &router_models_fixture().to_string()),
            (
                "/metrics?model=qwen3-1.7b&autoload=false",
                200,
                &metrics_fixture(1.0, 0.0),
            ),
            (
                "/props?model=qwen3-1.7b&autoload=false",
                200,
                &router_props_fixture().to_string(),
            ),
        ]);
        let collector = LlamaCollector::new(&fake.url, 3.0, true).expect("collector");
        let h = collector.harvest().expect("harvest");

        let urls = fake.urls();
        assert_eq!(
            urls,
            vec![
                "/models",
                "/metrics?model=qwen3-1.7b&autoload=false",
                "/props?model=qwen3-1.7b&autoload=false",
            ]
        );
        for url in &urls {
            if url.contains("model=") {
                assert!(
                    url.contains("autoload=false"),
                    "a router scrape without autoload=false could load a model: {url}"
                );
            }
        }

        assert_eq!(h.tick.model_state.as_deref(), Some("busy"));
        assert_eq!(h.tick.prefill_tok_s, Some(80.0));
        assert_eq!(h.tick.kv_peak, Some(2048.0));
        assert_eq!(h.tick.cache_pct, Some(20.0));

        assert_eq!(h.status["model"], json!("qwen3-1.7b"));
        assert_eq!(h.status["loaded"], json!(true));
        assert_eq!(h.status["engine"], json!("b12977-1579b02545"));
        assert_eq!(h.status["metrics_disabled"], json!(false));
        assert_eq!(
            h.status["models"],
            json!([
                {"id": "qwen3-1.7b", "state": "loaded",
                 "model_path": "/srv/models/qwen3-1.7b.gguf", "n_ctx": 4096},
                {"id": "smollm2-135m", "state": "unloaded"},
                {"id": "qwen4-35b", "state": "loading"}
            ])
        );
        assert_eq!(
            h.meta,
            vec![(
                "engine_version:llama.cpp-router".to_owned(),
                "b12977-1579b02545".to_owned()
            )]
        );
    }

    /// Router with nothing loaded: the catalog alone answers the pass —
    /// no per-model scrape happens (an unloaded model is never
    /// scraped), state reads "unloaded", and with no metrics evidence
    /// either way the hint keys stay absent.
    #[test]
    fn llama_router_with_nothing_loaded_reads_unloaded() {
        let fake = FakeLlama::start(&[(
            "/models",
            200,
            r#"{"data": [{"id": "smollm2-135m", "status": {"value": "unloaded"}}]}"#,
        )]);
        let collector = LlamaCollector::new(&fake.url, 3.0, true).expect("collector");
        let h = collector.harvest().expect("harvest");

        assert_eq!(fake.urls(), vec!["/models"]);
        assert_eq!(h.tick.model_state.as_deref(), Some("unloaded"));
        assert_eq!(h.tick.prefill_tok_s, None);
        assert_eq!(h.status["loaded"], json!(false));
        assert_eq!(h.status["model"], Value::Null);
        assert_eq!(
            h.status["models"],
            json!([{"id": "smollm2-135m", "state": "unloaded"}])
        );
        assert_eq!(h.status["metrics_disabled"], Value::Null);
    }

    /// A model the catalog lists as loaded but whose `/metrics` answers
    /// 400 (raced an unload between catalog and scrape) is skipped:
    /// the pass lands, the row keeps its catalog state, and the
    /// skipped model's props are not scraped either.
    #[test]
    fn llama_router_400_on_scrape_skips_the_model() {
        let fake = FakeLlama::start(&[
            ("/models", 200, &router_models_fixture().to_string()),
            (
                "/metrics?model=qwen3-1.7b&autoload=false",
                400,
                r#"{"error":{"message":"model is not loaded"}}"#,
            ),
        ]);
        let collector = LlamaCollector::new(&fake.url, 3.0, true).expect("collector");
        let h = collector
            .harvest()
            .expect("harvest survives a raced unload");

        assert_eq!(
            fake.urls(),
            vec!["/models", "/metrics?model=qwen3-1.7b&autoload=false"]
        );
        // Catalog said loaded, scrape says gone: the row keeps the
        // catalog state; the next tick's catalog corrects it.
        assert_eq!(h.tick.model_state.as_deref(), Some("idle"));
        assert_eq!(
            h.status["models"][0],
            json!({"id": "qwen3-1.7b", "state": "loaded"})
        );
        assert_eq!(h.tick.prefill_tok_s, None);
    }

    /// Engine-down detection: an unreachable server fails the pass, and
    /// the poller records liveness-down with the error text — no tick
    /// persists, and another Engine's state is never touched.
    #[test]
    fn llama_engine_down_is_detected_by_the_poller() {
        // Bind an ephemeral port, then release it: connections refuse.
        let port = {
            let server = Server::http("127.0.0.1:0").expect("bind");
            match server.server_addr() {
                tiny_http::ListenAddr::IP(addr) => addr.port(),
                tiny_http::ListenAddr::Unix(_) => panic!("unix listen address"),
            }
        };
        let dir = tempfile::TempDir::new().expect("tempdir");
        let store = Arc::new(
            Store::open(&dir.path().join("monitor.db"), "test-node", &["llama.cpp"]).expect("open"),
        );
        let collector = LlamaCollector::new(&format!("http://127.0.0.1:{port}"), 0.5, false)
            .expect("collector");
        let poller = Poller::new(
            vec![Box::new(collector)],
            store.clone(),
            1.0,
            AlertsConfig::with_defaults(),
            None,
        );

        poller.poll_once();
        let s = poller.snapshot();
        assert_eq!(s["up"], json!(false));
        assert!(s["error"].as_str().is_some_and(|e| !e.is_empty()));
        assert_eq!(store.db_info().expect("db info").ticks, 0);
    }
    /// Fake vLLM HTTP surface: routes by exact path from an
    /// ephemeral-port server; every request's path + Authorization
    /// header is recorded so a test can prove what a pass polled and
    /// what credential it carried. Unrouted paths answer 404.
    struct FakeVllm {
        url: String,
        requests: Arc<Mutex<Vec<(String, Option<String>)>>>,
    }

    impl FakeVllm {
        fn start(routes: &[(&str, u16, &str)]) -> Self {
            let server = Server::http("127.0.0.1:0").expect("bind fake vllm");
            let port = match server.server_addr() {
                tiny_http::ListenAddr::IP(addr) => addr.port(),
                tiny_http::ListenAddr::Unix(_) => panic!("unix listen address"),
            };
            let url = format!("http://127.0.0.1:{port}");
            let routes: Vec<(String, u16, String)> = routes
                .iter()
                .map(|(u, status, body)| ((*u).to_owned(), *status, (*body).to_owned()))
                .collect();
            let requests = Arc::new(Mutex::new(Vec::new()));
            let logged = Arc::clone(&requests);
            std::thread::spawn(move || {
                for request in server.incoming_requests() {
                    let path = request.url().to_owned();
                    let auth = request
                        .headers()
                        .iter()
                        .find(|h| h.field.equiv("authorization"))
                        .map(|h| h.value.to_string());
                    let response = match routes.iter().find(|(u, _, _)| *u == path) {
                        Some((_, status, body)) => {
                            Response::from_data(body.as_bytes().to_vec()).with_status_code(*status)
                        }
                        None => Response::from_data(Vec::new()).with_status_code(404),
                    };
                    logged.lock().expect("requests lock").push((path, auth));
                    let _ = request.respond(response);
                }
            });
            Self { url, requests }
        }

        /// Requested (path, Authorization header) pairs, in order.
        fn requests(&self) -> Vec<(String, Option<String>)> {
            self.requests.lock().expect("requests lock").clone()
        }
    }

    /// The `/metrics` exposition spelled with #50's live-verified
    /// names: the quantile-relevant latency histograms (TTFT/ITL/TPOT/
    /// e2e — `_bucket`/`_sum`/`_count` rows as the registry emits
    /// them), the cache/token counters, the queue + sleep gauges
    /// (one-hot `engine_sleep_state`), and the spec-decode family.
    /// Values chosen so every mapped column has an obvious
    /// expectation; `sleeping` flips the one-hot.
    fn vllm_metrics_fixture(sleeping: bool) -> String {
        let awake = if sleeping { 0 } else { 1 };
        let offloaded = if sleeping { 1 } else { 0 };
        format!(
            "# HELP vllm:time_to_first_token_seconds Time to first token in seconds.\n\
             vllm:time_to_first_token_seconds_bucket{{le=\"0.05\",engine=\"0\",model_name=\"Qwen3-1.7B\"}} 4\n\
             vllm:time_to_first_token_seconds_sum{{engine=\"0\",model_name=\"Qwen3-1.7B\"}} 0.12\n\
             vllm:time_to_first_token_seconds_count{{engine=\"0\",model_name=\"Qwen3-1.7B\"}} 4\n\
             vllm:inter_token_latency_seconds_bucket{{le=\"0.05\",engine=\"0\",model_name=\"Qwen3-1.7B\"}} 40\n\
             vllm:inter_token_latency_seconds_sum{{engine=\"0\",model_name=\"Qwen3-1.7B\"}} 1.6\n\
             vllm:inter_token_latency_seconds_count{{engine=\"0\",model_name=\"Qwen3-1.7B\"}} 40\n\
             vllm:request_time_per_output_token_seconds_bucket{{le=\"0.05\",engine=\"0\",model_name=\"Qwen3-1.7B\"}} 40\n\
             vllm:request_time_per_output_token_seconds_sum{{engine=\"0\",model_name=\"Qwen3-1.7B\"}} 1.6\n\
             vllm:request_time_per_output_token_seconds_count{{engine=\"0\",model_name=\"Qwen3-1.7B\"}} 40\n\
             vllm:e2e_request_latency_seconds_bucket{{le=\"1.0\",engine=\"0\",model_name=\"Qwen3-1.7B\"}} 3\n\
             vllm:e2e_request_latency_seconds_sum{{engine=\"0\",model_name=\"Qwen3-1.7B\"}} 2.5\n\
             vllm:e2e_request_latency_seconds_count{{engine=\"0\",model_name=\"Qwen3-1.7B\"}} 3\n\
             vllm:request_queue_time_seconds_count{{engine=\"0\",model_name=\"Qwen3-1.7B\"}} 3\n\
             vllm:request_prefill_time_seconds_count{{engine=\"0\",model_name=\"Qwen3-1.7B\"}} 3\n\
             vllm:request_decode_time_seconds_count{{engine=\"0\",model_name=\"Qwen3-1.7B\"}} 3\n\
             vllm:request_inference_time_seconds_count{{engine=\"0\",model_name=\"Qwen3-1.7B\"}} 3\n\
             vllm:request_render_duration_seconds_count{{engine=\"0\",model_name=\"Qwen3-1.7B\"}} 3\n\
             vllm:iteration_tokens_total_count{{engine=\"0\",model_name=\"Qwen3-1.7B\"}} 12\n\
             vllm:request_prompt_tokens_bucket{{le=\"128\",engine=\"0\",model_name=\"Qwen3-1.7B\"}} 3\n\
             vllm:num_requests_running 2\n\
             vllm:num_requests_waiting 1\n\
             vllm:num_requests_waiting_by_reason{{reason=\"capacity\"}} 1\n\
             vllm:num_requests_waiting_by_reason{{reason=\"deferred\"}} 0\n\
             vllm:kv_cache_usage_perc 0.42\n\
             vllm:engine_sleep_state{{sleep_state=\"awake\"}} {awake}\n\
             vllm:engine_sleep_state{{sleep_state=\"weights_offloaded\"}} {offloaded}\n\
             vllm:engine_sleep_state{{sleep_state=\"discard_all\"}} 0\n\
             vllm:prompt_tokens_total 100\n\
             vllm:generation_tokens_total 50\n\
             vllm:prompt_tokens_cached_total 25\n\
             vllm:prompt_tokens_cached_by_source_total{{source=\"device\"}} 25\n\
             vllm:prompt_tokens_by_source_total{{source=\"local_compute\"}} 75\n\
             vllm:prefix_cache_queries_total 10\n\
             vllm:prefix_cache_hits_total 8\n\
             vllm:num_preemptions_total 3\n\
             vllm:admission_rejections_total{{reason=\"max_num_queued_reqs\"}} 1\n\
             vllm:request_success_total{{finished_reason=\"stop\"}} 9\n\
             vllm:request_success_total{{finished_reason=\"length\"}} 1\n\
             vllm:spec_decode_num_draft_tokens_total 20\n\
             vllm:spec_decode_num_accepted_tokens_total 15\n"
        )
    }

    /// The metrics-on path: #50-exact families map onto the tick
    /// superset; everything vLLM does not expose (hardware, KV token
    /// counts, request slots, outcome counters) stays NULL — never
    /// fabricated. The plan's three endpoints are exactly what a pass
    /// polls, and with no stored token no request carries an
    /// Authorization header.
    #[test]
    fn vllm_harvest_maps_the_superset_and_nulls_the_gaps() {
        let fake = FakeVllm::start(&[
            ("/health", 200, ""),
            ("/version", 200, r#"{"version":"0.34.0"}"#),
            ("/metrics", 200, &vllm_metrics_fixture(false)),
        ]);
        let collector = VllmCollector::new(&fake.url, 3.0, None).expect("collector");
        let h = collector.harvest().expect("harvest");

        let t = &h.tick;
        assert_eq!(t.running, Some(2.0));
        assert_eq!(t.in_flight, Some(2.0));
        assert_eq!(t.waiting, Some(1.0));
        assert_eq!(t.prompt_tokens_total, Some(100.0));
        assert_eq!(t.generation_tokens_total, Some(50.0));
        // cached ⊆ prompt total: 25/100.
        assert_eq!(t.cache_pct, Some(25.0));
        assert_eq!(t.preemptions_total, Some(3.0));
        assert_eq!(t.draft_total, Some(20.0));
        assert_eq!(t.draft_accepted, Some(15.0));
        assert_eq!(t.draft_acc_pct, Some(75.0));
        assert_eq!(t.model_state.as_deref(), Some("busy"));
        // Quantiles (#94): cumulative-since-start estimates from the
        // #50-exact histograms — TTFT/TPOT bucket le=0.05 (counts
        // 4/40) → 0.025/0.045/0.05; e2e bucket le=1.0 (count 3) →
        // 0.5/0.9/0.99.
        assert_eq!(
            (t.ttft_p50, t.ttft_p90, t.ttft_p99),
            (Some(0.025), Some(0.045), Some(0.05))
        );
        assert_eq!(
            (t.tpot_p50, t.tpot_p90, t.tpot_p99),
            (Some(0.025), Some(0.045), Some(0.05))
        );
        assert_eq!(
            (t.e2e_p50, t.e2e_p90, t.e2e_p99),
            (Some(0.5), Some(0.9), Some(0.99))
        );
        // Gaps: no KV token counts (only the % gauge), no hardware,
        // no slots, no mapped outcome counter, no uptime, no
        // throughput gauges (absent in 0.34.0's exposition, #50).
        assert_eq!(t.kv_used, None);
        assert_eq!(t.kv_capacity, None);
        assert_eq!(t.gpu_used, None);
        assert_eq!(t.slots, None);
        assert_eq!(t.requests_total, None);
        assert_eq!(t.uptime_s, None);
        assert_eq!(t.prefill_tok_s, None);

        // The plan's three endpoints, in order, no Authorization.
        let requests = fake.requests();
        let paths: Vec<&str> = requests.iter().map(|(p, _)| p.as_str()).collect();
        assert_eq!(paths, ["/health", "/version", "/metrics"]);
        assert!(requests.iter().all(|(_, auth)| auth.is_none()));

        // Status: model from the families' model_name label, version
        // in `engine` (ADR-0002 convention), metrics enabled.
        assert_eq!(h.status["model"], json!("Qwen3-1.7B"));
        assert_eq!(h.status["engine"], json!("0.34.0"));
        assert_eq!(h.status["loaded"], json!(true));
        assert_eq!(h.status["asleep"], json!(false));
        assert_eq!(h.status["metrics_disabled"], json!(false));
        assert_eq!(h.turns.len(), 0);
    }

    /// A sleeping engine (#50: dev-mode sleep; /health + /metrics stay
    /// 200 while asleep): the one-hot gauge flips, the tick reads
    /// `asleep`, and polling still succeeds — the collector never
    /// wakes (passive polling; #79's wake verbs are the management
    /// plane's).
    #[test]
    fn vllm_sleeping_engine_reads_asleep() {
        let fake = FakeVllm::start(&[
            ("/health", 200, ""),
            ("/version", 200, r#"{"version":"0.34.0"}"#),
            ("/metrics", 200, &vllm_metrics_fixture(true)),
        ]);
        let collector = VllmCollector::new(&fake.url, 3.0, None).expect("collector");
        let h = collector.harvest().expect("harvest");
        assert_eq!(h.tick.model_state.as_deref(), Some("asleep"));
        assert_eq!(h.status["asleep"], json!(true));
        // Sleep does not hide the state gauges: running still maps.
        assert_eq!(h.tick.running, Some(2.0));
    }

    /// With a token in the Node-local 0600 store (ADR-0007), every
    /// request carries `Authorization: Bearer <token>` — the token is
    /// read from the store, never config, never logged.
    #[test]
    fn vllm_bearer_token_rides_every_request_from_the_store() {
        let dir = tempfile::tempdir().expect("tmp");
        let store = crate::secrets::NodeSecrets::open(dir.path());
        store
            .put_engine_token("vllm", &crate::secrets::Secret::new("tok-123"))
            .expect("put token");
        let token = store
            .engine_token("vllm")
            .expect("read token")
            .expect("present");

        let fake = FakeVllm::start(&[
            ("/health", 200, ""),
            ("/version", 200, r#"{"version":"0.34.0"}"#),
            ("/metrics", 200, &vllm_metrics_fixture(false)),
        ]);
        let collector = VllmCollector::new(&fake.url, 3.0, Some(token)).expect("collector");
        collector.harvest().expect("harvest");

        let requests = fake.requests();
        assert_eq!(requests.len(), 3);
        assert!(
            requests
                .iter()
                .all(|(_, auth)| auth.as_deref() == Some("Bearer tok-123"))
        );
    }

    /// A failing `/metrics` degrades, never fails the pass (spec #57
    /// §Degradation): the tick persists with metrics NULL and the
    /// additive hint, liveness stays up. vLLM's /metrics is
    /// default-on with no enable flag (#50), so the hint carries no
    /// flag.
    #[test]
    fn vllm_metrics_failure_degrades_with_a_hint() {
        let fake = FakeVllm::start(&[
            ("/health", 200, ""),
            ("/version", 200, r#"{"version":"0.34.0"}"#),
            ("/metrics", 500, ""),
        ]);
        let collector = VllmCollector::new(&fake.url, 3.0, None).expect("collector");
        let h = collector.harvest().expect("harvest");
        assert_eq!(h.tick.running, None);
        assert_eq!(h.tick.model_state.as_deref(), Some("idle"));
        assert_eq!(h.status["metrics_disabled"], json!(true));

        // Liveness stays up through the poller; the tick persists.
        let dir = tempfile::TempDir::new().expect("tempdir");
        let store = Arc::new(
            Store::open(&dir.path().join("monitor.db"), "test-node", &["vllm"]).expect("open"),
        );
        let poller = Poller::new(
            vec![Box::new(
                VllmCollector::new(&fake.url, 3.0, None).expect("collector"),
            )],
            Arc::clone(&store),
            1.0,
            AlertsConfig::with_defaults(),
            None,
        );
        poller.poll_once();
        assert_eq!(poller.snapshot()["up"], json!(true));
        assert_eq!(store.db_info().expect("db info").ticks, 1);
    }

    #[test]
    fn vllm_health_down_is_detected_by_the_poller() {
        // Bind an ephemeral port, then release it: connections refuse.
        let port = {
            let server = Server::http("127.0.0.1:0").expect("bind");
            match server.server_addr() {
                tiny_http::ListenAddr::IP(addr) => addr.port(),
                tiny_http::ListenAddr::Unix(_) => panic!("unix listen address"),
            }
        };
        let dir = tempfile::TempDir::new().expect("tempdir");
        let store = Arc::new(
            Store::open(&dir.path().join("monitor.db"), "test-node", &["vllm"]).expect("open"),
        );
        let collector =
            VllmCollector::new(&format!("http://127.0.0.1:{port}"), 0.5, None).expect("collector");
        let poller = Poller::new(
            vec![Box::new(collector)],
            store.clone(),
            1.0,
            AlertsConfig::with_defaults(),
            None,
        );

        poller.poll_once();
        let s = poller.snapshot();
        assert_eq!(s["up"], json!(false));
        assert!(s["error"].as_str().is_some_and(|e| !e.is_empty()));
        assert_eq!(store.db_info().expect("db info").ticks, 0);
    }

    /// The pass records the engine version in the store's meta table
    /// (`engine_version:<id>`, spec #57 churn guard), and the frozen
    /// monitor keys surface it in the snapshot.
    #[test]
    fn vllm_poll_records_engine_version_in_meta() {
        let fake = FakeVllm::start(&[
            ("/health", 200, ""),
            ("/version", 200, r#"{"version":"0.34.0"}"#),
            ("/metrics", 200, &vllm_metrics_fixture(false)),
        ]);
        let dir = tempfile::TempDir::new().expect("tempdir");
        let db_path = dir.path().join("monitor.db");
        let store = Arc::new(Store::open(&db_path, "test-node", &["vllm"]).expect("open"));
        let poller = Poller::new(
            vec![Box::new(
                VllmCollector::new(&fake.url, 3.0, None).expect("collector"),
            )],
            Arc::clone(&store),
            1.0,
            AlertsConfig::with_defaults(),
            None,
        );
        poller.poll_once();

        // Meta table: the version row landed (read directly — the
        // table is the observable seam; parity whitelists it,
        // ADR-0002).
        let conn = rusqlite::Connection::open(&db_path).expect("open db");
        let version: String = conn
            .query_row(
                "SELECT value FROM meta WHERE key = 'engine_version:vllm'",
                [],
                |row| row.get(0),
            )
            .expect("version row");
        assert_eq!(version, "0.34.0");

        // Snapshot: the frozen monitor keys carry vLLM's state.
        let s = poller.snapshot();
        assert_eq!(s["engine"], json!("0.34.0"));
        assert_eq!(s["model"], json!("Qwen3-1.7B"));
        assert_eq!(s["loaded"], json!(true));
        assert_eq!(store.db_info().expect("db info").ticks, 1);
    }

    /// Fake SGLang HTTP server: fixed routes, records every request's
    /// path + Authorization header (the bearer-split assertions).
    struct FakeSglang {
        url: String,
        requests: Arc<Mutex<Vec<(String, Option<String>)>>>,
    }

    impl FakeSglang {
        fn start(routes: &[(&str, u16, &str)]) -> Self {
            let server = Server::http("127.0.0.1:0").expect("bind fake sglang");
            let port = match server.server_addr() {
                tiny_http::ListenAddr::IP(addr) => addr.port(),
                tiny_http::ListenAddr::Unix(_) => panic!("unix listen address"),
            };
            let url = format!("http://127.0.0.1:{port}");
            let routes: Vec<(String, u16, String)> = routes
                .iter()
                .map(|(u, status, body)| ((*u).to_owned(), *status, (*body).to_owned()))
                .collect();
            let requests = Arc::new(Mutex::new(Vec::new()));
            let logged = Arc::clone(&requests);
            std::thread::spawn(move || {
                for request in server.incoming_requests() {
                    let path = request.url().to_owned();
                    let auth = request
                        .headers()
                        .iter()
                        .find(|h| h.field.equiv("authorization"))
                        .map(|h| h.value.to_string());
                    let response = match routes.iter().find(|(u, _, _)| *u == path) {
                        Some((_, status, body)) => {
                            Response::from_data(body.as_bytes().to_vec()).with_status_code(*status)
                        }
                        None => Response::from_data(Vec::new()).with_status_code(404),
                    };
                    logged.lock().expect("requests lock").push((path, auth));
                    let _ = request.respond(response);
                }
            });
            Self { url, requests }
        }

        /// Requested (path, Authorization header) pairs, in order.
        fn requests(&self) -> Vec<(String, Option<String>)> {
            self.requests.lock().expect("requests lock").clone()
        }
    }

    /// The `/metrics` exposition spelled with #51's live-verified
    /// names (`sglang:` prefix): the mapped gauges/counters, the
    /// `num_*_queue_reqs` stage gauges, and the three latency-histogram
    /// families (#94's quantile inputs; non-lazy, #51). `lazy` drops the
    /// lazily-created families (`cached_tokens_total`,
    /// `num_aborted_requests_total`, `get_loads_duration_seconds`) —
    /// the idle-scrape shape. Values chosen so every mapped column
    /// has an obvious expectation.
    fn sglang_metrics_fixture(lazy: bool) -> String {
        let cached = if lazy {
            ""
        } else {
            "sglang:cached_tokens_total{cache_source=\"device\"} 25\n"
        };
        format!(
            "# HELP sglang:num_running_reqs The number of running requests.\n\
             sglang:num_running_reqs 2\n\
             sglang:num_queue_reqs 1\n\
             sglang:num_prefill_bootstrap_queue_reqs 0\n\
             sglang:num_decode_transfer_queue_reqs 0\n\
             sglang:num_grammar_queue_reqs 3\n\
             {cached}\
             sglang:prompt_tokens_total 100\n\
             sglang:generation_tokens_total 50\n\
             sglang:num_requests_total{{engine_type=\"unified\",is_streaming=\"false\",model_name=\"Qwen3-0.6B\"}} 9\n\
             sglang:kv_used_tokens 400\n\
             sglang:max_total_num_tokens 1000\n\
             sglang:gen_throughput 100.5\n\
             sglang:e2e_request_latency_seconds_bucket{{le=\"1.0\",engine_type=\"unified\",is_streaming=\"false\",model_name=\"Qwen3-0.6B\"}} 3\n\
             sglang:time_to_first_token_seconds_bucket{{le=\"0.05\",engine_type=\"unified\",is_streaming=\"false\",model_name=\"Qwen3-0.6B\"}} 4\n\
             sglang:request_time_per_output_token_seconds_bucket{{le=\"0.05\",engine_type=\"unified\",is_streaming=\"false\",model_name=\"Qwen3-0.6B\"}} 40\n"
        )
    }

    /// The `/v1/loads` payload (#51's live shape): version + two
    /// dp-rank `loads[]` entries, so the state-gauge sums are obvious.
    const SGLANG_LOADS_BODY: &str = r#"{"version":"0.5.7","accelerator":"NVIDIA GeForce RTX 5080","num_accelerators":2,"process_start_time":1766450000.0,"loads":[{"num_running_reqs":2,"num_waiting_reqs":1,"num_waiting_uncached_tokens":120,"num_unreceived_reqs":0,"token_usage":0.4,"gen_throughput":60.0,"cache_hit_rate":0.5,"recent_cache_hit_rate":0.4,"total_received_reqs":9,"total_received_tokens":150,"max_total_num_tokens":1000,"max_running_requests":537},{"num_running_reqs":1,"num_waiting_reqs":0,"num_waiting_uncached_tokens":0,"num_unreceived_reqs":0,"token_usage":0.3,"gen_throughput":40.5,"cache_hit_rate":0.5,"recent_cache_hit_rate":0.4,"total_received_reqs":4,"total_received_tokens":80,"max_total_num_tokens":1000,"max_running_requests":537}]}"#;

    /// The `/server_info` server-args dump (#51: admin/api keys
    /// redacted) — the launch model path is the model identity.
    const SGLANG_SERVER_INFO_BODY: &str = r#"{"model_path":"/srv/models/qwen3-0.6b-fp8","mem_fraction_static":0.64,"context_len":40960}"#;

    /// The metrics-on path: #51-exact families map onto the tick;
    /// the version rides the meta + frozen `engine` key; the model
    /// comes from `/server_info`. The plan's endpoints are exactly
    /// what a pass polls, in order, and with no stored token no
    /// request carries an Authorization header.
    #[test]
    fn sglang_harvest_maps_the_superset_and_nulls_the_gaps() {
        let fake = FakeSglang::start(&[
            ("/health", 200, ""),
            ("/v1/loads", 200, SGLANG_LOADS_BODY),
            ("/server_info", 200, SGLANG_SERVER_INFO_BODY),
            ("/metrics", 200, &sglang_metrics_fixture(false)),
        ]);
        let collector = SglangCollector::new(&fake.url, 3.0, None).expect("collector");
        let h = collector.harvest().expect("harvest");

        let t = &h.tick;
        assert_eq!(t.running, Some(2.0));
        assert_eq!(t.in_flight, Some(2.0));
        assert_eq!(t.waiting, Some(1.0));
        assert_eq!(t.prompt_tokens_total, Some(100.0));
        assert_eq!(t.generation_tokens_total, Some(50.0));
        // cached ⊆ prompt total: 25/100.
        assert_eq!(t.cache_pct, Some(25.0));
        assert_eq!(t.kv_used, Some(400.0));
        assert_eq!(t.kv_capacity, Some(1000.0));
        assert_eq!(t.decode_tok_s, Some(100.5));
        assert_eq!(t.requests_total, Some(9.0));
        assert_eq!(t.model_state.as_deref(), Some("busy"));
        // Quantiles (#94): cumulative-since-start estimates from the
        // #51-exact histograms — TTFT/TPOT bucket le=0.05 → 0.025/
        // 0.045/0.05; e2e bucket le=1.0 (no `_count`: widest-bucket
        // fallback) → 0.5/0.9/0.99.
        assert_eq!(
            (t.ttft_p50, t.ttft_p90, t.ttft_p99),
            (Some(0.025), Some(0.045), Some(0.05))
        );
        assert_eq!(
            (t.tpot_p50, t.tpot_p90, t.tpot_p99),
            (Some(0.025), Some(0.045), Some(0.05))
        );
        assert_eq!(
            (t.e2e_p50, t.e2e_p90, t.e2e_p99),
            (Some(0.5), Some(0.9), Some(0.99))
        );
        // Gaps: no prefill-rate gauge, no slots, no GPU/RAM fields,
        // no uptime, no cumulative draft counters (#51).
        assert_eq!(t.prefill_tok_s, None);
        assert_eq!(t.slots, None);
        assert_eq!(t.gpu_used, None);
        assert_eq!(t.uptime_s, None);
        assert_eq!(t.draft_total, None);

        // The plan's endpoints, in order, no Authorization.
        let requests = fake.requests();
        let paths: Vec<&str> = requests.iter().map(|(p, _)| p.as_str()).collect();
        assert_eq!(paths, ["/health", "/v1/loads", "/server_info", "/metrics"]);
        assert!(requests.iter().all(|(_, auth)| auth.is_none()));

        // Status: model from /server_info, version from /v1/loads in
        // `engine` (ADR-0002 convention), metrics enabled.
        assert_eq!(h.status["model"], json!("/srv/models/qwen3-0.6b-fp8"));
        assert_eq!(h.status["engine"], json!("0.5.7"));
        assert_eq!(h.status["loaded"], json!(true));
        assert_eq!(h.status["metrics_disabled"], json!(false));
        assert_eq!(
            h.meta,
            vec![("engine_version:sglang".to_owned(), "0.5.7".to_owned())]
        );
        assert_eq!(h.turns.len(), 0);
    }

    /// An idle scrape missing the lazy families (#51:
    /// `cached_tokens_total` and friends appear only after the
    /// triggering event) neither errors nor flags engine-down: the
    /// pass succeeds, the absent family's column stays NULL, and the
    /// poller keeps the Engine up with the tick persisted.
    #[test]
    fn sglang_idle_scrape_missing_lazy_families_neither_errors_nor_flags_down() {
        let fake = FakeSglang::start(&[
            ("/health", 200, ""),
            ("/v1/loads", 200, SGLANG_LOADS_BODY),
            ("/server_info", 200, SGLANG_SERVER_INFO_BODY),
            ("/metrics", 200, &sglang_metrics_fixture(true)),
        ]);
        let collector = SglangCollector::new(&fake.url, 3.0, None).expect("collector");
        let h = collector.harvest().expect("harvest");
        // The lazy family is absent: cache share NULL, no error.
        assert_eq!(h.tick.cache_pct, None);
        // Present families still map.
        assert_eq!(h.tick.running, Some(2.0));
        assert_eq!(h.tick.requests_total, Some(9.0));

        let dir = tempfile::TempDir::new().expect("tempdir");
        let store = Arc::new(
            Store::open(&dir.path().join("monitor.db"), "test-node", &["sglang"]).expect("open"),
        );
        let poller = Poller::new(
            vec![Box::new(
                SglangCollector::new(&fake.url, 3.0, None).expect("collector"),
            )],
            Arc::clone(&store),
            1.0,
            AlertsConfig::with_defaults(),
            None,
        );
        poller.poll_once();
        let s = poller.snapshot();
        assert_eq!(s["up"], json!(true));
        assert_eq!(store.db_info().expect("db info").ticks, 1);
    }

    /// A metrics-off engine (SGLang's default — `/metrics` answers
    /// 404 without `--enable-metrics`, #51) shows the hint, never a
    /// CRITICAL (spec #57 §Degradation): the tick persists with the
    /// `/v1/loads` state gauges, metrics columns NULL, liveness up,
    /// and the enable flag beside the hint.
    #[test]
    fn sglang_metrics_off_degrades_with_a_hint() {
        let fake = FakeSglang::start(&[
            ("/health", 200, ""),
            ("/v1/loads", 200, SGLANG_LOADS_BODY),
            ("/server_info", 200, SGLANG_SERVER_INFO_BODY),
            ("/metrics", 404, ""),
        ]);
        let collector = SglangCollector::new(&fake.url, 3.0, None).expect("collector");
        let h = collector.harvest().expect("harvest");
        assert_eq!(h.status["metrics_disabled"], json!(true));
        assert_eq!(h.status["metrics_enable_flag"], json!("--enable-metrics"));
        // Metrics columns NULL — never fabricated.
        assert_eq!(h.tick.prompt_tokens_total, None);
        assert_eq!(h.tick.cache_pct, None);
        assert_eq!(h.tick.decode_tok_s, None);
        // State gauges survive via the always-on /v1/loads (two
        // ranks: 2+1 running, 1+0 waiting).
        assert_eq!(h.tick.running, Some(3.0));
        assert_eq!(h.tick.waiting, Some(1.0));
        assert_eq!(h.tick.model_state.as_deref(), Some("busy"));
        // No expositions: no per-stage queue signals.
        assert!(h.status.get("stage_queues").is_none());
        // The version still rides the always-on surface.
        assert_eq!(h.status["engine"], json!("0.5.7"));

        // Liveness stays up through the poller; the tick persists.
        let dir = tempfile::TempDir::new().expect("tempdir");
        let store = Arc::new(
            Store::open(&dir.path().join("monitor.db"), "test-node", &["sglang"]).expect("open"),
        );
        let poller = Poller::new(
            vec![Box::new(
                SglangCollector::new(&fake.url, 3.0, None).expect("collector"),
            )],
            Arc::clone(&store),
            1.0,
            AlertsConfig::with_defaults(),
            None,
        );
        poller.poll_once();
        assert_eq!(poller.snapshot()["up"], json!(true));
        assert_eq!(store.db_info().expect("db info").ticks, 1);
    }

    /// The real per-stage queue signals (#51: the `num_*_queue_reqs`
    /// gauges — `frontend_queue_depth` does not exist) map onto the
    /// additive status key when present.
    #[test]
    fn sglang_per_stage_queue_signals_map_when_present() {
        let fake = FakeSglang::start(&[
            ("/health", 200, ""),
            ("/v1/loads", 200, SGLANG_LOADS_BODY),
            ("/server_info", 200, SGLANG_SERVER_INFO_BODY),
            ("/metrics", 200, &sglang_metrics_fixture(false)),
        ]);
        let collector = SglangCollector::new(&fake.url, 3.0, None).expect("collector");
        let h = collector.harvest().expect("harvest");
        assert_eq!(
            h.status["stage_queues"],
            json!({
                "num_queue_reqs": 1.0,
                "num_prefill_bootstrap_queue_reqs": 0.0,
                "num_decode_transfer_queue_reqs": 0.0,
                "num_grammar_queue_reqs": 3.0
            })
        );
    }

    /// With a token in the Node-local 0600 store (ADR-0007), the
    /// Bearer rides ONLY the guarded surfaces (`/v1/loads` +
    /// `/server_info` — the routes `--api-key` guards, #51); the
    /// probe-exempt `/metrics` + `/health` never carry it. The token
    /// is read from the store, never config, never logged.
    #[test]
    fn sglang_bearer_token_rides_only_the_guarded_surfaces() {
        let dir = tempfile::tempdir().expect("tmp");
        let store = crate::secrets::NodeSecrets::open(dir.path());
        store
            .put_engine_token("sglang", &crate::secrets::Secret::new("tok-123"))
            .expect("put token");
        let token = store
            .engine_token("sglang")
            .expect("read token")
            .expect("present");

        let fake = FakeSglang::start(&[
            ("/health", 200, ""),
            ("/v1/loads", 200, SGLANG_LOADS_BODY),
            ("/server_info", 200, SGLANG_SERVER_INFO_BODY),
            ("/metrics", 200, &sglang_metrics_fixture(false)),
        ]);
        let collector = SglangCollector::new(&fake.url, 3.0, Some(token)).expect("collector");
        collector.harvest().expect("harvest");

        let requests = fake.requests();
        let auth = |path: &str| {
            requests
                .iter()
                .find(|(p, _)| p == path)
                .and_then(|(_, a)| a.clone())
        };
        assert_eq!(auth("/v1/loads").as_deref(), Some("Bearer tok-123"));
        assert_eq!(auth("/server_info").as_deref(), Some("Bearer tok-123"));
        assert_eq!(auth("/health"), None);
        assert_eq!(auth("/metrics"), None);
    }

    #[test]
    fn sglang_health_down_is_detected_by_the_poller() {
        // Bind an ephemeral port, then release it: connections refuse.
        let port = {
            let server = Server::http("127.0.0.1:0").expect("bind");
            match server.server_addr() {
                tiny_http::ListenAddr::IP(addr) => addr.port(),
                tiny_http::ListenAddr::Unix(_) => panic!("unix listen address"),
            }
        };
        let dir = tempfile::TempDir::new().expect("tempdir");
        let store = Arc::new(
            Store::open(&dir.path().join("monitor.db"), "test-node", &["sglang"]).expect("open"),
        );
        let collector = SglangCollector::new(&format!("http://127.0.0.1:{port}"), 0.5, None)
            .expect("collector");
        let poller = Poller::new(
            vec![Box::new(collector)],
            store.clone(),
            1.0,
            AlertsConfig::with_defaults(),
            None,
        );

        poller.poll_once();
        let s = poller.snapshot();
        assert_eq!(s["up"], json!(false));
        assert!(s["error"].as_str().is_some_and(|e| !e.is_empty()));
        assert_eq!(store.db_info().expect("db info").ticks, 0);
    }

    /// Log sink capturing everything the fmt subscriber emits (the
    /// secrets.rs pattern: tracing's dispatch caches race under
    /// parallel load, so capture windows retry).
    struct BufWriter(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for BufWriter {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().expect("log buf").extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for BufWriter {
        type Writer = BufWriter;
        fn make_writer(&'a self) -> Self::Writer {
            BufWriter(self.0.clone())
        }
    }

    #[test]
    fn histogram_quantile_interpolates_like_prometheus() {
        // Hand-computed from the cumulative buckets: total 10, p50
        // target 5 lands in (0.1, 0.2] at fraction 2/4 → 0.15; p90
        // target 9 in (0.2, 0.5] at 2/3 → 0.4; p99 target 9.9 → 0.49.
        let buckets = vec![(0.1, 3.0), (0.2, 7.0), (0.5, 10.0), (f64::INFINITY, 10.0)];
        assert_eq!(histogram_quantile(0.5, &buckets, 10.0), Some(0.15));
        assert_eq!(histogram_quantile(0.9, &buckets, 10.0), Some(0.4));
        assert_eq!(histogram_quantile(0.99, &buckets, 10.0), Some(0.49));
    }

    #[test]
    fn histogram_quantile_clamps_the_infinite_tail_and_nulls_the_empty() {
        // Prometheus returns +Inf when the quantile falls in the +Inf
        // bucket; SQLite REAL cannot carry it — the estimate clamps to
        // the widest finite boundary (#94's shortcut).
        let buckets = vec![(1.0, 6.0), (f64::INFINITY, 10.0)];
        assert_eq!(histogram_quantile(0.99, &buckets, 10.0), Some(1.0));
        // No samples → no estimate.
        assert_eq!(histogram_quantile(0.5, &buckets, 0.0), None);
        assert_eq!(histogram_quantile(0.5, &[], 0.0), None);
    }

    #[test]
    fn family_histogram_aggregates_label_sets_and_reads_the_count() {
        let text = "ttft_bucket{le=\"0.1\",model_name=\"a\"} 2\n\
                    ttft_bucket{le=\"0.1\",model_name=\"b\"} 1\n\
                    ttft_bucket{le=\"0.5\"} 4\n\
                    ttft_bucket{le=\"+Inf\"} 4\n\
                    ttft_count 4\n\
                    ttft_sum 1.2\n";
        let line_re = Regex::new(PROM_LINE_PATTERN).expect("line pattern");
        let label_re = Regex::new(PROM_LABEL_PATTERN).expect("label pattern");
        let m = parse_prometheus(text, &line_re, &label_re);
        let (buckets, total) = family_histogram(&m, "ttft").expect("histogram");
        assert_eq!(buckets, vec![(0.1, 3.0), (0.5, 4.0), (f64::INFINITY, 4.0)]);
        assert_eq!(total, 4.0);
        assert!(family_histogram(&m, "missing").is_none());
    }

    /// The reset guard (#75's mechanism applied to the cumulative
    /// histograms, #94): a dropped sample total estimates nothing on
    /// the straddling pass and re-baselines; absence ends the series;
    /// re-accumulation estimates again.
    #[test]
    fn histogram_reset_nulls_the_straddling_pass_then_re_accumulates() {
        let exposition = |count: f64| {
            format!(
                "ttft_bucket{{le=\"0.1\"}} {count}\n\
                 ttft_bucket{{le=\"+Inf\"}} {count}\n\
                 ttft_count {count}\n"
            )
        };
        let line_re = Regex::new(PROM_LINE_PATTERN).expect("line pattern");
        let label_re = Regex::new(PROM_LABEL_PATTERN).expect("label pattern");
        let metrics = |count: f64| parse_prometheus(&exposition(count), &line_re, &label_re);
        let mut guard = HistogramGuard::default();
        // Single finite bucket le=0.1: every quantile is 0.1 × φ.
        assert_eq!(
            guard.quantiles(Some(&metrics(4.0)), "ttft"),
            [Some(0.05), Some(0.09), Some(0.099)]
        );
        // Engine restart between passes: the total dropped — the
        // straddling pass estimates nothing and the guard re-baselines.
        assert_eq!(
            guard.quantiles(Some(&metrics(1.0)), "ttft"),
            [None, None, None]
        );
        // Re-accumulation: the fresh cumulative estimates again.
        assert_eq!(
            guard.quantiles(Some(&metrics(2.0)), "ttft"),
            [Some(0.05), Some(0.09), Some(0.099)]
        );
        // Absence ends the series: a reappearance is a first observation.
        assert_eq!(guard.quantiles(None, "ttft"), [None, None, None]);
        assert_eq!(
            guard.quantiles(Some(&metrics(3.0)), "ttft"),
            [Some(0.05), Some(0.09), Some(0.099)]
        );
    }

    /// The churn guard's crossing logic: N consecutive absences warn
    /// once per episode, presence re-arms, further absences stay
    /// silent (#94).
    #[test]
    fn churn_guard_warns_once_per_absence_episode() {
        let mut guard = ChurnGuard::default();
        let required = ["a", "b"];
        let only_a = |family: &str| family == "a";
        assert!(guard.evaluate(&required, |_| true).is_empty());
        assert!(guard.evaluate(&required, only_a).is_empty());
        assert!(guard.evaluate(&required, only_a).is_empty());
        assert_eq!(guard.evaluate(&required, only_a), vec!["b"]);
        assert!(guard.evaluate(&required, only_a).is_empty());
        assert!(guard.evaluate(&required, only_a).is_empty());
        assert!(guard.evaluate(&required, |_| true).is_empty());
        assert!(guard.evaluate(&required, only_a).is_empty());
        assert!(guard.evaluate(&required, only_a).is_empty());
        assert_eq!(guard.evaluate(&required, only_a), vec!["b"]);
    }

    /// A required family absent CHURN_ABSENT_TICKS consecutive ticks
    /// warns once — rate-limited per episode, never an alert tier
    /// (#94; the rule engine stays 11 signals).
    #[test]
    fn vllm_churn_guard_warns_once_when_a_required_family_goes_missing() {
        // The exposition drops `num_requests_running` (required): the
        // pass still succeeds — the guard logs, never fails, never
        // alerts.
        let fixture: String = vllm_metrics_fixture(false)
            .lines()
            .filter(|line| !line.contains("vllm:num_requests_running"))
            .map(str::to_string)
            .collect::<Vec<_>>()
            .join("\n");
        let fake = FakeVllm::start(&[
            ("/health", 200, ""),
            ("/version", 200, r#"{"version":"0.34.0"}"#),
            ("/metrics", 200, &fixture),
        ]);
        for _ in 0..3 {
            let buf = Arc::new(Mutex::new(Vec::<u8>::new()));
            let subscriber = tracing_subscriber::fmt()
                .with_max_level(tracing::Level::DEBUG)
                .with_writer(BufWriter(buf.clone()))
                .finish();
            let collector = VllmCollector::new(&fake.url, 3.0, None).expect("collector");
            tracing::subscriber::with_default(subscriber, || {
                for _ in 0..(CHURN_ABSENT_TICKS + 2) {
                    collector.harvest().expect("harvest");
                }
            });
            let logged = String::from_utf8_lossy(&buf.lock().expect("buf")).into_owned();
            if logged.is_empty() {
                continue;
            }
            assert_eq!(
                logged.matches("required metric family").count(),
                1,
                "warn fired once per episode: {logged}"
            );
            assert!(logged.contains("num_requests_running"), "{logged}");
            return;
        }
        panic!("churn warn never captured");
    }

    /// The version meta record is the comparison base: a pre-recorded
    /// older version + a harvest reporting a new one → the change
    /// updates meta and surfaces in the snapshot's per-engine
    /// liveness entry (additive `version_change`, sticky until the
    /// next change; #94).
    #[test]
    fn version_change_is_detected_and_rides_the_snapshot() {
        let fake = FakeVllm::start(&[
            ("/health", 200, ""),
            ("/version", 200, r#"{"version":"0.34.0"}"#),
            ("/metrics", 200, &vllm_metrics_fixture(false)),
        ]);
        let dir = tempfile::TempDir::new().expect("tempdir");
        let store = Arc::new(
            Store::open(&dir.path().join("monitor.db"), "test-node", &["vllm"]).expect("open"),
        );
        store
            .set_meta("engine_version:vllm", "0.33.0")
            .expect("meta");
        let poller = Poller::new(
            vec![Box::new(
                VllmCollector::new(&fake.url, 3.0, None).expect("collector"),
            )],
            Arc::clone(&store),
            1.0,
            AlertsConfig::with_defaults(),
            None,
        );
        poller.poll_once();
        assert_eq!(
            poller.snapshot()["engines"]["vllm"]["version_change"],
            json!(["0.33.0", "0.34.0"])
        );
        assert_eq!(
            store
                .meta_value("engine_version:vllm")
                .expect("meta")
                .as_deref(),
            Some("0.34.0")
        );
        // A second pass at the same version: no new change — the field
        // keeps the last detected one.
        poller.poll_once();
        assert_eq!(
            poller.snapshot()["engines"]["vllm"]["version_change"],
            json!(["0.33.0", "0.34.0"])
        );
    }
}
