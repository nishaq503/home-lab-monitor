//! Engine collectors: Engine seam of ADR-0002 (reservation 3).
//!
//! All engine-specific knowledge — Basalt's Prometheus families,
//! `/v1/status`, `/slots`, `/api/monitor` ring; Ollama's `/api/ps`,
//! `/api/tags`, `/api/version` — lives here; store and future server
//! stay engine-agnostic. [`EngineCollector`] is the trait runtime
//! registry ([`create`]) selects from; registered impls:
//! [`BasaltCollector`], [`OllamaCollector`].

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use regex::Regex;
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Value, json};
use thiserror::Error;

use crate::config::DEFAULT_HTTP_TIMEOUT_S;
use crate::store::{Store, Tick, Turn, now_secs, round3};

/// One poll pass's output: gauge Tick, turn records harvested same pass
/// (best-effort: empty when engine's request ring unavailable), raw
/// `/v1/status` payload whose fields poll loop exposes through
/// [`Poller::snapshot`], and meta-table entries the poll loop records.
#[derive(Debug)]
pub struct Harvest {
    /// Gauge tick, `ts` stamped at harvest time.
    pub tick: Tick,
    /// Turns from engine's request ring; empty when ring unavailable.
    pub turns: Vec<Turn>,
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
    /// Known engine id whose collector has not landed yet (#86-88):
    /// the run refuses at startup naming the Engine — a declared
    /// Engine is never silently dropped (ticket #60's rule).
    #[error("collector for engine \"{0}\" has not landed yet (#86-88)")]
    NotImplemented(String),
}

/// Known engine ids (spec #57 registry): the `--engine` and `[[engines]]`
/// vocabulary. The config layer validates against this list; collectors
/// exist for `basalt` and `ollama`; #86–88 land the rest.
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
/// registry; [`BasaltCollector`] and [`OllamaCollector`] registered).
///
/// # Errors
///
/// [`CollectorError::UnknownEngine`] for ids outside [`ENGINES`],
/// [`CollectorError::NotImplemented`] for known ids whose collector has
/// not landed yet (#86–88), or pattern compilation failure (const
/// patterns — unreachable in practice).
pub fn create(
    engine: &str,
    url: &str,
    http_timeout_s: f64,
) -> Result<Box<dyn EngineCollector>, CollectorError> {
    match engine {
        "basalt" => Ok(Box::new(BasaltCollector::new(url, http_timeout_s)?)),
        "ollama" => Ok(Box::new(OllamaCollector::new(url, http_timeout_s))),
        other if ENGINES.contains(&other) => Err(CollectorError::NotImplemented(other.to_owned())),
        other => Err(CollectorError::UnknownEngine(other.to_owned())),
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
}

impl EnginePoller {
    /// One pass: harvest, persist, record outcome. Failures never
    /// propagate — surface as `up: false` plus error text, Python-era
    /// run-loop bookkeeping (an Engine outage or DB write failure
    /// degrades this Engine's liveness signal instead of killing the
    /// loop — and never another Engine's).
    fn poll_once(&self) {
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
                for (key, value) in &h.meta {
                    self.store.set_meta(key, value).map_err(|e| e.to_string())?;
                }
                Ok(h)
            });
        let mut g = self.lock_state();
        match result {
            Ok(h) => {
                g.up = true;
                g.last_ok_at = Some(now_secs());
                g.last_error = None;
                g.status = Some(h.status);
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
        loop {
            let t0 = now_secs();
            self.poll_once();
            let elapsed = now_secs() - t0;
            std::thread::sleep(Duration::from_secs_f64((self.tick_s - elapsed).max(0.05)));
        }
    }

    /// The frozen `/api/snapshot` `monitor` payload's fields from this
    /// Engine's state: liveness plus last fully successful pass's
    /// status fields — exactly Python-era `Collector.snapshot()` keys;
    /// status fields absent from payload are null.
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
}

impl Poller {
    /// Assemble the fan-out from registered collectors — one per
    /// configured Engine, in config order — the store to persist
    /// through, and the resolved tick interval in seconds (uniform
    /// cadence across Engines).
    pub fn new(collectors: Vec<Box<dyn EngineCollector>>, store: Arc<Store>, tick_s: f64) -> Self {
        let engines = collectors
            .into_iter()
            .map(|collector| {
                Arc::new(EnginePoller {
                    collector,
                    store: Arc::clone(&store),
                    tick_s,
                    state: Mutex::new(PollerState::default()),
                })
            })
            .collect();
        Self { engines }
    }

    /// One pass per Engine: harvest, persist, record outcome. Engines
    /// are independent — one failing never touches another's state.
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
        let turns = self
            .get_json("/api/monitor")
            .ok()
            .and_then(|mon| mon.get("requests").and_then(Value::as_array).cloned())
            .map_or_default(|requests| {
                requests
                    .iter()
                    .filter(|r| r.is_object())
                    .map(turn_row)
                    .collect()
            });

        Ok(Harvest {
            tick,
            turns,
            status,
            meta: Vec::new(),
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
            status,
            // Version into meta (spec #57 churn guard): the store's
            // meta table records it; the status payload surfaces it.
            meta: vec![("engine_version:ollama".to_owned(), version.version)],
        })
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
        // Known ids without a collector yet (#86-88): refuses until
        // they land — honestly distinguished from an id outside the
        // registry vocabulary.
        assert!(matches!(
            create("llama.cpp", "http://127.0.0.1:9", 3.0),
            Err(CollectorError::NotImplemented(_))
        ));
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
        let poller = Poller::new(vec![Box::new(collector)], store.clone(), 1.0);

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
}
