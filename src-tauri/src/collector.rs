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

#[derive(Debug)]
pub struct Harvest {
    pub tick: Tick,
    pub turns: Vec<Turn>,
    pub models: Vec<String>,
    pub status: Value,
    pub meta: Vec<(String, String)>,
}

pub trait EngineCollector: Send + Sync {
    fn name(&self) -> &'static str;

    fn harvest(&self) -> Result<Harvest, CollectorError>;
}

#[derive(Debug, Error)]
pub enum CollectorError {
    #[error("http error: {0}")]
    Http(#[from] ureq::Error),
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("unexpected /v1/status payload")]
    BadStatus,
    #[error("prometheus pattern: {0}")]
    Pattern(#[from] regex::Error),
    #[error("unknown engine \"{0}\"")]
    UnknownEngine(String),
    #[error("collector for engine \"{0}\" has not landed yet")]
    NotImplemented(String),
}

pub const ENGINES: &[&str] = &[
    "basalt",
    "ollama",
    "llama.cpp",
    "llama.cpp-router",
    "vllm",
    "sglang",
];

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

#[derive(Default)]
struct PollerState {
    up: bool,
    last_ok_at: Option<f64>,
    last_error: Option<String>,
    status: Option<Value>,
    version_change: Option<(String, String)>,
}

struct EnginePoller {
    collector: Box<dyn EngineCollector>,
    store: Arc<Store>,
    tick_s: f64,
    state: Mutex<PollerState>,
    rules: Mutex<RuleEngine>,
    alive: Arc<AtomicBool>,
}

impl EnginePoller {
    fn poll_once(&self) {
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
    fn run(&self) {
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

    fn liveness(&self) -> Value {
        let g = self.lock_state();
        let age_s = g.last_ok_at.map(|t| now_secs() - t);
        json!({
            "up": g.up,
            "last_ok_at": g.last_ok_at,
            "age_s": age_s,
            "error": g.last_error,
            "version_change": g
                .version_change
                .as_ref()
                .map(|(from, to)| json!([from, to])),
        })
    }

    fn lock_state(&self) -> MutexGuard<'_, PollerState> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn lock_rules(&self) -> MutexGuard<'_, RuleEngine> {
        self.rules
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

pub struct Poller {
    engines: Vec<Arc<EnginePoller>>,
    alerts: AlertsConfig,
    alive: Arc<AtomicBool>,
}

impl Poller {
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

    pub fn poll_once(&self) {
        for engine in &self.engines {
            engine.poll_once();
        }
    }

    pub fn run(&self) {
        for engine in &self.engines {
            let engine = Arc::clone(engine);
            std::thread::spawn(move || engine.run());
        }
    }

    pub fn alive(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.alive)
    }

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

    pub fn alerts_config(&self) -> &AlertsConfig {
        &self.alerts
    }
}

const PROM_LINE_PATTERN: &str =
    r#"^([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{([^}]*)\})?\s+("[^"]*"|\'[^\']*\'|[^\s]+)\s*$"#;
const PROM_LABEL_PATTERN: &str = r#"(\w+)="([^"]*)""#;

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

pub struct BasaltCollector {
    agent: ureq::Agent,
    base_url: String,
    line_re: Regex,
    label_re: Regex,
}

impl BasaltCollector {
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

        let slot: Option<Value> = self
            .get_json("/slots")
            .ok()
            .and_then(|got| got.as_array()?.iter().find(|s| s.is_object()).cloned());

        let tick = build_tick(&metrics, &status, slot.as_ref());

        let ring: Vec<Value> = self
            .get_json("/api/monitor")
            .ok()
            .and_then(|mon| mon.get("requests").and_then(Value::as_array).cloned())
            .map_or_default(|requests| requests.into_iter().filter(|r| r.is_object()).collect());
        let turns: Vec<Turn> = ring.iter().map(turn_row).collect();
        let models: Vec<String> = ring
            .iter()
            .filter_map(|r| r.get("model").and_then(Value::as_str))
            .map(str::to_owned)
            .collect();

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

type Series = HashMap<String, Vec<(HashMap<String, String>, f64)>>;

struct Metrics {
    series: Series,
}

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
    fn total(&self, name: &str) -> Option<f64> {
        self.series
            .get(name)
            .map(|rows| rows.iter().map(|(_, v)| *v).sum())
    }

    fn by_label(&self, name: &str, label: &str) -> HashMap<String, f64> {
        self.series.get(name).map_or_else(HashMap::new, |rows| {
            rows.iter()
                .map(|(labels, v)| (labels.get(label).cloned().unwrap_or_default(), *v))
                .collect()
        })
    }
}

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

fn pct(part: Option<f64>, whole: Option<f64>) -> Option<f64> {
    let whole = whole.filter(|w| *w != 0.0)?;
    let part = part?;
    Some(round3(part / whole * 100.0))
}

fn build_tick(metrics: &Metrics, status: &Value, slot: Option<&Value>) -> Tick {
    let mut tick = Tick {
        ts: now_secs(),
        prefill_tok_s: metrics.total("basalt_prefill_tokens_per_second"),
        decode_tok_s: metrics.total("basalt_decode_tokens_per_second"),
        kv_used: metrics.total("basalt_kv_cache_used_tokens"),
        kv_capacity: metrics.total("basalt_kv_cache_capacity_tokens"),
        kv_peak: metrics.total("basalt_kv_cache_used_tokens_peak"),
        max_context: metrics.total("basalt_max_context_tokens"),
        cache_pct: pct(
            metrics.total("basalt_prefix_cache_hit_tokens_total"),
            metrics.total("basalt_prefix_cache_query_tokens_total"),
        ),
        gpu_used: metrics.total("basalt_gpu_memory_used_bytes"),
        gpu_total: metrics.total("basalt_gpu_memory_total_bytes"),
        gpu_peak: metrics.total("basalt_gpu_memory_used_bytes_peak"),
        gpu_util: metrics.total("basalt_gpu_utilization_ratio"),
        gpu_temp: metrics.total("basalt_gpu_temperature_celsius"),
        gpu_power: metrics.total("basalt_gpu_power_watts"),
        ram_used: metrics.total("basalt_ram_used_bytes"),
        ram_total: metrics.total("basalt_ram_total_bytes"),
        expert_slots: metrics.total("basalt_gpu_expert_slots"),
        preemptions_total: metrics.total("basalt_preemptions_total"),
        preempted_now: metrics.total("basalt_requests_preempted"),
        running: metrics.total("basalt_requests_running"),
        waiting: metrics.total("basalt_requests_waiting"),
        slots: metrics.total("basalt_request_slots"),
        conv_parked: metrics.total("basalt_conversation_cache_parked"),
        conv_bytes: metrics.total("basalt_conversation_cache_bytes"),
        conv_restores: metrics.total("basalt_conversation_cache_restores_total"),
        conv_evictions: metrics.total("basalt_conversation_cache_evictions_total"),
        draft_total: metrics.total("basalt_draft_tokens_total"),
        draft_accepted: metrics.total("basalt_draft_tokens_accepted_total"),
        prompt_tokens_total: metrics.total("basalt_prompt_tokens_total"),
        generation_tokens_total: metrics.total("basalt_generation_tokens_total"),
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

fn opt_f64(v: Option<&Value>) -> Option<f64> {
    v.and_then(Value::as_f64)
}

fn opt_i64(v: Option<&Value>) -> Option<i64> {
    v.and_then(Value::as_i64)
}

pub struct OllamaCollector {
    agent: ureq::Agent,
    base_url: String,
}

#[derive(Deserialize)]
struct OllamaVersion {
    version: String,
}

#[derive(Deserialize)]
struct OllamaPs {
    models: Vec<OllamaLoadedModel>,
}

#[derive(Deserialize)]
struct OllamaLoadedModel {
    name: String,
    #[serde(default)]
    size_vram: Option<f64>,
}

#[derive(Deserialize)]
struct OllamaTags {
    models: Vec<OllamaTaggedModel>,
}

#[derive(Deserialize)]
struct OllamaTaggedModel {
    name: String,
}

impl OllamaCollector {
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
        let version: OllamaVersion = self.get_json("/api/version")?;
        let ps: OllamaPs = self.get_json("/api/ps")?;
        let tags: Option<Vec<String>> = self
            .get_json::<OllamaTags>("/api/tags")
            .ok()
            .map(|t| t.models.into_iter().map(|m| m.name).collect());

        let vram: Vec<f64> = ps.models.iter().filter_map(|m| m.size_vram).collect();
        let gpu_used = (!vram.is_empty()).then(|| vram.iter().copied().sum());
        let loaded: Vec<String> = ps.models.into_iter().map(|m| m.name).collect();
        let first_model = loaded.first().map(String::as_str);

        let models = loaded.clone();

        let tick = Tick {
            ts: now_secs(),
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
            "model": first_model,
            "engine": version.version.as_str(),
            "loaded": !loaded.is_empty(),
            "models": loaded,
            "tags": tags,
        });

        Ok(Harvest {
            tick,
            turns: Vec::new(),
            models,
            status,
            meta: vec![("engine_version:ollama".to_owned(), version.version)],
        })
    }
}

pub struct LlamaCollector {
    agent: ureq::Agent,
    base_url: String,
    router: bool,
    line_re: Regex,
    label_re: Regex,
    metrics_off: Mutex<Option<bool>>,
    churn: Mutex<ChurnGuard>,
}

const LLAMA_METRICS_FLAG: &str = "--metrics";

const LLAMA_NAMESPACE: &str = "llamacpp:";

enum Fetch {
    Body(String),
    Status(u16),
}

impl LlamaCollector {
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
        let url = format!("{}{}", self.base_url, path);
        match self.agent.get(url).call() {
            Ok(mut response) => Ok(Fetch::Body(response.body_mut().read_to_string()?)),
            Err(ureq::Error::StatusCode(code)) => Ok(Fetch::Status(code)),
            Err(e) => Err(CollectorError::Http(e)),
        }
    }

    fn get_required(&self, path: &str) -> Result<String, CollectorError> {
        match self.get(path)? {
            Fetch::Body(body) => Ok(body),
            Fetch::Status(code) => Err(CollectorError::Http(ureq::Error::StatusCode(code))),
        }
    }

    fn get_json_required<T: DeserializeOwned>(&self, path: &str) -> Result<T, CollectorError> {
        Ok(serde_json::from_str(&self.get_required(path)?)?)
    }

    fn get_json(&self, path: &str) -> Result<Option<Value>, CollectorError> {
        match self.get(path)? {
            Fetch::Body(body) => Ok(serde_json::from_str(&body).ok()),
            Fetch::Status(_) => Ok(None),
        }
    }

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
        self.get_required("/health")?;
        let props = self.get_json("/props")?;
        let model_path = str_field(props.as_ref(), "model_path");
        let version = str_field(props.as_ref(), "build_info");

        let mut models = Vec::new();
        let metrics_disabled = match self.get("/metrics")? {
            Fetch::Body(text) => {
                models.push(self.parse_metrics(&text));
                Some(false)
            }
            Fetch::Status(501) => Some(true),
            Fetch::Status(code) => {
                return Err(CollectorError::Http(ureq::Error::StatusCode(code)));
            }
        };
        self.log_metrics_hint(metrics_disabled);
        churn_pass(self.name(), &self.churn, &LLAMA_REQUIRED_FAMILIES, &models);

        let state = if total_sum(&models, "requests_processing").is_some_and(|v| v > 0.0) {
            "busy"
        } else {
            "idle"
        };
        let tick = build_llama_tick(&models, state);

        let observed: Vec<String> = model_path.iter().cloned().collect();

        let mut status = json!({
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
        let catalog: Value = self.get_json_required("/models")?;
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
                match self.get(&format!("/metrics?model={id}&autoload=false"))? {
                    Fetch::Body(text) => {
                        scraped.push(self.parse_metrics(&text));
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
                    Fetch::Status(400) => {}
                    Fetch::Status(501) => metrics_off = true,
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
            None
        } else {
            Some(false)
        };
        self.log_metrics_hint(metrics_disabled);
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
            "models": rows,
        });
        add_metrics_hint(&mut status, metrics_disabled, LLAMA_METRICS_FLAG);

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

fn total_sum(models: &[Metrics], family: &str) -> Option<f64> {
    let values: Vec<f64> = models.iter().filter_map(|m| m.total(family)).collect();
    (!values.is_empty()).then(|| values.iter().copied().sum())
}

fn total_max(models: &[Metrics], family: &str) -> Option<f64> {
    models
        .iter()
        .filter_map(|m| m.total(family))
        .max_by(f64::total_cmp)
}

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
        prefill_tok_s: total_sum(models, "prompt_tokens_seconds"),
        decode_tok_s: total_sum(models, "predicted_tokens_seconds"),
        kv_peak: total_max(models, "n_tokens_max"),
        cache_pct: pct(cached, cache_whole),
        running: total_sum(models, "requests_processing"),
        in_flight: total_sum(models, "requests_processing"),
        waiting: total_sum(models, "requests_deferred"),
        preemptions_total: total_sum(models, "kv_preemptions_total"),
        prompt_tokens_total: prompt_total,
        generation_tokens_total: total_sum(models, "tokens_predicted_total"),
        draft_total,
        draft_accepted,
        draft_acc_pct: pct(draft_accepted, draft_total),
        model_state: Some(model_state.to_owned()),
        ..Tick::default()
    }
}

fn str_field(obj: Option<&Value>, key: &str) -> Option<String> {
    obj.and_then(|o| o.get(key))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

fn add_metrics_hint(status: &mut Value, disabled: Option<bool>, flag: &str) {
    if let Some(off) = disabled {
        status["metrics_disabled"] = json!(off);
        if off {
            status["metrics_enable_flag"] = json!(flag);
        }
    }
}

fn version_meta(engine: &str, version: Option<String>) -> Vec<(String, String)> {
    version
        .map(|v| vec![(format!("engine_version:{engine}"), v)])
        .unwrap_or_default()
}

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

fn family_histogram(metrics: &Metrics, family: &str) -> Option<(Vec<(f64, f64)>, f64)> {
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

#[derive(Default)]
struct HistogramGuard {
    prev: HashMap<String, f64>,
}

impl HistogramGuard {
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

const CHURN_ABSENT_TICKS: usize = 3;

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

fn family_present(metrics: &Metrics, family: &str) -> bool {
    ["", "_bucket", "_sum", "_count"]
        .iter()
        .any(|suffix| metrics.series.contains_key(&format!("{family}{suffix}")))
}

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

pub struct VllmCollector {
    agent: ureq::Agent,
    base_url: String,
    api_token: Option<Secret>,
    line_re: Regex,
    label_re: Regex,
    metrics_off: Mutex<Option<bool>>,
    hist: Mutex<HistogramGuard>,
    churn: Mutex<ChurnGuard>,
}

#[derive(Deserialize)]
struct VllmVersion {
    version: String,
}

impl VllmCollector {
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
            request = request.header("Authorization", format!("Bearer {}", token.expose()));
        }
        match request.call() {
            Ok(mut response) => Ok(Fetch::Body(response.body_mut().read_to_string()?)),
            Err(ureq::Error::StatusCode(code)) => Ok(Fetch::Status(code)),
            Err(e) => Err(CollectorError::Http(e)),
        }
    }

    fn get_required(&self, path: &str) -> Result<String, CollectorError> {
        match self.get(path)? {
            Fetch::Body(body) => Ok(body),
            Fetch::Status(code) => Err(CollectorError::Http(ureq::Error::StatusCode(code))),
        }
    }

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
        self.get_required("/health")?;
        let version = match self.get("/version")? {
            Fetch::Body(body) => serde_json::from_str::<VllmVersion>(&body)
                .ok()
                .map(|v| v.version)
                .filter(|v| !v.is_empty()),
            Fetch::Status(_) => None,
        };
        let (metrics, metrics_disabled) = match self.get("/metrics")? {
            Fetch::Body(text) => (
                Some(parse_prometheus(&text, &self.line_re, &self.label_re)),
                false,
            ),
            Fetch::Status(_) => (None, true),
        };
        self.log_metrics_hint(metrics_disabled);
        let quantiles = {
            let mut guard = self
                .hist
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            Quantiles::harvest(metrics.as_ref(), &mut guard, VLLM_QUANTILE_FAMILIES)
        };
        let scraped: &[Metrics] = match metrics.as_ref() {
            Some(m) => std::slice::from_ref(m),
            None => &[],
        };
        churn_pass(self.name(), &self.churn, &VLLM_REQUIRED_FAMILIES, scraped);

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
            "idle"
        };
        let tick = build_vllm_tick(metrics.as_ref(), model_state, &quantiles);

        let model = metrics.as_ref().and_then(|m| {
            m.series
                .values()
                .flatten()
                .find_map(|(labels, _)| labels.get("model_name").map(String::as_str))
        });

        let status = json!({
            "model": model,
            "engine": version,
            "loaded": true,
            "asleep": asleep,
            "metrics_disabled": metrics_disabled,
        });

        Ok(Harvest {
            tick,
            turns: Vec::new(),
            models: Vec::new(),
            status,
            meta: version_meta(self.name(), version),
        })
    }
}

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
        in_flight: family("vllm:num_requests_running"),
        waiting: family("vllm:num_requests_waiting"),
        draft_total,
        draft_accepted,
        draft_acc_pct: pct(draft_accepted, draft_total),
        prompt_tokens_total: prompt_total,
        generation_tokens_total: family("vllm:generation_tokens_total"),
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

pub struct SglangCollector {
    agent: ureq::Agent,
    base_url: String,
    api_token: Option<Secret>,
    line_re: Regex,
    label_re: Regex,
    metrics_off: Mutex<Option<bool>>,
    hist: Mutex<HistogramGuard>,
    churn: Mutex<ChurnGuard>,
}

const SGLANG_METRICS_FLAG: &str = "--enable-metrics";

const SGLANG_NAMESPACE: &str = "sglang:";

impl SglangCollector {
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

    fn get_required(&self, path: &str) -> Result<String, CollectorError> {
        match self.get(path, false)? {
            Fetch::Body(body) => Ok(body),
            Fetch::Status(code) => Err(CollectorError::Http(ureq::Error::StatusCode(code))),
        }
    }

    fn get_json(&self, path: &str, bearer: bool) -> Result<Option<Value>, CollectorError> {
        match self.get(path, bearer)? {
            Fetch::Body(body) => Ok(serde_json::from_str(&body).ok()),
            Fetch::Status(_) => Ok(None),
        }
    }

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
        self.get_required("/health")?;
        let loads = self.get_json("/v1/loads", true)?;
        let version = str_field(loads.as_ref(), "version");
        let server_info = self.get_json("/server_info", true)?;
        let model = str_field(server_info.as_ref(), "model_path");
        let (metrics, metrics_disabled) = match self.get("/metrics", false)? {
            Fetch::Body(text) => (Some(self.parse_metrics(&text)), false),
            Fetch::Status(_) => (None, true),
        };
        self.log_metrics_hint(metrics_disabled);
        let quantiles = {
            let mut guard = self
                .hist
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            Quantiles::harvest(metrics.as_ref(), &mut guard, SGLANG_QUANTILE_FAMILIES)
        };
        let scraped: &[Metrics] = match metrics.as_ref() {
            Some(m) => std::slice::from_ref(m),
            None => &[],
        };
        churn_pass(self.name(), &self.churn, &SGLANG_REQUIRED_FAMILIES, scraped);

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
            "idle"
        };
        let tick = build_sglang_tick(metrics.as_ref(), running, waiting, model_state, &quantiles);

        let mut status = json!({
            "model": model,
            "engine": version,
            "loaded": true,
        });
        add_metrics_hint(&mut status, Some(metrics_disabled), SGLANG_METRICS_FLAG);
        if let Some(queues) = stage_queues(metrics.as_ref()) {
            status["stage_queues"] = queues;
        }

        Ok(Harvest {
            tick,
            turns: Vec::new(),
            models: Vec::new(),
            status,
            meta: version_meta(self.name(), version),
        })
    }
}

fn sum_loads(loads: Option<&Value>, field: &str) -> Option<f64> {
    let values: Vec<f64> = loads?
        .get("loads")
        .and_then(Value::as_array)?
        .iter()
        .filter_map(|rank| rank.get(field).and_then(Value::as_f64))
        .collect();
    (!values.is_empty()).then(|| values.iter().copied().sum())
}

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
        decode_tok_s: family("gen_throughput"),
        kv_used: family("kv_used_tokens"),
        kv_capacity: family("max_total_num_tokens"),
        cache_pct: pct(cached, prompt_total),
        running,
        in_flight: running,
        waiting,
        requests_total: family("num_requests_total"),
        prompt_tokens_total: prompt_total,
        generation_tokens_total: family("generation_tokens_total"),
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

        let s = poller.snapshot();
        assert_eq!(s["up"], json!(false));
        assert_eq!(s["last_ok_at"], Value::Null);
        assert_eq!(s["age_s"], Value::Null);
        assert_eq!(s["error"], Value::Null);
        assert_eq!(s["model"], Value::Null);
        assert_eq!(s["concurrency"], Value::Null);

        poller.poll_once();
        let s = poller.snapshot();
        assert_eq!(s["up"], json!(false));
        assert!(s["error"].as_str().is_some_and(|e| !e.is_empty()));
        assert_eq!(store.db_info().expect("db info").ticks, 0);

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

        assert!(store.latest_tick("fake-a").expect("read").is_some());
        assert!(store.latest_tick("fake-b").expect("read").is_none());
        assert!(store.latest_tick("fake-c").expect("read").is_some());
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

        let fast_passes = fast.attempts.load(Ordering::SeqCst);
        let slow_passes = slow.attempts.load(Ordering::SeqCst);
        assert!(fast_passes >= 4, "fast Engine starved: {fast_passes}");
        assert!(slow_passes >= 1, "slow Engine never passed: {slow_passes}");
    }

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
        assert_eq!(h.models, ["qwen4", "qwen4", "smollm2"]);
        assert_eq!(h.turns.len(), 3);
    }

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

        fn paths(&self) -> Vec<String> {
            self.paths.lock().expect("paths lock").clone()
        }
    }

    fn version_fixture() -> Value {
        json!({"version": "0.14.5"})
    }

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

    #[test]
    fn ollama_engine_down_is_detected_by_the_poller() {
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

        let conn = rusqlite::Connection::open(&db_path).expect("open db");
        let version: String = conn
            .query_row(
                "SELECT value FROM meta WHERE key = 'engine_version:ollama'",
                [],
                |row| row.get(0),
            )
            .expect("version row");
        assert_eq!(version, "0.14.5");

        let s = poller.snapshot();
        assert_eq!(s["engine"], json!("0.14.5"));
        assert_eq!(s["model"], json!("qwen3:1.7b"));
        assert_eq!(s["loaded"], json!(true));
        assert_eq!(store.db_info().expect("db info").ticks, 1);
    }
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

        fn urls(&self) -> Vec<String> {
            self.urls.lock().expect("urls lock").clone()
        }
    }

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

    fn props_fixture() -> Value {
        json!({
            "build_info": "b12977-1579b02545",
            "model_path": "/srv/models/qwen3-1.7b-q4_k_m.gguf",
            "endpoint_metrics": true,
            "n_ctx": 40960,
            "total_slots": 4
        })
    }

    fn router_models_fixture() -> Value {
        json!({"data": [
            {"id": "qwen3-1.7b", "status": {"value": "loaded",
                "args": ["/usr/bin/llama-server", "--port", "0", "--alias", "qwen3-1.7b"]}},
            {"id": "smollm2-135m", "status": {"value": "unloaded"}},
            {"id": "qwen4-35b", "status": {"value": "loading"}}
        ]})
    }

    fn router_props_fixture() -> Value {
        json!({
            "build_info": "b12977-1579b02545",
            "model_path": "/srv/models/qwen3-1.7b.gguf",
            "n_ctx": 4096,
            "endpoint_metrics": true
        })
    }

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
        assert_eq!(h.tick.cache_pct, Some(20.0));
        assert_eq!(h.tick.running, Some(2.0));
        assert_eq!(h.tick.in_flight, Some(2.0));
        assert_eq!(h.tick.waiting, Some(1.0));
        assert_eq!(h.tick.kv_peak, Some(2048.0));
        assert_eq!(h.tick.draft_total, Some(80.0));
        assert_eq!(h.tick.draft_accepted, Some(60.0));
        assert_eq!(h.tick.draft_acc_pct, Some(75.0));
        assert_eq!(h.tick.model_state.as_deref(), Some("busy"));

        assert_eq!(h.tick.max_context, None);
        assert_eq!(h.tick.kv_used, None);
        assert_eq!(h.tick.kv_capacity, None);
        assert_eq!(h.tick.gpu_used, None);
        assert_eq!(h.tick.slots, None);
        assert_eq!(h.tick.uptime_s, None);
        assert_eq!(h.tick.requests_total, None);
        assert_eq!(h.tick.preemptions_total, None);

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

        assert_eq!(h.tick.model_state.as_deref(), Some("idle"));
        assert_eq!(h.tick.prefill_tok_s, None);
        assert_eq!(h.tick.decode_tok_s, None);
        assert_eq!(h.tick.prompt_tokens_total, None);
        assert_eq!(h.tick.kv_peak, None);

        assert_eq!(h.status["metrics_disabled"], json!(true));
        assert_eq!(h.status["metrics_enable_flag"], json!("--metrics"));
        assert_eq!(h.status["engine"], json!("b12977-1579b02545"));
        assert_eq!(
            h.status["model"],
            json!("/srv/models/qwen3-1.7b-q4_k_m.gguf")
        );
    }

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
        assert_eq!(s["up"], json!(true));
        assert_eq!(s["metrics_disabled"], json!(true));
        assert_eq!(store.db_info().expect("db info").ticks, 1);
    }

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
        assert_eq!(h.tick.model_state.as_deref(), Some("idle"));
        assert_eq!(
            h.status["models"][0],
            json!({"id": "qwen3-1.7b", "state": "loaded"})
        );
        assert_eq!(h.tick.prefill_tok_s, None);
    }

    #[test]
    fn llama_engine_down_is_detected_by_the_poller() {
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

        fn requests(&self) -> Vec<(String, Option<String>)> {
            self.requests.lock().expect("requests lock").clone()
        }
    }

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
        assert_eq!(t.cache_pct, Some(25.0));
        assert_eq!(t.preemptions_total, Some(3.0));
        assert_eq!(t.draft_total, Some(20.0));
        assert_eq!(t.draft_accepted, Some(15.0));
        assert_eq!(t.draft_acc_pct, Some(75.0));
        assert_eq!(t.model_state.as_deref(), Some("busy"));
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
        assert_eq!(t.kv_used, None);
        assert_eq!(t.kv_capacity, None);
        assert_eq!(t.gpu_used, None);
        assert_eq!(t.slots, None);
        assert_eq!(t.requests_total, None);
        assert_eq!(t.uptime_s, None);
        assert_eq!(t.prefill_tok_s, None);

        let requests = fake.requests();
        let paths: Vec<&str> = requests.iter().map(|(p, _)| p.as_str()).collect();
        assert_eq!(paths, ["/health", "/version", "/metrics"]);
        assert!(requests.iter().all(|(_, auth)| auth.is_none()));

        assert_eq!(h.status["model"], json!("Qwen3-1.7B"));
        assert_eq!(h.status["engine"], json!("0.34.0"));
        assert_eq!(h.status["loaded"], json!(true));
        assert_eq!(h.status["asleep"], json!(false));
        assert_eq!(h.status["metrics_disabled"], json!(false));
        assert_eq!(h.turns.len(), 0);
    }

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
        assert_eq!(h.tick.running, Some(2.0));
    }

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

        let conn = rusqlite::Connection::open(&db_path).expect("open db");
        let version: String = conn
            .query_row(
                "SELECT value FROM meta WHERE key = 'engine_version:vllm'",
                [],
                |row| row.get(0),
            )
            .expect("version row");
        assert_eq!(version, "0.34.0");

        let s = poller.snapshot();
        assert_eq!(s["engine"], json!("0.34.0"));
        assert_eq!(s["model"], json!("Qwen3-1.7B"));
        assert_eq!(s["loaded"], json!(true));
        assert_eq!(store.db_info().expect("db info").ticks, 1);
    }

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

        fn requests(&self) -> Vec<(String, Option<String>)> {
            self.requests.lock().expect("requests lock").clone()
        }
    }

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

    const SGLANG_LOADS_BODY: &str = r#"{"version":"0.5.7","accelerator":"NVIDIA GeForce RTX 5080","num_accelerators":2,"process_start_time":1766450000.0,"loads":[{"num_running_reqs":2,"num_waiting_reqs":1,"num_waiting_uncached_tokens":120,"num_unreceived_reqs":0,"token_usage":0.4,"gen_throughput":60.0,"cache_hit_rate":0.5,"recent_cache_hit_rate":0.4,"total_received_reqs":9,"total_received_tokens":150,"max_total_num_tokens":1000,"max_running_requests":537},{"num_running_reqs":1,"num_waiting_reqs":0,"num_waiting_uncached_tokens":0,"num_unreceived_reqs":0,"token_usage":0.3,"gen_throughput":40.5,"cache_hit_rate":0.5,"recent_cache_hit_rate":0.4,"total_received_reqs":4,"total_received_tokens":80,"max_total_num_tokens":1000,"max_running_requests":537}]}"#;

    const SGLANG_SERVER_INFO_BODY: &str = r#"{"model_path":"/srv/models/qwen3-0.6b-fp8","mem_fraction_static":0.64,"context_len":40960}"#;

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
        assert_eq!(t.cache_pct, Some(25.0));
        assert_eq!(t.kv_used, Some(400.0));
        assert_eq!(t.kv_capacity, Some(1000.0));
        assert_eq!(t.decode_tok_s, Some(100.5));
        assert_eq!(t.requests_total, Some(9.0));
        assert_eq!(t.model_state.as_deref(), Some("busy"));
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
        assert_eq!(t.prefill_tok_s, None);
        assert_eq!(t.slots, None);
        assert_eq!(t.gpu_used, None);
        assert_eq!(t.uptime_s, None);
        assert_eq!(t.draft_total, None);

        let requests = fake.requests();
        let paths: Vec<&str> = requests.iter().map(|(p, _)| p.as_str()).collect();
        assert_eq!(paths, ["/health", "/v1/loads", "/server_info", "/metrics"]);
        assert!(requests.iter().all(|(_, auth)| auth.is_none()));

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
        assert_eq!(h.tick.cache_pct, None);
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
        assert_eq!(h.tick.prompt_tokens_total, None);
        assert_eq!(h.tick.cache_pct, None);
        assert_eq!(h.tick.decode_tok_s, None);
        assert_eq!(h.tick.running, Some(3.0));
        assert_eq!(h.tick.waiting, Some(1.0));
        assert_eq!(h.tick.model_state.as_deref(), Some("busy"));
        assert!(h.status.get("stage_queues").is_none());
        assert_eq!(h.status["engine"], json!("0.5.7"));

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
        let buckets = vec![(0.1, 3.0), (0.2, 7.0), (0.5, 10.0), (f64::INFINITY, 10.0)];
        assert_eq!(histogram_quantile(0.5, &buckets, 10.0), Some(0.15));
        assert_eq!(histogram_quantile(0.9, &buckets, 10.0), Some(0.4));
        assert_eq!(histogram_quantile(0.99, &buckets, 10.0), Some(0.49));
    }

    #[test]
    fn histogram_quantile_clamps_the_infinite_tail_and_nulls_the_empty() {
        let buckets = vec![(1.0, 6.0), (f64::INFINITY, 10.0)];
        assert_eq!(histogram_quantile(0.99, &buckets, 10.0), Some(1.0));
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
        assert_eq!(
            guard.quantiles(Some(&metrics(4.0)), "ttft"),
            [Some(0.05), Some(0.09), Some(0.099)]
        );
        assert_eq!(
            guard.quantiles(Some(&metrics(1.0)), "ttft"),
            [None, None, None]
        );
        assert_eq!(
            guard.quantiles(Some(&metrics(2.0)), "ttft"),
            [Some(0.05), Some(0.09), Some(0.099)]
        );
        assert_eq!(guard.quantiles(None, "ttft"), [None, None, None]);
        assert_eq!(
            guard.quantiles(Some(&metrics(3.0)), "ttft"),
            [Some(0.05), Some(0.09), Some(0.099)]
        );
    }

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

    #[test]
    fn vllm_churn_guard_warns_once_when_a_required_family_goes_missing() {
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
        poller.poll_once();
        assert_eq!(
            poller.snapshot()["engines"]["vllm"]["version_change"],
            json!(["0.33.0", "0.34.0"])
        );
    }
}
