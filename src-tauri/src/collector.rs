//! Engine collectors: the Engine seam of ADR-0002 (reservation 3).
//!
//! All Basalt-specific knowledge — the Prometheus families, `/v1/status`,
//! `/slots`, the `/api/monitor` ring — lives here; the store and the future
//! server stay engine-agnostic. [`EngineCollector`] is the trait the runtime
//! registry ([`create`]) selects from; [`BasaltCollector`] is the only
//! registered impl in v1.

use std::collections::HashMap;
use std::time::Duration;

use regex::Regex;
use serde_json::Value;
use thiserror::Error;

use crate::config::DEFAULT_HTTP_TIMEOUT_S;
use crate::store::{Tick, Turn, now_secs, round3};

/// One poll pass's output: the gauge Tick plus the turn records harvested in
/// the same pass (best-effort: empty when the engine's request ring is
/// unavailable).
#[derive(Debug)]
pub struct Harvest {
    /// The gauge tick, `ts` stamped at harvest time.
    pub tick: Tick,
    /// Turns from the engine's request ring; empty when the ring is unavailable.
    pub turns: Vec<Turn>,
}

/// The Engine-collector trait (ADR-0002 seam 3): one impl per engine, selected
/// at runtime from the registry by [`create`].
pub trait EngineCollector {
    /// The registry name; [`ENGINES`] is the `--engine` vocabulary.
    fn name(&self) -> &'static str;

    /// One poll pass: fetch the engine surface and build the Tick and Turns.
    ///
    /// # Errors
    ///
    /// [`CollectorError`] when the engine surface is unreachable, answers an
    /// error status, or returns a malformed payload. Best-effort sources
    /// (slots, request ring) never fail the pass.
    fn harvest(&self) -> Result<Harvest, CollectorError>;
}

/// Why a harvest (or construction) failed.
#[derive(Debug, Error)]
pub enum CollectorError {
    /// The engine's HTTP surface was unreachable or answered an error status.
    #[error("http error: {0}")]
    Http(#[from] ureq::Error),
    /// A response body was not valid JSON for its endpoint.
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
    /// `/v1/status` returned a non-object payload.
    #[error("unexpected /v1/status payload")]
    BadStatus,
    /// A Prometheus pattern failed to compile; the patterns are const, so this
    /// is unreachable in practice.
    #[error("prometheus pattern: {0}")]
    Pattern(#[from] regex::Error),
    /// An engine id outside the registry vocabulary.
    #[error("unknown engine \"{0}\"")]
    UnknownEngine(String),
}

/// Engine ids the runtime registry can construct — the `--engine` vocabulary.
/// The config layer validates flag values against this list.
pub const ENGINES: &[&str] = &["basalt"];

/// Construct the registered collector for `engine` (ADR-0002 seam 3: runtime
/// registry; [`BasaltCollector`] is the only impl in v1).
///
/// # Errors
///
/// [`CollectorError::UnknownEngine`] for ids outside [`ENGINES`], or pattern
/// compilation failure (const patterns — unreachable in practice).
pub fn create(
    engine: &str,
    basalt_url: &str,
    http_timeout_s: f64,
) -> Result<Box<dyn EngineCollector>, CollectorError> {
    match engine {
        "basalt" => Ok(Box::new(BasaltCollector::new(basalt_url, http_timeout_s)?)),
        other => Err(CollectorError::UnknownEngine(other.to_owned())),
    }
}

/// Prometheus sample line (name, optional labels, value); the Python-era
/// `_PROM_LINE`.
const PROM_LINE_PATTERN: &str =
    r#"^([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{([^}]*)\})?\s+("[^"]*"|\'[^\']*\'|[^\s]+)\s*$"#;
/// Prometheus label pair `name="value"`; the Python-era `_PROM_LABEL`.
const PROM_LABEL_PATTERN: &str = r#"(\w+)="([^"]*)""#;

/// Basalt's collector: the only registered Engine impl in v1.
pub struct BasaltCollector {
    agent: ureq::Agent,
    base_url: String,
    line_re: Regex,
    label_re: Regex,
}

impl BasaltCollector {
    /// Construct a collector for the Basalt at `basalt_url` (no trailing
    /// slash), with a per-request HTTP timeout.
    ///
    /// # Errors
    ///
    /// Pattern compilation failure — const patterns, unreachable in practice.
    pub fn new(basalt_url: &str, http_timeout_s: f64) -> Result<Self, CollectorError> {
        // Config validates the timeout (finite, > 0); the guard keeps the
        // public constructor panic-free for out-of-contract values.
        let timeout_s = if http_timeout_s.is_finite() && http_timeout_s > 0.0 {
            http_timeout_s
        } else {
            DEFAULT_HTTP_TIMEOUT_S
        };
        let agent: ureq::Agent = ureq::Agent::config_builder()
            .timeout_global(Some(Duration::from_secs_f64(timeout_s)))
            .build()
            .into();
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

        // Slots are a bonus: never fail the tick over them.
        let slot: Option<Value> = self
            .get_json("/slots")
            .ok()
            .and_then(|got| got.as_array()?.iter().find(|s| s.is_object()).cloned());

        let tick = build_tick(&metrics, &status, slot.as_ref());

        // Turn harvest is best-effort too.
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

        Ok(Harvest { tick, turns })
    }
}

/// Parsed Prometheus families: metric name → rows, in exposition order. A
/// row is a label map plus the sample value.
type Series = HashMap<String, Vec<(HashMap<String, String>, f64)>>;

/// Parsed Prometheus families: metric name → (labels, value) rows.
struct Metrics {
    series: Series,
}

/// Parse Prometheus text exposition into name → (labels, value) rows, the
/// Python-era `parse_prometheus`: comments and malformed lines are skipped,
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
    /// Sum over label sets (single-GPU, single-model: just the value); None
    /// when the family is absent.
    fn total(&self, name: &str) -> Option<f64> {
        self.series
            .get(name)
            .map(|rows| rows.iter().map(|(_, v)| *v).sum())
    }

    /// Label value → sample value for a labeled family; later rows win (the
    /// Python dict semantics).
    fn by_label(&self, name: &str, label: &str) -> HashMap<String, f64> {
        self.series.get(name).map_or_else(HashMap::new, |rows| {
            rows.iter()
                .map(|(labels, v)| (labels.get(label).cloned().unwrap_or_default(), *v))
                .collect()
        })
    }
}

/// Derive the load state from status plus an optional live slot, the
/// Python-era `_derive_state`.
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

/// Percent of a whole rounded to 3 decimals, the Python-era `_pct`: a None
/// part or a zero/missing whole gives None.
fn pct(part: Option<f64>, whole: Option<f64>) -> Option<f64> {
    let whole = whole.filter(|w| *w != 0.0)?;
    let part = part?;
    Some(round3(part / whole * 100.0))
}

/// Build the Tick from parsed metrics, status, and an optional live slot, the
/// Python-era `_build_tick`; `ts` is stamped at harvest time.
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

/// Map one `/api/monitor` request object to a Turn, the Python-era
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

/// Python truthiness for an optional JSON value: missing/null/false/0/""/[]/{}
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

/// Optional float from a JSON value.
fn opt_f64(v: Option<&Value>) -> Option<f64> {
    v.and_then(Value::as_f64)
}

/// Optional integer from a JSON value. Basalt sends integers for every
/// integer-typed field; a float here would mean a wire-format change.
fn opt_i64(v: Option<&Value>) -> Option<i64> {
    v.and_then(Value::as_i64)
}

#[cfg(test)]
mod tests {
    use super::*;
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

        // Missing fields stay None; a falsy stream flag stores 0.
        let t2 = turn_row(&serde_json::json!({"id": "req-10", "stream": false}));
        assert_eq!(t2.stream, Some(0));
        assert_eq!(t2.started_at, None);
        assert_eq!(t2.state, None);
    }

    #[test]
    fn registry_constructs_the_basalt_collector() {
        assert_eq!(ENGINES, ["basalt"]);
        assert!(ENGINES.contains(&crate::config::DEFAULT_ENGINE));
        let c = create("basalt", "http://127.0.0.1:9", 3.0).expect("basalt");
        assert_eq!(c.name(), "basalt");
        assert!(matches!(
            create("llama.cpp", "http://127.0.0.1:9", 3.0),
            Err(CollectorError::UnknownEngine(_))
        ));
    }
}
