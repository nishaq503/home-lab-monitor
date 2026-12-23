//! Rule engine (spec #57 Family 2, ADR-0006): the backend evaluates the
//! umbrella's **11 signals** every poll pass — headless, no Tauri — and
//! turns a sustained breach into an **Alert** on the four-tier vocabulary
//! OK / CAREFUL / WARNING / CRITICAL. CAREFUL ≈ today's dashboard `warn`,
//! WARNING ≈ today's `bad`; CRITICAL is the new top tier (engine-down,
//! saturation, per-rule crit stops).
//!
//! Per-rule config lives in `[alerts.<rule>]` (config.rs parses it into
//! [`AlertsConfig`]); direction (high-is-bad vs floor) is fixed per rule
//! and the defaults reproduce the dashboard's former `THRESH` stops, so a
//! default install alerts exactly where the tiles used to colour. A breach
//! must hold its rule's `hold_s` before it opens an Alert (sustained
//! gauges and engine-down); delta and correlation rules open on the event
//! and auto-resolve `hold_s` after the last one. Alerts persist in the
//! `alerts` table (store.rs) with `resolved_at` + duration and join prune.
//! Open/resolve events ride [`crate::delivery`] when the process wires
//! one (#95) — tier routing, suppression, and the dead-man ping live there.
//!
//! The engine is per-Engine: each [`crate::collector::EnginePoller`] owns
//! one and drives it after every pass, so engine-down and the gauge /
//! delta signals key the Engine that produced them. Turns are Basalt-only
//! (no engine column, ADR-0005), so the TTFT signal reads the Node's
//! request ring regardless of which Engine is evaluated — exact for the
//! common single-Engine config, a documented limitation otherwise.

use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;

use serde::Serialize;
use serde_json::{Value, json};

use crate::delivery::{AlertEvent, Delivery};
use crate::store::{Store, Tick, Turn, counter_deltas};

/// Rolling window the tok/s dip rule compares against, in seconds: the
/// "rolling 5-min median" of decode tok/s.
const TOK_DIP_WINDOW_S: f64 = 300.0;

/// GPU-utilisation colour stops. Util is *not* one of the 11 alert rules
/// (it has no engine-down-style liveness and no sustained-breach semantics
/// in the umbrella); it stays a dashboard-only colouring threshold, so the
/// single-sourced `thresholds` payload carries it from here rather than a
/// rule. Values mirror the dashboard's former `THRESH.util`.
const UTIL_COLOR_STOPS: [Option<f64>; 3] = [Some(80.0), Some(95.0), None];

/// The four-tier alert vocabulary (ADR-0006). Ordered: a higher variant
/// is more severe. `Ok` is the absence of a breach, never stored on an
/// Alert row.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Tier {
    /// No breach.
    Ok,
    /// Lowest alert tier — the dashboard's former `warn`.
    Careful,
    /// The dashboard's former `bad`.
    Warning,
    /// New top tier: engine-down, saturation, or a rule's crit stop.
    Critical,
}

impl Tier {
    /// Wire name (`ok` / `careful` / `warning` / `critical`).
    pub fn as_str(self) -> &'static str {
        match self {
            Tier::Ok => "ok",
            Tier::Careful => "careful",
            Tier::Warning => "warning",
            Tier::Critical => "critical",
        }
    }
}

/// Ladder direction, fixed per rule (spec #57): `High` breaches at or
/// above a stop, `Floor` (a low-is-bad gauge such as the prefix cache) at
/// or below it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Direction {
    /// Value at/above the stop is bad.
    High,
    /// Value at/below the stop is bad.
    Floor,
}

/// Static definition of one rule in the [`RULES`] registry: its name,
/// direction, whether its tier is fixed (event rules) or read from the
/// warn/bad/crit ladder, its default stops, and its default hold.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct RuleSpec {
    /// Rule name — the `[alerts.<rule>]` TOML key and the wire name.
    pub name: &'static str,
    /// Ladder direction; unused by fixed-tier event rules.
    pub direction: Direction,
    /// `Some` for fixed-tier event rules (their tier never changes);
    /// `None` for value ladders, which read warn/bad/crit.
    pub fixed_tier: Option<Tier>,
    /// Opens on the event (delta / correlation) rather than gating on a
    /// sustained hold: event rules fire when the breach is first seen and
    /// auto-resolve `hold_s` after the last one.
    pub event: bool,
    /// Default `warn` stop (CAREFUL), `None` when the rule has no ladder.
    pub default_warn: Option<f64>,
    /// Default `bad` stop (WARNING).
    pub default_bad: Option<f64>,
    /// Default `crit` stop (CRITICAL); `None` by default — CRITICAL is
    /// opt-in per ladder rule and inherent for engine-down / saturation.
    pub default_crit: Option<f64>,
    /// Default `hold_s`: 60 for engine-down, 30 elsewhere.
    pub default_hold_s: f64,
}

/// The 11-signal registry (spec #57 Family 2), in evaluation order. The
/// names are the `[alerts.<rule>]` vocabulary; config.rs validates
/// against them and [`AlertsConfig::default`] seeds from these stops.
pub const RULES: &[RuleSpec] = &[
    RuleSpec {
        name: "engine_down",
        direction: Direction::High,
        fixed_tier: Some(Tier::Critical),
        event: false,
        default_warn: None,
        default_bad: None,
        default_crit: None,
        default_hold_s: 60.0,
    },
    RuleSpec {
        name: "gpu_temp",
        direction: Direction::High,
        fixed_tier: None,
        event: false,
        default_warn: Some(70.0),
        default_bad: Some(80.0),
        default_crit: None,
        default_hold_s: 30.0,
    },
    RuleSpec {
        name: "vram",
        direction: Direction::High,
        fixed_tier: None,
        event: false,
        default_warn: Some(85.0),
        default_bad: Some(95.0),
        default_crit: None,
        default_hold_s: 30.0,
    },
    RuleSpec {
        name: "kv",
        direction: Direction::High,
        fixed_tier: None,
        event: false,
        default_warn: Some(85.0),
        default_bad: Some(95.0),
        default_crit: None,
        default_hold_s: 30.0,
    },
    RuleSpec {
        name: "cache_floor",
        direction: Direction::Floor,
        fixed_tier: None,
        event: false,
        default_warn: Some(60.0),
        default_bad: Some(40.0),
        default_crit: None,
        default_hold_s: 30.0,
    },
    RuleSpec {
        name: "ttft",
        direction: Direction::High,
        fixed_tier: None,
        event: false,
        default_warn: Some(1.0),
        default_bad: Some(2.0),
        default_crit: None,
        default_hold_s: 30.0,
    },
    RuleSpec {
        name: "tok_dip",
        direction: Direction::Floor,
        fixed_tier: None,
        event: false,
        default_warn: Some(0.5),
        default_bad: None,
        default_crit: None,
        default_hold_s: 30.0,
    },
    RuleSpec {
        name: "preemptions",
        direction: Direction::High,
        fixed_tier: Some(Tier::Warning),
        event: true,
        default_warn: None,
        default_bad: None,
        default_crit: None,
        default_hold_s: 30.0,
    },
    RuleSpec {
        name: "refusals",
        direction: Direction::High,
        fixed_tier: Some(Tier::Careful),
        event: true,
        default_warn: None,
        default_bad: None,
        default_crit: None,
        default_hold_s: 30.0,
    },
    RuleSpec {
        name: "conv_evictions",
        direction: Direction::High,
        fixed_tier: Some(Tier::Careful),
        event: true,
        default_warn: None,
        default_bad: None,
        default_crit: None,
        default_hold_s: 30.0,
    },
    RuleSpec {
        name: "saturation",
        direction: Direction::High,
        fixed_tier: Some(Tier::Critical),
        event: true,
        default_warn: None,
        default_bad: None,
        default_crit: None,
        default_hold_s: 30.0,
    },
];

impl RuleSpec {
    /// The spec registered under `name`, if any — config.rs validates
    /// `[alerts.<rule>]` keys against this.
    pub fn by_name(name: &str) -> Option<&'static RuleSpec> {
        RULES.iter().find(|spec| spec.name == name)
    }
}

/// One rule's resolved config: the `[alerts.<rule>]` section merged over
/// its [`RuleSpec`] defaults. `warn`/`bad`/`crit` are ladder stops (a
/// fixed-tier rule ignores them — its tier is inherent); `hold_s` gates
/// the breach for sustained rules and bounds the episode for event rules.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct RuleConfig {
    /// Whether the rule evaluates at all; `false` resolves any open Alert
    /// and skips evaluation.
    pub enabled: bool,
    /// CAREFUL stop (ladder rules).
    pub warn: Option<f64>,
    /// WARNING stop (ladder rules).
    pub bad: Option<f64>,
    /// CRITICAL stop (ladder rules); `None` = no crit tier.
    pub crit: Option<f64>,
    /// Sustained-hold duration (s) / event episode quiet window (s).
    pub hold_s: f64,
}

impl RuleConfig {
    /// The spec's defaults as a config.
    pub fn from_spec(spec: &RuleSpec) -> Self {
        Self {
            enabled: true,
            warn: spec.default_warn,
            bad: spec.default_bad,
            crit: spec.default_crit,
            hold_s: spec.default_hold_s,
        }
    }
}

/// The resolved config for all 11 rules, keyed by rule name. Seeded from
/// [`RULES`] defaults; config.rs overlays `[alerts.<rule>]` sections.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct AlertsConfig {
    rules: BTreeMap<String, RuleConfig>,
}

impl AlertsConfig {
    /// Every rule at its [`RuleSpec`] default — the install that
    /// reproduces the dashboard's former `THRESH` colouring.
    pub fn with_defaults() -> Self {
        let mut rules = BTreeMap::new();
        for spec in RULES {
            rules.insert(spec.name.to_owned(), RuleConfig::from_spec(spec));
        }
        Self { rules }
    }

    /// One rule's config, if registered.
    pub fn get(&self, name: &str) -> Option<&RuleConfig> {
        self.rules.get(name)
    }

    /// Override one rule's config (config.rs merge step).
    pub fn set(&mut self, name: String, config: RuleConfig) {
        self.rules.insert(name, config);
    }

    /// The `rules` half of the snapshot `alerts` payload: each rule's
    /// resolved config plus its fixed direction / tier metadata, so the
    /// delivery (#95) and strip (#96) consumers read one source.
    pub fn rules_value(&self) -> Value {
        let mut map = serde_json::Map::with_capacity(RULES.len());
        for spec in RULES {
            let Some(config) = self.rules.get(spec.name) else {
                continue;
            };
            map.insert(
                spec.name.to_owned(),
                json!({
                    "enabled": config.enabled,
                    "direction": spec.direction,
                    "fixed_tier": spec.fixed_tier.map(Tier::as_str),
                    "warn": config.warn,
                    "bad": config.bad,
                    "crit": config.crit,
                    "hold_s": config.hold_s,
                }),
            );
        }
        Value::Object(map)
    }

    /// The `thresholds` half of the snapshot `alerts` payload: the
    /// dashboard's former `THRESH` shape (`metric -> [warn, bad, crit]`)
    /// derived from the ladder rules, so tile colouring and rule
    /// evaluation share one source (spec #57 single-sourcing). `util` is
    /// colouring-only (no rule) and rides from [`UTIL_COLOR_STOPS`].
    pub fn thresholds_value(&self) -> Value {
        let stops = |name: &str| match self.get(name) {
            Some(config) => json!([config.warn, config.bad, config.crit]),
            None => json!([null, null, null]),
        };
        json!({
            "temp": stops("gpu_temp"),
            "vram": stops("vram"),
            "kv": stops("kv"),
            "ttft": stops("ttft"),
            "cache": stops("cache_floor"),
            "util": [UTIL_COLOR_STOPS[0], UTIL_COLOR_STOPS[1], UTIL_COLOR_STOPS[2]],
        })
    }
}

/// Nearest-rank percentile matching the dashboard's `percentile()`: sort,
/// index `floor(p/100 * n)` clamped to the last element. `None` for no
/// samples.
fn percentile(values: &[f64], p: f64) -> Option<f64> {
    if values.is_empty() {
        return None;
    }
    let mut sorted = values.to_vec();
    sorted.sort_by(f64::total_cmp);
    let index = ((p / 100.0) * sorted.len() as f64).floor() as usize;
    Some(sorted[index.min(sorted.len() - 1)])
}

/// Median of a slice (average of the two middle values when even).
fn median(values: &[f64]) -> Option<f64> {
    if values.is_empty() {
        return None;
    }
    let mut sorted = values.to_vec();
    sorted.sort_by(f64::total_cmp);
    let mid = sorted.len() / 2;
    Some(if sorted.len() % 2 == 1 {
        sorted[mid]
    } else {
        (sorted[mid - 1] + sorted[mid]) / 2.0
    })
}

/// VRAM fill percent (`gpu_used / gpu_total * 100`), `None` when either
/// side is missing.
fn vram_pct(tick: &Tick) -> Option<f64> {
    match (tick.gpu_used, tick.gpu_total) {
        (Some(used), Some(total)) if total > 0.0 => Some(used / total * 100.0),
        _ => None,
    }
}

/// KV fill percent (`kv_used / kv_capacity * 100`), `None` when either
/// side is missing.
fn kv_pct(tick: &Tick) -> Option<f64> {
    match (tick.kv_used, tick.kv_capacity) {
        (Some(used), Some(capacity)) if capacity > 0.0 => Some(used / capacity * 100.0),
        _ => None,
    }
}

/// One rule's live hold state: when the current sustained breach began,
/// the open Alert (if any), and — for event rules — the last breach time
/// that bounds the episode.
#[derive(Debug, Default)]
struct HoldState {
    breach_since: Option<f64>,
    open: Option<OpenAlert>,
    last_breach: Option<f64>,
}

/// An Alert this engine opened and has not yet resolved.
#[derive(Debug)]
struct OpenAlert {
    id: i64,
    /// The episode's tier — resolutions ride only WARNING/CRITICAL (#95).
    tier: Tier,
}

/// The per-Engine rule evaluator. Owned by one [`crate::collector::EnginePoller`]
/// (no shared mutable state across poll threads); drives the 11 signals
/// after every pass and persists Alerts through the shared store. Store
/// failures are logged and retried on the next pass — evaluation never
/// fails the poll loop.
pub struct RuleEngine {
    engine: String,
    config: AlertsConfig,
    store: Arc<Store>,
    /// Alert delivery (#95): open/resolve events ride here when wired.
    delivery: Option<Arc<Delivery>>,
    /// Previous pass's tick, the reset-safe delta baseline (#47).
    last_tick: Option<Tick>,
    /// `(ts, decode_tok_s)` samples inside the rolling dip window.
    tok_window: VecDeque<(f64, f64)>,
    /// Last time a preemption delta was seen (saturation correlation).
    last_preemption: Option<f64>,
    holds: BTreeMap<String, HoldState>,
}

impl RuleEngine {
    /// A fresh engine for `engine` evaluating against `config`, persisting
    /// through `store`, and delivering open/resolve events through
    /// `delivery` when present (#95). No open state: the first pass
    /// re-baselines deltas (all `None`) so a restart never counts a
    /// counter from zero.
    pub fn new(
        engine: String,
        config: AlertsConfig,
        store: Arc<Store>,
        delivery: Option<Arc<Delivery>>,
    ) -> Self {
        Self {
            engine,
            config,
            store,
            delivery,
            last_tick: None,
            tok_window: VecDeque::new(),
            last_preemption: None,
            holds: BTreeMap::new(),
        }
    }

    /// Evaluate all 11 signals for one pass. `up` is the Engine's
    /// post-pass liveness, `tick`/`turns` the harvest (both absent when
    /// the pass failed), `now` the wall-clock second holds and timestamps
    /// key on.
    pub fn evaluate(&mut self, up: bool, tick: Option<&Tick>, turns: &[Turn], now: f64) {
        let deltas: BTreeMap<&'static str, Option<f64>> = match tick {
            Some(tick) => counter_deltas(self.last_tick.as_ref(), tick),
            None => BTreeMap::new(),
        };
        if let (Some(tick), Some(decode)) = (tick, tick.and_then(|t| t.decode_tok_s)) {
            self.tok_window.push_back((tick.ts, decode));
            let cutoff = tick.ts - TOK_DIP_WINDOW_S;
            while self.tok_window.front().is_some_and(|(ts, _)| *ts < cutoff) {
                self.tok_window.pop_front();
            }
        }
        if deltas
            .get("preemptions_total")
            .is_some_and(|d| d.is_some_and(|d| d > 0.0))
        {
            self.last_preemption = Some(now);
        }
        for spec in RULES {
            let Some(config) = self.config.get(spec.name).cloned() else {
                continue;
            };
            if !config.enabled {
                // A disabled rule resolves any Alert it had opened and
                // stops evaluating — the condition is no longer watched.
                self.resolve_open(spec.name, now);
                self.holds.remove(spec.name);
                continue;
            }
            let breach = self.breach_for(spec, &config, up, tick, turns, &deltas, now);
            self.apply_hold(spec, &config, breach, now);
        }
        if let Some(tick) = tick {
            self.last_tick = Some(tick.clone());
        }
    }

    /// The breach a rule signals this pass: `(tier, triggering value)`,
    /// `None` when the rule is OK or its signal is absent.
    fn breach_for(
        &self,
        spec: &RuleSpec,
        config: &RuleConfig,
        up: bool,
        tick: Option<&Tick>,
        turns: &[Turn],
        deltas: &BTreeMap<&'static str, Option<f64>>,
        now: f64,
    ) -> Option<(Tier, Option<f64>)> {
        match spec.name {
            "engine_down" => (!up).then(|| (Tier::Critical, None)),
            "gpu_temp" => ladder(tick?.gpu_temp, config, spec.direction),
            "vram" => ladder(vram_pct(tick?), config, spec.direction),
            "kv" => ladder(kv_pct(tick?), config, spec.direction),
            "cache_floor" => ladder(tick?.cache_pct, config, spec.direction),
            "ttft" => {
                let ttfts: Vec<f64> = turns.iter().filter_map(|turn| turn.first_token_s).collect();
                ladder(percentile(&ttfts, 95.0), config, spec.direction)
            }
            "tok_dip" => {
                let current = tick?.decode_tok_s?;
                let samples: Vec<f64> = self.tok_window.iter().map(|(_, v)| *v).collect();
                let med = median(&samples)?;
                if med <= 0.0 {
                    return None;
                }
                ladder(Some(current / med), config, Direction::Floor)
            }
            "preemptions" => event(deltas.get("preemptions_total").copied().flatten(), spec),
            "refusals" => {
                let total = [
                    "kv_refused_admit",
                    "kv_refused_grow",
                    "queue_refused_full",
                    "queue_refused_timeout",
                ]
                .iter()
                .filter_map(|name| deltas.get(*name).copied().flatten())
                .sum::<f64>();
                event(Some(total), spec)
            }
            "conv_evictions" => event(deltas.get("conv_evictions").copied().flatten(), spec),
            "saturation" => {
                let tick = tick?;
                let waiting = tick.waiting.is_some_and(|w| w > 0.0);
                let kv_warn = self
                    .config
                    .get("kv")
                    .and_then(|kv| kv.warn)
                    .unwrap_or(f64::INFINITY);
                let kv_full = kv_pct(tick).is_some_and(|p| p >= kv_warn);
                let preempted = self
                    .last_preemption
                    .is_some_and(|at| now - at <= config.hold_s);
                (waiting && kv_full && preempted).then(|| (Tier::Critical, None))
            }
            _ => None,
        }
    }

    /// Advance one rule's hold state machine for this pass's breach.
    fn apply_hold(
        &mut self,
        spec: &RuleSpec,
        config: &RuleConfig,
        breach: Option<(Tier, Option<f64>)>,
        now: f64,
    ) {
        if spec.event {
            // Event rule: open on the first breach, stay open while
            // breaches recur, resolve once quiet for `hold_s`. The hold
            // borrow is scoped so the store calls below don't conflict
            // with it.
            match breach {
                Some((tier, value)) => {
                    let needs_open = {
                        let hold = self.holds.entry(spec.name.to_owned()).or_default();
                        hold.last_breach = Some(now);
                        hold.open.is_none()
                    };
                    if needs_open {
                        if let Some(id) = self.open_alert(spec.name, tier, value, now) {
                            if let Some(hold) = self.holds.get_mut(spec.name) {
                                hold.open = Some(OpenAlert { id, tier });
                            }
                        }
                    }
                }
                None => {
                    let quiet = self.holds.get(spec.name).is_some_and(|h| {
                        h.open.is_some()
                            && h.last_breach.is_some_and(|at| now - at >= config.hold_s)
                    });
                    if quiet {
                        self.resolve_open(spec.name, now);
                    }
                }
            }
            return;
        }
        // Sustained rule: the breach must hold `hold_s` before the Alert
        // opens; clearing it resolves the Alert and resets the hold.
        match breach {
            Some((tier, value)) => {
                let needs_open = {
                    let hold = self.holds.entry(spec.name.to_owned()).or_default();
                    hold.breach_since.get_or_insert(now);
                    hold.open.is_none()
                        && hold
                            .breach_since
                            .is_some_and(|since| now - since >= config.hold_s)
                };
                if needs_open {
                    if let Some(id) = self.open_alert(spec.name, tier, value, now) {
                        if let Some(hold) = self.holds.get_mut(spec.name) {
                            hold.open = Some(OpenAlert { id, tier });
                        }
                    }
                }
            }
            None => self.resolve_open(spec.name, now),
        }
    }

    /// Persist an opened Alert; `None` on a store failure (logged, the
    /// hold state stays un-opened so the next pass retries).
    fn open_alert(&self, rule: &str, tier: Tier, value: Option<f64>, now: f64) -> Option<i64> {
        match self
            .store
            .open_alert(&self.engine, rule, tier.as_str(), value, now)
        {
            Ok(id) => {
                self.deliver(&AlertEvent {
                    tier,
                    rule: rule.to_owned(),
                    target: self.engine.clone(),
                    value,
                    ts: now,
                    resolved: false,
                });
                Some(id)
            }
            Err(e) => {
                tracing::warn!(engine = %self.engine, rule, "open alert: {e}");
                None
            }
        }
    }

    /// Resolve this rule's open Alert (if any) and clear the hold state.
    fn resolve_open(&mut self, rule: &str, now: f64) {
        // The hold borrow is scoped so the delivery call below (an
        // &self borrow) doesn't conflict with it; a failed resolve
        // returns early with the Alert put back, cleanup skipped.
        let tier = {
            let hold = self.holds.entry(rule.to_owned()).or_default();
            let tier = if let Some(open) = hold.open.take() {
                if let Err(e) = self.store.resolve_alert(open.id, now) {
                    // Put it back: a failed resolve must not lose the Alert.
                    hold.open = Some(open);
                    tracing::warn!(engine = %self.engine, rule, "resolve alert: {e}");
                    return;
                }
                Some(open.tier)
            } else {
                None
            };
            hold.breach_since = None;
            hold.last_breach = None;
            tier
        };
        // Resolutions ride only episodes that reached WARNING/CRITICAL (#95).
        if let Some(tier) = tier.filter(|t| *t >= Tier::Warning) {
            self.deliver(&AlertEvent {
                tier,
                rule: rule.to_owned(),
                target: self.engine.clone(),
                value: None,
                ts: now,
                resolved: true,
            });
        }
    }

    /// Hand one event to the delivery layer (#95); inert when no
    /// delivery is wired.
    fn deliver(&self, event: &AlertEvent) {
        if let Some(delivery) = &self.delivery {
            delivery.deliver(event);
        }
    }
}

/// Ladder tier for `value` against the rule's stops: `High` breaches at
/// or above, `Floor` at or below; the highest stop crossed wins. `None`
/// when the value or every stop is absent.
fn ladder(
    value: Option<f64>,
    config: &RuleConfig,
    direction: Direction,
) -> Option<(Tier, Option<f64>)> {
    let value = value?;
    let crossed = |stop: Option<f64>| match (stop, direction) {
        (Some(stop), Direction::High) => value >= stop,
        (Some(stop), Direction::Floor) => value <= stop,
        (None, _) => false,
    };
    if crossed(config.crit) {
        return Some((Tier::Critical, Some(value)));
    }
    if crossed(config.bad) {
        return Some((Tier::Warning, Some(value)));
    }
    if crossed(config.warn) {
        return Some((Tier::Careful, Some(value)));
    }
    None
}

/// Event-rule breach: a positive delta (or correlation count) fires the
/// rule's fixed tier with the delta as the recorded value.
fn event(delta: Option<f64>, spec: &RuleSpec) -> Option<(Tier, Option<f64>)> {
    let tier = spec.fixed_tier?;
    let delta = delta?;
    (delta > 0.0).then(|| (tier, Some(delta)))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn store() -> Arc<Store> {
        let dir = tempfile::tempdir().expect("tempdir");
        Arc::new(
            Store::open(&dir.keep().join("monitor.db"), "test-node", &["basalt"])
                .expect("open store"),
        )
    }

    fn engine(config: AlertsConfig, store: Arc<Store>) -> RuleEngine {
        RuleEngine::new("basalt".to_owned(), config, Arc::clone(&store), None)
    }

    /// A tick with `ts` and the gauge fields a test sets by hand.
    fn tick(ts: f64) -> Tick {
        Tick {
            ts,
            ..Default::default()
        }
    }

    fn turn(first_token_s: f64) -> Turn {
        Turn {
            first_token_s: Some(first_token_s),
            ..Default::default()
        }
    }

    fn ongoing(store: &Store) -> Vec<crate::store::AlertRow> {
        store.ongoing_alerts().expect("ongoing")
    }

    #[test]
    fn defaults_reproduce_the_threshold_stops() {
        let config = AlertsConfig::with_defaults();
        let thresholds = config.thresholds_value();
        assert_eq!(thresholds["temp"], json!([70.0, 80.0, null]));
        assert_eq!(thresholds["vram"], json!([85.0, 95.0, null]));
        assert_eq!(thresholds["kv"], json!([85.0, 95.0, null]));
        assert_eq!(thresholds["ttft"], json!([1.0, 2.0, null]));
        assert_eq!(thresholds["cache"], json!([60.0, 40.0, null]));
        assert_eq!(thresholds["util"], json!([80.0, 95.0, null]));
        assert_eq!(RULES.len(), 11);
    }

    #[test]
    fn ladder_stops_map_to_tiers() {
        let store = store();
        let config = AlertsConfig::with_defaults();
        let mut eng = engine(config, Arc::clone(&store));
        // 65 °C is below the 70 warn stop: no breach, no Alert.
        let mut t = tick(100.0);
        t.gpu_temp = Some(65.0);
        eng.evaluate(true, Some(&t), &[], 100.0);
        assert!(ongoing(&store).is_empty());
        // 72 crosses warn (CAREFUL), 82 crosses bad (WARNING): hold 30 s
        // means neither opens before 130.
        t.gpu_temp = Some(72.0);
        eng.evaluate(true, Some(&t), &[], 101.0);
        t.gpu_temp = Some(82.0);
        eng.evaluate(true, Some(&t), &[], 102.0);
        assert!(ongoing(&store).is_empty(), "hold gate not yet elapsed");
        eng.evaluate(true, Some(&t), &[], 131.0);
        let rows = ongoing(&store);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].rule, "gpu_temp");
        assert_eq!(rows[0].tier, "warning");
    }

    #[test]
    fn crit_stop_escalates_to_critical() {
        let store = store();
        let mut config = AlertsConfig::with_defaults();
        let mut gpu = config.get("gpu_temp").expect("gpu_temp").clone();
        gpu.crit = Some(90.0);
        config.set("gpu_temp".to_owned(), gpu);
        let mut eng = engine(config, Arc::clone(&store));
        let mut t = tick(100.0);
        t.gpu_temp = Some(95.0);
        eng.evaluate(true, Some(&t), &[], 100.0);
        eng.evaluate(true, Some(&t), &[], 131.0);
        let rows = ongoing(&store);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].tier, "critical");
    }

    #[test]
    fn sustained_breach_must_hold_before_alert_opens() {
        let store = store();
        let config = AlertsConfig::with_defaults();
        let mut eng = engine(config, Arc::clone(&store));
        let mut t = tick(100.0);
        t.gpu_temp = Some(82.0);
        // Breach starts at 100; 29 s in (129) it has not held 30 s.
        eng.evaluate(true, Some(&t), &[], 100.0);
        eng.evaluate(true, Some(&t), &[], 129.0);
        assert!(ongoing(&store).is_empty(), "29 s < 30 s hold");
        // 31 s in it has.
        eng.evaluate(true, Some(&t), &[], 131.0);
        assert_eq!(ongoing(&store).len(), 1, "31 s >= 30 s hold");
    }

    #[test]
    fn breach_clearing_resolves_with_duration() {
        let store = store();
        let config = AlertsConfig::with_defaults();
        let mut eng = engine(config, Arc::clone(&store));
        let mut t = tick(100.0);
        t.gpu_temp = Some(82.0);
        eng.evaluate(true, Some(&t), &[], 100.0);
        eng.evaluate(true, Some(&t), &[], 131.0);
        assert_eq!(ongoing(&store).len(), 1);
        // Temperature drops below the bad stop: the Alert resolves.
        t.gpu_temp = Some(50.0);
        eng.evaluate(true, Some(&t), &[], 140.0);
        assert!(ongoing(&store).is_empty(), "resolved on clear");
        let recent = store.recent_alerts(10).expect("recent");
        assert_eq!(recent.len(), 1);
        assert!(recent[0].resolved_at.is_some());
        // Opened at 131 (the 30 s hold from the 100 breach elapsed), resolved
        // at 140: the episode duration is 9 s.
        let duration = recent[0].resolved_at.expect("resolved") - recent[0].opened_at;
        assert!((duration - 9.0).abs() < 0.001, "duration {duration}");
    }

    #[test]
    fn engine_down_holds_60s_per_engine() {
        let store = store();
        let config = AlertsConfig::with_defaults();
        let mut eng = engine(config, Arc::clone(&store));
        // Down from 100; 59 s in (159) the 60 s hold has not elapsed.
        eng.evaluate(false, None, &[], 100.0);
        eng.evaluate(false, None, &[], 159.0);
        assert!(ongoing(&store).is_empty(), "59 s < 60 s hold");
        eng.evaluate(false, None, &[], 161.0);
        let rows = ongoing(&store);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].rule, "engine_down");
        assert_eq!(rows[0].tier, "critical");
        // Back up: resolves.
        eng.evaluate(true, None, &[], 162.0);
        assert!(ongoing(&store).is_empty());
    }

    #[test]
    fn floor_rule_fires_low() {
        let store = store();
        let config = AlertsConfig::with_defaults();
        let mut eng = engine(config, Arc::clone(&store));
        let mut t = tick(100.0);
        // cache 65 is above the 60 warn stop: OK.
        t.cache_pct = Some(65.0);
        eng.evaluate(true, Some(&t), &[], 100.0);
        eng.evaluate(true, Some(&t), &[], 131.0);
        assert!(ongoing(&store).is_empty(), "65 > 60 warn floor");
        // cache 35 is below the 40 bad stop: WARNING.
        t.cache_pct = Some(35.0);
        eng.evaluate(true, Some(&t), &[], 132.0);
        eng.evaluate(true, Some(&t), &[], 163.0);
        let rows = ongoing(&store);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].rule, "cache_floor");
        assert_eq!(rows[0].tier, "warning");
    }

    #[test]
    fn disabled_rule_never_alerts() {
        let store = store();
        let mut config = AlertsConfig::with_defaults();
        let mut gpu = config.get("gpu_temp").expect("gpu_temp").clone();
        gpu.enabled = false;
        config.set("gpu_temp".to_owned(), gpu);
        let mut eng = engine(config, Arc::clone(&store));
        let mut t = tick(100.0);
        t.gpu_temp = Some(99.0);
        eng.evaluate(true, Some(&t), &[], 100.0);
        eng.evaluate(true, Some(&t), &[], 200.0);
        assert!(ongoing(&store).is_empty(), "disabled rule is silent");
    }

    #[test]
    fn config_override_moves_the_stop() {
        let store = store();
        let mut config = AlertsConfig::with_defaults();
        let mut gpu = config.get("gpu_temp").expect("gpu_temp").clone();
        gpu.bad = Some(75.0);
        config.set("gpu_temp".to_owned(), gpu);
        let mut eng = engine(config, Arc::clone(&store));
        let mut t = tick(100.0);
        // 76 crosses the overridden bad stop (75), not the default (80).
        t.gpu_temp = Some(76.0);
        eng.evaluate(true, Some(&t), &[], 100.0);
        eng.evaluate(true, Some(&t), &[], 131.0);
        let rows = ongoing(&store);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].tier, "warning");
    }

    #[test]
    fn ttft_p95_reads_turns() {
        let store = store();
        let config = AlertsConfig::with_defaults();
        let mut eng = engine(config, Arc::clone(&store));
        // 100 turns at 2.5 s: p95 crosses the 2 s bad stop.
        let turns: Vec<Turn> = (0..100).map(|_| turn(2.5)).collect();
        eng.evaluate(true, Some(&tick(100.0)), &turns, 100.0);
        eng.evaluate(true, Some(&tick(131.0)), &turns, 131.0);
        let rows = ongoing(&store);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].rule, "ttft");
        assert_eq!(rows[0].tier, "warning");
    }

    #[test]
    fn preemption_event_opens_and_resolves_after_quiet() {
        let store = store();
        let config = AlertsConfig::with_defaults();
        let mut eng = engine(config, Arc::clone(&store));
        let mut first = tick(100.0);
        first.preemptions_total = Some(5.0);
        first.uptime_s = Some(1000.0);
        let mut second = tick(101.0);
        second.preemptions_total = Some(7.0);
        second.uptime_s = Some(1001.0);
        // First pass baselines (delta None); second sees delta 2 > 0.
        eng.evaluate(true, Some(&first), &[], 100.0);
        assert!(ongoing(&store).is_empty());
        eng.evaluate(true, Some(&second), &[], 101.0);
        let rows = ongoing(&store);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].rule, "preemptions");
        assert_eq!(rows[0].tier, "warning");
        // Quiet for hold_s (30) with no new event: resolves.
        let mut quiet = tick(131.0);
        quiet.preemptions_total = Some(7.0);
        quiet.uptime_s = Some(1031.0);
        eng.evaluate(true, Some(&quiet), &[], 131.0);
        assert!(ongoing(&store).is_empty(), "episode resolved after quiet");
    }

    #[test]
    fn engine_restart_breaks_the_delta_chain() {
        let store = store();
        let config = AlertsConfig::with_defaults();
        let mut eng = engine(config, Arc::clone(&store));
        let mut first = tick(100.0);
        first.preemptions_total = Some(9.0);
        first.uptime_s = Some(1000.0);
        let mut restarted = tick(101.0);
        restarted.preemptions_total = Some(2.0); // below previous …
        restarted.uptime_s = Some(10.0); // … and uptime dropped: restart
        eng.evaluate(true, Some(&first), &[], 100.0);
        eng.evaluate(true, Some(&restarted), &[], 101.0);
        assert!(
            ongoing(&store).is_empty(),
            "a restart deltas None — never counts from zero"
        );
    }

    #[test]
    fn tok_dip_fires_below_half_the_rolling_median() {
        let store = store();
        let config = AlertsConfig::with_defaults();
        let mut eng = engine(config, Arc::clone(&store));
        // Steady 100 tok/s across the window …
        for ts in [10.0, 60.0, 120.0, 180.0, 240.0] {
            let mut t = tick(ts);
            t.decode_tok_s = Some(100.0);
            eng.evaluate(true, Some(&t), &[], ts);
        }
        // … then a dip to 40 (ratio 0.4 <= 0.5 warn): CAREFUL after hold.
        let mut dip = tick(250.0);
        dip.decode_tok_s = Some(40.0);
        eng.evaluate(true, Some(&dip), &[], 250.0);
        assert!(ongoing(&store).is_empty(), "hold gate");
        eng.evaluate(true, Some(&dip), &[], 281.0);
        let rows = ongoing(&store);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].rule, "tok_dip");
        assert_eq!(rows[0].tier, "careful");
    }

    #[test]
    fn saturation_correlates_queue_kv_and_preemption() {
        let store = store();
        let config = AlertsConfig::with_defaults();
        let mut eng = engine(config, Arc::clone(&store));
        // Baseline tick with a preemption so the correlation window opens.
        let mut base = tick(100.0);
        base.preemptions_total = Some(3.0);
        base.uptime_s = Some(1000.0);
        base.waiting = Some(2.0);
        base.kv_used = Some(90.0);
        base.kv_capacity = Some(100.0); // 90% >= 85 warn
        let mut prev = tick(101.0);
        prev.preemptions_total = Some(3.0);
        prev.uptime_s = Some(1001.0);
        prev.waiting = Some(2.0);
        prev.kv_used = Some(90.0);
        prev.kv_capacity = Some(100.0);
        eng.evaluate(true, Some(&base), &[], 100.0);
        // Next pass: preemption delta 0 (no new event) but the window still
        // holds it; queue + KV still saturated → correlation fires.
        let mut cur = tick(102.0);
        cur.preemptions_total = Some(4.0); // delta 1 > 0 this pass too
        cur.uptime_s = Some(1002.0);
        cur.waiting = Some(2.0);
        cur.kv_used = Some(90.0);
        cur.kv_capacity = Some(100.0);
        eng.evaluate(true, Some(&cur), &[], 102.0);
        let rows = ongoing(&store);
        // The preemption delta also opens the `preemptions` rule (Warning);
        // saturation must fire Critical alongside it on the correlation.
        assert!(
            rows.iter()
                .any(|r| r.rule == "saturation" && r.tier == "critical"),
            "saturation correlates queue+KV+preemption: {rows:?}"
        );
    }

    #[test]
    fn metrics_disabled_engine_is_not_engine_down() {
        // A pass that succeeds (harvest OK) with up=true never trips
        // engine-down even when metrics are off — the hint degrades in
        // its own state (ADR-0005/0006). Up=true → no breach.
        let store = store();
        let config = AlertsConfig::with_defaults();
        let mut eng = engine(config, Arc::clone(&store));
        let t = tick(100.0);
        eng.evaluate(true, Some(&t), &[], 100.0);
        eng.evaluate(true, Some(&t), &[], 500.0);
        assert!(ongoing(&store).is_empty());
    }

    #[test]
    fn percentile_matches_the_dashboard_formula() {
        // The dashboard's `percentile()` indexes `floor(p/100 * n)` into the
        // 0-based sorted array, so p95 of 1..=100 is index 95 (value 96).
        let values: Vec<f64> = (1..=100).map(|v| v as f64).collect();
        assert_eq!(percentile(&values, 95.0), Some(96.0));
        assert_eq!(percentile(&[], 95.0), None);
        assert_eq!(percentile(&[3.0, 1.0, 2.0], 50.0), Some(2.0));
    }
}
