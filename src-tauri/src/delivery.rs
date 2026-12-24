use std::cmp::Ordering;
use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::{Value, json};

use crate::rules::Tier;

pub const DEFAULT_DEADMAN_INTERVAL_S: f64 = 60.0;

pub type TraySink = Arc<dyn Fn(&AlertEvent) + Send + Sync>;

#[derive(Debug, Clone)]
pub struct AlertEvent {
    pub tier: Tier,
    pub rule: String,
    pub target: String,
    pub value: Option<f64>,
    pub ts: f64,
    pub resolved: bool,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct QuietHours {
    pub start_min: u32,
    pub end_min: u32,
}

#[derive(Debug, Clone, PartialEq)]
pub struct DeliveryConfig {
    pub webhook_url: Option<String>,
    pub ntfy_url: Option<String>,
    pub quiet_hours: Option<QuietHours>,
    pub deadman_interval_s: f64,
}

impl Default for DeliveryConfig {
    fn default() -> Self {
        Self {
            webhook_url: None,
            ntfy_url: None,
            quiet_hours: None,
            deadman_interval_s: DEFAULT_DEADMAN_INTERVAL_S,
        }
    }
}

#[derive(Debug, Clone)]
pub struct SuppressionGate {
    quiet_hours: Option<QuietHours>,
    maintenance: Arc<AtomicBool>,
}

impl SuppressionGate {
    pub fn new(quiet_hours: Option<QuietHours>, maintenance: Arc<AtomicBool>) -> Self {
        Self {
            quiet_hours,
            maintenance,
        }
    }

    pub fn suppressed_at(&self, ts: f64) -> bool {
        self.suppressed_minutes(local_minutes_of_day(ts, local_offset_s()))
    }

    pub fn suppressed_now(&self) -> bool {
        self.suppressed_at(now_epoch_s())
    }

    fn suppressed_minutes(&self, minute: u32) -> bool {
        if self.maintenance.load(AtomicOrdering::Relaxed) {
            return true;
        }
        self.quiet_hours
            .is_some_and(|window| in_quiet_window(minute, window))
    }
}
pub struct Delivery {
    config: DeliveryConfig,
    gate: SuppressionGate,
    tray: Mutex<Option<TraySink>>,
    agent: ureq::Agent,
}

impl Delivery {
    pub fn new(
        config: DeliveryConfig,
        maintenance: Arc<AtomicBool>,
        tray: Option<TraySink>,
        timeout_s: f64,
    ) -> Self {
        let agent: ureq::Agent = ureq::Agent::config_builder()
            .timeout_global(Some(Duration::from_secs_f64(timeout_s)))
            .build()
            .into();
        let gate = SuppressionGate::new(config.quiet_hours, maintenance);
        Self {
            config,
            gate,
            tray: Mutex::new(tray),
            agent,
        }
    }

    pub fn set_tray_sink(&self, sink: TraySink) {
        *self.tray.lock().unwrap_or_else(PoisonError::into_inner) = Some(sink);
    }

    pub fn deliver(&self, event: &AlertEvent) {
        if self.suppressed(event.ts) {
            tracing::debug!(
                rule = %event.rule,
                tier = event.tier.as_str(),
                resolved = event.resolved,
                "alert delivery suppressed"
            );
            return;
        }
        if event.tier < Tier::Warning {
            if !event.resolved
                && let Some(tray) = self.tray_sink()
            {
                tray(event);
            }
            return;
        }
        let payload = event_payload(event);
        if let Some(url) = &self.config.webhook_url {
            post(&self.agent, url, &payload);
        }
        if let Some(url) = &self.config.ntfy_url {
            post(&self.agent, url, &payload);
        }
        if let Some(tray) = self.tray_sink() {
            tray(event);
        }
    }

    pub fn notify_management(&self, ts: f64, payload: Value) {
        if self.suppressed(ts) {
            tracing::debug!("management delivery suppressed");
            return;
        }
        if let Some(url) = &self.config.webhook_url {
            post(&self.agent, url, &payload);
        }
        if let Some(url) = &self.config.ntfy_url {
            post(&self.agent, url, &payload);
        }
    }

    pub fn spawn_deadman(&self, alive: Arc<AtomicBool>) {
        let urls: Vec<String> = [
            self.config.webhook_url.as_deref(),
            self.config.ntfy_url.as_deref(),
        ]
        .into_iter()
        .flatten()
        .map(str::to_owned)
        .collect();
        if urls.is_empty() {
            return;
        }
        Deadman {
            agent: self.agent.clone(),
            urls,
            interval_s: self.config.deadman_interval_s,
            alive,
        }
        .run();
    }

    fn suppressed(&self, ts: f64) -> bool {
        self.gate.suppressed_at(ts)
    }

    fn tray_sink(&self) -> Option<TraySink> {
        self.tray
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

struct Deadman {
    agent: ureq::Agent,
    urls: Vec<String>,
    interval_s: f64,
    alive: Arc<AtomicBool>,
}

impl Deadman {
    fn run(self) {
        std::thread::spawn(move || {
            loop {
                std::thread::sleep(Duration::from_secs_f64(self.interval_s));
                if !self.alive.load(AtomicOrdering::Relaxed) {
                    tracing::info!("dead-man: poller dead — pings stopped");
                    return;
                }
                let payload = json!({ "deadman": true, "ts": now_epoch_s() });
                for url in &self.urls {
                    post(&self.agent, url, &payload);
                }
            }
        });
    }
}

fn now_epoch_s() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0.0, |d| d.as_secs_f64())
}

fn local_minutes_of_day(epoch_s: f64, offset_s: i32) -> u32 {
    let local = epoch_s + f64::from(offset_s);
    let secs_of_day = local.rem_euclid(86_400.0);
    (secs_of_day / 60.0) as u32
}

fn in_quiet_window(minute: u32, window: QuietHours) -> bool {
    let (start, end) = (window.start_min, window.end_min);
    match start.cmp(&end) {
        Ordering::Equal => false,
        Ordering::Less => minute >= start && minute < end,
        Ordering::Greater => minute >= start || minute < end,
    }
}

fn event_payload(event: &AlertEvent) -> Value {
    let mut payload = json!({
        "tier": event.tier.as_str(),
        "rule": event.rule,
        "target": event.target,
        "value": event.value,
        "ts": event.ts,
    });
    if event.resolved {
        payload["resolved"] = json!(true);
    }
    payload
}

fn post(agent: &ureq::Agent, url: &str, payload: &Value) {
    let body = match serde_json::to_string(payload) {
        Ok(body) => body,
        Err(e) => {
            tracing::warn!(url, "alert payload serialization failed: {e}");
            return;
        }
    };
    match agent
        .post(url)
        .header("Content-Type", "application/json")
        .send(body.as_str())
    {
        Ok(_) => tracing::debug!(url, "alert delivered"),
        Err(e) => tracing::warn!(url, "alert delivery failed: {e}"),
    }
}

fn local_offset_s() -> i32 {
    std::fs::read("/etc/localtime")
        .ok()
        .and_then(|bytes| tzif_offset_at(&bytes, now_epoch_s() as i64))
        .unwrap_or(0)
}

fn tzif_offset_at(bytes: &[u8], epoch: i64) -> Option<i32> {
    if bytes.len() < 44 || &bytes[0..4] != b"TZif" {
        return None;
    }
    let counts = |off: usize| -> Option<[usize; 6]> {
        let mut counts = [0usize; 6];
        for (slot, count) in counts.iter_mut().enumerate() {
            let raw: [u8; 4] = bytes
                .get(off + 4 * slot..off + 4 * slot + 4)?
                .try_into()
                .ok()?;
            *count = u32::from_be_bytes(raw) as usize;
        }
        Some(counts)
    };
    let v1 = counts(20)?;
    let [_isut, _isstd, leapcnt, timecnt, typecnt, charcnt] = v1;
    let v1_len = 4 * timecnt + timecnt + 6 * typecnt + 8 * leapcnt + charcnt;
    let v2_off = 44 + v1_len;
    let (data_off, wide, counts) = if bytes.len() >= v2_off + 44
        && matches!(bytes.get(4), Some(b'2' | b'3'))
        && &bytes[v2_off..v2_off + 4] == b"TZif"
    {
        (v2_off + 44, true, counts(v2_off + 20)?)
    } else {
        (44, false, v1)
    };
    let [_isut, _isstd, _leap, timecnt, typecnt, _chars] = counts;
    if typecnt == 0 {
        return None;
    }
    let width = if wide { 8 } else { 4 };
    let mut chosen: Option<(i64, usize)> = None;
    for i in 0..timecnt {
        let trans = data_off + width * i;
        let at = if wide {
            let raw: [u8; 8] = bytes.get(trans..trans + 8)?.try_into().ok()?;
            i64::from_be_bytes(raw)
        } else {
            let raw: [u8; 4] = bytes.get(trans..trans + 4)?.try_into().ok()?;
            i64::from(i32::from_be_bytes(raw))
        };
        if at <= epoch && chosen.is_none_or(|(prev, _)| at >= prev) {
            let idx = usize::from(*bytes.get(data_off + width * timecnt + i)?);
            chosen = Some((at, idx));
        }
    }
    let type_idx = chosen.map_or(0, |(_, idx)| idx);
    if type_idx >= typecnt {
        return None;
    }
    let rec = data_off + width * timecnt + timecnt + 6 * type_idx;
    let raw: [u8; 4] = bytes.get(rec..rec + 4)?.try_into().ok()?;
    Some(i32::from_be_bytes(raw))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rules::{AlertsConfig, RuleEngine};
    use crate::store::{Store, Tick};
    use std::sync::Mutex as StdMutex;
    use tiny_http::{Response, Server};

    struct FakeEndpoint {
        url: String,
        bodies: Arc<StdMutex<Vec<String>>>,
    }

    fn fake_endpoint() -> FakeEndpoint {
        let server = Server::http("127.0.0.1:0").expect("bind fake endpoint");
        let port = match server.server_addr() {
            tiny_http::ListenAddr::IP(addr) => addr.port(),
            tiny_http::ListenAddr::Unix(_) => panic!("unix listen address"),
        };
        let bodies = Arc::new(StdMutex::new(Vec::new()));
        let logged = Arc::clone(&bodies);
        std::thread::spawn(move || {
            for mut request in server.incoming_requests() {
                let mut body = String::new();
                let _ = request.as_reader().read_to_string(&mut body);
                logged.lock().expect("bodies lock").push(body);
                let _ = request.respond(Response::from_string("ok"));
            }
        });
        FakeEndpoint {
            url: format!("http://127.0.0.1:{port}"),
            bodies,
        }
    }

    impl FakeEndpoint {
        fn posted(&self) -> Vec<Value> {
            self.bodies
                .lock()
                .expect("bodies lock")
                .iter()
                .map(|body| serde_json::from_str(body).expect("json body"))
                .collect()
        }
    }

    fn tray_sink() -> (TraySink, Arc<StdMutex<Vec<AlertEvent>>>) {
        let seen = Arc::new(StdMutex::new(Vec::new()));
        let logged = Arc::clone(&seen);
        let sink: TraySink = Arc::new(move |event: &AlertEvent| {
            logged.lock().expect("tray lock").push(event.clone());
        });
        (sink, seen)
    }

    fn config_with(webhook: Option<String>, ntfy: Option<String>) -> DeliveryConfig {
        DeliveryConfig {
            webhook_url: webhook,
            ntfy_url: ntfy,
            ..Default::default()
        }
    }

    fn delivery(
        config: DeliveryConfig,
        maintenance: Arc<AtomicBool>,
        tray: Option<TraySink>,
    ) -> Delivery {
        Delivery::new(config, maintenance, tray, 2.0)
    }

    fn event(tier: Tier, resolved: bool) -> AlertEvent {
        AlertEvent {
            tier,
            rule: "gpu_temp".to_owned(),
            target: "basalt".to_owned(),
            value: Some(82.0),
            ts: 1_000.0,
            resolved,
        }
    }

    fn tray_count(seen: &Arc<StdMutex<Vec<AlertEvent>>>) -> usize {
        seen.lock().expect("tray lock").len()
    }

    #[test]
    fn warning_and_critical_reach_every_channel_with_the_spec_payload() {
        let webhook = fake_endpoint();
        let ntfy = fake_endpoint();
        let (tray, seen) = tray_sink();
        let delivery = delivery(
            config_with(Some(webhook.url.clone()), Some(ntfy.url.clone())),
            Arc::new(AtomicBool::new(false)),
            Some(tray),
        );
        delivery.deliver(&event(Tier::Warning, false));
        let warning = json!({
            "tier": "warning",
            "rule": "gpu_temp",
            "target": "basalt",
            "value": 82.0,
            "ts": 1_000.0,
        });
        assert_eq!(webhook.posted(), vec![warning.clone()]);
        assert_eq!(ntfy.posted(), vec![warning.clone()]);
        delivery.deliver(&event(Tier::Critical, false));
        let critical = json!({
            "tier": "critical",
            "rule": "gpu_temp",
            "target": "basalt",
            "value": 82.0,
            "ts": 1_000.0,
        });
        assert_eq!(webhook.posted(), vec![warning.clone(), critical.clone()]);
        assert_eq!(ntfy.posted(), vec![warning, critical]);
        assert_eq!(tray_count(&seen), 2);
    }

    #[test]
    fn management_events_reach_every_http_channel() {
        let webhook = fake_endpoint();
        let ntfy = fake_endpoint();
        let delivery = delivery(
            config_with(Some(webhook.url.clone()), Some(ntfy.url.clone())),
            Arc::new(AtomicBool::new(false)),
            None,
        );
        let payload = json!({"kind": "archive", "model": "m1", "bytes": 11});
        delivery.notify_management(1_000.0, payload.clone());
        assert_eq!(webhook.posted(), vec![payload.clone()]);
        assert_eq!(ntfy.posted(), vec![payload]);
    }

    #[test]
    fn careful_episodes_reach_the_tray_only() {
        let webhook = fake_endpoint();
        let (tray, seen) = tray_sink();
        let delivery = delivery(
            config_with(Some(webhook.url.clone()), Some(webhook.url.clone())),
            Arc::new(AtomicBool::new(false)),
            Some(tray),
        );
        delivery.deliver(&event(Tier::Careful, false));
        assert!(webhook.posted().is_empty());
        assert_eq!(tray_count(&seen), 1);
        delivery.deliver(&event(Tier::Careful, true));
        assert!(webhook.posted().is_empty());
        assert_eq!(tray_count(&seen), 1);
    }

    #[test]
    fn resolutions_carry_the_resolved_flag() {
        let webhook = fake_endpoint();
        let (tray, seen) = tray_sink();
        let delivery = delivery(
            config_with(Some(webhook.url.clone()), None),
            Arc::new(AtomicBool::new(false)),
            Some(tray),
        );
        delivery.deliver(&event(Tier::Warning, true));
        let posted = webhook.posted();
        assert_eq!(posted.len(), 1);
        assert_eq!(posted[0]["tier"], json!("warning"));
        assert_eq!(posted[0]["resolved"], json!(true));
        assert_eq!(tray_count(&seen), 1);
    }

    #[test]
    fn maintenance_suppresses_every_channel() {
        let webhook = fake_endpoint();
        let (tray, seen) = tray_sink();
        let delivery = delivery(
            config_with(Some(webhook.url.clone()), Some(webhook.url.clone())),
            Arc::new(AtomicBool::new(true)),
            Some(tray),
        );
        delivery.deliver(&event(Tier::Critical, false));
        delivery.deliver(&event(Tier::Careful, false));
        assert!(webhook.posted().is_empty());
        assert_eq!(tray_count(&seen), 0);
    }

    #[test]
    fn quiet_hours_suppress_inside_the_window_only() {
        let quiet = SuppressionGate::new(
            Some(QuietHours {
                start_min: 1320,
                end_min: 420,
            }),
            Arc::new(AtomicBool::new(false)),
        );
        assert!(quiet.suppressed_minutes(1380), "23:00 in window");
        assert!(quiet.suppressed_minutes(300), "05:00 in window");
        assert!(!quiet.suppressed_minutes(600), "10:00 outside");
        let maint = SuppressionGate::new(None, Arc::new(AtomicBool::new(true)));
        assert!(maint.suppressed_minutes(600));
    }

    #[test]
    fn quiet_window_math_wraps_past_midnight() {
        let wrap = QuietHours {
            start_min: 1320,
            end_min: 420,
        };
        assert!(in_quiet_window(1320, wrap), "start inclusive");
        assert!(in_quiet_window(1380, wrap));
        assert!(in_quiet_window(419, wrap));
        assert!(!in_quiet_window(420, wrap), "end exclusive");
        assert!(!in_quiet_window(720, wrap));
        let plain = QuietHours {
            start_min: 60,
            end_min: 120,
        };
        assert!(in_quiet_window(60, plain));
        assert!(in_quiet_window(119, plain));
        assert!(!in_quiet_window(120, plain));
        let equal = QuietHours {
            start_min: 300,
            end_min: 300,
        };
        assert!(!in_quiet_window(300, equal), "equal stops disable");
    }

    #[test]
    fn local_minutes_wrap_with_the_offset() {
        assert_eq!(local_minutes_of_day(0.0, 0), 0);
        assert_eq!(local_minutes_of_day(3600.0, 3600), 120);
        assert_eq!(local_minutes_of_day(86_399.0, -18_000), 1_139);
        assert_eq!(local_minutes_of_day(0.0, -18_000), 1_140);
    }

    fn tzif_v2() -> Vec<u8> {
        let counts = [0u32, 0, 0, 2, 2, 0];
        let mut bytes = Vec::new();
        bytes.extend_from_slice(b"TZif");
        bytes.push(b'2');
        bytes.extend_from_slice(&[0u8; 15]);
        for count in counts {
            bytes.extend_from_slice(&count.to_be_bytes());
        }
        bytes.extend_from_slice(&0i32.to_be_bytes());
        bytes.extend_from_slice(&1i32.to_be_bytes());
        bytes.push(1);
        bytes.push(0);
        tzinfo(&mut bytes);
        bytes.extend_from_slice(b"TZif");
        bytes.push(b'2');
        bytes.extend_from_slice(&[0u8; 15]);
        for count in counts {
            bytes.extend_from_slice(&count.to_be_bytes());
        }
        bytes.extend_from_slice(&1000i64.to_be_bytes());
        bytes.extend_from_slice(&2000i64.to_be_bytes());
        bytes.push(1);
        bytes.push(0);
        tzinfo(&mut bytes);
        bytes
    }

    fn tzinfo(bytes: &mut Vec<u8>) {
        bytes.extend_from_slice(&3600i32.to_be_bytes());
        bytes.push(0);
        bytes.push(0);
        bytes.extend_from_slice(&7200i32.to_be_bytes());
        bytes.push(1);
        bytes.push(1);
    }

    #[test]
    fn tzif_reads_the_offset_at_each_epoch() {
        let bytes = tzif_v2();
        assert_eq!(tzif_offset_at(&bytes, 500), Some(3600));
        assert_eq!(tzif_offset_at(&bytes, 1500), Some(7200));
        assert_eq!(tzif_offset_at(&bytes, 2500), Some(3600));
        assert_eq!(tzif_offset_at(b"nope", 500), None);
        assert_eq!(tzif_offset_at(&bytes[..10], 500), None);
    }

    #[test]
    fn tzif_falls_back_to_the_v1_block() {
        let counts = [0u32, 0, 0, 3, 2, 0];
        let mut bytes = Vec::new();
        bytes.extend_from_slice(b"TZif");
        bytes.push(0);
        bytes.extend_from_slice(&[0u8; 15]);
        for count in counts {
            bytes.extend_from_slice(&count.to_be_bytes());
        }
        bytes.extend_from_slice(&0i32.to_be_bytes());
        bytes.extend_from_slice(&1000i32.to_be_bytes());
        bytes.extend_from_slice(&2000i32.to_be_bytes());
        bytes.push(0);
        bytes.push(1);
        bytes.push(0);
        tzinfo(&mut bytes);
        assert_eq!(tzif_offset_at(&bytes, 1500), Some(7200));
        assert_eq!(tzif_offset_at(&bytes, 2500), Some(3600));
    }

    #[test]
    fn deadman_pings_while_the_poller_lives_and_stops_when_it_dies() {
        let endpoint = fake_endpoint();
        let delivery = delivery(
            DeliveryConfig {
                webhook_url: Some(endpoint.url.clone()),
                deadman_interval_s: 0.05,
                ..Default::default()
            },
            Arc::new(AtomicBool::new(false)),
            None,
        );
        let alive = Arc::new(AtomicBool::new(true));
        delivery.spawn_deadman(Arc::clone(&alive));
        std::thread::sleep(Duration::from_millis(500));
        let pings = endpoint.posted();
        assert!(!pings.is_empty(), "no dead-man ping within ten intervals");
        assert_eq!(pings[0]["deadman"], json!(true));
        assert!(pings[0]["ts"].as_f64().is_some_and(|ts| ts > 0.0));
        alive.store(false, AtomicOrdering::Relaxed);
        std::thread::sleep(Duration::from_millis(250));
        assert!(
            endpoint.posted().len() - pings.len() <= 1,
            "pings continued after poller death"
        );
    }

    fn engine_fixture(
        maintenance: Arc<AtomicBool>,
    ) -> (
        Arc<Store>,
        FakeEndpoint,
        Arc<StdMutex<Vec<AlertEvent>>>,
        RuleEngine,
    ) {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = Arc::new(
            Store::open(&dir.keep().join("monitor.db"), "test-node", &["basalt"])
                .expect("open store"),
        );
        let webhook = fake_endpoint();
        let (tray, seen) = tray_sink();
        let delivery = Arc::new(delivery(
            config_with(Some(webhook.url.clone()), None),
            maintenance,
            Some(tray),
        ));
        let engine = RuleEngine::new(
            "basalt".to_owned(),
            AlertsConfig::with_defaults(),
            Arc::clone(&store),
            Some(delivery),
        );
        (store, webhook, seen, engine)
    }

    fn temp_tick(ts: f64, temp: f64) -> Tick {
        Tick {
            ts,
            gpu_temp: Some(temp),
            ..Default::default()
        }
    }

    #[test]
    fn warning_episodes_ride_webhook_and_tray_end_to_end() {
        let (store, webhook, seen, mut engine) = engine_fixture(Arc::new(AtomicBool::new(false)));
        let t = temp_tick(100.0, 82.0);
        engine.evaluate(true, Some(&t), &[], 100.0);
        engine.evaluate(true, Some(&t), &[], 131.0);
        assert_eq!(
            store.ongoing_alerts().expect("ongoing").len(),
            1,
            "alert recorded"
        );
        assert_eq!(webhook.posted().len(), 1);
        assert_eq!(tray_count(&seen), 1);
        let cool = temp_tick(132.0, 65.0);
        engine.evaluate(true, Some(&cool), &[], 132.0);
        assert!(store.ongoing_alerts().expect("ongoing").is_empty());
        let posted = webhook.posted();
        assert_eq!(posted.len(), 2);
        assert_eq!(posted[1]["resolved"], json!(true));
        assert_eq!(tray_count(&seen), 2);
    }

    #[test]
    fn careful_episodes_stay_off_the_webhook_end_to_end() {
        let (store, webhook, seen, mut engine) = engine_fixture(Arc::new(AtomicBool::new(false)));
        let t = temp_tick(100.0, 72.0);
        engine.evaluate(true, Some(&t), &[], 100.0);
        engine.evaluate(true, Some(&t), &[], 131.0);
        assert_eq!(
            store.ongoing_alerts().expect("ongoing").len(),
            1,
            "alert recorded"
        );
        assert!(webhook.posted().is_empty());
        assert_eq!(tray_count(&seen), 1);
        let cool = temp_tick(132.0, 65.0);
        engine.evaluate(true, Some(&cool), &[], 132.0);
        assert!(store.ongoing_alerts().expect("ongoing").is_empty());
        assert!(webhook.posted().is_empty());
        assert_eq!(tray_count(&seen), 1);
    }

    #[test]
    fn suppressed_delivery_still_records() {
        let (store, webhook, seen, mut engine) = engine_fixture(Arc::new(AtomicBool::new(true)));
        let t = temp_tick(100.0, 82.0);
        engine.evaluate(true, Some(&t), &[], 100.0);
        engine.evaluate(true, Some(&t), &[], 131.0);
        assert_eq!(
            store.ongoing_alerts().expect("ongoing").len(),
            1,
            "recording never suppressed"
        );
        assert!(webhook.posted().is_empty());
        assert_eq!(tray_count(&seen), 0);
        let cool = temp_tick(132.0, 65.0);
        engine.evaluate(true, Some(&cool), &[], 132.0);
        assert!(store.ongoing_alerts().expect("ongoing").is_empty());
        assert!(webhook.posted().is_empty());
        assert_eq!(tray_count(&seen), 0);
    }
}
