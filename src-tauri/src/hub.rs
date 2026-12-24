use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::config;
use crate::secrets::{self, Secret, SecretError};
use crate::store::{AuditRow, Store, Tick};
use serde::{Deserialize, Serialize};

pub const PRESENCE_WINDOW_S: f64 = 60.0;
pub const PRESENT_FLUSH_S: f64 = 1.0;

const PRESENCE_WINDOW_MS: u64 = 60_000;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IngestTick {
    pub engine: String,
    pub tick: Tick,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IngestBatch {
    pub node: String,
    pub ticks: Vec<IngestTick>,
    #[serde(default)]
    pub audit: Vec<AuditRow>,
}

#[derive(Debug, Default)]
pub struct Presence {
    focused: AtomicBool,
    last_loopback_ms: AtomicU64,
}

impl Presence {
    pub fn set_focused(&self, focused: bool) {
        self.focused.store(focused, Ordering::Relaxed);
    }

    pub fn note_loopback_fetch(&self) {
        self.last_loopback_ms.store(now_ms(), Ordering::Relaxed);
    }

    pub fn detected(&self, now_ms: u64) -> bool {
        self.focused.load(Ordering::Relaxed)
            || now_ms.saturating_sub(self.last_loopback_ms.load(Ordering::Relaxed))
                < PRESENCE_WINDOW_MS
    }

    pub fn is_detected(&self) -> bool {
        self.detected(now_ms())
    }
}

#[derive(Debug)]
pub struct HubContext {
    presence: Presence,
    default_flush_s: f64,
    registry: TokenRegistry,
}

impl HubContext {
    pub fn new(default_flush_s: f64, registry: TokenRegistry) -> Self {
        Self {
            presence: Presence::default(),
            default_flush_s,
            registry,
        }
    }

    pub fn presence(&self) -> &Presence {
        &self.presence
    }

    pub fn registry(&self) -> &TokenRegistry {
        &self.registry
    }

    pub fn directive_s(&self) -> f64 {
        if self.presence.is_detected() {
            PRESENT_FLUSH_S
        } else {
            self.default_flush_s
        }
    }
}

pub(crate) const REGISTRY_FILE: &str = "pairing.json";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PairingRecord {
    pub token: Secret,
    pub node: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AuthDecision {
    Accepted,
    Pinned,
    UnknownToken,
    Mismatch,
}

#[derive(Debug)]
pub struct TokenRegistry {
    path: Option<PathBuf>,
    lock: Mutex<()>,
}

impl TokenRegistry {
    pub fn open_default() -> Self {
        Self {
            path: Self::default_path(),
            lock: Mutex::new(()),
        }
    }

    pub fn open_receive(dir: &Path) -> Self {
        Self::open(dir.join(REGISTRY_FILE))
    }

    pub fn default_path() -> Option<PathBuf> {
        config::secrets_dir().map(|dir| dir.join("hub").join(REGISTRY_FILE))
    }

    pub fn open(path: impl Into<PathBuf>) -> Self {
        Self {
            path: Some(path.into()),
            lock: Mutex::new(()),
        }
    }

    pub fn mint(&self) -> Result<Secret, SecretError> {
        let _guard = Self::lock(&self.lock);
        let mut records = Self::read(&self.path)?;
        let token = loop {
            let token = random_token();
            if !records.iter().any(|r| r.token.expose() == token) {
                break Secret::new(token);
            }
        };
        records.push(PairingRecord {
            token: token.clone(),
            node: None,
        });
        Self::write(&self.path, &records)?;
        Ok(token)
    }

    pub fn authenticate(&self, token: &str, node: &str) -> Result<AuthDecision, SecretError> {
        let _guard = Self::lock(&self.lock);
        let mut records = Self::read(&self.path)?;
        let Some(record) = records.iter_mut().find(|r| r.token.expose() == token) else {
            return Ok(AuthDecision::UnknownToken);
        };
        match record.node.as_deref() {
            None => {
                record.node = Some(node.to_owned());
                Self::write(&self.path, &records)?;
                Ok(AuthDecision::Pinned)
            }
            Some(pinned) if pinned == node => Ok(AuthDecision::Accepted),
            Some(_) => Ok(AuthDecision::Mismatch),
        }
    }

    pub fn contains(&self, token: &str) -> Result<bool, SecretError> {
        let _guard = Self::lock(&self.lock);
        Ok(Self::read(&self.path)?
            .iter()
            .any(|r| r.token.expose() == token))
    }

    pub fn records(&self) -> Result<Vec<PairingRecord>, SecretError> {
        let _guard = Self::lock(&self.lock);
        Self::read(&self.path)
    }

    fn read(path: &Option<PathBuf>) -> Result<Vec<PairingRecord>, SecretError> {
        let Some(path) = path else {
            return Ok(Vec::new());
        };
        let Some(text) = secrets::read_file(path)? else {
            return Ok(Vec::new());
        };
        let file_records: Vec<FileRecord> =
            serde_json::from_str(&text).map_err(|e| SecretError::Corrupt {
                path: path.clone(),
                reason: e.to_string(),
            })?;
        Ok(file_records
            .into_iter()
            .map(|r| PairingRecord {
                token: Secret::new(r.token),
                node: r.node,
            })
            .collect())
    }

    fn write(path: &Option<PathBuf>, records: &[PairingRecord]) -> Result<(), SecretError> {
        let Some(path) = path else {
            return Err(SecretError::NoConfigDir);
        };
        let file_records: Vec<FileRecord> = records
            .iter()
            .map(|r| FileRecord {
                token: r.token.expose().to_owned(),
                node: r.node.clone(),
            })
            .collect();
        let text = serde_json::to_string(&file_records).map_err(|e| SecretError::Corrupt {
            path: path.clone(),
            reason: e.to_string(),
        })?;
        secrets::write_file(path, "pairing registry", &text)
    }

    fn lock(lock: &Mutex<()>) -> MutexGuard<'_, ()> {
        lock.lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct FileRecord {
    token: String,
    #[serde(default)]
    node: Option<String>,
}

pub(crate) fn random_token() -> String {
    let mut bytes = [0u8; 32];
    #[cfg(unix)]
    {
        use std::io::Read;
        if std::fs::File::open("/dev/urandom").is_ok_and(|mut f| f.read_exact(&mut bytes).is_ok()) {
            return hex(&bytes);
        }
        tracing::warn!("/dev/urandom unreadable; minting with hashed entropy");
    }
    use sha2::{Digest, Sha256};
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    let seed = format!(
        "{nanos}:{}:{}:{}",
        std::process::id(),
        COUNTER.fetch_add(1, Ordering::Relaxed),
        bytes.as_ptr() as usize
    );
    bytes.copy_from_slice(&Sha256::digest(seed.as_bytes()));
    hex(&bytes)
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

#[derive(Debug, thiserror::Error)]
pub enum PushError {
    #[error("hub push to {url}: {source}")]
    Request {
        url: String,
        #[source]
        source: Box<dyn std::error::Error + Send + Sync>,
    },
    #[error("{0}")]
    Serialize(#[from] serde_json::Error),
    #[error("{0}")]
    Store(#[from] crate::store::StoreError),
}

#[derive(Debug, Clone)]
pub struct Failover {
    pub url: Option<String>,
    pub after_s: f64,
    pub buffer_ticks: usize,
}

impl Default for Failover {
    fn default() -> Self {
        Self {
            url: None,
            after_s: config::DEFAULT_FAILOVER_AFTER_S,
            buffer_ticks: config::DEFAULT_FAILOVER_BUFFER_TICKS,
        }
    }
}

struct Backlog<'a> {
    ticks: Vec<IngestTick>,
    sent_max: HashMap<&'a str, f64>,
    audit: Vec<AuditRow>,
    audit_max: i64,
}

pub struct Pusher {
    store: Arc<Store>,
    agent: ureq::Agent,
    url: String,
    token: Option<String>,
    default_interval_s: f64,
    interval_s: Mutex<f64>,
    watermarks: Mutex<HashMap<String, f64>>,
    audit_watermark: Mutex<i64>,
    failover: Failover,
    outage_since_ms: Mutex<Option<u64>>,
    now: Box<dyn Fn() -> u64 + Send + Sync>,
}

impl Pusher {
    pub fn new(
        store: Arc<Store>,
        url: &str,
        token: Option<String>,
        default_interval_s: f64,
        http_timeout_s: f64,
        failover: Failover,
    ) -> Self {
        let agent: ureq::Agent = ureq::Agent::config_builder()
            .timeout_global(Some(Duration::from_secs_f64(http_timeout_s)))
            .build()
            .into();
        let watermarks = store
            .engines()
            .iter()
            .map(|engine| {
                let ts = store
                    .latest_tick(engine)
                    .ok()
                    .flatten()
                    .map_or(0.0, |tick| tick.ts);
                (engine.clone(), ts)
            })
            .collect();
        let audit_watermark = match store.max_agent_audit_rowid() {
            Ok(rowid) => rowid,
            Err(e) => {
                tracing::warn!(error = %e, "agent audit watermark seed failed; existing rows will push");
                0
            }
        };
        Self {
            store,
            agent,
            url: format!("{}/api/ingest", url.trim_end_matches('/')),
            token,
            default_interval_s,
            interval_s: Mutex::new(default_interval_s),
            watermarks: Mutex::new(watermarks),
            audit_watermark: Mutex::new(audit_watermark),
            failover,
            outage_since_ms: Mutex::new(None),
            now: Box::new(now_ms),
        }
    }

    pub fn interval_s(&self) -> f64 {
        *Self::lock(&self.interval_s)
    }

    pub fn flush_once(&self) -> Result<(), PushError> {
        let backlog = self.collect_backlog()?;
        if backlog.ticks.is_empty() && backlog.audit.is_empty() {
            return Ok(());
        }
        let node = self.store.node_name().to_owned();
        let replay = IngestBatch {
            node: node.clone(),
            ticks: bound_replay(&backlog.ticks, self.failover.buffer_ticks),
            audit: backlog.audit.clone(),
        };
        let text = match self.post_ingest(&self.url, &replay) {
            Ok(text) => text,
            Err(e) => return self.on_outage(e, &node, backlog),
        };
        let directive: serde_json::Value = match serde_json::from_str(&text) {
            Ok(value) => value,
            Err(e) => return self.on_outage(e, &node, backlog),
        };
        if let Some(interval) = directive
            .get("flush_interval_s")
            .and_then(serde_json::Value::as_f64)
            .filter(|i| i.is_finite() && *i > 0.0)
        {
            *Self::lock(&self.interval_s) = interval;
        }
        self.advance_watermarks(backlog.sent_max);
        self.advance_audit_watermark(backlog.audit_max);
        *Self::lock(&self.outage_since_ms) = None;
        Ok(())
    }

    fn collect_backlog(&self) -> Result<Backlog<'_>, PushError> {
        let mut ticks = Vec::new();
        let mut sent_max: HashMap<&str, f64> = HashMap::new();
        let watermarks = Self::lock(&self.watermarks);
        for engine in self.store.engines() {
            let since = watermarks.get(engine).copied().unwrap_or(0.0);
            for tick in self.store.ticks_after(engine, since)? {
                sent_max.insert(engine.as_str(), tick.ts);
                ticks.push(IngestTick {
                    engine: engine.clone(),
                    tick,
                });
            }
        }
        let audit_since = *Self::lock(&self.audit_watermark);
        let rows = self.store.agent_audit_after(audit_since)?;
        let audit_max = rows
            .iter()
            .map(|(rowid, _)| *rowid)
            .max()
            .unwrap_or(audit_since);
        Ok(Backlog {
            ticks,
            sent_max,
            audit: rows.into_iter().map(|(_, row)| row).collect(),
            audit_max,
        })
    }

    fn post_ingest(&self, url: &str, batch: &IngestBatch) -> Result<String, PushError> {
        let body = serde_json::to_string(batch)?;
        let mut request = self
            .agent
            .post(url)
            .header("Content-Type", "application/json");
        if let Some(token) = &self.token {
            request = request.header("Authorization", &format!("Bearer {token}"));
        }
        let mut response = match request.send(body.as_str()) {
            Ok(response) => response,
            Err(e) => {
                return Err(PushError::Request {
                    url: url.to_owned(),
                    source: e.into(),
                });
            }
        };
        response
            .body_mut()
            .read_to_string()
            .map_err(|e| PushError::Request {
                url: url.to_owned(),
                source: e.into(),
            })
    }

    fn on_outage(
        &self,
        source: impl Into<Box<dyn std::error::Error + Send + Sync>>,
        node: &str,
        backlog: Backlog<'_>,
    ) -> Result<(), PushError> {
        *Self::lock(&self.interval_s) = self.default_interval_s;
        {
            let mut outage = Self::lock(&self.outage_since_ms);
            if outage.is_none() {
                *outage = Some((self.now)());
            }
        }
        if self.failover_due()
            && let Some(url) = &self.failover.url
        {
            let full = IngestBatch {
                node: node.to_owned(),
                ticks: backlog.ticks,
                audit: backlog.audit,
            };
            match self.post_ingest(url, &full) {
                Ok(_) => {
                    self.advance_watermarks(backlog.sent_max);
                    self.advance_audit_watermark(backlog.audit_max);
                    return Ok(());
                }
                Err(e) => tracing::warn!(error = %e, "failover push to the storage box failed"),
            }
        }
        Err(PushError::Request {
            url: self.url.clone(),
            source: source.into(),
        })
    }

    fn failover_due(&self) -> bool {
        let Some(started) = *Self::lock(&self.outage_since_ms) else {
            return false;
        };
        let threshold_ms = (self.failover.after_s * 1000.0).round() as u64;
        (self.now)().saturating_sub(started) >= threshold_ms
    }

    fn advance_watermarks(&self, sent_max: HashMap<&str, f64>) {
        let mut watermarks = Self::lock(&self.watermarks);
        for (engine, ts) in sent_max {
            if let Some(slot) = watermarks.get_mut(engine) {
                *slot = ts;
            }
        }
    }

    fn advance_audit_watermark(&self, rowid: i64) {
        let mut watermark = Self::lock(&self.audit_watermark);
        if rowid > *watermark {
            *watermark = rowid;
        }
    }

    pub fn run(self: Arc<Self>) {
        std::thread::spawn(move || {
            loop {
                if let Err(e) = self.flush_once() {
                    tracing::warn!(error = %e, "hub push failed; retrying at the default interval");
                }
                std::thread::sleep(Duration::from_secs_f64(self.interval_s()));
            }
        });
    }

    fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
        mutex
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

fn bound_replay(backlog: &[IngestTick], buffer_ticks: usize) -> Vec<IngestTick> {
    let mut out = Vec::with_capacity(backlog.len());
    let mut start = 0;
    while start < backlog.len() {
        let engine = &backlog[start].engine;
        let mut end = start + 1;
        while end < backlog.len() && &backlog[end].engine == engine {
            end += 1;
        }
        let keep = (end - start).saturating_sub(buffer_ticks);
        out.extend_from_slice(&backlog[start + keep..end]);
        start = end;
    }
    out
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

#[derive(Debug, thiserror::Error)]
pub enum GapPullError {
    #[error("box export from {url}: {source}")]
    Request {
        url: String,
        #[source]
        source: Box<dyn std::error::Error + Send + Sync>,
    },
    #[error("box export payload: {0}")]
    Payload(#[from] serde_json::Error),
    #[error("{0}")]
    Store(#[from] crate::store::StoreError),
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ExportPayload {
    pub batches: Vec<IngestBatch>,
    #[serde(default)]
    pub audit: Vec<AuditRow>,
}

pub fn gap_pull(
    store: &Store,
    url: &str,
    token: &str,
    http_timeout_s: f64,
) -> Result<usize, GapPullError> {
    let agent: ureq::Agent = ureq::Agent::config_builder()
        .timeout_global(Some(Duration::from_secs_f64(http_timeout_s)))
        .build()
        .into();
    let url = format!("{}/api/export", url.trim_end_matches('/'));
    let mut response = agent
        .get(&url)
        .header("Authorization", &format!("Bearer {token}"))
        .call()
        .map_err(|source| GapPullError::Request {
            url: url.clone(),
            source: source.into(),
        })?;
    let text = response
        .body_mut()
        .read_to_string()
        .map_err(|source| GapPullError::Request {
            url: url.clone(),
            source: source.into(),
        })?;
    let payload: ExportPayload = serde_json::from_str(&text)?;
    let mut merged = 0;
    for batch in &payload.batches {
        let mut grouped: BTreeMap<&str, Vec<Tick>> = BTreeMap::new();
        for ingest in &batch.ticks {
            grouped
                .entry(ingest.engine.as_str())
                .or_default()
                .push(ingest.tick.clone());
        }
        for (engine, ticks) in &grouped {
            store.ingest_ticks(&batch.node, engine, ticks)?;
            merged += ticks.len();
        }
    }
    store.ingest_audit(&payload.audit)?;
    merged += payload.audit.len();
    Ok(merged)
}

pub fn spawn_gap_pull(store: Arc<Store>, url: &str, registry: &TokenRegistry, http_timeout_s: f64) {
    let token = match registry.records() {
        Ok(records) => records.first().map(|r| r.token.expose().to_owned()),
        Err(e) => {
            tracing::warn!(error = %e, "gap-pull: pairing registry unreadable");
            return;
        }
    };
    let Some(token) = token else {
        tracing::warn!("gap-pull: no pairing token minted; the box cannot validate the pull");
        return;
    };
    let url = url.to_owned();
    std::thread::spawn(
        move || match gap_pull(&store, &url, &token, http_timeout_s) {
            Ok(merged) => tracing::info!("gap-pulled {merged} ticks from the storage box"),
            Err(e) => tracing::warn!(
                error = %e,
                "gap-pull from the storage box failed; the gap waits for the next start"
            ),
        },
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn presence_follows_the_focus_and_loopback_fetch_signals() {
        let presence = Presence::default();
        let now = 1_000_000;
        assert!(!presence.detected(now));
        presence.set_focused(true);
        assert!(presence.detected(now));
        presence.set_focused(false);
        assert!(!presence.detected(now));
        presence
            .last_loopback_ms
            .store(now - 30_000, Ordering::Relaxed);
        assert!(presence.detected(now));
        presence
            .last_loopback_ms
            .store(now - 61_000, Ordering::Relaxed);
        assert!(!presence.detected(now));
    }

    #[test]
    fn directive_is_one_hertz_under_presence_and_the_default_otherwise() {
        let dir = tempfile::tempdir().expect("tempdir");
        let registry = TokenRegistry::open(dir.path().join("pairing.json"));
        let hub = HubContext::new(30.0, registry);
        assert_eq!(hub.directive_s(), 30.0);
        hub.presence().set_focused(true);
        assert_eq!(hub.directive_s(), 1.0);
    }

    struct FakeHub {
        port: u16,
        received: Arc<Mutex<Vec<String>>>,
        alive: Arc<AtomicBool>,
    }

    impl FakeHub {
        fn start(directive: f64) -> Self {
            let received = Arc::new(Mutex::new(Vec::new()));
            let alive = Arc::new(AtomicBool::new(true));
            let server = tiny_http::Server::http("127.0.0.1:0").expect("bind");
            let port = server.server_addr().to_ip().expect("addr").port();
            let (sink, flag) = (Arc::clone(&received), Arc::clone(&alive));
            std::thread::spawn(move || {
                for mut request in server.incoming_requests() {
                    let mut body = Vec::new();
                    let _ = request.as_reader().read_to_end(&mut body);
                    sink.lock()
                        .expect("lock")
                        .push(String::from_utf8_lossy(&body).into_owned());
                    let response = if flag.load(Ordering::Relaxed) {
                        tiny_http::Response::from_string(
                            json!({ "flush_interval_s": directive }).to_string(),
                        )
                        .with_header(
                            tiny_http::Header::from_bytes(
                                &b"Content-Type"[..],
                                &b"application/json"[..],
                            )
                            .expect("header"),
                        )
                    } else {
                        tiny_http::Response::from_string("down".to_string()).with_status_code(503)
                    };
                    let _ = request.respond(response);
                }
            });
            Self {
                port,
                received,
                alive,
            }
        }

        fn url(&self) -> String {
            format!("http://127.0.0.1:{}", self.port)
        }

        fn bodies(&self) -> Vec<String> {
            self.received.lock().expect("lock").clone()
        }

        fn set_alive(&self, alive: bool) {
            self.alive.store(alive, Ordering::Relaxed);
        }
    }

    struct FakeBox {
        port: u16,
        received: Arc<Mutex<Vec<(String, Option<String>)>>>,
    }

    impl FakeBox {
        fn start() -> Self {
            let received = Arc::new(Mutex::new(Vec::new()));
            let server = tiny_http::Server::http("127.0.0.1:0").expect("bind");
            let port = server.server_addr().to_ip().expect("addr").port();
            let sink = Arc::clone(&received);
            std::thread::spawn(move || {
                for mut request in server.incoming_requests() {
                    let mut body = Vec::new();
                    let _ = request.as_reader().read_to_end(&mut body);
                    let auth = request
                        .headers()
                        .iter()
                        .find(|h| h.field.equiv("authorization"))
                        .map(|h| h.value.as_str().to_owned());
                    sink.lock()
                        .expect("lock")
                        .push((String::from_utf8_lossy(&body).into_owned(), auth));
                    let _ = request.respond(tiny_http::Response::from_string(
                        json!({ "flush_interval_s": 999.0 }).to_string(),
                    ));
                }
            });
            Self { port, received }
        }

        fn url(&self) -> String {
            format!("http://127.0.0.1:{}", self.port)
        }

        fn records(&self) -> Vec<(String, Option<String>)> {
            self.received.lock().expect("lock").clone()
        }
    }

    fn attach_clock(pusher: &mut Pusher, clock: Arc<AtomicU64>) {
        pusher.now = Box::new(move || clock.load(Ordering::Relaxed));
    }

    fn test_store(node: &str) -> (tempfile::TempDir, Arc<Store>) {
        let dir = tempfile::tempdir().expect("tmp");
        let store =
            Arc::new(Store::open(&dir.path().join("monitor.db"), node, &["basalt"]).expect("open"));
        (dir, store)
    }

    #[test]
    fn flush_pushes_the_backlog_and_adopts_the_directive() {
        let (dir, store) = test_store("test-node");
        store
            .record_tick(
                "basalt",
                &Tick {
                    ts: 100.0,
                    ..Tick::default()
                },
            )
            .expect("record");
        let hub = FakeHub::start(0.05);
        let pusher = Pusher::new(
            Arc::clone(&store),
            &hub.url(),
            None,
            30.0,
            3.0,
            Failover::default(),
        );
        store
            .record_tick(
                "basalt",
                &Tick {
                    ts: 200.0,
                    ..Tick::default()
                },
            )
            .expect("record");
        store
            .record_tick(
                "basalt",
                &Tick {
                    ts: 300.0,
                    ..Tick::default()
                },
            )
            .expect("record");
        pusher.flush_once().expect("flush");
        assert_eq!(pusher.interval_s(), 0.05);
        let bodies = hub.bodies();
        assert_eq!(bodies.len(), 1);
        let batch: IngestBatch = serde_json::from_str(&bodies[0]).expect("batch");
        assert_eq!(batch.node, "test-node");
        assert_eq!(batch.ticks[0].engine, "basalt");
        assert_eq!(
            batch.ticks.iter().map(|t| t.tick.ts).collect::<Vec<_>>(),
            [200.0, 300.0]
        );
        drop(bodies);
        pusher.flush_once().expect("empty flush");
        assert_eq!(hub.bodies().len(), 1);
        drop(dir);
    }

    #[test]
    fn a_failed_flush_replays_the_backlog_and_falls_back_to_the_default() {
        let (dir, store) = test_store("test-node");
        store
            .record_tick(
                "basalt",
                &Tick {
                    ts: 100.0,
                    ..Tick::default()
                },
            )
            .expect("record");
        let hub = FakeHub::start(0.05);
        let pusher = Pusher::new(
            Arc::clone(&store),
            &hub.url(),
            None,
            7.0,
            3.0,
            Failover::default(),
        );
        store
            .record_tick(
                "basalt",
                &Tick {
                    ts: 200.0,
                    ..Tick::default()
                },
            )
            .expect("record");
        pusher.flush_once().expect("flush");
        assert_eq!(pusher.interval_s(), 0.05);
        store
            .record_tick(
                "basalt",
                &Tick {
                    ts: 300.0,
                    ..Tick::default()
                },
            )
            .expect("record");
        hub.set_alive(false);
        assert!(pusher.flush_once().is_err());
        assert_eq!(pusher.interval_s(), 7.0);
        hub.set_alive(true);
        pusher.flush_once().expect("retry flush");
        assert_eq!(pusher.interval_s(), 0.05);
        let bodies = hub.bodies();
        assert_eq!(bodies.len(), 3);
        let batch: IngestBatch = serde_json::from_str(&bodies[2]).expect("replay batch");
        assert_eq!(
            batch.ticks.iter().map(|t| t.tick.ts).collect::<Vec<_>>(),
            [300.0]
        );
        drop(dir);
    }

    #[test]
    fn the_push_loop_flushes_at_the_adopted_cadence() {
        let (dir, store) = test_store("test-node");
        let hub = FakeHub::start(0.02);
        let pusher = Arc::new(Pusher::new(
            Arc::clone(&store),
            &hub.url(),
            None,
            5.0,
            3.0,
            Failover::default(),
        ));
        store
            .record_tick(
                "basalt",
                &Tick {
                    ts: 999.0,
                    ..Tick::default()
                },
            )
            .expect("seed");
        std::thread::spawn(move || {
            let mut ts = 1_000.0;
            loop {
                store
                    .record_tick(
                        "basalt",
                        &Tick {
                            ts,
                            ..Tick::default()
                        },
                    )
                    .expect("record");
                ts += 1.0;
                std::thread::sleep(Duration::from_millis(5));
            }
        });
        pusher.clone().run();
        std::thread::sleep(Duration::from_millis(500));
        let count = hub.bodies().len();
        assert!(
            count >= 5,
            "expected the adopted directive cadence, saw {count} flushes"
        );
        drop(dir);
    }

    #[test]
    fn a_blip_buffers_and_replays_without_touching_the_box() {
        let (dir, store) = test_store("test-node");
        store
            .record_tick(
                "basalt",
                &Tick {
                    ts: 100.0,
                    ..Tick::default()
                },
            )
            .expect("record");
        let hub = FakeHub::start(0.05);
        let fake_box = FakeBox::start();
        let clock = Arc::new(AtomicU64::new(1_000_000));
        let mut pusher = Pusher::new(
            Arc::clone(&store),
            &hub.url(),
            Some("tok".into()),
            7.0,
            3.0,
            Failover {
                url: Some(fake_box.url()),
                after_s: 60.0,
                buffer_ticks: 1000,
            },
        );
        attach_clock(&mut pusher, Arc::clone(&clock));
        store
            .record_tick(
                "basalt",
                &Tick {
                    ts: 200.0,
                    ..Tick::default()
                },
            )
            .expect("record");
        pusher.flush_once().expect("flush");
        hub.set_alive(false);
        clock.store(1_010_000, Ordering::Relaxed);
        store
            .record_tick(
                "basalt",
                &Tick {
                    ts: 300.0,
                    ..Tick::default()
                },
            )
            .expect("record");
        assert!(pusher.flush_once().is_err());
        assert!(
            fake_box.records().is_empty(),
            "a blip must not touch the box"
        );
        clock.store(1_030_000, Ordering::Relaxed);
        assert!(pusher.flush_once().is_err());
        assert!(fake_box.records().is_empty());
        hub.set_alive(true);
        clock.store(1_045_000, Ordering::Relaxed);
        pusher.flush_once().expect("replay flush");
        let bodies = hub.bodies();
        let batch: IngestBatch =
            serde_json::from_str(bodies.last().expect("replay body")).expect("batch");
        assert_eq!(
            batch.ticks.iter().map(|t| t.tick.ts).collect::<Vec<_>>(),
            [300.0]
        );
        assert!(fake_box.records().is_empty());
        drop(dir);
    }

    #[test]
    fn past_the_threshold_the_node_failover_pushes_to_the_box() {
        let (dir, store) = test_store("test-node");
        store
            .record_tick(
                "basalt",
                &Tick {
                    ts: 100.0,
                    ..Tick::default()
                },
            )
            .expect("record");
        let hub = FakeHub::start(0.05);
        let fake_box = FakeBox::start();
        let clock = Arc::new(AtomicU64::new(1_000_000));
        let mut pusher = Pusher::new(
            Arc::clone(&store),
            &hub.url(),
            Some("tok".into()),
            7.0,
            3.0,
            Failover {
                url: Some(fake_box.url()),
                after_s: 60.0,
                buffer_ticks: 1000,
            },
        );
        attach_clock(&mut pusher, Arc::clone(&clock));
        store
            .record_tick(
                "basalt",
                &Tick {
                    ts: 200.0,
                    ..Tick::default()
                },
            )
            .expect("record");
        hub.set_alive(false);
        assert!(pusher.flush_once().is_err());
        assert!(fake_box.records().is_empty());
        clock.store(1_061_000, Ordering::Relaxed);
        assert!(
            pusher.flush_once().is_ok(),
            "the failover push carries the flush"
        );
        let records = fake_box.records();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].1.as_deref(), Some("Bearer tok"));
        let batch: IngestBatch = serde_json::from_str(&records[0].0).expect("failover batch");
        assert_eq!(batch.node, "test-node");
        assert_eq!(
            batch.ticks.iter().map(|t| t.tick.ts).collect::<Vec<_>>(),
            [200.0]
        );
        assert_eq!(pusher.interval_s(), 7.0);
        assert!(pusher.flush_once().is_ok());
        assert_eq!(fake_box.records().len(), 1);
        hub.set_alive(true);
        store
            .record_tick(
                "basalt",
                &Tick {
                    ts: 300.0,
                    ..Tick::default()
                },
            )
            .expect("record");
        pusher.flush_once().expect("hub flush");
        let bodies = hub.bodies();
        let batch: IngestBatch = serde_json::from_str(bodies.last().expect("body")).expect("batch");
        assert_eq!(
            batch.ticks.iter().map(|t| t.tick.ts).collect::<Vec<_>>(),
            [300.0]
        );
        assert_eq!(fake_box.records().len(), 1);
        drop(dir);
    }

    #[test]
    fn the_replay_buffer_bounds_the_backlog_per_engine() {
        let (dir, store) = test_store("test-node");
        store
            .record_tick(
                "basalt",
                &Tick {
                    ts: 100.0,
                    ..Tick::default()
                },
            )
            .expect("record");
        let hub = FakeHub::start(0.05);
        let pusher = Pusher::new(
            Arc::clone(&store),
            &hub.url(),
            None,
            7.0,
            3.0,
            Failover {
                url: None,
                after_s: 60.0,
                buffer_ticks: 2,
            },
        );
        hub.set_alive(false);
        for ts in [200.0, 201.0, 202.0, 203.0, 204.0] {
            store
                .record_tick(
                    "basalt",
                    &Tick {
                        ts,
                        ..Tick::default()
                    },
                )
                .expect("record");
        }
        assert!(pusher.flush_once().is_err());
        hub.set_alive(true);
        pusher.flush_once().expect("replay flush");
        let bodies = hub.bodies();
        assert_eq!(bodies.len(), 2);
        for body in &bodies {
            let batch: IngestBatch = serde_json::from_str(body).expect("batch");
            assert_eq!(
                batch.ticks.iter().map(|t| t.tick.ts).collect::<Vec<_>>(),
                [203.0, 204.0]
            );
        }
        pusher.flush_once().expect("empty flush");
        assert_eq!(hub.bodies().len(), 2);
        drop(dir);
    }

    #[test]
    fn the_failover_push_carries_the_whole_backlog() {
        let (dir, store) = test_store("test-node");
        store
            .record_tick(
                "basalt",
                &Tick {
                    ts: 100.0,
                    ..Tick::default()
                },
            )
            .expect("record");
        let hub = FakeHub::start(0.05);
        let fake_box = FakeBox::start();
        let pusher = Pusher::new(
            Arc::clone(&store),
            &hub.url(),
            Some("tok".into()),
            7.0,
            3.0,
            Failover {
                url: Some(fake_box.url()),
                after_s: 0.0,
                buffer_ticks: 2,
            },
        );
        hub.set_alive(false);
        for ts in [200.0, 201.0, 202.0, 203.0, 204.0] {
            store
                .record_tick(
                    "basalt",
                    &Tick {
                        ts,
                        ..Tick::default()
                    },
                )
                .expect("record");
        }
        assert!(pusher.flush_once().is_ok());
        let records = fake_box.records();
        assert_eq!(records.len(), 1);
        let batch: IngestBatch = serde_json::from_str(&records[0].0).expect("batch");
        assert_eq!(
            batch.ticks.iter().map(|t| t.tick.ts).collect::<Vec<_>>(),
            [200.0, 201.0, 202.0, 203.0, 204.0]
        );
        drop(dir);
    }

    #[test]
    fn mint_produces_an_unpinned_hex_token_and_persists_it() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("pairing.json");
        let registry = TokenRegistry::open(&path);
        let token = registry.mint().expect("mint");
        let exposed = token.expose();
        assert_eq!(exposed.len(), 64);
        assert!(exposed.chars().all(|c| c.is_ascii_hexdigit()));
        let records = registry.records().expect("records");
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].token.expose(), exposed);
        assert_eq!(records[0].node, None);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&path)
                .expect("metadata")
                .permissions()
                .mode();
            assert_eq!(mode & 0o777, 0o600);
        }
        let reopened = TokenRegistry::open(&path);
        assert_eq!(reopened.records().expect("records").len(), 1);
    }

    #[test]
    fn first_ingest_pins_the_token_and_mismatches_are_refused() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("pairing.json");
        let registry = TokenRegistry::open(&path);
        let token = registry.mint().expect("mint").expose().to_owned();
        assert_eq!(
            registry.authenticate("nope", "gpu-box").expect("auth"),
            AuthDecision::UnknownToken
        );
        assert_eq!(
            registry.authenticate(&token, "gpu-box").expect("auth"),
            AuthDecision::Pinned
        );
        assert_eq!(
            registry.authenticate(&token, "gpu-box").expect("auth"),
            AuthDecision::Accepted
        );
        assert_eq!(
            registry.records().expect("records")[0].node.as_deref(),
            Some("gpu-box")
        );
        assert_eq!(
            registry.authenticate(&token, "laptop").expect("auth"),
            AuthDecision::Mismatch
        );
        let reopened = TokenRegistry::open(&path);
        assert_eq!(
            reopened.authenticate(&token, "gpu-box").expect("auth"),
            AuthDecision::Accepted
        );
        assert_eq!(
            reopened.authenticate(&token, "laptop").expect("auth"),
            AuthDecision::Mismatch
        );
    }

    #[test]
    fn registry_membership_gates_the_export_route() {
        let dir = tempfile::tempdir().expect("tempdir");
        let registry = TokenRegistry::open(dir.path().join("pairing.json"));
        let token = registry.mint().expect("mint").expose().to_owned();
        assert!(registry.contains(&token).expect("contains"));
        assert!(!registry.contains("nope").expect("contains"));
    }

    #[test]
    fn gap_pull_merges_the_boxes_export_idempotently() {
        let (_dir, store) = test_store("test-node");
        let received = Arc::new(AtomicU64::new(0));
        let server = tiny_http::Server::http("127.0.0.1:0").expect("bind");
        let port = server.server_addr().to_ip().expect("addr").port();
        let body = serde_json::to_string(&ExportPayload {
            batches: vec![IngestBatch {
                node: "gpu-box".to_owned(),
                ticks: vec![
                    IngestTick {
                        engine: "basalt".to_owned(),
                        tick: Tick {
                            ts: 100.0,
                            gpu_util: Some(0.5),
                            ..Tick::default()
                        },
                    },
                    IngestTick {
                        engine: "basalt".to_owned(),
                        tick: Tick {
                            ts: 101.0,
                            gpu_util: Some(0.6),
                            ..Tick::default()
                        },
                    },
                ],
                audit: Vec::new(),
            }],
            audit: vec![AuditRow {
                detail: None,
                ts: 1000.0,
                surface: "agent".to_owned(),
                verb: Some("message".to_owned()),
                node: "gpu-box".to_owned(),
                target: Some("webapp".to_owned()),
                result: "rejected".to_owned(),
            }],
        })
        .expect("payload");
        std::thread::spawn({
            let received = Arc::clone(&received);
            move || {
                for mut request in server.incoming_requests() {
                    received.fetch_add(1, Ordering::Relaxed);
                    let _ = request.respond(tiny_http::Response::from_string(body.clone()));
                }
            }
        });
        let url = format!("http://127.0.0.1:{port}");
        assert_eq!(gap_pull(&store, &url, "tok", 3.0).expect("pull"), 3);
        assert_eq!(gap_pull(&store, &url, "tok", 3.0).expect("re-pull"), 3);
        assert_eq!(received.load(Ordering::Relaxed), 2);
        let exported = store.export_ticks().expect("export");
        assert_eq!(exported.len(), 2);
        assert_eq!(exported[0].0, "gpu-box");
        assert_eq!(exported[0].2.ts, 100.0);
        assert_eq!(exported[0].2.gpu_util, Some(0.5));
        assert_eq!(exported[1].2.ts, 101.0);
        let audit = store.audit_events(10).expect("events");
        assert_eq!(audit.len(), 1, "a replayed row merges to one");
        assert_eq!(audit[0].verb.as_deref(), Some("message"));
        assert_eq!(audit[0].result, "rejected");
    }

    #[test]
    fn agent_audit_rows_ride_the_flush_and_replay_after_an_outage() {
        let (_dir, store) = test_store("test-node");
        let hub = FakeHub::start(30.0);
        let pusher = Pusher::new(
            Arc::clone(&store),
            &hub.url(),
            None,
            30.0,
            3.0,
            Failover::default(),
        );
        let row = |verb: &str| AuditRow {
            detail: None,
            ts: 500.0,
            surface: "agent".to_owned(),
            verb: Some(verb.to_owned()),
            node: "test-node".to_owned(),
            target: Some("fleet".to_owned()),
            result: "rejected".to_owned(),
        };
        store.record_audit(&row("message")).expect("record");
        pusher.flush_once().expect("flush");
        let bodies = hub.bodies();
        assert_eq!(bodies.len(), 1);
        let batch: IngestBatch = serde_json::from_str(&bodies[0]).expect("batch");
        assert!(batch.ticks.is_empty());
        assert_eq!(batch.audit.len(), 1);
        assert_eq!(batch.audit[0].verb.as_deref(), Some("message"));
        pusher.flush_once().expect("flush");
        assert_eq!(hub.bodies().len(), 1, "an empty backlog sends nothing");
        hub.set_alive(false);
        store.record_audit(&row("spawn")).expect("record");
        store
            .record_audit(&AuditRow {
                target: Some("webapp".to_owned()),
                result: "ok".to_owned(),
                detail: Some("scout".to_owned()),
                ..row("subagent")
            })
            .expect("record");
        assert!(pusher.flush_once().is_err());
        hub.set_alive(true);
        pusher.flush_once().expect("flush");
        let bodies = hub.bodies();
        assert_eq!(
            bodies.len(),
            3,
            "the pushed row, the failed attempt, and the replay"
        );
        let batch: IngestBatch = serde_json::from_str(&bodies[2]).expect("batch");
        assert_eq!(
            batch
                .audit
                .iter()
                .map(|r| (r.verb.as_deref(), r.detail.as_deref()))
                .collect::<Vec<_>>(),
            vec![(Some("spawn"), None), (Some("subagent"), Some("scout"))],
            "only the outage rows replayed, detail intact"
        );
    }
}
