//! Hub data path (#83, ADR-0005, spec #57 §Hub): Node-push ingest.
//!
//! Each Node POSTs tick batches to the Hub's ingest listener over the
//! tailnet — outbound-only; a Node opens no inbound port for the data
//! path. The Hub piggybacks the flush-interval directive on ingest
//! responses: 1 Hz while it detects physical presence (in-app signals:
//! the Tauri window focused, or a loopback UI client fetched within
//! [`PRESENCE_WINDOW_S`]), otherwise the configured default; a Node
//! whose Hub is unreachable falls back to the default cadence — a dead
//! Hub cannot declare presence. Batches merge idempotently keyed
//! `(node, engine, ts)` (the store's upsert).
//!
//! Token pinning (token ↔ Node name, first-ingest rejection) is #91's
//! pairing; the wire contract is fixed here: the Node presents
//! `Authorization: Bearer <token>` when configured, the Hub enforces
//! when #91 lands.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::store::{Store, Tick};
use serde::{Deserialize, Serialize};

/// Presence window: a loopback UI fetch counts as presence for this long
/// (ADR-0005: "~a minute").
pub const PRESENCE_WINDOW_S: f64 = 60.0;
/// Flush interval while presence is detected (ADR-0005: 1 Hz).
pub const PRESENT_FLUSH_S: f64 = 1.0;

/// [`PRESENCE_WINDOW_S`] in milliseconds — the two stay in sync by the
/// presence test's 30 s/61 s offsets straddling this window.
const PRESENCE_WINDOW_MS: u64 = 60_000;

/// One ingested tick: its Engine id plus the Tick's columns as a nested
/// object — the Tick's own serde shape, so additive columns arrive with
/// the struct (frozen-and-additive) and missing ones default to NULL.
/// (Nested, not flattened: serde's struct-level `default` does not
/// survive `flatten`.)
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IngestTick {
    /// Engine id the tick belongs to.
    pub engine: String,
    /// The tick's columns.
    pub tick: Tick,
}

/// A Node's pushed batch: every tick names its Engine; the merge key is
/// `(node, engine, ts)`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IngestBatch {
    /// Pushing Node's name.
    pub node: String,
    /// The batch's ticks.
    pub ticks: Vec<IngestTick>,
}

/// Hub physical-presence signals (ADR-0005): the Tauri window focused
/// ([`Presence::set_focused`], fed by gui.rs), or a loopback UI client
/// fetched within [`PRESENCE_WINDOW_S`] ([`Presence::note_loopback_fetch`],
/// fed by server.rs). Drives the flush-interval directive piggybacked on
/// ingest responses.
#[derive(Debug, Default)]
pub struct Presence {
    focused: AtomicBool,
    /// Last loopback UI fetch, unix ms; 0 = never.
    last_loopback_ms: AtomicU64,
}

impl Presence {
    /// Window-focus signal: true while the Tauri window holds focus.
    pub fn set_focused(&self, focused: bool) {
        self.focused.store(focused, Ordering::Relaxed);
    }

    /// Loopback-UI-fetch signal: a non-ingest request arrived from a
    /// loopback peer just now.
    pub fn note_loopback_fetch(&self) {
        self.last_loopback_ms.store(now_ms(), Ordering::Relaxed);
    }

    /// Present when the window is focused, or a loopback UI client
    /// fetched within the presence window. `now_ms` is injectable for
    /// deterministic tests.
    pub fn detected(&self, now_ms: u64) -> bool {
        self.focused.load(Ordering::Relaxed)
            || now_ms.saturating_sub(self.last_loopback_ms.load(Ordering::Relaxed))
                < PRESENCE_WINDOW_MS
    }

    /// [`Presence::detected`] at this instant.
    pub fn is_detected(&self) -> bool {
        self.detected(now_ms())
    }
}

/// Hub-side ingest context shared by the server: presence signals plus
/// the configured default flush interval the ingest responses carry when
/// presence is absent.
#[derive(Debug)]
pub struct HubContext {
    presence: Presence,
    default_flush_s: f64,
}

impl HubContext {
    /// Context for a Hub whose configured default flush interval is
    /// `default_flush_s` (config `flush_interval_s`).
    pub fn new(default_flush_s: f64) -> Self {
        Self {
            presence: Presence::default(),
            default_flush_s,
        }
    }

    /// The presence signals (gui.rs focus, server.rs loopback fetches).
    pub fn presence(&self) -> &Presence {
        &self.presence
    }

    /// The interval directive an ingest response carries now: 1 Hz while
    /// presence is detected, the configured default otherwise.
    pub fn directive_s(&self) -> f64 {
        if self.presence.is_detected() {
            PRESENT_FLUSH_S
        } else {
            self.default_flush_s
        }
    }
}

/// Why a push flush failed.
#[derive(Debug, thiserror::Error)]
pub enum PushError {
    /// The Hub listener could not be reached, or answered with a status
    /// or body the pusher could not use.
    #[error("hub push to {url}: {source}")]
    Request {
        /// Ingest URL attempted.
        url: String,
        /// Underlying failure.
        #[source]
        source: Box<dyn std::error::Error + Send + Sync>,
    },
    /// The batch could not be serialized (`Tick` is serde-shaped;
    /// unreachable in practice).
    #[error("{0}")]
    Serialize(#[from] serde_json::Error),
    /// The local store read failed.
    #[error("{0}")]
    Store(#[from] crate::store::StoreError),
}

/// Node-side push client: POSTs the Node's tick batches to the Hub's
/// ingest listener — outbound-only, it opens no listener (a Node never
/// grows an inbound port for the data path). Inert unless the Node
/// configures `hub_url`.
///
/// Cadence (ADR-0005): the flush interval is the directive the last
/// ingest response carried; a failed flush (Hub unreachable) falls back
/// to the configured default. Watermarks advance only on success, so an
/// outage's backlog rides the next successful flush — replay for free
/// from the local store.
///
/// shortcut: replay is unbounded (the whole local backlog rides the next
/// success); #100's bounded buffer + Storage-box failover caps outage windows.
pub struct Pusher {
    store: Arc<Store>,
    agent: ureq::Agent,
    url: String,
    token: Option<String>,
    default_interval_s: f64,
    interval_s: Mutex<f64>,
    /// Per-Engine watermark: the newest ts pushed successfully. Ticks at
    /// or below it are pushed already.
    watermarks: Mutex<HashMap<String, f64>>,
}

impl Pusher {
    /// Pusher for a Node: `url` is the Hub's base URL (scheme + host +
    /// port), `token` the per-Node ingest token (#91's pairing mints it;
    /// the Node presents it as `Authorization: Bearer`),
    /// `default_interval_s` the outage/fallback cadence (config
    /// `flush_interval_s`), `http_timeout_s` the per-request HTTP
    /// timeout.
    pub fn new(
        store: Arc<Store>,
        url: &str,
        token: Option<String>,
        default_interval_s: f64,
        http_timeout_s: f64,
    ) -> Self {
        let agent: ureq::Agent = ureq::Agent::config_builder()
            .timeout_global(Some(Duration::from_secs_f64(http_timeout_s)))
            .build()
            .into();
        // Watermarks seed at each Engine's newest tick: only ticks
        // recorded after construction push — a joining Node does not
        // flood its history.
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
        Self {
            store,
            agent,
            url: format!("{}/api/ingest", url.trim_end_matches('/')),
            token,
            default_interval_s,
            interval_s: Mutex::new(default_interval_s),
            watermarks: Mutex::new(watermarks),
        }
    }

    /// The cadence the next flush waits: the last directive adopted, or
    /// the default after a failure.
    pub fn interval_s(&self) -> f64 {
        *Self::lock(&self.interval_s)
    }

    /// One flush: POST the unpushed backlog per Engine; on success
    /// advance the watermarks and adopt the response's directive; on
    /// failure keep the watermarks (the backlog replays on the next
    /// success) and fall back to the default interval.
    pub fn flush_once(&self) -> Result<(), PushError> {
        let mut backlog = Vec::new();
        let mut sent_max: HashMap<&str, f64> = HashMap::new();
        {
            let watermarks = Self::lock(&self.watermarks);
            for engine in self.store.engines() {
                let since = watermarks.get(engine).copied().unwrap_or(0.0);
                for tick in self.store.ticks_after(engine, since)? {
                    sent_max.insert(engine.as_str(), tick.ts);
                    backlog.push(IngestTick {
                        engine: engine.clone(),
                        tick,
                    });
                }
            }
        }
        if backlog.is_empty() {
            return Ok(());
        }
        let batch = IngestBatch {
            node: self.store.node_name().to_owned(),
            ticks: backlog,
        };
        let body = serde_json::to_string(&batch)?;
        let mut request = self
            .agent
            .post(&self.url)
            .header("Content-Type", "application/json");
        if let Some(token) = &self.token {
            request = request.header("Authorization", &format!("Bearer {token}"));
        }
        // Non-2xx answers as Err (ureq's default): the outage path.
        let mut response = match request.send(body.as_str()) {
            Ok(response) => response,
            Err(e) => return self.fail(e),
        };
        let text = match response.body_mut().read_to_string() {
            Ok(text) => text,
            Err(e) => return self.fail(e),
        };
        // An unusable 2xx body is a failed flush: the watermarks stay
        // put, the batch replays (the merge is idempotent), and the
        // cadence falls back to the default.
        let directive: serde_json::Value = match serde_json::from_str(&text) {
            Ok(value) => value,
            Err(e) => return self.fail(e),
        };
        if let Some(interval) = directive
            .get("flush_interval_s")
            .and_then(serde_json::Value::as_f64)
            .filter(|i| i.is_finite() && *i > 0.0)
        {
            *Self::lock(&self.interval_s) = interval;
        }
        // Success: watermarks advance to the newest tick pushed per
        // Engine — a prior failure's backlog rode this batch.
        let mut watermarks = Self::lock(&self.watermarks);
        for (engine, ts) in sent_max {
            if let Some(slot) = watermarks.get_mut(engine) {
                *slot = ts;
            }
        }
        Ok(())
    }

    /// Start the push loop: one thread that flushes, then sleeps the
    /// current interval — its stop signal is process ending (the
    /// [`crate::collector::Poller::run`] bracket). Outbound-only: the
    /// pusher opens no listener.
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

    /// Record a failed flush: outage cadence (the default interval — a
    /// dead Hub cannot declare presence) and the error for the caller.
    fn fail(
        &self,
        source: impl Into<Box<dyn std::error::Error + Send + Sync>>,
    ) -> Result<(), PushError> {
        *Self::lock(&self.interval_s) = self.default_interval_s;
        Err(PushError::Request {
            url: self.url.clone(),
            source: source.into(),
        })
    }

    /// Lock a pusher mutex, recovering from a poisoned lock: the guarded
    /// state is plain data (cadence, watermarks) no panic path leaves
    /// inconsistent — a poisoned lock must not take the push loop down.
    fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
        mutex
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// Unix time in ms; a clock before the epoch reads as "never fetched".
fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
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
        // A loopback fetch counts within the window, then goes stale.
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
        let hub = HubContext::new(30.0);
        assert_eq!(hub.directive_s(), 30.0);
        hub.presence().set_focused(true);
        assert_eq!(hub.directive_s(), 1.0);
    }

    /// Loopback fake Hub ingest listener: records every batch body,
    /// answers with a canned directive; `alive == false` answers 503
    /// (the outage path).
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

    fn test_store(node: &str) -> (tempfile::TempDir, Arc<Store>) {
        let dir = tempfile::tempdir().expect("tmp");
        let store =
            Arc::new(Store::open(&dir.path().join("monitor.db"), node, &["basalt"]).expect("open"));
        (dir, store)
    }

    #[test]
    fn flush_pushes_the_backlog_and_adopts_the_directive() {
        let (dir, store) = test_store("test-node");
        // The pre-construction tick seeds the watermark: only ticks
        // recorded after construction are the backlog.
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
        let pusher = Pusher::new(Arc::clone(&store), &hub.url(), None, 30.0, 3.0);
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
        // The directive rode the response and set the cadence.
        assert_eq!(pusher.interval_s(), 0.05);
        // The batch carried the Node name, the Engine, and exactly the
        // post-construction ticks.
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
        // Watermarks advanced: nothing new, so nothing re-sent.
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
        let pusher = Pusher::new(Arc::clone(&store), &hub.url(), None, 7.0, 3.0);
        store
            .record_tick(
                "basalt",
                &Tick {
                    ts: 200.0,
                    ..Tick::default()
                },
            )
            .expect("record");
        // A successful flush first: the 0.05 directive is adopted.
        pusher.flush_once().expect("flush");
        assert_eq!(pusher.interval_s(), 0.05);
        // Outage: the Hub answers 503 — the cadence falls back to the
        // default (not the last directive), the backlog stays unpushed.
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
        // Revival: the outage's backlog replays on the next success and
        // the directive is adopted again.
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
        let pusher = Arc::new(Pusher::new(Arc::clone(&store), &hub.url(), None, 5.0, 3.0));
        // One tick before the loop starts: the first flush is non-empty,
        // so the directive is adopted instead of sleeping the default.
        store
            .record_tick(
                "basalt",
                &Tick {
                    ts: 999.0,
                    ..Tick::default()
                },
            )
            .expect("seed");
        // Ticks keep flowing so every flush has a backlog.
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
        // The 0.02 s directive cadence flushes ~20 times in the window;
        // the 5 s default would flush at most once.
        let count = hub.bodies().len();
        assert!(
            count >= 5,
            "expected the adopted directive cadence, saw {count} flushes"
        );
        drop(dir);
    }
}
