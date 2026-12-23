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
//! Pairing (#91, spec #57 §Hub): the Hub mints a per-Node token (the
//! settings UI and `POST /api/pairing/mint`); the user pastes it into
//! the Node's `hub_token` config; the Node presents it as
//! `Authorization: Bearer <token>` (the wire contract fixed by the
//! pusher); the Hub pins token ↔ Node name on first ingest and refuses
//! mismatches. The registry is one 0600 file in the Hub secrets store
//! (ADR-0007) and rides the `/api/snapshot` `pairing` payload — the
//! box sync data path (#93's push consumes it).

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::config;
use crate::secrets::{self, Secret, SecretError};
use crate::store::{AuditRow, Store, Tick};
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
/// `(node, engine, ts)`. The `audit` field is additive (#103): agent
/// audit rows ride the same batch — older peers ignore the unknown
/// field, newer ones default it empty.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IngestBatch {
    /// Pushing Node's name.
    pub node: String,
    /// The batch's ticks.
    pub ticks: Vec<IngestTick>,
    /// Unpushed `surface=agent` audit rows (#103): the Node spools them
    /// locally and the flush carries them; the Hub merges with the
    /// six-column dedup, so a replayed batch never duplicates.
    #[serde(default)]
    pub audit: Vec<AuditRow>,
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

/// Hub-side ingest context shared by the server: presence signals, the
/// configured default flush interval the ingest responses carry when
/// presence is absent, and the pairing registry (#91).
#[derive(Debug)]
pub struct HubContext {
    presence: Presence,
    default_flush_s: f64,
    registry: TokenRegistry,
}

impl HubContext {
    /// Context for a Hub whose configured default flush interval is
    /// `default_flush_s` (config `flush_interval_s`) and whose pairing
    /// registry is `registry`.
    pub fn new(default_flush_s: f64, registry: TokenRegistry) -> Self {
        Self {
            presence: Presence::default(),
            default_flush_s,
            registry,
        }
    }

    /// The presence signals (gui.rs focus, server.rs loopback fetches).
    pub fn presence(&self) -> &Presence {
        &self.presence
    }

    /// The pairing registry: token mint + first-ingest pin decisions
    /// (#91), shared by the ingest route, the mint route, and the
    /// snapshot payload.
    pub fn registry(&self) -> &TokenRegistry {
        &self.registry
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

/// Registry file name under the Hub secrets dir (`hub/pairing.json`).
pub(crate) const REGISTRY_FILE: &str = "pairing.json";

/// One pairing registry record: a minted ingest token and its Node
/// pin — `None` until the first ingest pins it (#91).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PairingRecord {
    /// The minted token: redacted `Debug`, [`Secret::expose`] is the
    /// only plaintext path (ADR-0007 leak prevention).
    pub token: Secret,
    /// The Node name pinned on first ingest, `None` while unpinned.
    pub node: Option<String>,
}

/// What the registry decided about an ingest's bearer token + Node
/// name (#91).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AuthDecision {
    /// The token is pinned to this exact Node name.
    Accepted,
    /// First ingest for this token: just pinned to the Node name.
    Pinned,
    /// The token was never minted (or no longer exists).
    UnknownToken,
    /// The token is pinned to a different Node name.
    Mismatch,
}

/// Hub-side pairing registry (#91, spec #57 §Hub): minted per-Node
/// ingest tokens and their first-ingest pins, persisted as one 0600
/// JSON file in the Hub secrets store (ADR-0007).
///
/// Stateless between operations — every op reads the file, decides,
/// and writes back under the lock — so a restart picks pins up with
/// no cache to invalidate, and concurrent server threads serialize.
///
/// No platform config dir means no registry: minting refuses, ingest
/// fails closed (a token nothing can verify), and the snapshot's
/// `pairing` payload reads empty.
#[derive(Debug)]
pub struct TokenRegistry {
    /// `None` when the platform provides no config dir.
    path: Option<PathBuf>,
    lock: Mutex<()>,
}

impl TokenRegistry {
    /// Registry under the platform config dir's Hub secrets store.
    pub fn open_default() -> Self {
        Self {
            path: Self::default_path(),
            lock: Mutex::new(()),
        }
    }

    /// The receive-directory registry (#100): the file the Hub's
    /// snapshot sync lands in the box's receive directory (#93), which
    /// the box validates failover pushes against.
    pub fn open_receive(dir: &Path) -> Self {
        Self::open(dir.join(REGISTRY_FILE))
    }

    /// Path of the registry file under the platform config dir — the
    /// snapshot push (#93) syncs it to the Storage box at snapshot time
    /// (spec #57 §Hub pairing); `None` when the platform provides no
    /// config dir.
    pub fn default_path() -> Option<PathBuf> {
        config::secrets_dir().map(|dir| dir.join("hub").join(REGISTRY_FILE))
    }

    /// Registry at `path` — the file is created on first write
    /// (tests; the production path comes from [`TokenRegistry::open_default`]).
    pub fn open(path: impl Into<PathBuf>) -> Self {
        Self {
            path: Some(path.into()),
            lock: Mutex::new(()),
        }
    }

    /// Mint a fresh per-Node token: 32 random bytes, hex (64 chars),
    /// unpinned until its first ingest. The return value is the token's
    /// only exposure — the user pastes it into the Node's `hub_token`
    /// config (spec #57 §Hub pairing).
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

    /// Decide an ingest's bearer token against the registry: an unknown
    /// token is refused; the first ingest for a minted token pins it to
    /// the Node name; a later ingest under a different name is a
    /// mismatch (spec #57: "rejects mismatches").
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

    /// Whether the registry holds this token — the export route's gate
    /// (#100): membership, not a pin decision (export is not Node-bound).
    pub fn contains(&self, token: &str) -> Result<bool, SecretError> {
        let _guard = Self::lock(&self.lock);
        Ok(Self::read(&self.path)?
            .iter()
            .any(|r| r.token.expose() == token))
    }

    /// Every record in insertion order — the snapshot's `pairing`
    /// payload (the box sync data path, #93) and the settings listing.
    /// A registry with no path reads empty; a refused read is an error
    /// (the snapshot must not silently drop pins).
    pub fn records(&self) -> Result<Vec<PairingRecord>, SecretError> {
        let _guard = Self::lock(&self.lock);
        Self::read(&self.path)
    }

    /// Read the registry file; absent file = empty.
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

    /// Write the registry file (0600, ADR-0007); a registry with no
    /// path refuses — the platform provides no config dir.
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

    /// Lock the registry mutex, recovering from a poisoned lock: every
    /// op re-reads the file under the lock, so a panic mid-op cannot
    /// leave stale in-memory state — a poisoned lock must not take the
    /// server down.
    fn lock(lock: &Mutex<()>) -> MutexGuard<'_, ()> {
        lock.lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// The registry file's record shape: the token as plaintext (the file
/// itself is 0600, ADR-0007) plus the Node pin.
#[derive(Debug, Serialize, Deserialize)]
struct FileRecord {
    token: String,
    #[serde(default)]
    node: Option<String>,
}

/// A fresh random token: 32 bytes, hex (64 chars) — the pairing mint's
/// tokens (#91) and the dashboard Basic password (#92).
///
/// shortcut: non-Unix platforms (and an unreadable /dev/urandom) fall
/// back to a sha2 mix of clock + pid + counter + stack address — not a
/// CSPRNG; an attacker who knows the mint instant could brute-force
/// online (spec #57 has no rate limits). Upgrade when declaring a
/// CSPRNG dependency (e.g. getrandom) is acceptable.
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

/// Lowercase hex of `bytes`.
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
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

/// Node-side failover knobs (#100, ADR-0005): the Storage box a Node
/// failover-pushes to past an outage threshold, the threshold itself,
/// and the bound on the blip replay buffer. Built from config at the
/// wiring (`storage_box.url`, `failover_after_s`, `failover_buffer_ticks`);
/// inert unless `url` is set — blips then stay absorbed by the bounded
/// buffer + replay alone.
#[derive(Debug, Clone)]
pub struct Failover {
    /// The box's ingest base URL: the failover push POSTs the batch
    /// there with the Node's pairing token — the box validates it
    /// against the registry synced at snapshot time (#93).
    pub url: Option<String>,
    /// How long the Hub must stay unreachable before flushes fail over
    /// to the box (config `failover_after_s`).
    pub after_s: f64,
    /// Bound on the Hub replay backlog per Engine (config
    /// `failover_buffer_ticks`): the newest ticks ride a flush; a
    /// longer blip's overflow drops from the replay — the local store
    /// keeps every tick.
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

/// One flush's unpushed backlog (#103 adds the agent audit rows): the
/// ticks with their per-Engine watermark targets, and the
/// `surface=agent` rows with theirs.
struct Backlog<'a> {
    /// Unpushed ticks, in store order.
    ticks: Vec<IngestTick>,
    /// Newest tick ts per Engine — the watermark target on success.
    sent_max: HashMap<&'a str, f64>,
    /// Unpushed agent audit rows, in row-id order.
    audit: Vec<AuditRow>,
    /// Newest agent audit row id collected — the watermark target on
    /// success (the current watermark when no rows rode).
    audit_max: i64,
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
/// from the local store. Agent audit rows (#103) ride the same
/// machinery: a row-id watermark per Node spools them locally until a
/// flush lands.
///
/// Failover (#100, ADR-0005): short blips stay absorbed by the bounded
/// replay buffer — only the newest `buffer_ticks` per Engine ride a
/// flush. Past `failover_after_s` of unreachable Hub with a box
/// configured, the full backlog failover-pushes to the box (the
/// durable sink); the revived Hub gap-pulls the window from it.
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
    /// Agent audit watermark (#103): the largest `surface=agent` row id
    /// pushed successfully. Seeded at the store's newest agent row at
    /// construction — a joining Node does not push its history.
    audit_watermark: Mutex<i64>,
    /// Failover knobs (#100): the box target, the outage threshold, and
    /// the replay buffer bound.
    failover: Failover,
    /// Outage start (clock ms): set on the first failed flush, cleared
    /// on the first success — the failover threshold measures from it.
    outage_since_ms: Mutex<Option<u64>>,
    /// Clock seam: the outage bookkeeping's time source, injected in
    /// tests (the `Presence::detected` injectability precedent).
    now: Box<dyn Fn() -> u64 + Send + Sync>,
}

impl Pusher {
    /// Pusher for a Node: `url` is the Hub's base URL (scheme + host +
    /// port), `token` the per-Node ingest token (#91's pairing mints it;
    /// the Node presents it as `Authorization: Bearer`),
    /// `default_interval_s` the outage/fallback cadence (config
    /// `flush_interval_s`), `http_timeout_s` the per-request HTTP
    /// timeout.
    /// `failover` the #100 knobs (box target, outage threshold, replay
    /// buffer bound) — inert unless `failover.url` is set.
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
        // The audit watermark seeds at the store's newest agent row
        // (#103): only rows recorded after construction push. A failed
        // seed read falls back to 0 — the Hub's dedup makes a re-push of
        // existing rows harmless.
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

    /// The cadence the next flush waits: the last directive adopted, or
    /// the default after a failure.
    pub fn interval_s(&self) -> f64 {
        *Self::lock(&self.interval_s)
    }

    /// One flush: POST the unpushed backlog per Engine; on success
    /// advance the watermarks and adopt the response's directive; on
    /// failure keep the watermarks (the backlog replays on the next
    /// success) and fall back to the default interval.
    ///
    /// Failover (#100, ADR-0005): the Hub replay rides only the newest
    /// `buffer_ticks` per Engine — a long blip's overflow drops from the
    /// replay (the local store keeps every tick). Past
    /// `failover_after_s` of unreachable Hub with a box configured, the
    /// full backlog also rides the box's ingest route: a success there
    /// advances the watermarks too — the data is durable on the box and
    /// the Hub gap-pulls the window on revival.
    ///
    /// Agent audit rows (#103) ride the same batch: unbounded on the Hub
    /// replay (rows are low-volume and the durable record) and whole on
    /// a failover push.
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
        // An unusable 2xx body is a failed flush: the watermarks stay
        // put, the batch replays (the merge is idempotent), and the
        // cadence falls back to the default.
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
        // Success: watermarks advance to the newest tick pushed per
        // Engine and the newest agent audit row id — a prior failure's
        // backlog rode this batch — and the outage ends.
        self.advance_watermarks(backlog.sent_max);
        self.advance_audit_watermark(backlog.audit_max);
        *Self::lock(&self.outage_since_ms) = None;
        Ok(())
    }

    /// The unpushed backlog: ticks per Engine plus the newest tick ts
    /// per Engine (the watermark target on success), and the unpushed
    /// `surface=agent` audit rows (#103) plus their watermark target.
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

    /// POST one batch to an ingest route; `Ok` carries the response
    /// body text — the caller reads the directive (the box's answer is
    /// never adopted as a cadence: the box is not the Hub).
    fn post_ingest(&self, url: &str, batch: &IngestBatch) -> Result<String, PushError> {
        let body = serde_json::to_string(batch)?;
        let mut request = self
            .agent
            .post(url)
            .header("Content-Type", "application/json");
        if let Some(token) = &self.token {
            request = request.header("Authorization", &format!("Bearer {token}"));
        }
        // Non-2xx answers as Err (ureq's default): the outage path.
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

    /// The Hub is unreachable: outage cadence (the default interval —
    /// a dead Hub cannot declare presence) and outage bookkeeping, then
    /// — past `failover_after_s` with a box configured — the full
    /// backlog rides the Storage box. The Hub's error is the returned
    /// verdict either way; a successful failover push advances the
    /// watermarks (the box is the durable sink) and reads as success —
    /// the Hub gap-pulls the window on revival (#100). Agent audit rows
    /// (#103) ride the failover batch whole.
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

    /// Failover due: the outage has lasted `failover_after_s` since its
    /// first failed flush.
    fn failover_due(&self) -> bool {
        let Some(started) = *Self::lock(&self.outage_since_ms) else {
            return false;
        };
        let threshold_ms = (self.failover.after_s * 1000.0).round() as u64;
        (self.now)().saturating_sub(started) >= threshold_ms
    }

    /// Success: watermarks advance to the newest tick pushed per
    /// Engine — a prior failure's backlog rode this batch.
    fn advance_watermarks(&self, sent_max: HashMap<&str, f64>) {
        let mut watermarks = Self::lock(&self.watermarks);
        for (engine, ts) in sent_max {
            if let Some(slot) = watermarks.get_mut(engine) {
                *slot = ts;
            }
        }
    }

    /// Success: the agent audit watermark advances to the newest row id
    /// pushed (#103) — a prior failure's rows rode this batch.
    fn advance_audit_watermark(&self, rowid: i64) {
        let mut watermark = Self::lock(&self.audit_watermark);
        if rowid > *watermark {
            *watermark = rowid;
        }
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

    /// Lock a pusher mutex, recovering from a poisoned lock: the guarded
    /// state is plain data (cadence, watermarks) no panic path leaves
    /// inconsistent — a poisoned lock must not take the push loop down.
    fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
        mutex
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// Bound the replay backlog: keep each Engine's newest `buffer_ticks`
/// ticks. The backlog arrives oldest-first per Engine in contiguous
/// runs (one `ticks_after` read per Engine), so each run's tail rides.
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

/// Unix time in ms; a clock before the epoch reads as "never fetched".
fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

/// Why a gap-pull failed. Messages carry the export URL — never the
/// bearer token.
#[derive(Debug, thiserror::Error)]
pub enum GapPullError {
    /// The box's export route could not be reached, or answered with a
    /// status the puller could not use.
    #[error("box export from {url}: {source}")]
    Request {
        /// Export URL attempted.
        url: String,
        /// Underlying failure.
        #[source]
        source: Box<dyn std::error::Error + Send + Sync>,
    },
    /// The export payload could not be deserialized.
    #[error("box export payload: {0}")]
    Payload(#[from] serde_json::Error),
    /// The merge into the local store failed.
    #[error("{0}")]
    Store(#[from] crate::store::StoreError),
}

/// The box's export payload (#100): the outage window as ingest
/// batches — the shape ingest accepts, so the merge path (and its
/// idempotence by `(node, engine, ts)`) is shared. Agent audit rows
/// (#103) ride top-level: they carry no Engine, and the merge dedups
/// by the row's six columns.
#[derive(Debug, Serialize, Deserialize)]
pub struct ExportPayload {
    /// The exported batches, one per (Node, Engine).
    pub batches: Vec<IngestBatch>,
    /// The box's foreign-Node `surface=agent` audit rows (#103).
    #[serde(default)]
    pub audit: Vec<AuditRow>,
}

/// Hub-side gap-pull (#100, ADR-0005): after a Hub revival or
/// replacement, pull the outage window from the Storage box's export
/// route and merge it — the box's foreign-Node rows upsert on
/// `(node, engine, ts)`, so replaying a window is idempotent. The pull
/// presents `token` as `Authorization: Bearer`; the box validates it
/// against the registry synced at snapshot time (#93).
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
    // Agent audit rows (#103): the six-column dedup makes a re-pull
    // idempotent like the tick upsert; the count reports what rode,
    // matching the tick path.
    store.ingest_audit(&payload.audit)?;
    merged += payload.audit.len();
    Ok(merged)
}

/// Startup gap-pull (#100): one shot in a thread — a box unreachable at
/// boot must not delay the dashboard; the gap waits for the next start
/// (docs/future-work.md). The pull presents the registry's first
/// token: the box validates it against the registry synced at snapshot
/// time. A registry with no token cannot authenticate — warn, skip.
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
        let dir = tempfile::tempdir().expect("tempdir");
        let registry = TokenRegistry::open(dir.path().join("pairing.json"));
        let hub = HubContext::new(30.0, registry);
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

    /// Fake Storage box ingest endpoint (#100 tests): records every
    /// batch body plus its `Authorization` header; answers 200 with a
    /// directive that must never be adopted (the box is not the Hub).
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

    /// Attach a controllable clock to a pusher — the failover tests
    /// drive the outage bookkeeping deterministically.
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
        let pusher = Arc::new(Pusher::new(
            Arc::clone(&store),
            &hub.url(),
            None,
            5.0,
            3.0,
            Failover::default(),
        ));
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

    // ---- #100 failover: bounded blips, threshold push ----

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
        // A successful flush pushes the pre-outage tick.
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
        // Outage at t+10 s: a blip — below the 60 s threshold.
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
        // Still a blip at t+30 s: the backlog keeps buffering.
        clock.store(1_030_000, Ordering::Relaxed);
        assert!(pusher.flush_once().is_err());
        assert!(fake_box.records().is_empty());
        // Revival at t+45 s: the backlog replays to the Hub.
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
        // The box never saw the blip's backlog.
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
        // Outage starts at t=0: the first failure is still a blip.
        hub.set_alive(false);
        assert!(pusher.flush_once().is_err());
        assert!(fake_box.records().is_empty());
        // t+61 s: past the 60 s threshold — the full backlog rides the
        // box with the Node's pairing token.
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
        // The box's directive is never adopted: the cadence stays the
        // outage default.
        assert_eq!(pusher.interval_s(), 7.0);
        // The watermarks advanced: the next flush is empty, no re-push.
        assert!(pusher.flush_once().is_ok());
        assert_eq!(fake_box.records().len(), 1);
        // Revival: the Node is back to Hub-push steady state.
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
        // The box saw only the failover window's batch.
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
        // The outage absorbs five ticks; the bound keeps the newest two.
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
        // Both the failed and the replaying flush carried the bound
        // tail — the dropped ticks never ride.
        assert_eq!(bodies.len(), 2);
        for body in &bodies {
            let batch: IngestBatch = serde_json::from_str(body).expect("batch");
            assert_eq!(
                batch.ticks.iter().map(|t| t.tick.ts).collect::<Vec<_>>(),
                [203.0, 204.0]
            );
        }
        // The watermark jumped past the dropped ticks: nothing re-sent.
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
        // A zero threshold fails over on the first failure; the bound
        // stays tight — but the box is the durable sink, so the full
        // backlog rides the failover push, not just the bound tail.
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

    // ---- #91 pairing: the token registry ----

    #[test]
    fn mint_produces_an_unpinned_hex_token_and_persists_it() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("pairing.json");
        let registry = TokenRegistry::open(&path);
        let token = registry.mint().expect("mint");
        let exposed = token.expose();
        assert_eq!(exposed.len(), 64);
        assert!(exposed.chars().all(|c| c.is_ascii_hexdigit()));
        // Unpinned until the first ingest pins it.
        let records = registry.records().expect("records");
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].token.expose(), exposed);
        assert_eq!(records[0].node, None);
        // The store file is 0600 (ADR-0007).
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&path)
                .expect("metadata")
                .permissions()
                .mode();
            assert_eq!(mode & 0o777, 0o600);
        }
        // A fresh registry over the same file sees the token.
        let reopened = TokenRegistry::open(&path);
        assert_eq!(reopened.records().expect("records").len(), 1);
    }

    #[test]
    fn first_ingest_pins_the_token_and_mismatches_are_refused() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("pairing.json");
        let registry = TokenRegistry::open(&path);
        let token = registry.mint().expect("mint").expose().to_owned();
        // A token that was never minted: refused.
        assert_eq!(
            registry.authenticate("nope", "gpu-box").expect("auth"),
            AuthDecision::UnknownToken
        );
        // First ingest with the minted token pins token ↔ Node name.
        assert_eq!(
            registry.authenticate(&token, "gpu-box").expect("auth"),
            AuthDecision::Pinned
        );
        // The same Node again: accepted; the record carries the pin.
        assert_eq!(
            registry.authenticate(&token, "gpu-box").expect("auth"),
            AuthDecision::Accepted
        );
        assert_eq!(
            registry.records().expect("records")[0].node.as_deref(),
            Some("gpu-box")
        );
        // A different Node claiming the pinned token: mismatch.
        assert_eq!(
            registry.authenticate(&token, "laptop").expect("auth"),
            AuthDecision::Mismatch
        );
        // The pin survives a restart: the file-backed registry decides
        // the same ways.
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
        // Membership, not a pin decision (#100): an unpinned minted
        // token still gates the export route; an unknown one does not.
        assert!(registry.contains(&token).expect("contains"));
        assert!(!registry.contains("nope").expect("contains"));
    }

    #[test]
    fn gap_pull_merges_the_boxes_export_idempotently() {
        let (_dir, store) = test_store("test-node");
        // Fake box export endpoint: serves one batch (two ticks, one
        // Engine) to any bearer — the shape the real route serves.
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
        // First pull merges the window.
        assert_eq!(gap_pull(&store, &url, "tok", 3.0).expect("pull"), 3);
        // Replay of the same window: rows replace in place, never
        // duplicate — the composite PK's idempotent merge (#100).
        assert_eq!(gap_pull(&store, &url, "tok", 3.0).expect("re-pull"), 3);
        assert_eq!(received.load(Ordering::Relaxed), 2);
        let exported = store.export_ticks().expect("export");
        assert_eq!(exported.len(), 2);
        assert_eq!(exported[0].0, "gpu-box");
        assert_eq!(exported[0].2.ts, 100.0);
        assert_eq!(exported[0].2.gpu_util, Some(0.5));
        assert_eq!(exported[1].2.ts, 101.0);
        // The audit row rode too — and deduped on the re-pull.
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
        // An audit-only batch rides the flush (#103): ticks empty,
        // rows carried, watermark advanced.
        store.record_audit(&row("message")).expect("record");
        pusher.flush_once().expect("flush");
        let bodies = hub.bodies();
        assert_eq!(bodies.len(), 1);
        let batch: IngestBatch = serde_json::from_str(&bodies[0]).expect("batch");
        assert!(batch.ticks.is_empty());
        assert_eq!(batch.audit.len(), 1);
        assert_eq!(batch.audit[0].verb.as_deref(), Some("message"));
        // Nothing new since: nothing re-sent (the watermark holds).
        pusher.flush_once().expect("flush");
        assert_eq!(hub.bodies().len(), 1, "an empty backlog sends nothing");
        // Outage: the rows spool — the watermark does not advance.
        hub.set_alive(false);
        store.record_audit(&row("spawn")).expect("record");
        // #108: a subagent event row spools with its detail — the
        // drill-down's data survives the outage.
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
        // Recovery: the spooled rows replay; the pushed ones do not.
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
