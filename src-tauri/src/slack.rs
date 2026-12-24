//! Slack transport: HTTPS polling inbound + `chat.postMessage` outbound
//! (ticket #73, umbrella #57 Family 7; ADR-0009).
//!
//! One Slack app, one shared bot token provisioned into each Node's 0600
//! store ([`crate::secrets::NodeSecrets`], ADR-0007 pattern — never argv,
//! logs, or config.toml). Inbound polls `conversations.history` per
//! managed channel and `conversations.replies` per recorded question
//! thread on an adaptive ~2–3 s cadence, honoring `Retry-After` on 429.
//! Outbound is plain `chat.postMessage` — no Block Kit buttons (dead
//! under polling, #53) and no WebSocket (Socket Mode rejected, #53 /
//! ADR-0009): ureq only.
//!
//! Channels: every declared repo gets `#repo-<name>`; `#alerts`, `#logs`,
//! and `#fleet` are provisioned alongside. [`SlackTransport`] implements
//! [`RecoverySink`]: crash-recovery question re-posts land in their repo
//! thread and the re-covered note in `#alerts` (#65's criterion-4 seam).

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Value, json};

use crate::audit::record_agent;
use crate::bridge::{RecoverySink, RepostedQuestion, lock, re_covered_note, sleep_chunked};
use crate::secrets::Secret;
use crate::store::Store;

/// The `#alerts` sink channel (push — user-side channel setting).
pub const CHANNEL_ALERTS: &str = "alerts";
/// The `#logs` sink channel (muted; raw tool_call/token/subagent dumps).
pub const CHANNEL_LOGS: &str = "logs";
/// The `#fleet` control bus.
pub const CHANNEL_FLEET: &str = "fleet";

/// The reserved marker glyph: every Bridge-originated post is prefixed
/// with it (spec #57 structural stamping; ADR-0009 — system commands
/// always distinguishable from agent prose).
pub const BRIDGE_MARKER: &str = "◆ ";

/// Stamp a Bridge-originated post with the reserved marker glyph.
pub fn stamp_bridge(text: &str) -> String {
    format!("{BRIDGE_MARKER}{text}")
}

/// Stamp an agent-originated post with its repo prefix — attribution at
/// wiring time in the Slack-tool wrapper (ADR-0009: cannot be talked out
/// of). The bracketed prefix can never collide with [`BRIDGE_MARKER`].
pub fn stamp_agent(repo: &str, text: &str) -> String {
    format!("[{repo}] {text}")
}

/// The Slack channel a repo's chat lives in: `#repo-<name>`, sanitized to
/// Slack's channel-name alphabet (lowercase; anything outside
/// `[a-z0-9-_]` becomes `-`).
pub fn repo_channel(repo: &str) -> String {
    let mut out = String::with_capacity(repo.len() + "repo-".len());
    out.push_str("repo-");
    for c in repo.chars().flat_map(char::to_lowercase) {
        out.push(if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
            c
        } else {
            '-'
        });
    }
    out
}

/// Transport failure: HTTP, Web API refusal, rate limit, or an
/// unprovisioned channel.
#[derive(Debug, thiserror::Error)]
pub enum SlackError {
    /// Transport-level failure (connection, timeout, protocol).
    #[error("slack transport: {0}")]
    Http(#[from] ureq::Error),
    /// A non-200, non-429 status the Web API refused with.
    #[error("slack {method}: http {status}")]
    Status {
        /// Web API method that failed.
        method: String,
        /// HTTP status code.
        status: u16,
    },
    /// `ok: false` from the Web API.
    #[error("slack {method} refused: {error}")]
    Api {
        /// Web API method that refused.
        method: String,
        /// The API's `error` string.
        error: String,
    },
    /// 429 rate limit; [`SlackError::Throttled::retry_after`] is the
    /// `Retry-After` header when present.
    #[error("slack {method} throttled (retry after {retry_after:?})")]
    Throttled {
        /// Web API method that was throttled.
        method: String,
        /// `Retry-After` seconds, when the header said so.
        retry_after: Option<Duration>,
    },
    /// The channel was never provisioned or listed.
    #[error("unknown slack channel {0:?}")]
    UnknownChannel(String),
    /// A response that was not JSON.
    #[error("slack response not JSON: {0}")]
    Json(#[from] serde_json::Error),
    /// The poll thread could not spawn.
    #[error("slack poll thread: {0}")]
    Io(#[from] std::io::Error),
}

/// The reply-auth pin (#103, spec #57 Family 7 §Safety & auth): the one
/// Slack user id + team_id whose inbound messages and reactions the
/// Bridge accepts. Host-side config (Node `config.toml`), not a secret —
/// the bot token stays in the 0600 store (ADR-0007).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ReplyPin {
    /// `agent.slack_user_id` — the pinned user; unset rejects every
    /// inbound (fail-closed).
    pub user_id: Option<String>,
    /// `agent.slack_team_id` — the pinned team; unset leaves the team
    /// dimension unconstrained.
    pub team_id: Option<String>,
}

impl ReplyPin {
    /// Whether an inbound sender passes the pin. Fail-closed: an unset
    /// user pin accepts nothing. The team dimension constrains only
    /// when both the pin and the inbound name a team — history payloads
    /// do not always carry one, and a reaction carries none.
    pub fn allows(&self, user: Option<&str>, team: Option<&str>) -> bool {
        match self.user_id.as_deref() {
            Some(pin) if user == Some(pin) => {}
            _ => return false,
        }
        match (self.team_id.as_deref(), team) {
            (Some(pin), Some(team)) => team == pin,
            _ => true,
        }
    }
}

/// What the transport needs: the declared repo names (each gets a
/// `#repo-<name>` channel), the Web API base URL (tests point it at a
/// loopback fake), the reply-auth pin (#103), and the polling/throttle
/// timings.
#[derive(Debug, Clone)]
pub struct SlackConfig {
    /// Web API base URL, no trailing slash.
    pub base_url: String,
    /// Declared repo names; each is provisioned as `#repo-<name>`.
    pub repos: Vec<String>,
    /// The reply-auth pin every inbound message and reaction is
    /// checked against (#103).
    pub pin: ReplyPin,
    /// Cadence after a round that saw new messages (the ~2 s end).
    pub poll_min: Duration,
    /// Cadence after a quiet round (the ~3 s end).
    pub poll_max: Duration,
    /// Wait when a 429 carries no `Retry-After`.
    pub throttle_default: Duration,
    /// Ceiling on any throttle wait.
    pub throttle_cap: Duration,
}

impl SlackConfig {
    /// Production Slack Web API base.
    pub const DEFAULT_BASE_URL: &'static str = "https://slack.com/api";
    /// Production inbound cadence floor: ~2 s adaptive (spec #57).
    pub const DEFAULT_POLL_MIN: Duration = Duration::from_secs(2);
    /// Production inbound cadence ceiling: ~3 s adaptive (spec #57).
    pub const DEFAULT_POLL_MAX: Duration = Duration::from_secs(3);
    /// Production throttle wait when `Retry-After` is absent.
    pub const DEFAULT_THROTTLE_DEFAULT: Duration = Duration::from_secs(5);
    /// Production throttle-wait ceiling.
    pub const DEFAULT_THROTTLE_CAP: Duration = Duration::from_secs(60);

    /// Production config for the declared repos and the reply-auth
    /// pin: the real API base, the ~2–3 s adaptive band, 5 s/60 s
    /// throttle bounds.
    pub fn production(repos: Vec<String>, pin: ReplyPin) -> Self {
        Self {
            base_url: Self::DEFAULT_BASE_URL.to_owned(),
            repos,
            pin,
            poll_min: Self::DEFAULT_POLL_MIN,
            poll_max: Self::DEFAULT_POLL_MAX,
            throttle_default: Self::DEFAULT_THROTTLE_DEFAULT,
            throttle_cap: Self::DEFAULT_THROTTLE_CAP,
        }
    }
}

/// Adaptive cadence: fast while messages keep arriving, slow when quiet —
/// both ends of the ~2–3 s band.
pub fn poll_interval(active: bool, cfg: &SlackConfig) -> Duration {
    if active { cfg.poll_min } else { cfg.poll_max }
}

/// 429 backoff: honor `Retry-After`, else [`SlackConfig::throttle_default`],
/// never past [`SlackConfig::throttle_cap`].
pub fn throttle_wait(retry_after: Option<Duration>, cfg: &SlackConfig) -> Duration {
    retry_after
        .unwrap_or(cfg.throttle_default)
        .min(cfg.throttle_cap)
}

/// One Slack Web API caller: ureq POST JSON with the bot token as Bearer.
/// The token never appears in errors or logs ([`Secret`] is redacted).
pub struct SlackClient {
    agent: ureq::Agent,
    base_url: String,
    token: Secret,
}

impl SlackClient {
    /// Build against `base_url` with the bot token.
    pub fn new(base_url: &str, token: Secret) -> Self {
        let agent: ureq::Agent = ureq::Agent::config_builder()
            .timeout_global(Some(Duration::from_secs(10)))
            // 429s must reach the loop as a response, not an error, so the
            // Retry-After header survives.
            .http_status_as_error(false)
            .build()
            .into();
        Self {
            agent,
            base_url: base_url.trim_end_matches('/').to_owned(),
            token,
        }
    }

    /// One Web API call (`method` without the base). `ok: false` bodies
    /// become [`SlackError::Api`]; 429s become [`SlackError::Throttled`]
    /// carrying `Retry-After`.
    pub fn call(&self, method: &str, params: &Value) -> Result<Value, SlackError> {
        let url = format!("{}/{}", self.base_url, method);
        let auth = format!("Bearer {}", self.token.expose());
        let body = serde_json::to_string(params)?;
        let mut response = self
            .agent
            .post(&url)
            .header("Authorization", &auth)
            .header("Content-Type", "application/json")
            .send(body)?;
        let status = response.status().as_u16();
        if status == 429 {
            let retry_after = response
                .headers()
                .get("Retry-After")
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.trim().parse::<u64>().ok())
                .map(Duration::from_secs);
            return Err(SlackError::Throttled {
                method: method.to_owned(),
                retry_after,
            });
        }
        if status != 200 {
            return Err(SlackError::Status {
                method: method.to_owned(),
                status,
            });
        }
        let text = response.body_mut().read_to_string()?;
        let body: Value = serde_json::from_str(&text)?;
        if body.get("ok").and_then(Value::as_bool) != Some(true) {
            return Err(SlackError::Api {
                method: method.to_owned(),
                error: body
                    .get("error")
                    .and_then(Value::as_str)
                    .unwrap_or("unknown")
                    .to_owned(),
            });
        }
        Ok(body)
    }
}

/// Provision the managed channels: list what exists, create what's
/// missing (`#repo-<name>` per declared repo, then the fixed sinks). A
/// single failed create is logged and skipped — one bad channel must not
/// take the whole transport down.
fn provision(
    client: &SlackClient,
    repos: &[String],
) -> Result<BTreeMap<String, String>, SlackError> {
    let listed = client.call(
        "conversations.list",
        &json!({ "types": "public_channel", "limit": 1000 }),
    )?;
    let mut map = BTreeMap::new();
    if let Some(channels) = listed.get("channels").and_then(Value::as_array) {
        for channel in channels {
            if let (Some(name), Some(id)) = (
                channel.get("name").and_then(Value::as_str),
                channel.get("id").and_then(Value::as_str),
            ) {
                map.insert(name.to_owned(), id.to_owned());
            }
        }
    }
    let mut required: Vec<String> = repos.iter().map(|r| repo_channel(r)).collect();
    required.extend(
        [CHANNEL_ALERTS, CHANNEL_LOGS, CHANNEL_FLEET]
            .iter()
            .map(|s| (*s).to_owned()),
    );
    for name in required {
        if map.contains_key(&name) {
            continue;
        }
        match client.call("conversations.create", &json!({ "name": name })) {
            Ok(body) => {
                if let Some(id) = body.pointer("/channel/id").and_then(Value::as_str) {
                    map.insert(name, id.to_owned());
                }
            }
            Err(e) => tracing::warn!(
                channel = %name,
                error = %e,
                "slack: channel provisioning failed; skipped"
            ),
        }
    }
    Ok(map)
}

/// The greatest `ts` in a response's `messages` array (numeric compare on
/// the seconds/fraction split — Slack ts strings are not same-width).
fn newest_ts(body: &Value) -> Option<String> {
    fn key(ts: &str) -> (u64, u64) {
        let (secs, frac) = ts.split_once('.').unwrap_or((ts, "0"));
        (secs.parse().unwrap_or(0), frac.parse().unwrap_or(0))
    }
    body.get("messages")
        .and_then(Value::as_array)?
        .iter()
        .filter_map(|m| m.get("ts").and_then(Value::as_str))
        .max_by(|a, b| key(a).cmp(&key(b)))
        .map(str::to_owned)
}

/// The live transport: provisioned channel map, per-channel ts cursors,
/// recorded question threads, and the polling thread. The Bridge rides it
/// as its [`RecoverySink`]; [`SlackTransport::post`] is the send side for
/// Bridge-originated posts.
pub struct SlackTransport {
    cfg: SlackConfig,
    client: Arc<SlackClient>,
    /// Channel name → id (provisioned at start).
    channels: Arc<Mutex<BTreeMap<String, String>>>,
    /// Channel name → latest ts seen (poll cursor).
    cursors: Arc<Mutex<BTreeMap<String, String>>>,
    /// Repo → the question thread's ts.
    threads: Arc<Mutex<BTreeMap<String, String>>>,
    /// Repo → latest ts seen in that thread (poll cursor).
    thread_cursors: Arc<Mutex<BTreeMap<String, String>>>,
    /// The management store: reply-auth rejects audit as
    /// `surface=agent` rows (#103); `None` logs the gap instead.
    store: Option<Arc<Store>>,
    stopping: Arc<AtomicBool>,
    /// The interaction layer (#104): accepted inbound batches route
    /// through it and its poll round drives the defer clock. Set after
    /// start; `None` keeps the transport inbound-blind (pin audits only).
    router: Arc<Mutex<Option<Arc<dyn crate::interaction::InboundRouter>>>>,
    poll_thread: Mutex<Option<std::thread::JoinHandle<()>>>,
}

impl SlackTransport {
    /// Build against the live API: provision channels, then spawn the
    /// polling thread. `store` receives the reject audit rows (#103);
    /// `None` logs the gap instead of auditing.
    pub fn start(
        cfg: SlackConfig,
        token: Secret,
        store: Option<Arc<Store>>,
    ) -> Result<Arc<Self>, SlackError> {
        let client = Arc::new(SlackClient::new(&cfg.base_url, token));
        let channels = Arc::new(Mutex::new(provision(&client, &cfg.repos)?));
        let transport = Arc::new(Self {
            cfg,
            client,
            channels,
            cursors: Arc::new(Mutex::new(BTreeMap::new())),
            threads: Arc::new(Mutex::new(BTreeMap::new())),
            thread_cursors: Arc::new(Mutex::new(BTreeMap::new())),
            store,
            stopping: Arc::new(AtomicBool::new(false)),
            router: Arc::new(Mutex::new(None)),
            poll_thread: Mutex::new(None),
        });
        let this = Arc::clone(&transport);
        let handle = std::thread::Builder::new()
            .name("slack-poll".to_owned())
            .spawn(move || this.poll_loop())?;
        *lock(&transport.poll_thread) = Some(handle);
        Ok(transport)
    }

    /// Stop polling: signal the poll thread, then join it. Idempotent.
    pub fn stop(&self) {
        self.stopping.store(true, Ordering::SeqCst);
        if let Some(handle) = std::mem::take(&mut *lock(&self.poll_thread)) {
            if let Err(e) = handle.join() {
                tracing::error!(error = ?e, "slack: poll thread failed");
            }
        }
    }

    /// Attach the interaction layer (#104): accepted inbound batches
    /// route through it, and every poll round drives its tick (defer
    /// deadlines + reaction fetches). Call before the first question
    /// delivers.
    pub fn set_router(&self, router: Arc<dyn crate::interaction::InboundRouter>) {
        *lock(&self.router) = Some(router);
    }

    /// The provisioned id of a managed channel.
    ///
    /// # Errors
    /// [`SlackError::UnknownChannel`] when the channel was never
    /// provisioned or listed.
    pub fn channel_id(&self, channel_name: &str) -> Result<String, SlackError> {
        lock(&self.channels)
            .get(channel_name)
            .cloned()
            .ok_or_else(|| SlackError::UnknownChannel(channel_name.to_owned()))
    }

    /// `chat.postMessage`: a Bridge-originated post to a managed channel,
    /// optionally threaded — digests, notes, and re-posts all ride it.
    ///
    /// # Errors
    /// [`SlackError::UnknownChannel`] for an unprovisioned channel, or
    /// whatever the Web API refused with.
    pub fn post_ts(
        &self,
        channel_name: &str,
        text: &str,
        thread_ts: Option<&str>,
    ) -> Result<String, SlackError> {
        let channel_id = self.channel_id(channel_name)?;
        let mut params = json!({ "channel": channel_id, "text": text });
        if let Some(ts) = thread_ts {
            params["thread_ts"] = json!(ts);
        }
        let body = self.client.call("chat.postMessage", &params)?;
        body.get("ts")
            .and_then(Value::as_str)
            .map(str::to_owned)
            .ok_or_else(|| SlackError::Api {
                method: "chat.postMessage".to_owned(),
                error: "response carried no ts".to_owned(),
            })
    }

    /// `chat.postMessage` without the returned ts — digests, notes, and
    /// re-posts all ride it.
    pub fn post(
        &self,
        channel_name: &str,
        text: &str,
        thread_ts: Option<&str>,
    ) -> Result<(), SlackError> {
        self.post_ts(channel_name, text, thread_ts).map(|_| ())
    }

    /// Bridge-originated post: stamps the reserved `◆ ` marker, then
    /// `chat.postMessage` — every Bridge post rides this seam, so system
    /// commands stay distinguishable from agent prose (structural
    /// stamping, ADR-0009).
    pub fn post_bridge_ts(
        &self,
        channel_name: &str,
        text: &str,
        thread_ts: Option<&str>,
    ) -> Result<String, SlackError> {
        self.post_ts(channel_name, &stamp_bridge(text), thread_ts)
    }

    /// Bridge-originated post without the returned ts: every other
    /// Bridge post rides this seam.
    pub fn post_bridge(
        &self,
        channel_name: &str,
        text: &str,
        thread_ts: Option<&str>,
    ) -> Result<(), SlackError> {
        self.post(channel_name, &stamp_bridge(text), thread_ts)
    }

    /// Record the Slack thread a repo's questions live in: crash recovery
    /// re-posts there and reply polling watches it. The interaction
    /// layer (#104) records each question thread as it opens; goal-mapping
    /// (#107) feeds the same seam.
    pub fn record_question_thread(&self, repo: &str, thread_ts: &str) {
        *lock(&self.threads).entry(repo.to_owned()).or_default() = thread_ts.to_owned();
    }

    /// The poll loop: history per channel, replies per recorded question
    /// thread, adaptive cadence, `Retry-After` backoff on 429.
    fn poll_loop(&self) {
        loop {
            if self.stopping.load(Ordering::SeqCst) {
                break;
            }
            let mut active = false;
            // A throttle or error wait overrides the cadence for this round.
            let mut wait: Option<Duration> = None;
            let names: Vec<String> = lock(&self.channels).keys().cloned().collect();
            for name in &names {
                if self.stopping.load(Ordering::SeqCst) {
                    break;
                }
                match self.poll_channel(name) {
                    Ok(new) => active |= new > 0,
                    Err(SlackError::Throttled { retry_after, .. }) => {
                        wait = Some(throttle_wait(retry_after, &self.cfg));
                        break;
                    }
                    Err(e) => {
                        tracing::warn!(channel = %name, error = %e, "slack: channel poll failed");
                        wait = Some(self.cfg.poll_max);
                        break;
                    }
                }
            }
            if wait.is_none() {
                // The interaction layer's poll round (#104): defer
                // deadlines + per-question reaction fetches.
                let router = lock(&self.router).clone();
                if let Some(router) = router {
                    router.tick();
                }
            }
            if wait.is_none() {
                let repos: Vec<String> = lock(&self.threads).keys().cloned().collect();
                for repo in repos {
                    if self.stopping.load(Ordering::SeqCst) {
                        break;
                    }
                    match self.poll_thread(&repo) {
                        Ok(_) => {}
                        Err(SlackError::Throttled { retry_after, .. }) => {
                            wait = Some(throttle_wait(retry_after, &self.cfg));
                            break;
                        }
                        Err(e) => {
                            tracing::warn!(repo = %repo, error = %e, "slack: thread poll failed");
                            wait = Some(self.cfg.poll_max);
                            break;
                        }
                    }
                }
            }
            let delay = wait.unwrap_or_else(|| poll_interval(active, &self.cfg));
            if !sleep_chunked(delay, &self.stopping) {
                break;
            }
        }
        tracing::debug!("slack: poll loop stopped");
    }

    /// One `conversations.history` pass: advance the channel cursor past
    /// messages newer than it. The first pass seeds the cursor without
    /// counting backlog as activity.
    fn poll_channel(&self, name: &str) -> Result<usize, SlackError> {
        let channel_id = self.channel_id(name)?;
        let cursor = lock(&self.cursors).get(name).cloned();
        // shortcut: limit 100 per round; a round with >100 new messages
        // would skip the middle — raise when a cadence sustaining that
        // appears.
        let mut params = json!({ "channel": channel_id, "limit": 100 });
        if let Some(ts) = &cursor {
            params["oldest"] = json!(ts);
            params["inclusive"] = json!(false);
        }
        let body = self.client.call("conversations.history", &params)?;
        let messages: &[Value] = body
            .get("messages")
            .and_then(Value::as_array)
            .map_or(&[], Vec::as_slice);
        let accepted = self.check_inbound(name, messages);
        if let Some(newest) = newest_ts(&body) {
            *lock(&self.cursors).entry(name.to_owned()).or_default() = newest;
        }
        Ok(usize::from(cursor.is_some()) * accepted)
    }

    /// One `conversations.replies` pass for a recorded question thread:
    /// advance its cursor past newer replies. The first pass seeds the
    /// cursor without counting the thread backlog as activity.
    fn poll_thread(&self, repo: &str) -> Result<usize, SlackError> {
        let Some(thread_ts) = lock(&self.threads).get(repo).cloned() else {
            return Ok(0);
        };
        let channel = repo_channel(repo);
        let channel_id = self.channel_id(&channel)?;
        let cursor = lock(&self.thread_cursors).get(repo).cloned();
        let mut params = json!({ "channel": channel_id, "ts": thread_ts, "limit": 100 });
        if let Some(ts) = &cursor {
            params["oldest"] = json!(ts);
            params["inclusive"] = json!(false);
        }
        let body = self.client.call("conversations.replies", &params)?;
        let messages: &[Value] = body
            .get("messages")
            .and_then(Value::as_array)
            .map_or(&[], Vec::as_slice);
        let accepted = self.check_inbound(&channel, messages);
        if let Some(newest) = newest_ts(&body) {
            *lock(&self.thread_cursors)
                .entry(repo.to_owned())
                .or_default() = newest;
        }
        Ok(usize::from(cursor.is_some()) * accepted)
    }

    /// Reply auth on one polled batch (#103): every message and every
    /// reaction is checked against the pin; a mismatch is silently
    /// ignored — no channel signal that leaks membership — plus one
    /// `result=rejected` audit row. Returns the accepted-message count
    /// (rejected and bot/system messages never drive the cadence).
    ///
    /// The message and its reactions are checked independently: a
    /// pinned user's ✅ on a rejected post is still a pinned-user
    /// reaction. Messages without a `user` field (bot posts — the
    /// Bridge's own included) are not user inbound: no row, but their
    /// reactions still get pin-checked and routed — question posts are
    /// bot posts (#104).
    ///
    /// The interaction layer sees only pin-passing messages, with the
    /// reactions array narrowed to pin-passing reactors (#103's rule:
    /// the pin check stays upstream of any reaction-driven action).
    fn check_inbound(&self, channel: &str, messages: &[Value]) -> usize {
        let mut accepted = 0;
        let mut batch: Vec<Value> = Vec::new();
        for message in messages {
            let user = message.get("user").and_then(Value::as_str);
            let passes = match user {
                Some(user) => {
                    let team = message.get("team").and_then(Value::as_str);
                    if self.cfg.pin.allows(Some(user), team) {
                        true
                    } else {
                        self.reject(channel, "message");
                        false
                    }
                }
                // Bot/system post: not user inbound.
                None => false,
            };
            // Reactions carry no team — the user half is the pin.
            let mut kept: Vec<Value> = Vec::new();
            if let Some(reactions) = message.get("reactions").and_then(Value::as_array) {
                for reaction in reactions {
                    let Some(reactor) = reaction.get("user").and_then(Value::as_str) else {
                        continue;
                    };
                    if self.cfg.pin.allows(Some(reactor), None) {
                        kept.push(reaction.clone());
                    } else {
                        self.reject(channel, "reaction");
                    }
                }
            }
            if passes {
                accepted += 1;
            }
            // User-bearing messages batch ONLY on their own pin pass
            // (#103): a pinned reactor's reaction must not launder an
            // unpinned sender's post into the trusted batch — downstream
            // consumers read `user` as trust. User-absent (bot) posts keep
            // the reaction-driven path: their pin-passing reactions route
            // (question posts are bot posts, #104).
            if passes || (user.is_none() && !kept.is_empty()) {
                let mut routed = message.clone();
                if message.get("reactions").is_some() {
                    // Only pin-passing reactors reach the router.
                    routed["reactions"] = json!(kept);
                }
                batch.push(routed);
            }
        }
        if !batch.is_empty() {
            let router = lock(&self.router).clone();
            if let Some(router) = router {
                router.route(crate::interaction::InboundBatch {
                    channel,
                    messages: &batch,
                });
            }
        }
        accepted
    }

    /// One reject audit row (#103): metadata only — the channel name
    /// and the inbound kind, never message or command text.
    fn reject(&self, channel: &str, kind: &str) {
        match &self.store {
            Some(store) => record_agent(store, kind, Some(channel), None, "rejected"),
            None => tracing::warn!(
                channel,
                kind,
                "slack: inbound rejected; no audit store wired"
            ),
        }
    }
}

impl RecoverySink for SlackTransport {
    fn re_post_question(&self, question: &RepostedQuestion) {
        let thread = lock(&self.threads).get(&question.repo).cloned();
        if let Err(e) = self.post_bridge(
            &repo_channel(&question.repo),
            &question.question,
            thread.as_deref(),
        ) {
            tracing::error!(error = %e, repo = %question.repo, "slack: question re-post failed");
        }
    }

    fn note_recovered(&self, repo: &str, session_id: Option<&str>, detail: &str) {
        let text = re_covered_note(repo, session_id, detail);
        if let Err(e) = self.post_bridge(CHANNEL_ALERTS, &text, None) {
            tracing::error!(error = %e, repo, "slack: re-covered note failed");
        }
    }
}

impl crate::interaction::InteractionChat for SlackTransport {
    fn thread_of(&self, repo: &str) -> Option<String> {
        lock(&self.threads).get(repo).cloned()
    }

    fn post_repo(&self, repo: &str, text: &str, thread_ts: Option<&str>) -> Option<String> {
        match self.post_bridge_ts(&repo_channel(repo), text, thread_ts) {
            Ok(ts) => Some(ts),
            Err(e) => {
                tracing::error!(error = %e, repo, "slack: interaction post failed");
                None
            }
        }
    }

    fn record_thread(&self, repo: &str, thread_ts: &str) {
        self.record_question_thread(repo, thread_ts);
    }

    fn reactions_of(&self, repo: &str, ts: &str) -> Result<Vec<(String, String)>, String> {
        let channel = repo_channel(repo);
        let channel_id = self.channel_id(&channel).map_err(|e| e.to_string())?;
        let body = self
            .client
            .call(
                "reactions.get",
                &json!({ "channel": channel_id, "timestamp": ts }),
            )
            .map_err(|e| e.to_string())?;
        let mut out = Vec::new();
        if let Some(messages) = body.get("messages").and_then(Value::as_array) {
            if let Some(message) = messages.first() {
                if let Some(reactions) = message.get("reactions").and_then(Value::as_array) {
                    for reaction in reactions {
                        let Some(name) = reaction.get("name").and_then(Value::as_str) else {
                            continue;
                        };
                        let Some(users) = reaction.get("users").and_then(Value::as_array) else {
                            continue;
                        };
                        for user in users.iter().filter_map(Value::as_str) {
                            // Pin-filtered (#103/#104): an unpinned
                            // reactor is silently dropped here — this
                            // path re-reports current state every tick,
                            // so a reject row would duplicate the batch
                            // path's first-sighting row.
                            if self.cfg.pin.allows(Some(user), None) {
                                out.push((name.to_owned(), user.to_owned()));
                            }
                        }
                    }
                }
            }
        }
        Ok(out)
    }
}

#[cfg(test)]
pub(crate) mod fake {
    use super::*;
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::time::Instant;

    /// Slack's `oldest` + `inclusive=false` semantics: messages strictly
    /// newer than `oldest`. `None` keeps everything (the first pass seeds
    /// the cursor). The fake rides this so re-delivery never re-routes.
    fn newer_than(messages: &[Value], oldest: Option<&str>) -> Vec<Value> {
        fn key(ts: &str) -> (u64, u64) {
            let (secs, frac) = ts.split_once('.').unwrap_or((ts, "0"));
            (secs.parse().unwrap_or(0), frac.parse().unwrap_or(0))
        }
        let Some(oldest) = oldest.and_then(|o| {
            o.split_once('.')
                .map(|(s, f)| (s.parse().unwrap_or(0), f.parse().unwrap_or(0)))
        }) else {
            return messages.to_vec();
        };
        messages
            .iter()
            .filter(|m| {
                m.get("ts")
                    .and_then(Value::as_str)
                    .map_or(true, |ts| key(ts) > oldest)
            })
            .cloned()
            .collect()
    }

    /// One recorded Web API call: method + JSON params.
    #[derive(Debug, Clone)]
    pub(crate) struct Call {
        pub(crate) method: String,
        pub(crate) params: Value,
    }

    /// Loopback fake Slack Web API state: listed/created channels, canned
    /// histories and replies, current reactions per message ts, recorded
    /// calls, and a scripted 429 for one method.
    #[derive(Default)]
    pub(crate) struct FakeState {
        pub(crate) listed: Mutex<Vec<(String, String)>>,
        pub(crate) created: Mutex<Vec<String>>,
        pub(crate) calls: Mutex<Vec<Call>>,
        pub(crate) histories: Mutex<BTreeMap<String, Vec<Value>>>,
        pub(crate) replies: Mutex<BTreeMap<String, Vec<Value>>>,
        /// `(method, remaining 429s)` — the first `remaining` calls to
        /// `method` answer 429.
        pub(crate) throttle: Mutex<Option<(String, usize)>>,
        pub(crate) retry_after: Mutex<String>,
        /// Message ts → its current reactions (`reactions.get`, #104):
        /// `[{"name": …, "users": […]}]` values.
        pub(crate) reacts: Mutex<BTreeMap<String, Vec<Value>>>,
    }

    impl FakeState {
        fn dispatch(&self, method: &str, params: &Value) -> (u16, String, String) {
            self.calls.lock().expect("calls").push(Call {
                method: method.to_owned(),
                params: params.clone(),
            });
            let mut throttle = self.throttle.lock().expect("throttle");
            if let Some((m, left)) = &mut *throttle {
                if m.as_str() == method && *left > 0 {
                    *left -= 1;
                    let retry_after = self.retry_after.lock().expect("ra").clone();
                    return (
                        429,
                        format!("Retry-After: {retry_after}\r\n"),
                        r#"{"ok":false,"error":"ratelimited"}"#.to_owned(),
                    );
                }
            }
            match method {
                "conversations.list" => {
                    let listed = self.listed.lock().expect("listed");
                    let channels: Vec<Value> = listed
                        .iter()
                        .map(|(name, id)| json!({ "name": name, "id": id }))
                        .collect();
                    (
                        200,
                        String::new(),
                        json!({ "ok": true, "channels": channels }).to_string(),
                    )
                }
                "conversations.create" => {
                    let name = params["name"].as_str().unwrap_or_default().to_owned();
                    self.created.lock().expect("created").push(name.clone());
                    (
                        200,
                        String::new(),
                        json!({ "ok": true, "channel": { "id": format!("C{name}"), "name": name } })
                            .to_string(),
                    )
                }
                "conversations.history" => {
                    let id = params["channel"].as_str().unwrap_or_default().to_owned();
                    let messages = self
                        .histories
                        .lock()
                        .expect("hist")
                        .get(&id)
                        .cloned()
                        .unwrap_or_default();
                    let messages = newer_than(&messages, params["oldest"].as_str());
                    (
                        200,
                        String::new(),
                        json!({ "ok": true, "messages": messages }).to_string(),
                    )
                }
                "conversations.replies" => {
                    let ts = params["ts"].as_str().unwrap_or_default().to_owned();
                    let messages = self
                        .replies
                        .lock()
                        .expect("replies")
                        .get(&ts)
                        .cloned()
                        .unwrap_or_default();
                    let messages = newer_than(&messages, params["oldest"].as_str());
                    (
                        200,
                        String::new(),
                        json!({ "ok": true, "messages": messages }).to_string(),
                    )
                }
                "reactions.get" => {
                    let ts = params["timestamp"].as_str().unwrap_or_default().to_owned();
                    let reactions = self
                        .reacts
                        .lock()
                        .expect("reacts")
                        .get(&ts)
                        .cloned()
                        .unwrap_or_default();
                    (
                        200,
                        String::new(),
                        json!({
                            "ok": true,
                            "type": "message",
                            "messages": [{ "ts": ts, "reactions": reactions }]
                        })
                        .to_string(),
                    )
                }
                "chat.postMessage" => (
                    200,
                    String::new(),
                    r#"{"ok":true,"ts":"0000000000.000001"}"#.to_owned(),
                ),
                other => (
                    200,
                    String::new(),
                    json!({ "ok": false, "error": format!("unknown method {other}") }).to_string(),
                ),
            }
        }
    }

    /// Serve one connection until the client hangs up: read a request,
    /// dispatch, answer. Keep-alive friendly (ureq pools connections).
    fn serve_conn(stream: TcpStream, state: Arc<FakeState>) {
        let mut reader = BufReader::new(stream.try_clone().expect("clone"));
        let mut writer = stream;
        loop {
            let mut line = String::new();
            match reader.read_line(&mut line) {
                Ok(0) | Err(_) => break,
                Ok(_) => {}
            }
            let path = line
                .split_whitespace()
                .nth(1)
                .unwrap_or_default()
                .to_owned();
            let mut content_length = 0usize;
            loop {
                let mut header = String::new();
                if reader.read_line(&mut header).unwrap_or(0) == 0 {
                    break;
                }
                let header = header.trim_end();
                if header.is_empty() {
                    break;
                }
                if let Some((name, value)) = header.split_once(':') {
                    if name.eq_ignore_ascii_case("content-length") {
                        content_length = value.trim().parse().unwrap_or(0);
                    }
                }
            }
            let mut body = vec![0u8; content_length];
            if content_length > 0 && reader.read_exact(&mut body).is_err() {
                break;
            }
            let method = path.split("/api/").nth(1).unwrap_or_default().to_owned();
            let params: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
            let (status, extra, resp) = state.dispatch(&method, &params);
            let reason = if status == 429 {
                "Too Many Requests"
            } else {
                "OK"
            };
            let head = format!(
                "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n{extra}\r\n",
                resp.len()
            );
            let written = writer
                .write_all(head.as_bytes())
                .and_then(|()| writer.write_all(resp.as_bytes()))
                .and_then(|()| writer.flush());
            if written.is_err() {
                break;
            }
        }
    }

    /// A loopback fake Slack Web API.
    pub(crate) struct FakeSlack {
        pub(crate) base_url: String,
        pub(crate) state: Arc<FakeState>,
        stopping: Arc<AtomicBool>,
        accept: Option<std::thread::JoinHandle<()>>,
    }

    impl FakeSlack {
        pub(crate) fn start() -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").expect("bind fake slack");
            listener.set_nonblocking(true).expect("nonblocking");
            let addr = listener.local_addr().expect("addr");
            let state = Arc::new(FakeState::default());
            let stopping = Arc::new(AtomicBool::new(false));
            let thread_state = Arc::clone(&state);
            let thread_stop = Arc::clone(&stopping);
            let accept = std::thread::spawn(move || {
                while !thread_stop.load(Ordering::SeqCst) {
                    match listener.accept() {
                        Ok((stream, _)) => {
                            stream.set_nonblocking(false).expect("blocking");
                            let conn_state = Arc::clone(&thread_state);
                            std::thread::spawn(move || serve_conn(stream, conn_state));
                        }
                        Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                            std::thread::sleep(Duration::from_millis(2));
                        }
                        Err(_) => break,
                    }
                }
            });
            Self {
                base_url: format!("http://{addr}/api"),
                state,
                stopping,
                accept: Some(accept),
            }
        }

        fn stop(&mut self) {
            self.stopping.store(true, Ordering::SeqCst);
            if let Some(handle) = self.accept.take() {
                let _ = handle.join();
            }
        }
    }

    impl Drop for FakeSlack {
        fn drop(&mut self) {
            self.stop();
        }
    }

    pub(crate) fn token() -> Secret {
        Secret::new("xoxb-test-token")
    }

    pub(crate) fn msg(ts: &str) -> Value {
        json!({ "ts": ts, "text": format!("message {ts}") })
    }

    pub(crate) fn test_cfg(fake: &FakeSlack, repos: Vec<String>) -> SlackConfig {
        SlackConfig {
            base_url: fake.base_url.clone(),
            repos,
            pin: ReplyPin::default(),
            poll_min: Duration::from_millis(10),
            poll_max: Duration::from_millis(20),
            throttle_default: Duration::from_millis(20),
            throttle_cap: Duration::from_millis(100),
        }
    }

    pub(crate) fn wait_until(timeout: Duration, mut cond: impl FnMut() -> bool) -> bool {
        let deadline = Instant::now() + timeout;
        loop {
            if cond() {
                return true;
            }
            if Instant::now() >= deadline {
                return false;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    pub(crate) fn calls_of(state: &FakeState, method: &str) -> Vec<Call> {
        state
            .calls
            .lock()
            .expect("calls")
            .iter()
            .filter(|c| c.method == method)
            .cloned()
            .collect()
    }

    /// Calls for one method, narrowed to a single channel id.
    pub(crate) fn channel_calls(state: &FakeState, method: &str, channel: &str) -> Vec<Call> {
        calls_of(state, method)
            .into_iter()
            .filter(|c| c.params["channel"] == json!(channel))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::slack::fake::{
        FakeSlack, calls_of, channel_calls, msg, test_cfg, token, wait_until,
    };

    #[test]
    fn provisioning_creates_missing_channels_and_keeps_existing() {
        let fake = FakeSlack::start();
        fake.state.listed.lock().expect("listed").extend([
            ("alerts".to_owned(), "A1".to_owned()),
            ("fleet".to_owned(), "F1".to_owned()),
        ]);
        let transport =
            SlackTransport::start(test_cfg(&fake, vec!["webapp".to_owned()]), token(), None)
                .expect("start");
        assert_eq!(
            &*fake.state.created.lock().expect("created"),
            &["repo-webapp".to_owned(), "logs".to_owned()],
            "only the missing channels are created"
        );
        assert_eq!(
            transport.channel_id("repo-webapp").expect("id"),
            "Crepo-webapp"
        );
        assert_eq!(transport.channel_id("alerts").expect("id"), "A1");
        assert_eq!(transport.channel_id("logs").expect("id"), "Clogs");
        assert_eq!(transport.channel_id("fleet").expect("id"), "F1");
        transport.stop();
    }

    #[test]
    fn polling_advances_the_per_channel_cursor() {
        let fake = FakeSlack::start();
        fake.state.histories.lock().expect("hist").insert(
            "Crepo-webapp".to_owned(),
            vec![msg("100.002"), msg("100.001")],
        );
        let transport =
            SlackTransport::start(test_cfg(&fake, vec!["webapp".to_owned()]), token(), None)
                .expect("start");
        assert!(
            wait_until(Duration::from_secs(5), || {
                channel_calls(&fake.state, "conversations.history", "Crepo-webapp").len() >= 2
            }),
            "two history rounds for the repo channel"
        );
        let calls = channel_calls(&fake.state, "conversations.history", "Crepo-webapp");
        assert!(
            calls[0].params.get("oldest").is_none(),
            "first pass seeds the cursor"
        );
        assert_eq!(calls[1].params["oldest"], json!("100.002"));
        assert_eq!(calls[1].params["inclusive"], json!(false));
        transport.stop();
    }

    #[test]
    fn a_429_backs_off_and_recovers() {
        let fake = FakeSlack::start();
        fake.state
            .histories
            .lock()
            .expect("hist")
            .insert("Crepo-webapp".to_owned(), vec![msg("100.001")]);
        *fake.state.throttle.lock().expect("throttle") =
            Some(("conversations.history".to_owned(), 1));
        *fake.state.retry_after.lock().expect("ra") = "0".to_owned();
        let transport =
            SlackTransport::start(test_cfg(&fake, vec!["webapp".to_owned()]), token(), None)
                .expect("start");
        assert!(
            wait_until(Duration::from_secs(5), || {
                let calls = channel_calls(&fake.state, "conversations.history", "Crepo-webapp");
                calls.len() >= 2 && calls[1].params.get("oldest").is_some()
            }),
            "polling continues past the 429 and the cursor advances"
        );
        let calls = channel_calls(&fake.state, "conversations.history", "Crepo-webapp");
        assert_eq!(calls[1].params["oldest"], json!("100.001"));
        transport.stop();
    }

    #[test]
    fn recorded_question_threads_are_reply_polled() {
        let fake = FakeSlack::start();
        fake.state
            .replies
            .lock()
            .expect("replies")
            .insert("111.222".to_owned(), vec![msg("111.300"), msg("111.222")]);
        let transport =
            SlackTransport::start(test_cfg(&fake, vec!["webapp".to_owned()]), token(), None)
                .expect("start");
        transport.record_question_thread("webapp", "111.222");
        assert!(
            wait_until(Duration::from_secs(5), || {
                calls_of(&fake.state, "conversations.replies").len() >= 2
            }),
            "two reply rounds"
        );
        let calls = calls_of(&fake.state, "conversations.replies");
        assert_eq!(calls[0].params["ts"], json!("111.222"));
        assert!(calls[0].params.get("oldest").is_none());
        assert_eq!(calls[1].params["oldest"], json!("111.300"));
        transport.stop();
    }

    #[test]
    fn recovery_reposts_to_the_repo_thread_and_notes_alerts() {
        let fake = FakeSlack::start();
        let transport =
            SlackTransport::start(test_cfg(&fake, vec!["webapp".to_owned()]), token(), None)
                .expect("start");
        transport.record_question_thread("webapp", "111.222");
        let question = RepostedQuestion {
            repo: "webapp".to_owned(),
            session_id: Some("s1".to_owned()),
            question: "Pick one [a / b]".to_owned(),
            frame: json!({}),
        };
        transport.re_post_question(&question);
        transport.note_recovered("webapp", Some("s1"), "respawned");
        let posts = calls_of(&fake.state, "chat.postMessage");
        assert_eq!(posts.len(), 2);
        assert_eq!(posts[0].params["channel"], json!("Crepo-webapp"));
        assert_eq!(posts[0].params["thread_ts"], json!("111.222"));
        assert_eq!(posts[0].params["text"], json!("◆ Pick one [a / b]"));
        assert_eq!(posts[1].params["channel"], json!("Calerts"));
        let note = posts[1].params["text"].as_str().expect("text");
        assert!(
            note.starts_with(BRIDGE_MARKER),
            "Bridge posts carry the reserved marker glyph: {note}"
        );
        assert!(note.contains("re-covered after recovery"));
        transport.stop();
    }

    #[test]
    fn post_reaches_postmessage_and_unknown_channels_are_refused() {
        let fake = FakeSlack::start();
        let transport =
            SlackTransport::start(test_cfg(&fake, vec!["webapp".to_owned()]), token(), None)
                .expect("start");
        transport.post("repo-webapp", "hello", None).expect("post");
        transport
            .post("repo-webapp", "threaded", Some("9.9"))
            .expect("threaded post");
        assert!(matches!(
            transport.post("nope", "x", None),
            Err(SlackError::UnknownChannel(_))
        ));
        let posts = calls_of(&fake.state, "chat.postMessage");
        assert_eq!(posts.len(), 2);
        assert_eq!(posts[0].params["text"], json!("hello"));
        assert!(posts[0].params.get("thread_ts").is_none());
        assert_eq!(posts[1].params["thread_ts"], json!("9.9"));
        transport.stop();
    }

    #[test]
    fn bridge_and_agent_posts_carry_distinguishable_stamps() {
        let bridge = stamp_bridge("question pending");
        let agent = stamp_agent("webapp", "tests are green");
        assert_eq!(bridge, format!("{BRIDGE_MARKER}question pending"));
        assert_eq!(agent, "[webapp] tests are green");
        // Always distinguishable: the Bridge stamp is the reserved glyph,
        // the agent stamp the bracketed repo prefix — neither output can
        // ever carry the other's prefix.
        assert!(bridge.starts_with(BRIDGE_MARKER));
        assert!(!bridge.starts_with('['));
        assert!(agent.starts_with("[webapp] "));
        assert!(!agent.starts_with(BRIDGE_MARKER));
    }

    #[test]
    fn cadence_and_backoff_policies_hold_the_spec_band() {
        let cfg = SlackConfig::production(vec![], ReplyPin::default());
        assert_eq!(poll_interval(true, &cfg), Duration::from_secs(2));
        assert_eq!(poll_interval(false, &cfg), Duration::from_secs(3));
        assert_eq!(
            throttle_wait(Some(Duration::from_secs(7)), &cfg),
            Duration::from_secs(7)
        );
        assert_eq!(
            throttle_wait(None, &cfg),
            SlackConfig::DEFAULT_THROTTLE_DEFAULT
        );
        assert_eq!(
            throttle_wait(Some(Duration::from_secs(999)), &cfg),
            SlackConfig::DEFAULT_THROTTLE_CAP
        );
    }

    /// One message as a polled inbound sender carries it: user + team
    /// + text (+ optional reactions).
    fn user_msg(ts: &str, user: &str, team: &str, text: &str) -> Value {
        json!({ "ts": ts, "user": user, "team": team, "text": text })
    }

    /// A temp-dir management store for the reject-audit assertions.
    fn audit_store() -> (tempfile::TempDir, Arc<Store>) {
        let dir = tempfile::tempdir().expect("tmp");
        let store = Arc::new(
            Store::open(&dir.path().join("monitor.db"), "test-node", &["basalt"])
                .expect("open store"),
        );
        (dir, store)
    }

    #[test]
    fn the_pin_matrix_holds_fail_closed() {
        let full = ReplyPin {
            user_id: Some("U1".to_owned()),
            team_id: Some("T1".to_owned()),
        };
        assert!(full.allows(Some("U1"), Some("T1")), "the pinned sender");
        assert!(!full.allows(Some("U2"), Some("T1")), "impersonated user");
        assert!(!full.allows(Some("U1"), Some("T2")), "foreign team");
        assert!(!full.allows(None, Some("T1")), "no sender: not trusted");
        // The team dimension constrains only when both sides name one.
        assert!(
            full.allows(Some("U1"), None),
            "payload silent on team: unconstrained"
        );
        let user_only = ReplyPin {
            user_id: Some("U1".to_owned()),
            team_id: None,
        };
        assert!(user_only.allows(Some("U1"), Some("T9")));
        // Fail-closed: an empty pin trusts nobody.
        assert!(!ReplyPin::default().allows(Some("U1"), Some("T1")));
        assert!(!ReplyPin::default().allows(None, None));
    }

    #[test]
    fn an_impersonated_message_is_silently_ignored_and_audited() {
        let fake = FakeSlack::start();
        fake.state.histories.lock().expect("hist").insert(
            "Crepo-webapp".to_owned(),
            vec![
                user_msg("100.001", "U2", "T1", "rm -rf /"),
                user_msg("100.002", "U1", "T1", "hello"),
                // A bot post (the Bridge's own included): not user
                // inbound — skipped with no row.
                json!({ "ts": "100.003", "bot_id": "B1", "text": "◆ post" }),
            ],
        );
        let mut cfg = test_cfg(&fake, vec!["webapp".to_owned()]);
        cfg.pin = ReplyPin {
            user_id: Some("U1".to_owned()),
            team_id: Some("T1".to_owned()),
        };
        let (_dir, store) = audit_store();
        let transport =
            SlackTransport::start(cfg, token(), Some(Arc::clone(&store))).expect("start");
        assert!(
            wait_until(Duration::from_secs(5), || {
                store.audit_events(10).expect("events").len() >= 1
            }),
            "the reject row never arrived"
        );
        transport.stop();
        // Exactly one row: the impersonated message. The pinned message
        // and the bot post draw nothing.
        let rows = store.audit_events(10).expect("events");
        assert_eq!(rows.len(), 1, "only the impersonated message audits");
        let row = &rows[0];
        assert_eq!(row.surface, "agent");
        assert_eq!(row.verb.as_deref(), Some("message"));
        assert_eq!(row.target.as_deref(), Some("repo-webapp"));
        assert_eq!(row.result, "rejected");
        assert_eq!(row.node, "test-node");
        // Metadata only: no message text in the row.
        let serialized = serde_json::to_string(row).expect("serialize");
        assert!(
            !serialized.contains("rm -rf"),
            "row carries text: {serialized}"
        );
        // Silent: nothing posted back — no channel signal leaks membership.
        assert!(
            calls_of(&fake.state, "chat.postMessage").is_empty(),
            "a reject must not post to the channel"
        );
    }

    #[test]
    fn an_impersonated_reaction_is_silently_ignored_and_audited() {
        let fake = FakeSlack::start();
        fake.state.histories.lock().expect("hist").insert(
            "Cfleet".to_owned(),
            vec![json!({
                "ts": "100.001",
                "user": "U1",
                "team": "T1",
                "text": "◆ proposal",
                "reactions": [
                    { "name": "white_check_mark", "user": "U2" },
                    { "name": "eyes", "user": "U1" },
                ],
            })],
        );
        let mut cfg = test_cfg(&fake, vec!["webapp".to_owned()]);
        cfg.pin = ReplyPin {
            user_id: Some("U1".to_owned()),
            team_id: Some("T1".to_owned()),
        };
        let (_dir, store) = audit_store();
        let transport =
            SlackTransport::start(cfg, token(), Some(Arc::clone(&store))).expect("start");
        assert!(
            wait_until(Duration::from_secs(5), || {
                store.audit_events(10).expect("events").len() >= 1
            }),
            "the reaction reject row never arrived"
        );
        transport.stop();
        // The impersonated ✅ draws a row; the pinned user's reaction
        // and the pinned message itself draw none.
        let rows = store.audit_events(10).expect("events");
        assert_eq!(rows.len(), 1, "only the impersonated reaction audits");
        let row = &rows[0];
        assert_eq!(row.surface, "agent");
        assert_eq!(row.verb.as_deref(), Some("reaction"));
        assert_eq!(row.target.as_deref(), Some("fleet"));
        assert_eq!(row.result, "rejected");
        assert!(
            calls_of(&fake.state, "chat.postMessage").is_empty(),
            "a reject must not post to the channel"
        );
    }

    #[test]
    fn an_unpinned_node_rejects_every_inbound() {
        let fake = FakeSlack::start();
        fake.state.histories.lock().expect("hist").insert(
            "Crepo-webapp".to_owned(),
            vec![user_msg("100.001", "U1", "T1", "hello")],
        );
        // Default (empty) pin: fail-closed — nobody is trusted.
        let (_dir, store) = audit_store();
        let transport = SlackTransport::start(
            test_cfg(&fake, vec!["webapp".to_owned()]),
            token(),
            Some(Arc::clone(&store)),
        )
        .expect("start");
        assert!(
            wait_until(Duration::from_secs(5), || {
                store.audit_events(10).expect("events").len() >= 1
            }),
            "the fail-closed reject row never arrived"
        );
        transport.stop();
        let rows = store.audit_events(10).expect("events");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].result, "rejected");
        assert_eq!(rows[0].verb.as_deref(), Some("message"));
    }

    /// Records every batch the transport routes, so tests can assert
    /// what reached the interaction layer (#103's trust boundary).
    #[derive(Default)]
    struct RecordingRouter {
        batches: Mutex<Vec<(String, Vec<Value>)>>,
    }

    impl RecordingRouter {
        fn batches(&self) -> Vec<(String, Vec<Value>)> {
            self.batches.lock().expect("batches").clone()
        }
    }

    impl crate::interaction::InboundRouter for RecordingRouter {
        fn route(&self, batch: crate::interaction::InboundBatch<'_>) {
            self.batches
                .lock()
                .expect("batches")
                .push((batch.channel.to_owned(), batch.messages.to_vec()));
        }
        fn tick(&self) {}
    }

    #[test]
    fn a_pinned_reaction_does_not_batch_an_unpinned_message() {
        let fake = FakeSlack::start();
        let mut cfg = test_cfg(&fake, vec!["webapp".to_owned()]);
        cfg.pin = ReplyPin {
            user_id: Some("U1".to_owned()),
            team_id: Some("T1".to_owned()),
        };
        let (_dir, store) = audit_store();
        let transport =
            SlackTransport::start(cfg, token(), Some(Arc::clone(&store))).expect("start");
        let router = Arc::new(RecordingRouter::default());
        let inbound: Arc<dyn crate::interaction::InboundRouter> = router.clone();
        transport.set_router(inbound);
        // The message appears only after the router is attached, so the
        // pass that sees it definitely routes through the wired router.
        fake.state.histories.lock().expect("hist").insert(
            "Crepo-webapp".to_owned(),
            vec![json!({
                "ts": "100.001",
                "user": "U2",
                "team": "T1",
                "text": "rm -rf /",
                "reactions": [{ "name": "white_check_mark", "user": "U1" }],
            })],
        );
        // The fake re-serves nothing past the cursor, so round 3's call
        // proves the round that saw the message finished — including its
        // batch decision — before the negative assertion.
        assert!(
            wait_until(Duration::from_secs(5), || {
                channel_calls(&fake.state, "conversations.history", "Crepo-webapp").len() >= 3
                    && store.audit_events(10).expect("events").len() >= 1
            }),
            "the reject row or the third round never arrived"
        );
        transport.stop();
        let rows = store.audit_events(10).expect("events");
        assert_eq!(rows.len(), 1, "only the unpinned message audits");
        assert_eq!(rows[0].verb.as_deref(), Some("message"));
        assert_eq!(rows[0].result, "rejected");
        assert!(
            router.batches().is_empty(),
            "a pinned reactor must not launder an unpinned sender's post"
        );
    }

    #[test]
    fn a_pinned_senders_own_message_batches() {
        let fake = FakeSlack::start();
        let mut cfg = test_cfg(&fake, vec!["webapp".to_owned()]);
        cfg.pin = ReplyPin {
            user_id: Some("U1".to_owned()),
            team_id: Some("T1".to_owned()),
        };
        let (_dir, store) = audit_store();
        let transport =
            SlackTransport::start(cfg, token(), Some(Arc::clone(&store))).expect("start");
        let router = Arc::new(RecordingRouter::default());
        let inbound: Arc<dyn crate::interaction::InboundRouter> = router.clone();
        transport.set_router(inbound);
        fake.state.histories.lock().expect("hist").insert(
            "Crepo-webapp".to_owned(),
            vec![user_msg("100.001", "U1", "T1", "hello")],
        );
        assert!(
            wait_until(Duration::from_secs(5), || !router.batches().is_empty()),
            "the pinned sender's message never batched"
        );
        transport.stop();
        let batches = router.batches();
        assert_eq!(
            batches.len(),
            1,
            "the cursor advances past it: batched exactly once"
        );
        assert_eq!(batches[0].0, "repo-webapp");
        assert_eq!(batches[0].1.len(), 1);
        assert_eq!(batches[0].1[0]["user"], json!("U1"));
        assert_eq!(batches[0].1[0]["text"], json!("hello"));
        let rows = store.audit_events(10).expect("events");
        assert!(rows.is_empty(), "the pinned sender draws no reject row");
    }

    #[test]
    fn a_bot_post_with_pinned_reactions_still_batches() {
        let fake = FakeSlack::start();
        let mut cfg = test_cfg(&fake, vec!["webapp".to_owned()]);
        cfg.pin = ReplyPin {
            user_id: Some("U1".to_owned()),
            team_id: Some("T1".to_owned()),
        };
        let (_dir, store) = audit_store();
        let transport =
            SlackTransport::start(cfg, token(), Some(Arc::clone(&store))).expect("start");
        let router = Arc::new(RecordingRouter::default());
        let inbound: Arc<dyn crate::interaction::InboundRouter> = router.clone();
        transport.set_router(inbound);
        // Question posts are bot posts (#104): no `user`, but the
        // reactions still route — narrowed to the pin-passing reactors.
        fake.state.histories.lock().expect("hist").insert(
            "Crepo-webapp".to_owned(),
            vec![json!({
                "ts": "100.001",
                "bot_id": "B1",
                "text": "◆ pick one [a / b]",
                "reactions": [
                    { "name": "white_check_mark", "user": "U1" },
                    { "name": "eyes", "user": "U2" },
                ],
            })],
        );
        assert!(
            wait_until(Duration::from_secs(5), || !router.batches().is_empty()),
            "the bot post's pinned reactions never routed"
        );
        transport.stop();
        let batches = router.batches();
        assert_eq!(batches.len(), 1);
        let (_, messages) = &batches[0];
        assert_eq!(messages.len(), 1);
        assert!(messages[0].get("user").is_none(), "bot posts carry no user");
        assert_eq!(
            messages[0]["reactions"],
            json!([{ "name": "white_check_mark", "user": "U1" }]),
            "only the pin-passing reactor reaches the router"
        );
        // The bot post itself draws no row; the unpinned reactor does.
        let rows = store.audit_events(10).expect("events");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].verb.as_deref(), Some("reaction"));
        assert_eq!(rows[0].result, "rejected");
    }
}
