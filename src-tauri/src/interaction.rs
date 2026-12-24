use std::collections::{BTreeMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use regex::Regex;
use serde_json::{Value, json};

use crate::audit::record_agent;
use crate::bridge::{SessionsRegistry, lock, write_frame};
use crate::slack::repo_channel;
use crate::store::Store;

pub const REACT_APPROVE: [&str; 2] = ["white_check_mark", "heavy_check_mark"];
pub const REACT_DENY: [&str; 1] = ["x"];
pub const REACT_DEFER: [&str; 1] = ["clock3"];

pub const DEFAULT_DEFER_WAIT: Duration = Duration::from_secs(30 * 60);
pub const MAX_RE_PINGS: u8 = 3;

pub struct InboundBatch<'a> {
    pub channel: &'a str,
    pub messages: &'a [Value],
}

pub trait InteractionChat: Send + Sync {
    fn thread_of(&self, repo: &str) -> Option<String>;
    fn post_repo(&self, repo: &str, text: &str, thread_ts: Option<&str>) -> Option<String>;
    fn record_thread(&self, repo: &str, thread_ts: &str);
    fn reactions_of(&self, repo: &str, ts: &str) -> Result<Vec<(String, String)>, String>;
}

pub trait InboundRouter: Send + Sync {
    fn route(&self, batch: InboundBatch<'_>);
    fn tick(&self);
}

#[derive(Debug, Clone)]
pub struct DigestItem {
    pub repo: String,
    pub text: String,
}

#[derive(Debug, Clone)]
pub struct StaleBlocked {
    pub repo: String,
    pub question: String,
}

#[derive(Debug, Clone)]
struct Defer {
    wait: Duration,
    re_pings: u8,
    due: Instant,
}

struct Pending {
    frame_id: Option<String>,
    frame: Value,
    title: String,
    posted_ts: String,
    thread_root: String,
    delivered_at: Instant,
    defer: Option<Defer>,
    routed: HashSet<(String, String)>,
}

pub struct Interaction {
    chat: Arc<dyn InteractionChat>,
    sessions: Arc<Mutex<SessionsRegistry>>,
    store: Option<Arc<Store>>,
    now: Arc<dyn Fn() -> Instant + Send + Sync>,
    questions: Mutex<BTreeMap<String, Pending>>,
    digest: Mutex<Vec<DigestItem>>,
    stale: Mutex<Vec<StaleBlocked>>,
}

impl Interaction {
    pub fn new(
        chat: Arc<dyn InteractionChat>,
        sessions: Arc<Mutex<SessionsRegistry>>,
        store: Option<Arc<Store>>,
        now: Arc<dyn Fn() -> Instant + Send + Sync>,
    ) -> Self {
        Self {
            chat,
            sessions,
            store,
            now,
            questions: Mutex::new(BTreeMap::new()),
            digest: Mutex::new(Vec::new()),
            stale: Mutex::new(Vec::new()),
        }
    }

    pub fn question(&self, repo: &str, frame: &Value) {
        let text = render_question(frame);
        let thread = self.chat.thread_of(repo);
        let posted = match self.chat.post_repo(repo, &text, thread.as_deref()) {
            Some(ts) => ts,
            None => {
                tracing::error!(repo, "interaction: question post failed; not registered");
                return;
            }
        };
        let root = thread.clone().unwrap_or_else(|| posted.clone());
        if thread.is_none() {
            self.chat.record_thread(repo, &root);
        }
        let title = text.lines().next().unwrap_or_default().trim().to_owned();
        let pending = Pending {
            frame_id: frame.get("id").and_then(Value::as_str).map(str::to_owned),
            frame: frame.clone(),
            title,
            posted_ts: posted,
            thread_root: root,
            delivered_at: (self.now)(),
            defer: None,
            routed: HashSet::new(),
        };
        let mut questions = lock(&self.questions);
        if questions.insert(repo.to_owned(), pending).is_some() {
            tracing::debug!(repo, "interaction: replaced a pending question");
        }
    }

    pub fn clear(&self, repo: &str) {
        lock(&self.questions).remove(repo);
    }

    pub fn drain_digest(&self) -> Vec<DigestItem> {
        let mut queue = lock(&self.digest);
        std::mem::take(&mut *queue)
    }

    pub fn stale_blocked(&self) -> Vec<StaleBlocked> {
        lock(&self.stale).clone()
    }

    fn audit(&self, verb: &str, repo: &str, result: &str) {
        if let Some(store) = &self.store {
            record_agent(store, verb, Some(repo), None, result);
        }
    }

    fn reply(&self, repo: &str, verb: &str, frame_id: Option<&str>, payload: Value) {
        let frame = response_frame(frame_id, payload);
        match write_frame(&self.sessions, repo, &frame) {
            Ok(()) => self.audit(verb, repo, "ok"),
            Err(e) => {
                tracing::error!(repo, verb, error = %e, "interaction: response frame failed");
                self.audit(verb, repo, "error");
            }
        }
    }

    fn route_reaction(&self, repo: &str, name: &str, user: &str) {
        #[derive(Debug)]
        enum Plan {
            Defer {
                wait: Duration,
                thread: String,
            },
            Answer {
                verb: &'static str,
                frame_id: Option<String>,
                payload: Value,
            },
        }
        let plan = {
            let mut questions = lock(&self.questions);
            let Some(p) = questions.get_mut(repo) else {
                return;
            };
            if !p.routed.insert((name.to_owned(), user.to_owned())) {
                return;
            }
            if REACT_DEFER.contains(&name) {
                if p.defer.is_some() {
                    return;
                }
                let wait = DEFAULT_DEFER_WAIT;
                p.defer = Some(Defer {
                    wait,
                    re_pings: 0,
                    due: p.delivered_at + wait,
                });
                Plan::Defer {
                    wait,
                    thread: p.thread_root.clone(),
                }
            } else if REACT_APPROVE.contains(&name) || REACT_DENY.contains(&name) {
                let deny = REACT_DENY.contains(&name);
                let Some(value) = pick_option(&p.frame, if deny { "deny" } else { "approve" })
                else {
                    tracing::debug!(
                        repo,
                        deny,
                        "interaction: binary reaction on a frame without options ignored"
                    );
                    return;
                };
                let frame_id = p.frame_id.clone();
                questions.remove(repo);
                Plan::Answer {
                    verb: if deny { "deny" } else { "approve" },
                    frame_id,
                    payload: json!({"value": value}),
                }
            } else {
                return;
            }
        };
        match plan {
            Plan::Defer { wait, thread } => {
                if self
                    .chat
                    .post_repo(repo, &defer_confirmation(wait), Some(&thread))
                    .is_none()
                {
                    tracing::warn!(repo, "interaction: defer confirmation post failed");
                }
                self.audit("defer", repo, "ok");
            }
            Plan::Answer {
                verb,
                frame_id,
                payload,
            } => {
                self.reply(repo, verb, frame_id.as_deref(), payload);
            }
        }
    }

    fn route_text(&self, repo: &str, text: &str) {
        let trimmed = text.trim();
        if trimmed.is_empty() {
            return;
        }
        let lower = trimmed.to_lowercase();
        let mut rest: Option<&str> = None;
        for cmd in ["defer", "snooze"] {
            if let Some(suffix) = lower.strip_prefix(cmd) {
                if suffix.is_empty()
                    || suffix.starts_with(|c: char| c.is_whitespace() || c.is_ascii_digit())
                {
                    rest = Some(&trimmed[cmd.len()..]);
                    break;
                }
            }
        }
        if let Some(rest) = rest {
            let wait = parse_wait(rest).unwrap_or(DEFAULT_DEFER_WAIT);
            self.set_defer(repo, wait, false);
            return;
        }
        if let Some(wait) = parse_wait(trimmed) {
            self.set_defer(repo, wait, true);
            return;
        }
        let answer = {
            let mut questions = lock(&self.questions);
            let Some(p) = questions.get(repo) else { return };
            let method = p
                .frame
                .get("method")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();
            let approval = method == "select"
                && p.frame
                    .get("approval")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
            let (options, form_name) = match method.as_str() {
                "select" => (string_options(&p.frame), None),
                "form" => {
                    let (_, radios, name) =
                        parse_form(p.frame.get("html").and_then(Value::as_str).unwrap_or(""));
                    (radios.into_iter().map(|(label, _)| label).collect(), name)
                }
                _ => (Vec::new(), None),
            };
            let frame_id = p.frame_id.clone();
            let chosen = if let Ok(n) = trimmed.parse::<usize>() {
                n.checked_sub(1).and_then(|i| options.get(i).cloned())
            } else {
                options
                    .iter()
                    .find(|o| o.eq_ignore_ascii_case(trimmed))
                    .cloned()
                    .or_else(|| {
                        if approval {
                            None
                        } else {
                            Some(trimmed.to_owned())
                        }
                    })
            };
            let Some(chosen) = chosen else {
                tracing::debug!(
                    repo,
                    "interaction: text on an approval question ignored (✅/❌/numbers only)"
                );
                return;
            };
            questions.remove(repo);
            let payload = if method == "form" {
                let name = form_name.unwrap_or_else(|| "answer".to_owned());
                json!({"data": { name: chosen }})
            } else {
                json!({"value": chosen})
            };
            (frame_id, payload)
        };
        self.reply(repo, "answer", answer.0.as_deref(), answer.1);
    }

    fn set_defer(&self, repo: &str, wait: Duration, reschedule_only: bool) {
        let started = {
            let mut questions = lock(&self.questions);
            let Some(p) = questions.get_mut(repo) else {
                return;
            };
            match p.defer.as_mut() {
                None if !reschedule_only => {
                    p.defer = Some(Defer {
                        wait,
                        re_pings: 0,
                        due: p.delivered_at + wait,
                    });
                    true
                }
                None => return,
                Some(d) => {
                    d.wait = wait;
                    d.due = (self.now)() + wait;
                    false
                }
            }
        };
        if started {
            let thread = lock(&self.questions)
                .get(repo)
                .map(|p| p.thread_root.clone());
            if let Some(thread) = thread {
                if self
                    .chat
                    .post_repo(repo, &defer_confirmation(wait), Some(&thread))
                    .is_none()
                {
                    tracing::warn!(repo, "interaction: defer confirmation post failed");
                }
            }
            self.audit("defer", repo, "ok");
        }
    }
}

pub fn wire(
    bridge: &crate::bridge::Bridge,
    transport: &Arc<crate::slack::SlackTransport>,
    store: Arc<Store>,
) -> Arc<Interaction> {
    let chat: Arc<dyn InteractionChat> = transport.clone();
    let now: Arc<dyn Fn() -> Instant + Send + Sync> = Arc::new(Instant::now);
    let layer = Arc::new(Interaction::new(chat, bridge.sessions(), Some(store), now));
    bridge.attach_interaction(Arc::clone(&layer));
    let router: Arc<dyn InboundRouter> = layer.clone();
    transport.set_router(router);
    layer
}

impl InboundRouter for Interaction {
    fn route(&self, batch: InboundBatch<'_>) {
        for message in batch.messages {
            let repo = {
                let questions = lock(&self.questions);
                questions
                    .iter()
                    .find(|(repo, _)| repo_channel(repo) == batch.channel)
                    .map(|(repo, _)| repo.clone())
            };
            let Some(repo) = repo else { continue };
            let posted_ts = {
                lock(&self.questions)
                    .get(&repo)
                    .map(|p| p.posted_ts.clone())
            };
            let Some(posted_ts) = posted_ts else { continue };
            if message.get("ts").and_then(Value::as_str) == Some(posted_ts.as_str()) {
                if let Some(reactions) = message.get("reactions").and_then(Value::as_array) {
                    for reaction in reactions {
                        if let (Some(name), Some(user)) = (
                            reaction.get("name").and_then(Value::as_str),
                            reaction.get("user").and_then(Value::as_str),
                        ) {
                            self.route_reaction(&repo, name, user);
                        }
                    }
                }
            }
            if message.get("user").is_some() {
                if let Some(text) = message.get("text").and_then(Value::as_str) {
                    self.route_text(&repo, text);
                }
            }
        }
    }

    fn tick(&self) {
        let now = (self.now)();
        let snapshot: Vec<(String, String, String, Option<(u8, Instant)>)> = {
            let questions = lock(&self.questions);
            questions
                .iter()
                .map(|(repo, p)| {
                    (
                        repo.clone(),
                        p.posted_ts.clone(),
                        p.thread_root.clone(),
                        p.defer.as_ref().map(|d| (d.re_pings, d.due)),
                    )
                })
                .collect()
        };
        for (repo, posted_ts, thread_root, defer) in snapshot {
            match self.chat.reactions_of(&repo, &posted_ts) {
                Ok(reacts) => {
                    for (name, user) in reacts {
                        self.route_reaction(&repo, &name, &user);
                    }
                }
                Err(e) => {
                    tracing::warn!(repo = %repo, error = %e, "interaction: reaction fetch failed");
                }
            }
            let Some((re_pings, due)) = defer else {
                continue;
            };
            if now < due {
                continue;
            }
            if re_pings < MAX_RE_PINGS {
                let text = {
                    let mut questions = lock(&self.questions);
                    let Some(p) = questions.get_mut(&repo) else {
                        continue;
                    };
                    let Some(d) = p.defer.as_mut() else { continue };
                    d.re_pings += 1;
                    d.due = now + d.wait;
                    format!(
                        "reminder {}/{} — still blocked on: {}",
                        d.re_pings, MAX_RE_PINGS, p.title
                    )
                };
                if self
                    .chat
                    .post_repo(&repo, &text, Some(&thread_root))
                    .is_none()
                {
                    tracing::warn!(repo = %repo, "interaction: reminder post failed");
                }
            } else {
                let title = {
                    let mut questions = lock(&self.questions);
                    questions.remove(&repo).map(|p| p.title)
                };
                if let Some(title) = title {
                    lock(&self.digest).push(DigestItem {
                        repo: repo.clone(),
                        text: format!(
                            "deferred question exhausted its reminders — parked: {title}"
                        ),
                    });
                    lock(&self.stale).push(StaleBlocked {
                        repo: repo.clone(),
                        question: title.clone(),
                    });
                    self.audit("stale-blocked", &repo, "ok");
                }
            }
        }
    }
}

fn render_question(frame: &Value) -> String {
    let method = frame.get("method").and_then(Value::as_str).unwrap_or("");
    let mut title = frame
        .get("title")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_owned();
    let mut chips: Vec<(String, String)> = Vec::new();
    let mut approval = false;
    match method {
        "select" => {
            approval = frame
                .get("approval")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            chips = string_options(frame)
                .into_iter()
                .map(|o| (o.clone(), o))
                .collect();
        }
        "form" => {
            let (legend, radios, _) =
                parse_form(frame.get("html").and_then(Value::as_str).unwrap_or(""));
            if title.is_empty() {
                title = legend;
            }
            chips = radios;
        }
        _ => {}
    }
    let mut lines: Vec<String> = Vec::new();
    if !title.is_empty() {
        lines.push(title);
    }
    for (i, (label, _)) in chips.iter().enumerate() {
        lines.push(format!("{}. {}", i + 1, label));
    }
    if !chips.is_empty() && !approval {
        lines.push("other… — reply with your own answer".to_owned());
    }
    let footer = if approval {
        format!(
            "✅ approve · ❌ deny · 🕒 defer — reply a number for extended options — `defer <wait>` snoozes"
        )
    } else if chips.is_empty() {
        "🕒 defer — reply with your answer — `defer <wait>` snoozes".to_owned()
    } else {
        "🕒 defer — reply a number or text — `defer <wait>` snoozes".to_owned()
    };
    lines.push(footer);
    lines.join("\n")
}

fn parse_form(html: &str) -> (String, Vec<(String, String)>, Option<String>) {
    let legend = Regex::new(r"(?s)<legend[^>]*>(.*?)</legend>")
        .ok()
        .and_then(|re| {
            re.captures(html)
                .map(|c| strip_tags(&c[1]).trim().to_owned())
        })
        .unwrap_or_default();
    let mut radios: Vec<(String, String)> = Vec::new();
    let mut first_name: Option<String> = None;
    if let Ok(tag_re) = Regex::new(r"<input[^>]*>") {
        for tag in tag_re.find_iter(html) {
            let mut name: Option<String> = None;
            let mut value: Option<String> = None;
            let mut ty = String::new();
            if let Ok(attr_re) = Regex::new(r#"([a-zA-Z-]+)\s*=\s*"([^"]*)""#) {
                for caps in attr_re.captures_iter(tag.as_str()) {
                    match caps.get(1).map(|m| m.as_str()) {
                        Some("name") => name = caps.get(2).map(|m| m.as_str().to_owned()),
                        Some("value") => value = caps.get(2).map(|m| m.as_str().to_owned()),
                        Some("type") => {
                            ty = caps
                                .get(2)
                                .map(|m| m.as_str().to_owned())
                                .unwrap_or_default()
                        }
                        _ => {}
                    }
                }
            }
            if first_name.is_none() {
                first_name = name.clone();
            }
            if ty == "radio" || (ty.is_empty() && value.is_some()) {
                if let Some(value) = value {
                    radios.push((value.clone(), value));
                }
            }
        }
    }
    (legend, radios, first_name)
}

fn strip_tags(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut depth = 0usize;
    for c in text.chars() {
        match c {
            '<' => depth += 1,
            '>' if depth > 0 => depth -= 1,
            _ if depth == 0 => out.push(c),
            _ => {}
        }
    }
    out
}

fn string_options(frame: &Value) -> Vec<String> {
    frame
        .get("options")
        .and_then(Value::as_array)
        .map(|opts| {
            opts.iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default()
}

fn pick_option(frame: &Value, needle: &str) -> Option<String> {
    let options = string_options(frame);
    if options.is_empty() {
        return None;
    }
    options
        .iter()
        .find(|o| o.eq_ignore_ascii_case(needle))
        .cloned()
        .or_else(|| {
            options
                .iter()
                .find(|o| o.to_lowercase().contains(needle))
                .cloned()
        })
        .or_else(|| {
            if needle == "deny" {
                options.last().cloned()
            } else {
                options.first().cloned()
            }
        })
}

fn parse_wait(text: &str) -> Option<Duration> {
    let re = Regex::new(r"(\d+)\s*(h|m|s)").ok()?;
    let mut total = Duration::ZERO;
    let mut found = false;
    for caps in re.captures_iter(text) {
        let n: u64 = caps.get(1)?.as_str().parse().ok()?;
        let unit = match caps.get(2)?.as_str() {
            "h" => Duration::from_secs(n.saturating_mul(3600)),
            "m" => Duration::from_secs(n.saturating_mul(60)),
            _ => Duration::from_secs(n),
        };
        total += unit;
        found = true;
    }
    found.then_some(total).filter(|d| !d.is_zero())
}

fn fmt_dur(d: Duration) -> String {
    let secs = d.as_secs();
    let (h, m, s) = (secs / 3600, (secs % 3600) / 60, secs % 60);
    let mut out = String::new();
    if h > 0 {
        out.push_str(&format!("{h}h"));
    }
    if m > 0 {
        out.push_str(&format!("{m}m"));
    }
    if s > 0 && h == 0 {
        out.push_str(&format!("{s}s"));
    }
    if out.is_empty() {
        out.push_str("0s");
    }
    out
}

fn defer_confirmation(wait: Duration) -> String {
    format!(
        "🕒 snoozed — up to {MAX_RE_PINGS} reminders (every {} from delivery), then it drops to the digest + a stale-blocked mark. Reply `defer <wait>` to change the wait.",
        fmt_dur(wait)
    )
}

fn response_frame(frame_id: Option<&str>, payload: Value) -> Value {
    let mut frame = json!({"type": "extension_ui_response"});
    if let Some(id) = frame_id {
        frame["id"] = json!(id);
    }
    if let Some(fields) = payload.as_object() {
        for (key, value) in fields {
            frame[key] = value.clone();
        }
    }
    frame
}

#[cfg(test)]
#[cfg(unix)]
mod tests {
    use super::*;
    use crate::bridge::{Bridge, BridgeConfig, LogSink};
    use crate::config::RepoDecl;
    use crate::slack::fake::{FakeSlack, calls_of, test_cfg, token, wait_until};
    use crate::slack::{ReplyPin, SlackTransport};
    use std::fs;
    use std::os::unix::fs::PermissionsExt;

    const FAKE_CHILD: &str = r#"#!/bin/sh
if [ -n "$HLM_ITX_FRAME" ]; then printf '%s\n' "$HLM_ITX_FRAME"; fi
if [ -n "$HLM_ITX_SETTLE" ]; then printf '%s\n' '{"type":"session_settled"}'; fi
while IFS= read -r line; do
  if [ -n "$HLM_ITX_RELAY" ]; then printf '%s\n' "$line" >> "$HLM_ITX_RELAY"; fi
done
exit 0
"#;

    struct Harness {
        dir: tempfile::TempDir,
        fake: FakeSlack,
        bridge: Bridge,
        transport: Arc<SlackTransport>,
        interaction: Arc<Interaction>,
        store: Arc<Store>,
        clock: Arc<Mutex<Instant>>,
        relay: std::path::PathBuf,
    }

    impl Harness {
        fn start(frame: Option<&str>, settle: bool) -> Self {
            Self::start_with(frame, settle, Instant::now())
        }

        fn start_with(frame: Option<&str>, settle: bool, at: Instant) -> Self {
            let dir = tempfile::tempdir().expect("tmp");
            let relay = dir.path().join("relay.log");
            let relay_s = relay.display().to_string();
            let mut knobs = vec![("HLM_ITX_RELAY", relay_s.as_str())];
            if let Some(frame) = frame {
                knobs.push(("HLM_ITX_FRAME", frame));
            }
            if settle {
                knobs.push(("HLM_ITX_SETTLE", "1"));
            }
            let script = dir.path().join("fake-omp.sh");
            let mut body = String::from("#!/bin/sh\n");
            for (key, value) in &knobs {
                body.push_str(&format!("export {key}='{}'\n", value.replace('\'', "")));
            }
            body.push_str(FAKE_CHILD);
            fs::write(&script, body).expect("write fake");
            fs::set_permissions(&script, fs::Permissions::from_mode(0o700)).expect("chmod");

            let fake = FakeSlack::start();
            let mut cfg = test_cfg(&fake, vec!["webapp".to_owned()]);
            cfg.pin = ReplyPin {
                user_id: Some("U1".to_owned()),
                team_id: None,
            };
            let store = Arc::new(
                Store::open(&dir.path().join("monitor.db"), "test-node", &["basalt"])
                    .expect("open store"),
            );
            let transport =
                SlackTransport::start(cfg, token(), Some(Arc::clone(&store))).expect("start");
            let bridge = Bridge::new(
                BridgeConfig {
                    omp_bin: script.display().to_string(),
                    repos: vec![RepoDecl {
                        name: "webapp".to_owned(),
                        path: dir.path().to_path_buf(),
                        auto_start: true,
                        model: None,
                        engine: None,
                    }],
                    state_path: dir.path().join("state.json"),
                    session_dir: dir.path().join("sessions"),
                    backoff_base: Duration::from_millis(20),
                    backoff_cap: Duration::from_millis(100),
                    healthy_after: Duration::from_secs(1),
                    audit: None,
                },
                Arc::new(LogSink),
            );
            let clock = Arc::new(Mutex::new(at));
            let clock_fn: Arc<dyn Fn() -> Instant + Send + Sync> = {
                let clock = Arc::clone(&clock);
                Arc::new(move || *lock(&clock))
            };
            let chat: Arc<dyn InteractionChat> = transport.clone();
            let interaction = Arc::new(Interaction::new(
                chat,
                bridge.sessions(),
                Some(Arc::clone(&store)),
                clock_fn,
            ));
            bridge.attach_interaction(Arc::clone(&interaction));
            transport.set_router(interaction.clone());
            bridge.start();
            Self {
                dir,
                fake,
                bridge,
                transport,
                interaction,
                store,
                clock,
                relay,
            }
        }

        fn advance(&self, by: Duration) {
            *lock(&self.clock) += by;
        }

        fn question_post(&self) -> String {
            calls_of(&self.fake.state, "chat.postMessage")
                .iter()
                .find(|c| c.params["channel"] == json!("Crepo-webapp"))
                .map(|c| c.params["text"].as_str().unwrap_or_default().to_owned())
                .unwrap_or_default()
        }

        fn posts(&self) -> Vec<String> {
            calls_of(&self.fake.state, "chat.postMessage")
                .iter()
                .filter(|c| c.params["channel"] == json!("Crepo-webapp"))
                .map(|c| c.params["text"].as_str().unwrap_or_default().to_owned())
                .collect()
        }

        fn relay_lines(&self) -> Vec<String> {
            fs::read_to_string(&self.relay)
                .unwrap_or_default()
                .lines()
                .map(str::to_owned)
                .collect()
        }

        fn audit_verbs(&self) -> Vec<String> {
            self.store
                .audit_events(50)
                .expect("events")
                .iter()
                .map(|r| r.verb.clone().unwrap_or_default())
                .collect()
        }

        fn stop(self) {
            self.bridge.stop();
            self.transport.stop();
        }
    }

    const APPROVAL_FRAME: &str = r#"{"type":"extension_ui_request","id":"q1","method":"select","title":"Allow tool: bash\nCommand: echo hello-from-probe","options":["Approve","Approve bash for this session","Deny"],"approval":true}"#;

    fn wait_for_question(h: &Harness) {
        assert!(
            wait_until(Duration::from_secs(5), || !h.question_post().is_empty()),
            "the question never delivered: {:?}",
            h.posts()
        );
    }

    #[test]
    fn the_question_delivers_command_text_first_with_chips_and_affordances() {
        let h = Harness::start(Some(APPROVAL_FRAME), false);
        wait_for_question(&h);
        let text = h.question_post();
        let cmd = text
            .find("Command: echo hello-from-probe")
            .expect("command text");
        let chip = text.find("1. Approve").expect("chip");
        let react = text.find('✅').expect("affordance");
        assert!(cmd < chip && chip < react, "ordering: {text}");
        assert!(text.contains("2. Approve bash for this session"), "{text}");
        assert!(text.contains("3. Deny"), "{text}");
        assert!(text.contains("🕒 defer"), "{text}");
        assert!(
            calls_of(&h.fake.state, "chat.postMessage")
                .iter()
                .all(|c| c.params.get("blocks").is_none()),
            "a post carried Block Kit"
        );
        h.stop();
    }

    #[test]
    fn a_pinned_approve_reaction_routes_the_response_frame() {
        let h = Harness::start(Some(APPROVAL_FRAME), false);
        wait_for_question(&h);
        h.fake.state.reacts.lock().expect("reacts").insert(
            "0000000000.000001".to_owned(),
            vec![json!({"name": "white_check_mark", "users": ["U1"]})],
        );
        assert!(
            wait_until(Duration::from_secs(5), || h.relay_lines().iter().any(|l| l
                .contains("extension_ui_response")
                && l.contains("Approve"))),
            "the approve never reached the session: {:?}",
            h.relay_lines()
        );
        let line = h
            .relay_lines()
            .into_iter()
            .find(|l| l.contains("extension_ui_response"))
            .expect("line");
        let frame: Value = serde_json::from_str(line.trim()).expect("frame json");
        assert_eq!(frame["id"], json!("q1"));
        assert_eq!(frame["value"], json!("Approve"));
        assert!(
            h.audit_verbs().contains(&"approve".to_owned()),
            "{:?}",
            h.audit_verbs()
        );
        h.stop();
    }

    #[test]
    fn a_deny_reaction_denies_and_an_unpinned_reactor_is_ignored() {
        let h = Harness::start(Some(APPROVAL_FRAME), false);
        wait_for_question(&h);
        h.fake.state.reacts.lock().expect("reacts").insert(
            "0000000000.000001".to_owned(),
            vec![json!({"name": "white_check_mark", "users": ["U2"]})],
        );
        std::thread::sleep(Duration::from_millis(150));
        assert!(
            h.relay_lines()
                .iter()
                .all(|l| !l.contains("extension_ui_response")),
            "an unpinned reactor routed: {:?}",
            h.relay_lines()
        );
        h.fake.state.reacts.lock().expect("reacts").insert(
            "0000000000.000001".to_owned(),
            vec![json!({"name": "x", "users": ["U1"]})],
        );
        assert!(
            wait_until(Duration::from_secs(5), || h
                .relay_lines()
                .iter()
                .any(|l| l.contains("extension_ui_response") && l.contains("Deny"))),
            "the deny never reached the session: {:?}",
            h.relay_lines()
        );
        let line = h
            .relay_lines()
            .into_iter()
            .find(|l| l.contains("extension_ui_response"))
            .expect("line");
        let frame: Value = serde_json::from_str(line.trim()).expect("frame json");
        assert_eq!(frame["value"], json!("Deny"));
        assert!(h.audit_verbs().contains(&"deny".to_owned()));
        h.stop();
    }

    #[test]
    fn numbered_text_selects_frames_and_free_form_asks_the_tool() {
        let mc = r#"{"type":"extension_ui_request","id":"q2","method":"select","title":"Pick a database","options":["SQLite","Postgres"]}"#;
        let h = Harness::start(Some(mc), false);
        wait_for_question(&h);
        let text = h.question_post();
        assert!(
            text.contains("1. SQLite") && text.contains("2. Postgres"),
            "{text}"
        );
        assert!(text.contains("other…"), "{text}");
        h.fake.state.histories.lock().expect("hist").insert(
            "Crepo-webapp".to_owned(),
            vec![json!({"ts": "200.001", "user": "U1", "team": "T1", "text": "2"})],
        );
        assert!(
            wait_until(Duration::from_secs(5), || h.relay_lines().iter().any(|l| l
                .contains("extension_ui_response")
                && l.contains("Postgres"))),
            "the numbered answer never routed: {:?}",
            h.relay_lines()
        );
        h.stop();

        let form = r#"{"type":"extension_ui_request","id":"q3","method":"form","html":"<form><legend>tea or coffee?</legend><input type=\"radio\" name=\"drink\" value=\"tea\"><input type=\"radio\" name=\"drink\" value=\"coffee\"></form>"}"#;
        let h = Harness::start(Some(form), false);
        wait_for_question(&h);
        let text = h.question_post();
        assert!(text.contains("tea or coffee?"), "{text}");
        assert!(
            text.contains("1. tea") && text.contains("2. coffee"),
            "{text}"
        );
        assert!(
            !text.contains("<input") && !text.contains("<form"),
            "raw HTML leaked: {text}"
        );
        h.fake.state.histories.lock().expect("hist").insert(
            "Crepo-webapp".to_owned(),
            vec![json!({"ts": "200.002", "user": "U1", "team": "T1", "text": "whatever"})],
        );
        assert!(
            wait_until(Duration::from_secs(5), || h.relay_lines().iter().any(|l| l
                .contains("extension_ui_response")
                && l.contains("whatever"))),
            "the free-form answer never routed: {:?}",
            h.relay_lines()
        );
        let line = h
            .relay_lines()
            .into_iter()
            .find(|l| l.contains("extension_ui_response"))
            .expect("line");
        let frame: Value = serde_json::from_str(line.trim()).expect("frame json");
        assert_eq!(frame["data"]["drink"], json!("whatever"));
        h.stop();
    }

    #[test]
    fn defer_snoozes_three_times_from_delivery_then_drops_to_digest_and_stale() {
        let h = Harness::start(Some(APPROVAL_FRAME), false);
        wait_for_question(&h);
        h.fake.state.reacts.lock().expect("reacts").insert(
            "0000000000.000001".to_owned(),
            vec![json!({"name": "clock3", "users": ["U1"]})],
        );
        assert!(
            wait_until(Duration::from_secs(5), || h
                .posts()
                .iter()
                .any(|t| t.contains("snoozed"))),
            "the snooze confirmation never posted: {:?}",
            h.posts()
        );
        h.advance(DEFAULT_DEFER_WAIT - Duration::from_secs(60));
        std::thread::sleep(Duration::from_millis(100));
        assert!(
            !h.posts().iter().any(|t| t.contains("reminder ")),
            "a reminder fired early: {:?}",
            h.posts()
        );
        h.advance(Duration::from_secs(60));
        assert!(
            wait_until(Duration::from_secs(5), || h
                .posts()
                .iter()
                .any(|t| t.contains("reminder 1/3"))),
            "reminder 1 never posted: {:?}",
            h.posts()
        );
        h.advance(DEFAULT_DEFER_WAIT);
        assert!(
            wait_until(Duration::from_secs(5), || h
                .posts()
                .iter()
                .any(|t| t.contains("reminder 2/3"))),
            "reminder 2 never posted: {:?}",
            h.posts()
        );
        h.advance(DEFAULT_DEFER_WAIT);
        assert!(
            wait_until(Duration::from_secs(5), || h
                .posts()
                .iter()
                .any(|t| t.contains("reminder 3/3"))),
            "reminder 3 never posted: {:?}",
            h.posts()
        );
        h.advance(DEFAULT_DEFER_WAIT);
        assert!(
            wait_until(Duration::from_secs(5), || !h
                .interaction
                .stale_blocked()
                .is_empty()),
            "the stale-blocked mark never landed"
        );
        let digest = h.interaction.drain_digest();
        assert_eq!(digest.len(), 1, "{digest:?}");
        assert_eq!(digest[0].repo, "webapp");
        assert!(
            digest[0].text.contains("Allow tool: bash"),
            "{}",
            digest[0].text
        );
        assert!(h.audit_verbs().contains(&"stale-blocked".to_owned()));
        h.advance(DEFAULT_DEFER_WAIT * 2);
        std::thread::sleep(Duration::from_millis(100));
        assert!(
            h.posts().iter().filter(|t| t.contains("reminder ")).count() <= 3,
            "a fourth reminder fired: {:?}",
            h.posts()
        );
        h.stop();
    }

    #[test]
    fn a_chosen_wait_reschedules_and_answering_cancels_the_chain() {
        let h = Harness::start(Some(APPROVAL_FRAME), false);
        wait_for_question(&h);
        h.fake.state.histories.lock().expect("hist").insert(
            "Crepo-webapp".to_owned(),
            vec![json!({"ts": "200.003", "user": "U1", "team": "T1", "text": "defer 2h"})],
        );
        assert!(
            wait_until(Duration::from_secs(5), || h
                .posts()
                .iter()
                .any(|t| t.contains("snoozed") && t.contains("2h"))),
            "the 2h snooze never posted: {:?}",
            h.posts()
        );
        h.advance(DEFAULT_DEFER_WAIT);
        std::thread::sleep(Duration::from_millis(100));
        assert!(
            !h.posts().iter().any(|t| t.contains("reminder ")),
            "the default wait overrode the chosen one: {:?}",
            h.posts()
        );
        h.advance(Duration::from_secs(5400));
        assert!(
            wait_until(Duration::from_secs(5), || h
                .posts()
                .iter()
                .any(|t| t.contains("reminder 1/3"))),
            "reminder 1 never posted at the chosen wait: {:?}",
            h.posts()
        );
        h.fake.state.reacts.lock().expect("reacts").insert(
            "0000000000.000001".to_owned(),
            vec![json!({"name": "white_check_mark", "users": ["U1"]})],
        );
        assert!(
            wait_until(Duration::from_secs(5), || h
                .relay_lines()
                .iter()
                .any(|l| l.contains("extension_ui_response"))),
            "the answer never routed: {:?}",
            h.relay_lines()
        );
        let before = h.posts().iter().filter(|t| t.contains("reminder ")).count();
        h.advance(DEFAULT_DEFER_WAIT * 4);
        std::thread::sleep(Duration::from_millis(100));
        assert_eq!(
            h.posts().iter().filter(|t| t.contains("reminder ")).count(),
            before,
            "the chain survived the answer"
        );
        h.stop();
    }

    #[test]
    fn a_reaction_on_an_unregistered_message_steers_nothing() {
        let h = Harness::start(Some(APPROVAL_FRAME), false);
        wait_for_question(&h);
        h.fake.state.reacts.lock().expect("reacts").insert(
            "999.999".to_owned(),
            vec![json!({"name": "white_check_mark", "users": ["U1"]})],
        );
        std::thread::sleep(Duration::from_millis(150));
        assert!(
            h.relay_lines()
                .iter()
                .all(|l| !l.contains("extension_ui_response")),
            "an unregistered ✅ routed: {:?}",
            h.relay_lines()
        );
        h.stop();
    }

    #[test]
    fn a_settled_turn_clears_the_question() {
        let h = Harness::start(Some(APPROVAL_FRAME), true);
        wait_for_question(&h);
        h.fake.state.reacts.lock().expect("reacts").insert(
            "0000000000.000001".to_owned(),
            vec![json!({"name": "white_check_mark", "users": ["U1"]})],
        );
        std::thread::sleep(Duration::from_millis(150));
        assert!(
            h.relay_lines()
                .iter()
                .all(|l| !l.contains("extension_ui_response")),
            "a settled question still routed: {:?}",
            h.relay_lines()
        );
        h.stop();
    }

    #[test]
    fn unit_rendering_and_parsing_hold_the_spec_vocabulary() {
        let frame: Value = serde_json::from_str(APPROVAL_FRAME).expect("frame");
        assert_eq!(pick_option(&frame, "approve").as_deref(), Some("Approve"));
        assert_eq!(pick_option(&frame, "deny").as_deref(), Some("Deny"));
        assert_eq!(parse_wait("30m"), Some(Duration::from_secs(1800)));
        assert_eq!(parse_wait("1h30m"), Some(Duration::from_secs(5400)));
        assert_eq!(parse_wait("2"), None);
        assert_eq!(parse_wait("soon"), None);
        assert_eq!(fmt_dur(Duration::from_secs(5400)), "1h30m");
        let form = json!({"method": "form", "html": "<form><legend>tea or coffee?</legend><input type=\"radio\" name=\"drink\" value=\"tea\"><input type=\"radio\" name=\"drink\" value=\"coffee\"></form>"});
        let text = render_question(&form);
        assert!(
            text.contains("tea or coffee?") && text.contains("1. tea"),
            "{text}"
        );
        assert!(!text.contains("<input"), "{text}");
    }
}
