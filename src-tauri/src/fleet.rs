//! Goals + spin-up: the fleet manager (#107, umbrella #57 Family 7).
//!
//! The fleet manager is the bridge-side half of the agent-orchestration
//! family. It sits as the **outermost inbound router** — transport →
//! fleet → routing (#105) → interaction (#104) — so a top-level post in
//! a served repo's channel is read as a Goal before the routing/interaction
//! layers ever see it, and `#fleet` commands never reach them at all.
//!
//! Three responsibilities, all driven off the same two seams:
//!
//! - **[`InboundRouter::route`]** — a top-level user post in a `#repo-*`
//!   channel is a goal: doorbell the live session (prompt idle / steer
//!   mid-turn), resume a spun-down one, wake the home-repo orchestrator
//!   for an unserved repo, or spool while the session is down. A `#fleet`
//!   message is a spin-up command: user-posted runs immediately,
//!   agent-posted waits for the user's ✅ on a Spin-up proposal.
//! - **[`InboundRouter::tick`]** — the idle-timeout clock (spin a served
//!   session down past the timeout; the home repo is exempt), proposal
//!   expiry + ✅/❌ polling, and spool attachment at wake.
//! - **The Bridge** — session liveness, the doorbell write side, spin-up
//!   (guarded against an in-Node double spawn), and the idle spin-down.
//!
//! Gating (spec §Safety): every agent-posted spin-up waits for the user's
//! ✅ on a Bridge-proposed Spin-up proposal; a user-posted `/fleet spin`
//! runs immediately (a takeover attacker *is* the pinned user, so a
//! confirmation adds nothing — the command text renders before the human
//! reacts). Idle-timeout resume is not a spin-up. Impersonation is inert:
//! ✅ counts only on a Bridge-posted proposal, and the reaction path is
//! pin-filtered upstream (#103).

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::Value;

use crate::audit::record_agent;
use crate::bridge::{Bridge, lock};
use crate::config::RepoDecl;
use crate::interaction::{InboundBatch, InboundRouter, InteractionChat, REACT_APPROVE, REACT_DENY};
use crate::routing::DIGEST_COMMAND;
use crate::slack::{BRIDGE_MARKER, CHANNEL_FLEET, SlackTransport, repo_channel};
use crate::store::Store;

/// A goal: a top-level post in a repo's channel (glossary: Goal). The
/// `ts` seeds the goal→thread mapping; spooled goals attach at wake.
#[derive(Clone)]
struct Goal {
    ts: String,
    text: String,
}

/// A parsed spin-up command (#107). `repo` is required; `node`, `model`,
/// and `engine` fall back to config defaults when unnamed.
struct SpinCommand {
    repo: String,
    node: Option<String>,
    model: Option<String>,
    engine: Option<String>,
}

/// An agent-posted spin-up awaiting the user's ✅ (glossary: Spin-up
/// proposal). The ✅ authorizes only this proposal; past `posted_at +
/// ttl` an expiry note posts and the proposal drops.
struct Proposal {
    repo: String,
    model: Option<String>,
    engine: Option<String>,
    posted_ts: String,
    posted_at: Instant,
}

/// The fleet manager (#107): goal doorbells, `#fleet` spin-up commands,
/// and the idle-timeout spin-down. Holds the Bridge (the session control
/// plane) and the transport (the post/reaction plane); delegates the
/// messages it does not consume to the next router (routing #105).
pub struct FleetManager {
    bridge: Arc<Bridge>,
    transport: Arc<SlackTransport>,
    next: Arc<dyn InboundRouter>,
    repos: Vec<RepoDecl>,
    node_name: String,
    home_repo: Option<String>,
    idle_timeout: Duration,
    proposal_ttl: Duration,
    audit: Option<Arc<Store>>,
    /// repo → goals spooled while the session is down (attach at wake).
    spool: Mutex<BTreeMap<String, Vec<Goal>>>,
    /// repo → the latest goal (a Spin-up proposal's excerpt source).
    last_goal: Mutex<BTreeMap<String, Goal>>,
    /// Agent-posted spin-up proposals awaiting ✅/❌/expiry.
    proposals: Mutex<Vec<Proposal>>,
}

impl FleetManager {
    /// Build a fleet manager: the session control plane ([`Bridge`]), the
    /// post/reaction plane ([`SlackTransport`]), the next router to
    /// delegate to (routing #105), the declared repos, this Node's name,
    /// the optional home-repo orchestrator, the idle timeout, the
    /// proposal TTL, and the audit store.
    pub fn new(
        bridge: Arc<Bridge>,
        transport: Arc<SlackTransport>,
        next: Arc<dyn InboundRouter>,
        repos: Vec<RepoDecl>,
        node_name: String,
        home_repo: Option<String>,
        idle_timeout: Duration,
        proposal_ttl: Duration,
        audit: Option<Arc<Store>>,
    ) -> Self {
        Self {
            bridge,
            transport,
            next,
            repos,
            node_name,
            home_repo,
            idle_timeout,
            proposal_ttl,
            audit,
            spool: Mutex::new(BTreeMap::new()),
            last_goal: Mutex::new(BTreeMap::new()),
            proposals: Mutex::new(Vec::new()),
        }
    }

    /// The declared repo a `#repo-<name>` channel belongs to.
    fn repo_of_channel(&self, channel: &str) -> Option<&str> {
        self.repos
            .iter()
            .map(|r| r.name.as_str())
            .find(|repo| repo_channel(repo) == channel)
    }

    /// The declared repo matching a (possibly mis-cased) name.
    fn declared_repo(&self, name: &str) -> Option<&RepoDecl> {
        self.repos
            .iter()
            .find(|r| r.name.eq_ignore_ascii_case(name))
    }

    // ── goals ─────────────────────────────────────────────────────────

    /// A top-level post in a served repo's channel is a goal (#107) —
    /// unless it is a thread reply (an answer), the on-demand digest
    /// trigger (#105), a bot post, or empty. Returns whether the message
    /// was consumed as a goal.
    fn maybe_goal(&self, repo: &str, message: &Value) -> bool {
        // Thread replies are answers/reactions, not goals.
        if message.get("thread_ts").is_some() || message.get("parent_ts").is_some() {
            return false;
        }
        // Goals are user posts (pinned upstream); bot posts carry no user.
        if message.get("user").is_none() {
            return false;
        }
        let Some(text) = message.get("text").and_then(Value::as_str) else {
            return false;
        };
        let text = text.trim();
        if text.is_empty() || text.eq_ignore_ascii_case(DIGEST_COMMAND) {
            return false;
        }
        let Some(ts) = message.get("ts").and_then(Value::as_str) else {
            return false;
        };
        self.deliver_goal(repo, ts, text);
        true
    }

    /// Deliver a goal to its repo's session: doorbell a live session
    /// (prompt idle / steer mid-turn), resume a spun-down or crashed one,
    /// wake the home-repo orchestrator for an unserved repo, or spool
    /// while the session is down (attach at wake).
    fn deliver_goal(&self, repo: &str, ts: &str, text: &str) {
        // The latest goal feeds a Spin-up proposal's excerpt.
        lock(&self.last_goal).insert(
            repo.to_owned(),
            Goal {
                ts: ts.to_owned(),
                text: text.to_owned(),
            },
        );
        let goal = || Goal {
            ts: ts.to_owned(),
            text: text.to_owned(),
        };

        // 1. Served: doorbell the live session directly (no home-repo hop).
        if self.bridge.has_live_session(repo) {
            if self.doorbell(repo, text) {
                // Goal→thread mapping (#107 feeds #104's seam): the goal
                // post is the repo's active thread.
                self.transport.record_question_thread(repo, ts);
            } else {
                self.spool_goal(repo, goal());
            }
            return;
        }

        // 2. Resumable (spun down or crashed with a session): resume it —
        //    idle-timeout resume is not a spin-up, so ungated — and spool
        //    the goal to attach at wake.
        if let Some(session_id) = self.bridge.persisted_session(repo) {
            let _ = self.bridge.spin_up(repo, Some(session_id));
            self.spool_goal(repo, goal());
            return;
        }

        // 3. Auto-start but down with no session yet: the supervisor is
        //    bringing it back; spool (the spin-up guard refuses a
        //    duplicate, so this is a no-op while it respawns).
        if self.declared_repo(repo).is_some_and(|decl| decl.auto_start) {
            let _ = self.bridge.spin_up(repo, None);
            self.spool_goal(repo, goal());
            return;
        }

        // 4. Unserved on-demand repo: wake the home-repo orchestrator
        //    (unless this IS the home repo), and spool the goal so it
        //    attaches if the repo is spun up.
        if let Some(home) = self.home_repo.as_deref() {
            if home != repo && self.declared_repo(home).is_some() {
                self.wake_home(home, repo, text);
                self.spool_goal(repo, goal());
                return;
            }
        }
        // No home to wake: spool for the repo.
        self.spool_goal(repo, goal());
    }

    /// Doorbell a live session: prompt when idle, steer mid-turn (#107).
    /// Returns whether the write landed (a session that died mid-doorbell
    /// reports false; the caller spools).
    fn doorbell(&self, repo: &str, message: &str) -> bool {
        let result = if self.bridge.turn_active(repo) {
            self.bridge.steer(repo, message)
        } else {
            self.bridge.prompt(repo, message)
        };
        if let Err(e) = result {
            tracing::warn!(repo, error = %e, "fleet: doorbell failed");
            return false;
        }
        true
    }

    /// Wake the home-repo orchestrator about a goal in an unserved repo
    /// (#107): doorbell its session so it decides — spin up, ask the
    /// user for Node/Model in-channel, or answer that no work is needed.
    fn wake_home(&self, home: &str, repo: &str, goal: &str) {
        let wake = format!(
            "unserved repo `{repo}` received a goal: {goal}\n\
             Decide: spin it up (`#fleet` spinup repo={repo} …), ask the \
             user for Node/Model in #{ch}, or answer that the repo needs no work.",
            repo = repo,
            goal = goal,
            ch = repo_channel(repo),
        );
        if self.bridge.has_live_session(home) {
            self.doorbell(home, &wake);
        } else {
            // Home is auto-start: the supervisor brings it back; the wake
            // spools to attach at wake.
            self.spool_goal(
                home,
                Goal {
                    ts: String::new(),
                    text: wake,
                },
            );
        }
    }

    fn spool_goal(&self, repo: &str, goal: Goal) {
        lock(&self.spool)
            .entry(repo.to_owned())
            .or_default()
            .push(goal);
    }

    // ── #fleet spin-up commands ───────────────────────────────────────

    /// One `#fleet` message: a spin-up command (user → immediate, agent →
    /// gated proposal) or noise (ignored + audited). The Bridge's own ◆
    /// posts are not inbound commands.
    fn handle_fleet_message(&self, message: &Value) {
        let Some(raw) = message.get("text").and_then(Value::as_str) else {
            return;
        };
        let raw = raw.trim();
        if raw.starts_with(BRIDGE_MARKER) {
            return;
        }
        // Agent posts are stamped `[repo] ` by the tool wrapper (#84);
        // strip it before parsing. User posts are unstamped.
        let text = strip_agent_stamp(raw);
        let agent_posted = message.get("user").is_none();

        let Some(cmd) = parse_spinup(&text) else {
            // Unknown command: ignored + audited (#107), never posted.
            self.audit_command("ignored");
            return;
        };

        // Node: this Bridge acts only for its own Node; an undeclared
        // Node draws an error post (#107 AC5).
        let node = cmd.node.clone().unwrap_or_else(|| self.node_name.clone());
        if !node.eq_ignore_ascii_case(&self.node_name) {
            self.post_fleet(&format!(
                "node `{node}` is not declared on this Node (`{}`)",
                self.node_name
            ));
            self.audit_command("rejected");
            return;
        }
        // Repo: must be declared on this Node.
        let Some(decl) = self.declared_repo(&cmd.repo) else {
            self.post_fleet(&format!("repo `{}` is not declared on this Node", cmd.repo));
            self.audit_command("rejected");
            return;
        };
        let repo = decl.name.clone();
        // Defaults: model/engine from the repo declaration when unnamed.
        let model = cmd.model.clone().or_else(|| decl.model.clone());
        let engine = cmd.engine.clone().or_else(|| decl.engine.clone());

        if agent_posted {
            // Agent-posted spin-up: gated behind the user's ✅ (#107).
            self.propose_spinup(&repo, &node, model, engine);
            self.audit_command("ok");
        } else {
            // User-posted spin-up: runs immediately (#107).
            self.execute_spinup(&repo, model, engine);
            self.audit_command("ok");
        }
    }

    /// Post a Spin-up proposal in the repo channel (#107): repo, node,
    /// model, goal excerpt. The user's ✅ authorizes it, ❌ declines, and
    /// expiry posts an expiry note.
    fn propose_spinup(
        &self,
        repo: &str,
        node: &str,
        model: Option<String>,
        engine: Option<String>,
    ) {
        let goal_excerpt = lock(&self.last_goal).get(repo).map(|g| g.text.clone());
        let mut text = format!(
            "Spin-up proposal — repo `{repo}`, node `{node}`, model `{}`",
            model.as_deref().unwrap_or("(unset)")
        );
        if let Some(engine) = &engine {
            text.push_str(&format!(", engine `{engine}`"));
        }
        if let Some(excerpt) = &goal_excerpt {
            text.push_str(&format!(
                "\ngoal: {}",
                excerpt.chars().take(200).collect::<String>()
            ));
        }
        text.push_str(&format!(
            "\nReact ✅ to authorize (expires in {}), ❌ to decline.",
            fmt_duration(self.proposal_ttl)
        ));
        match self
            .transport
            .post_bridge_ts(&repo_channel(repo), &text, None)
        {
            Ok(ts) => {
                lock(&self.proposals).push(Proposal {
                    repo: repo.to_owned(),
                    model,
                    engine,
                    posted_ts: ts,
                    posted_at: Instant::now(),
                });
                self.audit_spinup(repo, "proposed");
            }
            Err(e) => {
                tracing::error!(repo, error = %e, "fleet: spin-up proposal post failed");
            }
        }
    }

    /// Spin up (or resume) a repo's session (#107): user-posted
    /// (immediate) or proposal-approved. A repo already supervised is
    /// refused — the double spin-up is the user's doing, visible in
    /// Slack, never a silent in-Node duplicate.
    fn execute_spinup(&self, repo: &str, _model: Option<String>, _engine: Option<String>) {
        // Resume a persisted session if one exists; else fresh.
        let resume = self.bridge.persisted_session(repo);
        match self.bridge.spin_up(repo, resume) {
            Ok(()) => {
                tracing::info!(repo, "fleet: spin-up executed");
            }
            Err(crate::bridge::BridgeError::Supervised { .. }) => {
                // Already supervised: visible, not arbitrated.
                self.post_fleet(&format!("repo `{repo}` already has a live session"));
            }
            Err(e) => {
                tracing::error!(repo, error = %e, "fleet: spin-up failed");
                self.post_fleet(&format!("spin-up for repo `{repo}` failed"));
            }
        }
    }

    // ── tick: idle, proposals, spool ──────────────────────────────────

    /// Attach spooled goals to repos whose sessions are now live (#107:
    /// goals posted before wake attach at wake), resuming a resumable
    /// repo that still has goals waiting.
    fn attach_spooled(&self) {
        let spool = std::mem::take(&mut *lock(&self.spool));
        let mut still: BTreeMap<String, Vec<Goal>> = BTreeMap::new();
        for (repo, goals) in spool {
            if self.bridge.has_live_session(&repo) {
                for goal in &goals {
                    self.doorbell(&repo, &goal.text);
                }
                // The newest goal seeds the repo's thread.
                if let Some(newest) = goals.last() {
                    if !newest.ts.is_empty() {
                        self.transport.record_question_thread(&repo, &newest.ts);
                    }
                }
            } else if let Some(session_id) = self.bridge.persisted_session(&repo) {
                // Resumable (spun down / crashed): resume; keep spooled.
                let _ = self.bridge.spin_up(&repo, Some(session_id));
                still.insert(repo, goals);
            } else {
                // Still down with nothing to resume: keep spooled.
                still.insert(repo, goals);
            }
        }
        *lock(&self.spool) = still;
    }

    /// Check pending proposals: ✅ approves (spin up), ❌ declines, past
    /// the TTL an expiry note posts (#107). The reaction path is
    /// pin-filtered upstream (#103), so ✅ counts only from the pinned
    /// user on the Bridge-posted proposal.
    fn check_proposals(&self) {
        let now = Instant::now();
        let pending = std::mem::take(&mut *lock(&self.proposals));
        let mut keep: Vec<Proposal> = Vec::new();
        for p in pending {
            // Expiry first: a stale proposal is dropped with a note.
            if now.duration_since(p.posted_at) > self.proposal_ttl {
                let _ = self.transport.post_bridge(
                    &repo_channel(&p.repo),
                    &format!(
                        "Spin-up proposal for repo `{}` expired — no ✅ within {}.",
                        p.repo,
                        fmt_duration(self.proposal_ttl)
                    ),
                    None,
                );
                self.audit_spinup(&p.repo, "expired");
                continue;
            }
            let mut consumed = false;
            if let Ok(reacts) = self.transport.reactions_of(&p.repo, &p.posted_ts) {
                if reacts
                    .iter()
                    .any(|(name, _)| REACT_APPROVE.contains(&name.as_str()))
                {
                    self.execute_spinup(&p.repo, p.model.clone(), p.engine.clone());
                    self.audit_spinup(&p.repo, "approved");
                    consumed = true;
                } else if reacts
                    .iter()
                    .any(|(name, _)| REACT_DENY.contains(&name.as_str()))
                {
                    self.audit_spinup(&p.repo, "declined");
                    consumed = true;
                }
            }
            if !consumed {
                keep.push(p);
            }
        }
        *lock(&self.proposals) = keep;
    }

    /// Spin down served sessions idle past the timeout (#107). The
    /// home-repo orchestrator is exempt — the fleet manager stays up.
    fn check_idle(&self) {
        for decl in &self.repos {
            let repo = decl.name.as_str();
            if self.home_repo.as_deref() == Some(repo) {
                continue;
            }
            if !self.bridge.has_live_session(repo) {
                continue;
            }
            // No frame seen yet: not idle (the session is still coming up).
            let Some(last) = self.bridge.last_activity(repo) else {
                continue;
            };
            if last.elapsed() > self.idle_timeout {
                tracing::info!(repo, "fleet: idle timeout — spinning down");
                self.bridge.request_spin_down(repo);
            }
        }
    }

    // ── posting + audit helpers ───────────────────────────────────────

    fn post_fleet(&self, text: &str) {
        if let Err(e) = self.transport.post_bridge(CHANNEL_FLEET, text, None) {
            tracing::error!(error = %e, "fleet: #fleet post failed");
        }
    }

    fn audit_command(&self, result: &str) {
        if let Some(store) = &self.audit {
            record_agent(store, "command", Some(CHANNEL_FLEET), None, result);
        }
    }

    fn audit_spinup(&self, repo: &str, result: &str) {
        if let Some(store) = &self.audit {
            record_agent(store, "spin-up", Some(repo), None, result);
        }
    }
}

impl InboundRouter for FleetManager {
    fn route(&self, batch: InboundBatch<'_>) {
        // `#fleet` is the control bus: every message is a spin-up command
        // or noise; the Bridge's own ◆ posts are not inbound.
        if batch.channel == CHANNEL_FLEET {
            for message in batch.messages {
                self.handle_fleet_message(message);
            }
            return;
        }
        let repo = self.repo_of_channel(batch.channel).map(str::to_owned);
        let mut passthrough: Vec<Value> = Vec::new();
        for message in batch.messages {
            let consumed = repo
                .as_deref()
                .is_some_and(|repo| self.maybe_goal(repo, message));
            if !consumed {
                passthrough.push(message.clone());
            }
        }
        if !passthrough.is_empty() {
            self.next.route(InboundBatch {
                channel: batch.channel,
                messages: &passthrough,
            });
        }
    }

    fn tick(&self) {
        self.attach_spooled();
        self.check_proposals();
        self.check_idle();
        self.next.tick();
    }
}

/// Parse a spin-up command (#107). Two forms ride `#fleet`:
/// - `/fleet spin <repo> [on <node>] [with <model>]` — the `#fleet` format
///   (spec §Safety); unnamed Node/Model fill from config defaults.
/// - `spinup repo=X node=Y model=Z engine=W` — the home orchestrator's
///   fleet command (spec §Spin-up/spin-down); engine/model optional.
///
/// Returns `None` for anything else (an unknown command: ignored +
/// audited by the caller).
fn parse_spinup(text: &str) -> Option<SpinCommand> {
    let text = text.trim();
    if let Some(rest) = text.strip_prefix("/fleet") {
        let mut rest = rest.trim();
        rest = rest.strip_prefix("spin")?.trim_start();
        let mut repo: Option<String> = None;
        let mut node: Option<String> = None;
        let mut model: Option<String> = None;
        let mut tokens = rest.split_whitespace();
        while let Some(tok) = tokens.next() {
            match tok {
                "on" => node = tokens.next().map(str::to_owned),
                "with" => model = tokens.next().map(str::to_owned),
                other if repo.is_none() => repo = Some(other.to_owned()),
                _ => return None, // an unexpected trailing token
            }
        }
        return Some(SpinCommand {
            repo: repo?,
            node,
            model,
            engine: None,
        });
    }
    if let Some(rest) = text.strip_prefix("spinup") {
        let mut repo: Option<String> = None;
        let mut node: Option<String> = None;
        let mut model: Option<String> = None;
        let mut engine: Option<String> = None;
        for tok in rest.split_whitespace() {
            let (key, value) = tok.split_once('=')?;
            match key {
                "repo" if repo.is_none() && !value.is_empty() => repo = Some(value.to_owned()),
                "node" => node = Some(value.to_owned()),
                "model" => model = Some(value.to_owned()),
                "engine" => engine = Some(value.to_owned()),
                _ => return None, // an unknown key
            }
        }
        return Some(SpinCommand {
            repo: repo?,
            node,
            model,
            engine,
        });
    }
    None
}

/// Strip an agent post's `[repo] ` stamp (#84's wrapper) before parsing.
/// A user post is unstamped and passes through unchanged.
fn strip_agent_stamp(text: &str) -> &str {
    if let Some(rest) = text.strip_prefix('[') {
        if let Some((_, after)) = rest.split_once("] ") {
            return after.trim_start();
        }
    }
    text
}

/// Human-readable duration for proposal + expiry notes.
fn fmt_duration(d: Duration) -> String {
    let secs = d.as_secs();
    match secs {
        0 => "0s".to_owned(),
        s if s % 3600 == 0 => format!("{}h", s / 3600),
        s if s % 60 == 0 => format!("{}m", s / 60),
        s => format!("{s}s"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bridge::tests::fake_child;
    use crate::bridge::{Bridge, BridgeConfig, LogSink};
    use crate::hub::{Failover, Pusher};
    use crate::slack::fake::{FakeSlack, channel_calls, test_cfg, token, wait_until};
    use crate::slack::{ReplyPin, SlackTransport};
    use crate::store::Store;
    use serde_json::json;
    use std::fs;
    use std::path::PathBuf;

    #[test]
    fn parse_spinup_handles_both_forms_and_defaults() {
        // The #fleet positional form.
        let c = parse_spinup("/fleet spin webapp on laptop with qwen9").expect("cmd");
        assert_eq!(c.repo, "webapp");
        assert_eq!(c.node.as_deref(), Some("laptop"));
        assert_eq!(c.model.as_deref(), Some("qwen9"));
        assert_eq!(c.engine, None);
        // Unnamed node/model → None (the caller fills config defaults).
        let c = parse_spinup("/fleet spin webapp").expect("cmd");
        assert_eq!(c.repo, "webapp");
        assert_eq!(c.node, None);
        assert_eq!(c.model, None);
        // The orchestrator key=value form.
        let c =
            parse_spinup("spinup repo=webapp node=laptop model=qwen9 engine=ollama").expect("cmd");
        assert_eq!(c.repo, "webapp");
        assert_eq!(c.node.as_deref(), Some("laptop"));
        assert_eq!(c.model.as_deref(), Some("qwen9"));
        assert_eq!(c.engine.as_deref(), Some("ollama"));
        // engine/model optional.
        let c = parse_spinup("spinup repo=webapp").expect("cmd");
        assert_eq!(c.repo, "webapp");
        assert_eq!(c.node, None);
        assert_eq!(c.model, None);
        assert_eq!(c.engine, None);
        // Unknown commands → None (ignored + audited).
        assert!(parse_spinup("/fleet status").is_none());
        assert!(parse_spinup("hello there").is_none());
        assert!(parse_spinup("spinup bogus=x").is_none());
        assert!(parse_spinup("/fleet spin").is_none());
    }

    #[test]
    fn strip_agent_stamp_removes_only_the_repo_prefix() {
        assert_eq!(strip_agent_stamp("[home] spinup repo=x"), "spinup repo=x");
        assert_eq!(
            strip_agent_stamp("/fleet spin webapp"),
            "/fleet spin webapp"
        );
        assert_eq!(strip_agent_stamp("no stamp"), "no stamp");
    }

    #[test]
    fn fmt_duration_reads_like_a_person_would_write_it() {
        assert_eq!(fmt_duration(Duration::from_secs(3600)), "1h");
        assert_eq!(fmt_duration(Duration::from_secs(1800)), "30m");
        assert_eq!(fmt_duration(Duration::from_secs(90)), "90s");
        assert_eq!(fmt_duration(Duration::from_secs(0)), "0s");
    }

    const NODE: &str = "test-node";

    /// An idle timeout / TTL too long to fire in a test that is not
    /// exercising it.
    fn forever() -> Duration {
        Duration::from_secs(3600)
    }

    fn decls(base: &std::path::Path, repos: &[(&str, bool)]) -> Vec<RepoDecl> {
        repos
            .iter()
            .map(|(name, auto)| RepoDecl {
                name: (*name).to_owned(),
                path: base.join(name),
                auto_start: *auto,
                model: None,
                engine: None,
            })
            .collect()
    }

    /// The next router's seam (#105): records passthrough batches so a
    /// test can assert goals are consumed and non-goals pass on.
    struct MockRouter {
        routed: Mutex<Vec<(String, Vec<Value>)>>,
    }
    impl MockRouter {
        fn routed(&self) -> Vec<(String, Vec<Value>)> {
            self.routed.lock().expect("routed").clone()
        }
    }
    impl InboundRouter for MockRouter {
        fn route(&self, batch: InboundBatch<'_>) {
            self.routed
                .lock()
                .expect("routed")
                .push((batch.channel.to_owned(), batch.messages.to_vec()));
        }
        fn tick(&self) {}
    }

    /// Everything one fleet test wires: the fake Slack, the transport, a
    /// Bridge over one fake child shared by every repo (one `omp_bin`),
    /// and the fleet manager over them. The transport's poll loop is left
    /// router-less — tests drive `route`/`tick` by hand — so repos are
    /// told apart by goal text in the relay log and `--cwd` path in the
    /// argv log.
    struct Harness {
        /// Held so the tempdir outlives the test (RAII guard, never read).
        dir: tempfile::TempDir,
        fake: FakeSlack,
        transport: Arc<SlackTransport>,
        bridge: Arc<Bridge>,
        fleet: Arc<FleetManager>,
        store: Arc<Store>,
        mock: Arc<MockRouter>,
        relay: PathBuf,
        argv: PathBuf,
    }

    impl Harness {
        fn start(
            repos: &[(&str, bool)],
            home: Option<&str>,
            knobs: &[(&str, &str)],
            idle: Duration,
            ttl: Duration,
        ) -> Self {
            let dir = tempfile::tempdir().expect("tmp");
            let relay = dir.path().join("relay.log");
            let argv = dir.path().join("argv.log");
            let relay_s = relay.display().to_string();
            let argv_s = argv.display().to_string();
            let mut all: Vec<(&str, &str)> = vec![
                ("HLM_FAKE_MODE", "rpc"),
                ("HLM_FAKE_RELAY_LOG", relay_s.as_str()),
                ("HLM_FAKE_ARGV", argv_s.as_str()),
            ];
            all.extend_from_slice(knobs);
            let script = fake_child(dir.path(), "fake-omp.sh", &all);

            let names: Vec<String> = repos.iter().map(|(n, _)| (*n).to_owned()).collect();
            let fake = FakeSlack::start();
            let mut cfg = test_cfg(&fake, names);
            cfg.pin = ReplyPin {
                user_id: Some("U1".to_owned()),
                team_id: None,
            };
            let store = Arc::new(
                Store::open(&dir.path().join("monitor.db"), NODE, &["basalt"]).expect("store"),
            );
            let transport =
                SlackTransport::start(cfg, token(), Some(Arc::clone(&store))).expect("transport");
            let bridge = Arc::new(Bridge::new(
                BridgeConfig {
                    omp_bin: script.display().to_string(),
                    repos: decls(dir.path(), repos),
                    state_path: dir.path().join("state.json"),
                    session_dir: dir.path().join("sessions"),
                    backoff_base: Duration::from_millis(20),
                    backoff_cap: Duration::from_millis(100),
                    healthy_after: Duration::from_secs(1),
                    audit: Some(Arc::clone(&store)),
                },
                Arc::new(LogSink),
            ));
            bridge.start();
            let mock = Arc::new(MockRouter {
                routed: Mutex::new(Vec::new()),
            });
            let fleet = Arc::new(FleetManager::new(
                Arc::clone(&bridge),
                Arc::clone(&transport),
                Arc::clone(&mock) as Arc<dyn InboundRouter>,
                decls(dir.path(), repos),
                NODE.to_owned(),
                home.map(str::to_owned),
                idle,
                ttl,
                Some(Arc::clone(&store)),
            ));
            Self {
                dir,
                fake,
                transport,
                bridge,
                fleet,
                store,
                mock,
                relay,
                argv,
            }
        }

        fn posts_to(&self, channel: &str) -> Vec<String> {
            channel_calls(&self.fake.state, "chat.postMessage", channel)
                .iter()
                .map(|c| c.params["text"].as_str().unwrap_or_default().to_owned())
                .collect()
        }

        fn audit_rows(&self) -> Vec<(Option<String>, Option<String>, String)> {
            self.store
                .audit_events(200)
                .expect("audit rows")
                .iter()
                .map(|r| (r.verb.clone(), r.target.clone(), r.result.clone()))
                .collect()
        }

        fn relay_log(&self) -> String {
            fs::read_to_string(&self.relay).unwrap_or_default()
        }

        fn argv_log(&self) -> String {
            fs::read_to_string(&self.argv).unwrap_or_default()
        }

        fn inject_reaction(&self, ts: &str, name: &str) {
            self.fake.state.reacts.lock().expect("reacts").insert(
                ts.to_owned(),
                vec![json!({ "name": name, "users": ["U1"] })],
            );
        }

        /// A top-level user goal post in a repo's channel.
        fn route_goal(&self, repo: &str, text: &str, ts: &str) {
            let msg = json!({ "user": "U1", "text": text, "ts": ts });
            let msgs = [msg];
            let channel = repo_channel(repo);
            self.fleet.route(InboundBatch {
                channel: &channel,
                messages: &msgs,
            });
        }

        /// One `#fleet` message; `Some(user)` is a user post, `None` an
        /// agent (bot) post.
        fn route_fleet(&self, text: &str, user: Option<&str>) {
            let mut msg = json!({ "text": text, "ts": "1.1" });
            if let Some(u) = user {
                msg["user"] = json!(u);
            }
            let msgs = [msg];
            self.fleet.route(InboundBatch {
                channel: CHANNEL_FLEET,
                messages: &msgs,
            });
        }

        fn wait_live(&self, repo: &str) -> bool {
            wait_until(Duration::from_secs(5), || {
                self.bridge.has_live_session(repo)
            })
        }
    }

    impl Drop for Harness {
        fn drop(&mut self) {
            self.bridge.stop();
            self.transport.stop();
        }
    }

    #[test]
    fn a_goal_doorbells_a_live_idle_session_with_a_prompt() {
        let h = Harness::start(&[("webapp", true)], None, &[], forever(), forever());
        assert!(h.wait_live("webapp"), "webapp never came up");
        h.route_goal("webapp", "fix the login bug", "111.222");
        assert!(
            wait_until(Duration::from_secs(5), || h
                .relay_log()
                .contains("fix the login bug")),
            "the goal never reached the session: {}",
            h.relay_log()
        );
        assert!(
            h.relay_log().contains(r#""type":"prompt""#),
            "an idle session is prompted, not steered: {}",
            h.relay_log()
        );
    }

    #[test]
    fn chat_control_is_unaffected_while_the_hub_is_unreachable() {
        let h = Harness::start(
            &[("webapp", true)],
            None,
            &[("HLM_FAKE_SUBAGENT", "scout")],
            forever(),
            forever(),
        );
        assert!(h.wait_live("webapp"), "webapp never came up");
        // The Hub is unreachable for the whole test: the pusher's
        // flush fails — the chat path must not notice (spec #57
        // Family 7: Node-direct; the Hub stays out of the agent
        // path).
        let pusher = Pusher::new(
            Arc::clone(&h.store),
            "http://127.0.0.1:1",
            None,
            30.0,
            1.0,
            Failover::default(),
        );
        h.route_goal("webapp", "fix the login bug", "333.444");
        assert!(
            wait_until(Duration::from_secs(5), || h
                .relay_log()
                .contains("fix the login bug")),
            "the goal never reached the session: {}",
            h.relay_log()
        );
        // A #fleet command during the outage records its row through
        // the chat path — and gives the flush a backlog to push.
        h.route_fleet("just noise", Some("U1"));
        assert!(
            pusher.flush_once().is_err(),
            "the dead Hub must refuse the flush"
        );
        // The agent events spool locally while the Hub is down —
        // they replay on reconnect (the hub.rs outage test).
        let rows = h.store.agent_rows(NODE, 50).expect("rows");
        assert!(
            rows.iter().any(|r| r.verb.as_deref() == Some("spawn")),
            "the lifecycle event spooled locally"
        );
        assert!(
            rows.iter().any(|r| r.verb.as_deref() == Some("subagent")),
            "the subagent event spooled locally"
        );
        assert!(
            rows.iter().any(|r| r.verb.as_deref() == Some("command")),
            "the #fleet command row spooled locally"
        );
    }

    #[test]
    fn a_goal_steers_a_session_with_a_turn_in_flight() {
        let h = Harness::start(
            &[("webapp", true)],
            None,
            &[("HLM_FAKE_BUSY", "1")],
            forever(),
            forever(),
        );
        assert!(h.wait_live("webapp"));
        assert!(
            wait_until(Duration::from_secs(5), || h.bridge.turn_active("webapp")),
            "the session never went busy"
        );
        h.route_goal("webapp", "also check the cache", "222.333");
        assert!(
            wait_until(Duration::from_secs(5), || h
                .relay_log()
                .contains("also check the cache")),
            "the goal never reached the session: {}",
            h.relay_log()
        );
        assert!(
            h.relay_log().contains(r#""type":"steer""#),
            "a mid-turn session is steered: {}",
            h.relay_log()
        );
    }

    #[test]
    fn a_goal_spools_while_down_and_attaches_at_spin_up() {
        // webapp is on-demand (auto_start false): down at start.
        let h = Harness::start(&[("webapp", false)], None, &[], forever(), forever());
        h.route_goal("webapp", "ship the report feature", "333.444");
        assert!(
            h.relay_log().is_empty(),
            "a down session must not receive the goal: {}",
            h.relay_log()
        );
        // A user-posted spin-up runs immediately.
        h.route_fleet("/fleet spin webapp", Some("U1"));
        assert!(h.wait_live("webapp"), "the spin-up never brought webapp up");
        // The next tick attaches the spooled goal.
        assert!(
            wait_until(Duration::from_secs(5), || {
                h.fleet.tick();
                h.relay_log().contains("ship the report feature")
            }),
            "the spooled goal never attached: {}",
            h.relay_log()
        );
        assert!(
            h.relay_log().contains(r#""type":"prompt""#),
            "the attached goal prompts: {}",
            h.relay_log()
        );
    }

    #[test]
    fn a_goal_in_an_unserved_repo_wakes_the_home_orchestrator() {
        let h = Harness::start(
            &[("home", true), ("webapp", false)],
            Some("home"),
            &[],
            forever(),
            forever(),
        );
        assert!(h.wait_live("home"), "home never came up");
        h.route_goal("webapp", "urgent webapp goal", "444.555");
        assert!(
            wait_until(Duration::from_secs(5), || h
                .relay_log()
                .contains("urgent webapp goal")),
            "home was never woken: {}",
            h.relay_log()
        );
        let log = h.relay_log();
        assert!(log.contains("unserved repo"), "{log}");
        assert!(log.contains("webapp"), "{log}");
    }

    #[test]
    fn an_agent_spin_up_waits_for_the_check_then_spins_up() {
        let h = Harness::start(&[("webapp", false)], None, &[], forever(), forever());
        // The home orchestrator posts a spin-up command to #fleet (bot post).
        h.route_fleet("spinup repo=webapp node=test-node model=qwen9", None);
        // A Spin-up proposal posts in the repo channel — not an immediate spin-up.
        assert!(
            wait_until(Duration::from_secs(5), || h
                .posts_to("Crepo-webapp")
                .iter()
                .any(|t| t.contains("Spin-up proposal"))),
            "no proposal posted: {:?}",
            h.posts_to("Crepo-webapp")
        );
        let proposal = h
            .posts_to("Crepo-webapp")
            .iter()
            .find(|t| t.contains("Spin-up proposal"))
            .expect("proposal")
            .clone();
        assert!(
            proposal.contains("webapp")
                && proposal.contains("test-node")
                && proposal.contains("qwen9"),
            "{proposal}"
        );
        assert!(
            proposal.starts_with(BRIDGE_MARKER),
            "Bridge posts carry the marker: {proposal}"
        );
        // webapp is NOT up yet — the ✅ gates it.
        assert!(
            !h.bridge.has_live_session("webapp"),
            "spun up without the check"
        );
        // The user's ✅ authorizes it.
        h.inject_reaction("0000000000.000001", "white_check_mark");
        assert!(
            wait_until(Duration::from_secs(5), || {
                h.fleet.tick();
                h.bridge.has_live_session("webapp")
            }),
            "the approved spin-up never ran"
        );
        assert!(
            h.audit_rows().iter().any(|(v, t, r)| {
                v.as_deref() == Some("spin-up") && t.as_deref() == Some("webapp") && r == "approved"
            }),
            "the approval was not audited: {:?}",
            h.audit_rows()
        );
    }

    #[test]
    fn an_agent_spin_up_declined_by_cross_stays_down() {
        let h = Harness::start(&[("webapp", false)], None, &[], forever(), forever());
        h.route_fleet("spinup repo=webapp node=test-node", None);
        assert!(
            wait_until(Duration::from_secs(5), || h
                .posts_to("Crepo-webapp")
                .iter()
                .any(|t| t.contains("Spin-up proposal"))),
            "no proposal posted"
        );
        h.inject_reaction("0000000000.000001", "x");
        for _ in 0..10 {
            h.fleet.tick();
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(
            !h.bridge.has_live_session("webapp"),
            "a declined spin-up ran"
        );
        assert!(
            h.audit_rows().iter().any(|(v, t, r)| {
                v.as_deref() == Some("spin-up") && t.as_deref() == Some("webapp") && r == "declined"
            }),
            "the decline was not audited: {:?}",
            h.audit_rows()
        );
    }

    #[test]
    fn an_unanswered_spin_up_proposal_expires_with_a_note() {
        let h = Harness::start(
            &[("webapp", false)],
            None,
            &[],
            forever(),
            Duration::from_millis(50),
        );
        h.route_fleet("spinup repo=webapp node=test-node", None);
        assert!(
            wait_until(Duration::from_secs(5), || h
                .posts_to("Crepo-webapp")
                .iter()
                .any(|t| t.contains("Spin-up proposal"))),
            "no proposal posted"
        );
        // Past the TTL, the next tick posts an expiry note + audits.
        std::thread::sleep(Duration::from_millis(80));
        assert!(
            wait_until(Duration::from_secs(5), || {
                h.fleet.tick();
                h.posts_to("Crepo-webapp")
                    .iter()
                    .any(|t| t.contains("expired"))
            }),
            "the expiry never posted: {:?}",
            h.posts_to("Crepo-webapp")
        );
        assert!(
            h.audit_rows().iter().any(|(v, t, r)| {
                v.as_deref() == Some("spin-up") && t.as_deref() == Some("webapp") && r == "expired"
            }),
            "the expiry was not audited: {:?}",
            h.audit_rows()
        );
    }

    #[test]
    fn a_user_posted_spin_up_runs_immediately() {
        let h = Harness::start(&[("webapp", false)], None, &[], forever(), forever());
        h.route_fleet("/fleet spin webapp", Some("U1"));
        assert!(h.wait_live("webapp"), "the user spin-up never ran");
        assert!(
            h.audit_rows().iter().any(|(v, t, r)| {
                v.as_deref() == Some("command") && t.as_deref() == Some("fleet") && r == "ok"
            }),
            "the command was not audited: {:?}",
            h.audit_rows()
        );
    }

    #[test]
    fn an_undeclared_repo_or_node_draws_an_error_post() {
        let h = Harness::start(&[("webapp", true)], None, &[], forever(), forever());
        h.route_fleet("/fleet spin ghost", Some("U1"));
        assert!(
            wait_until(Duration::from_secs(5), || h
                .posts_to("Cfleet")
                .iter()
                .any(|t| t.contains("ghost") && t.contains("not declared"))),
            "no error for the undeclared repo: {:?}",
            h.posts_to("Cfleet")
        );
        h.route_fleet("/fleet spin webapp on other-node", Some("U1"));
        assert!(
            wait_until(Duration::from_secs(5), || h
                .posts_to("Cfleet")
                .iter()
                .any(|t| t.contains("other-node") && t.contains("not declared"))),
            "no error for the unknown node: {:?}",
            h.posts_to("Cfleet")
        );
        assert!(
            h.audit_rows()
                .iter()
                .filter(|(v, t, r)| {
                    v.as_deref() == Some("command")
                        && t.as_deref() == Some("fleet")
                        && r == "rejected"
                })
                .count()
                >= 2,
            "the rejections were not audited: {:?}",
            h.audit_rows()
        );
    }

    #[test]
    fn unknown_fleet_commands_are_ignored_and_audited() {
        let h = Harness::start(&[("webapp", true)], None, &[], forever(), forever());
        h.route_fleet("/fleet status", Some("U1"));
        assert!(
            wait_until(Duration::from_secs(5), || h.audit_rows().iter().any(
                |(v, t, r)| {
                    v.as_deref() == Some("command")
                        && t.as_deref() == Some("fleet")
                        && r == "ignored"
                }
            )),
            "the unknown command was not audited: {:?}",
            h.audit_rows()
        );
        // Ignored means no post — not even an error.
        assert!(
            h.posts_to("Cfleet").is_empty(),
            "an unknown command should draw no post: {:?}",
            h.posts_to("Cfleet")
        );
    }

    #[test]
    fn goals_are_consumed_and_non_goals_pass_to_the_next_router() {
        let h = Harness::start(&[("webapp", true)], None, &[], forever(), forever());
        assert!(h.wait_live("webapp"));
        // A goal is consumed by the fleet manager (never passed on).
        h.route_goal("webapp", "real work", "666.777");
        // A thread reply (an answer) and the digest trigger (#105) pass through.
        let reply =
            json!({ "user": "U1", "text": "an answer", "ts": "777.888", "thread_ts": "666.777" });
        let digest = json!({ "user": "U1", "text": "digest", "ts": "888.999" });
        let msgs = [reply, digest];
        let channel = repo_channel("webapp");
        h.fleet.route(InboundBatch {
            channel: &channel,
            messages: &msgs,
        });
        let routed = h.mock.routed();
        assert_eq!(routed.len(), 1, "one passthrough batch: {routed:?}");
        assert_eq!(
            routed[0].1.len(),
            2,
            "the answer + digest pass on: {:?}",
            routed[0].1
        );
    }
    #[test]
    fn idle_timeout_saves_the_session_and_the_next_post_resumes_it() {
        let h = Harness::start(
            &[("webapp", true)],
            None,
            &[("HLM_FAKE_STATE", "1"), ("HLM_FAKE_SESSION_ID", "sess-123")],
            Duration::from_millis(50),
            forever(),
        );
        // Wait for the session to persist its id (the get_state response).
        assert!(
            wait_until(Duration::from_secs(5), || h
                .bridge
                .persisted_session("webapp")
                .is_some()),
            "the session id never persisted"
        );
        // Past the idle timeout, the tick spins the session down.
        std::thread::sleep(Duration::from_millis(80));
        assert!(
            wait_until(Duration::from_secs(5), || {
                h.fleet.tick();
                !h.bridge.has_live_session("webapp")
            }),
            "the idle session never spun down"
        );
        assert!(
            h.audit_rows().iter().any(|(v, t, r)| {
                v.as_deref() == Some("spin-down")
                    && t.as_deref() == Some("webapp")
                    && r == "idle-timeout"
            }),
            "the spin-down was not audited: {:?}",
            h.audit_rows()
        );
        // The next post resumes the saved session (--resume).
        h.route_goal("webapp", "back to work", "555.666");
        assert!(
            wait_until(Duration::from_secs(5), || {
                h.fleet.tick();
                h.argv_log().contains("--resume sess-123")
            }),
            "the session never resumed: {}",
            h.argv_log()
        );
    }
}
