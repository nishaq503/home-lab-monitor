//! Management audit (#82, umbrella spec #57 Family 6 §Plane & security):
//! one row per verb execution — surface, verb, Node, target, result —
//! persisted in the Hub store ([`crate::store::AuditRow`]) and riding
//! its snapshots to the Storage box.
//!
//! The write point sits ABOVE the Dispatcher protocol (ADR-0008): the
//! [`NodeVerbs`] seam every Hub-side verb invocation passes through —
//! [`AuditedVerbs`] records the row (success, refusal, or transport
//! failure) before the result reaches the caller; the wire protocol
//! itself stays audit-free. Services constructed through their
//! production `open` paths wrap here (today: config history and
//! downloads, both [`Surface::HubUi`]).
//!
//! Metadata only (spec #57): the target is the verb's model/engine
//! argument — never token material (HF_TOKEN never reaches argv,
//! audit, or the config repo, ADR-0007). Tracing continues per
//! ADR-0004: the table is the durable record, the log carries the gap
//! when a write fails.

use std::sync::Arc;

use serde_json::Value;

use crate::config_history::NodeVerbs;
use crate::dispatcher::{Args, DispError, Verb};
use crate::ssh::SshTarget;
use crate::store::{AuditRow, Store, now_secs};

/// The surface a management verb was invoked from (spec #57 vocabulary,
/// frozen-and-additive: `agent` carries the Bridge/Slack rows — #103).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Surface {
    /// The Hub management UI.
    HubUi,
    /// A chat surface (reserved: management is chat-unreachable per
    /// spec #57; the value stays in the frozen vocabulary).
    Chat,
    /// An automatic flow (auto-archive, pull-back — #102).
    Auto,
    /// The agent plane: Bridge lifecycle and Slack inbound events
    /// (#103, spec #57 Family 7 §Safety & auth).
    Agent,
}

impl Surface {
    /// The stored row's surface name.
    pub fn wire(&self) -> &'static str {
        match self {
            Surface::HubUi => "hub-ui",
            Surface::Chat => "chat",
            Surface::Auto => "auto",
            Surface::Agent => "agent",
        }
    }
}

/// Record one `surface=agent` row (#103): a Bridge lifecycle event or
/// a Slack inbound verdict. Metadata only (spec #57): `verb` is the
/// event kind (`spawn` / `resume` / `spin-down` / `crash-recovery` /
/// `question-re-issue` for lifecycle; `message` / `reaction` for a
/// reply-auth reject; `alert` for a suppressed `#alerts` soft ping,
/// `command` for an on-demand digest request — #105; `subagent` for a
/// subagent lifecycle event — #108), `target` the repo or channel
/// name, `result` `ok` / `error` / `rejected` / `suppressed` — never
/// message or command text. `detail` is the additive structured
/// metadata (#108): the subagent identity on `subagent` rows,
/// `None` elsewhere.
///
/// An audit gap never takes the agent plane down: the event still
/// flows, and the gap is logged (ADR-0004, the [`AuditedVerbs`]
/// precedent).
pub fn record_agent(
    store: &Store,
    verb: &str,
    target: Option<&str>,
    detail: Option<&str>,
    result: &str,
) {
    let row = AuditRow {
        ts: now_secs(),
        surface: Surface::Agent.wire().to_owned(),
        verb: Some(verb.to_owned()),
        node: store.node_name().to_owned(),
        target: target.map(str::to_owned),
        result: result.to_owned(),
        detail: detail.map(str::to_owned),
    };
    if let Err(e) = store.record_audit(&row) {
        tracing::error!(error = %e, verb, "agent audit row not written");
    }
}

/// The audit `result` of one verb invocation: `ok` when the Node
/// answered ok, `refused` when the verb was refused (Node refusal,
/// missing pin, version mismatch), `error` when the attempt failed
/// below the protocol (transport, malformed answer).
fn result_of(outcome: &Result<Value, DispError>) -> &'static str {
    match outcome {
        Ok(_) => "ok",
        Err(
            DispError::VerbRefused { .. }
            | DispError::NotPinned { .. }
            | DispError::VersionMismatch { .. },
        ) => "refused",
        Err(DispError::Transport(_) | DispError::BadResponse(_)) => "error",
    }
}

/// The audited target of one invocation: the most specific verb
/// argument — `model` when present, else `engine`, else none (verbs
/// like `df`/`list`/`state` target the Node as a whole).
fn target_of(args: &Args) -> Option<String> {
    ["model", "engine"]
        .iter()
        .filter_map(|key| args.get(*key))
        .find_map(Value::as_str)
        .map(str::to_owned)
}

/// The audit write point: wraps the [`NodeVerbs`] seam so every verb
/// invocation records one row before the result reaches the caller.
pub struct AuditedVerbs<D: NodeVerbs> {
    inner: D,
    store: Arc<Store>,
    surface: Surface,
}

impl<D: NodeVerbs> AuditedVerbs<D> {
    /// Wrap `inner`, recording every invocation as `surface` into
    /// `store`.
    pub fn new(inner: D, store: Arc<Store>, surface: Surface) -> Self {
        Self {
            inner,
            store,
            surface,
        }
    }
}

impl<D: NodeVerbs> NodeVerbs for AuditedVerbs<D> {
    fn call(&self, target: &SshTarget, verb: Verb, args: &Args) -> Result<Value, DispError> {
        let outcome = self.inner.call(target, verb, args);
        let row = AuditRow {
            ts: now_secs(),
            surface: self.surface.wire().to_owned(),
            verb: Some(verb.wire().to_owned()),
            node: target.node.clone(),
            target: target_of(args),
            result: result_of(&outcome).to_owned(),
            detail: None,
        };
        if let Err(e) = self.store.record_audit(&row) {
            // An audit gap must not take management down: the verb
            // result still flows, and the gap is logged (ADR-0004).
            tracing::error!(error = %e, verb = verb.wire(), node = %row.node, "audit row not written");
        }
        outcome
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// The verb outcome the fake answers with.
    #[derive(Clone, Copy)]
    enum Outcome {
        Ok,
        Refused,
        NotPinned,
        Mismatch,
        BadAnswer,
    }

    struct FakeNode {
        outcome: Outcome,
    }

    impl NodeVerbs for FakeNode {
        fn call(&self, _target: &SshTarget, verb: Verb, _args: &Args) -> Result<Value, DispError> {
            match self.outcome {
                Outcome::Ok => Ok(json!({ "restarted": [] })),
                Outcome::Refused => Err(DispError::VerbRefused {
                    verb: verb.wire().to_owned(),
                    code: "validation".to_owned(),
                    message: "no".to_owned(),
                }),
                Outcome::NotPinned => Err(DispError::NotPinned {
                    node: "gpu-box".to_owned(),
                }),
                Outcome::Mismatch => Err(DispError::VersionMismatch {
                    node: "gpu-box".to_owned(),
                    pinned: 4,
                    reported: 3,
                }),
                Outcome::BadAnswer => Err(DispError::BadResponse("garbage".to_owned())),
            }
        }
    }

    fn target() -> SshTarget {
        SshTarget {
            node: "gpu-box".to_owned(),
            addr: "gpu-box.tailnet.ts.net".to_owned(),
            user: "monitor".to_owned(),
        }
    }

    /// One audited wrapper over the fake, plus the store it writes to
    /// (kept alive by the returned dir guard).
    fn audited(
        outcome: Outcome,
        surface: Surface,
    ) -> (tempfile::TempDir, Arc<Store>, AuditedVerbs<FakeNode>) {
        let dir = tempfile::TempDir::new().expect("tempdir");
        let store = Arc::new(
            Store::open(&dir.path().join("monitor.db"), "test-node", &["basalt"])
                .expect("open store"),
        );
        let verbs = AuditedVerbs::new(FakeNode { outcome }, Arc::clone(&store), surface);
        (dir, store, verbs)
    }

    #[test]
    fn every_invocation_writes_one_audit_row() {
        let (_dir, store, verbs) = audited(Outcome::Ok, Surface::HubUi);
        let mut args = Args::new();
        args.insert("engine".to_owned(), json!("llama.cpp"));
        args.insert("model".to_owned(), json!("qwen3-30b"));
        verbs.call(&target(), Verb::Load, &args).expect("call");
        let rows = store.audit_events(10).expect("events");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].surface, "hub-ui");
        assert_eq!(rows[0].verb.as_deref(), Some("load"));
        assert_eq!(rows[0].node, "gpu-box");
        // The most specific argument wins: model over engine.
        assert_eq!(rows[0].target.as_deref(), Some("qwen3-30b"));
        assert_eq!(rows[0].result, "ok");
        assert!(rows[0].ts > 0.0);
    }

    #[test]
    fn target_falls_back_to_engine_then_none() {
        let (_dir, store, verbs) = audited(Outcome::Ok, Surface::HubUi);
        let mut engine_only = Args::new();
        engine_only.insert("engine".to_owned(), json!("llama.cpp"));
        verbs
            .call(&target(), Verb::Kill, &engine_only)
            .expect("call");
        verbs.call(&target(), Verb::Df, &Args::new()).expect("call");
        let rows = store.audit_events(10).expect("events");
        assert_eq!(rows[0].target.as_deref(), None);
        assert_eq!(rows[1].target.as_deref(), Some("llama.cpp"));
    }

    #[test]
    fn refusals_and_failures_are_distinguished() {
        // One store, four wrappers with different outcomes.
        let dir = tempfile::TempDir::new().expect("tempdir");
        let store = Arc::new(
            Store::open(&dir.path().join("monitor.db"), "test-node", &["basalt"])
                .expect("open store"),
        );
        let cases = [
            (Outcome::Refused, "refused"),
            (Outcome::NotPinned, "refused"),
            (Outcome::Mismatch, "refused"),
            (Outcome::BadAnswer, "error"),
        ];
        for (outcome, want) in cases {
            let verbs = AuditedVerbs::new(FakeNode { outcome }, Arc::clone(&store), Surface::HubUi);
            let _ = verbs.call(&target(), Verb::Restart, &Args::new());
        }
        let rows = store.audit_events(10).expect("events");
        assert_eq!(rows.len(), 4);
        // Newest first: the BadAnswer row was written last.
        let results: Vec<&str> = rows.iter().map(|r| r.result.as_str()).collect();
        assert_eq!(results, ["error", "refused", "refused", "refused"]);
    }

    #[test]
    fn surface_distinguishes_invocation_paths() {
        let dir = tempfile::TempDir::new().expect("tempdir");
        let store = Arc::new(
            Store::open(&dir.path().join("monitor.db"), "test-node", &["basalt"])
                .expect("open store"),
        );
        for surface in [Surface::HubUi, Surface::Chat, Surface::Auto] {
            let verbs = AuditedVerbs::new(
                FakeNode {
                    outcome: Outcome::Ok,
                },
                Arc::clone(&store),
                surface,
            );
            verbs
                .call(&target(), Verb::State, &Args::new())
                .expect("call");
        }
        let rows = store.audit_events(10).expect("events");
        assert_eq!(rows.len(), 3);
        let mut surfaces: Vec<&str> = rows.iter().map(|r| r.surface.as_str()).collect();
        surfaces.sort_unstable();
        assert_eq!(surfaces, ["auto", "chat", "hub-ui"]);
    }
}
