use std::sync::Arc;

use serde_json::Value;

use crate::config_history::NodeVerbs;
use crate::dispatcher::{Args, DispError, Verb};
use crate::ssh::SshTarget;
use crate::store::{AuditRow, Store, now_secs};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Surface {
    HubUi,
    Chat,
    Auto,
    Agent,
}

impl Surface {
    pub fn wire(&self) -> &'static str {
        match self {
            Surface::HubUi => "hub-ui",
            Surface::Chat => "chat",
            Surface::Auto => "auto",
            Surface::Agent => "agent",
        }
    }
}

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

fn target_of(args: &Args) -> Option<String> {
    ["model", "engine"]
        .iter()
        .filter_map(|key| args.get(*key))
        .find_map(Value::as_str)
        .map(str::to_owned)
}

pub struct AuditedVerbs<D: NodeVerbs> {
    inner: D,
    store: Arc<Store>,
    surface: Surface,
}

impl<D: NodeVerbs> AuditedVerbs<D> {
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
            tracing::error!(error = %e, verb = verb.wire(), node = %row.node, "audit row not written");
        }
        outcome
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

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
