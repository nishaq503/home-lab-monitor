use std::fmt::Write as _;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use serde::Serialize;
use serde_json::{Value, json};

use crate::audit::{AuditedVerbs, Surface};
use crate::dispatcher::{Args, DispError, HubDispatcher, Verb, sha256_hex};
use crate::secrets::{HubSecrets, Secret, SecretError};
use crate::ssh::SshTarget;
use crate::store::Store;

pub const DEFAULT_API_BASE: &str = "https://api.github.com";

const USER_AGENT: &str = "home-lab-monitor/config-history";

const COMMITS_PER_PAGE: usize = 100;

const HF_TOKEN_MIN_RUN: usize = 20;

pub trait NodeVerbs {
    fn call(&self, target: &SshTarget, verb: Verb, args: &Args) -> Result<Value, DispError>;
}

impl NodeVerbs for HubDispatcher {
    fn call(&self, target: &SshTarget, verb: Verb, args: &Args) -> Result<Value, DispError> {
        HubDispatcher::call(self, target, verb, args)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ConfigRead {
    pub hash: String,
    pub content: String,
    pub path: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ConfigWrite {
    pub hash: String,
    pub path: String,
    pub commit: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CommitEntry {
    pub sha: String,
    pub node: String,
    pub engine: String,
    pub path: String,
    pub hash: String,
    pub rolled_back_to: Option<String>,
    pub date: String,
    pub message: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RollbackReport {
    pub hash: String,
    pub path: String,
    pub commit: String,
    pub restarted: bool,
    pub restart_note: Option<String>,
}

#[derive(Debug, thiserror::Error)]
pub enum HistoryError {
    #[error(
        "config drift at {node}/{engine}: the Node file hashes to {node_hash}, expected {expected}"
    )]
    Drift {
        node: String,
        engine: String,
        node_hash: String,
        expected: String,
    },
    #[error(
        "config content appears to carry {what} — secrets live in the Node's 0600 store (ADR-0007), never in the config-history repo"
    )]
    SecretInContent { what: &'static str },
    #[error("no GitHub PAT stored — the config-history repo needs one (ADR-0007)")]
    NoPat,
    #[error("GitHub Contents API {operation}: {status} {message}")]
    Api {
        operation: &'static str,
        status: u16,
        message: String,
    },
    #[error("GitHub Contents API transport: {0}")]
    Transport(#[from] ureq::Error),
    #[error("malformed JSON: {0}")]
    Json(#[from] serde_json::Error),
    #[error("malformed GitHub API response: {0}")]
    BadResponse(String),
    #[error("Node verb failed: {0}")]
    Node(#[from] DispError),
    #[error("secret store: {0}")]
    Secrets(#[from] SecretError),
    #[error("history commit message does not parse: {message:?}")]
    UnparseableMessage { message: String },
    #[error("{0}")]
    Validation(String),
}

pub struct ConfigHistory<D: NodeVerbs = HubDispatcher> {
    verbs: D,
    secrets: HubSecrets,
    api_base: String,
    repo: String,
    agent: ureq::Agent,
}

impl ConfigHistory<AuditedVerbs<HubDispatcher>> {
    pub fn open(base: &Path, repo: &str, audit_store: Arc<Store>) -> Self {
        Self::with_verbs(
            AuditedVerbs::new(HubDispatcher::open(base), audit_store, Surface::HubUi),
            HubSecrets::open(base),
            repo,
            DEFAULT_API_BASE,
        )
    }
}

impl<D: NodeVerbs> ConfigHistory<D> {
    pub fn with_verbs(verbs: D, secrets: HubSecrets, repo: &str, api_base: &str) -> Self {
        let agent: ureq::Agent = ureq::Agent::config_builder()
            .timeout_global(Some(Duration::from_secs(15)))
            .http_status_as_error(false)
            .build()
            .into();
        Self {
            verbs,
            secrets,
            api_base: api_base.trim_end_matches('/').to_owned(),
            repo: repo.to_owned(),
            agent,
        }
    }

    pub fn read(&self, target: &SshTarget, engine: &str) -> Result<ConfigRead, HistoryError> {
        let data = self
            .verbs
            .call(target, Verb::Configure, &engine_args(engine, None))?;
        let hash = data
            .get("hash")
            .and_then(Value::as_str)
            .ok_or_else(|| HistoryError::BadResponse("configure read carries no hash".into()))?;
        let content = data
            .get("content")
            .and_then(Value::as_str)
            .ok_or_else(|| HistoryError::BadResponse("configure read carries no content".into()))?;
        let path = data.get("path").and_then(Value::as_str).ok_or_else(|| {
            HistoryError::BadResponse(
                "configure read carries no path — the Node's Dispatcher predates protocol v3; re-provision it".into(),
            )
        })?;
        Ok(ConfigRead {
            hash: hash.to_owned(),
            content: content.to_owned(),
            path: path.to_owned(),
        })
    }

    pub fn apply(
        &self,
        target: &SshTarget,
        engine: &str,
        content: &str,
        expected_hash: Option<&str>,
    ) -> Result<ConfigWrite, HistoryError> {
        let current = self.read(target, engine)?;
        let repo_path = repo_path(&target.node, engine, &current.path).ok_or_else(|| {
            HistoryError::Validation(format!(
                "config path {:?} has no usable basename",
                current.path
            ))
        })?;
        let baseline = match expected_hash {
            Some(hash) => Some(hash.to_owned()),
            None => self.last_recorded_hash(&repo_path)?,
        };
        if let Some(expected) = baseline
            .as_deref()
            .filter(|expected| *expected != current.hash)
        {
            return Err(HistoryError::Drift {
                node: target.node.clone(),
                engine: engine.to_owned(),
                node_hash: current.hash,
                expected: expected.to_owned(),
            });
        }
        self.guard_content(content)?;
        let (hash, commit) = self.write_and_commit(
            target,
            engine,
            &current.path,
            content,
            &current.content,
            None,
        )?;
        Ok(ConfigWrite {
            hash,
            path: current.path,
            commit,
        })
    }

    pub fn history(
        &self,
        node: &str,
        engine: Option<&str>,
    ) -> Result<Vec<CommitEntry>, HistoryError> {
        let filter = match engine {
            Some(engine) => format!("{node}/{engine}"),
            None => node.to_owned(),
        };
        self.list_commits(&filter, COMMITS_PER_PAGE)
    }

    pub fn rollback(
        &self,
        target: &SshTarget,
        commit_sha: &str,
    ) -> Result<RollbackReport, HistoryError> {
        let detail = self.get_json(
            "fetch commit",
            &format!("{}/repos/{}/commits/{commit_sha}", self.api_base, self.repo),
        )?;
        let message = detail
            .pointer("/commit/message")
            .and_then(Value::as_str)
            .ok_or_else(|| HistoryError::BadResponse("commit detail carries no message".into()))?;
        let parsed =
            parse_commit_message(message).ok_or_else(|| HistoryError::UnparseableMessage {
                message: message.to_owned(),
            })?;
        if parsed.node != target.node {
            return Err(HistoryError::Validation(format!(
                "commit {commit_sha} belongs to node {:?}, not {:?}",
                parsed.node, target.node
            )));
        }
        let repo_path = repo_path(&parsed.node, &parsed.engine, &parsed.path).ok_or_else(|| {
            HistoryError::Validation(format!(
                "config path {:?} has no usable basename",
                parsed.path
            ))
        })?;
        let file = self
            .get_file(&repo_path, Some(commit_sha))?
            .ok_or_else(|| HistoryError::Api {
                operation: "fetch past file",
                status: 404,
                message: format!("commit {commit_sha} carries no {repo_path}"),
            })?;
        let content = String::from_utf8(file.content).map_err(|_| {
            HistoryError::BadResponse(format!("past file {repo_path} is not UTF-8"))
        })?;
        let digest = sha256_hex(content.as_bytes());
        if digest != parsed.hash {
            return Err(HistoryError::BadResponse(format!(
                "commit {commit_sha} recorded sha256={} but its content hashes to {digest}",
                parsed.hash
            )));
        }
        self.guard_content(&content)?;
        let current = self.read(target, &parsed.engine)?;
        let (hash, commit) = self.write_and_commit(
            target,
            &parsed.engine,
            &parsed.path,
            &content,
            &current.content,
            Some(commit_sha),
        )?;
        let (restarted, restart_note) =
            match self
                .verbs
                .call(target, Verb::Restart, &engine_args(&parsed.engine, None))
            {
                Ok(_) => (true, None),
                Err(error) => (false, Some(error.to_string())),
            };
        Ok(RollbackReport {
            hash,
            path: parsed.path,
            commit,
            restarted,
            restart_note,
        })
    }

    fn write_and_commit(
        &self,
        target: &SshTarget,
        engine: &str,
        path: &str,
        content: &str,
        previous: &str,
        rollback_to: Option<&str>,
    ) -> Result<(String, String), HistoryError> {
        let repo_path = repo_path(&target.node, engine, path).ok_or_else(|| {
            HistoryError::Validation(format!("config path {path:?} has no usable basename"))
        })?;
        let written =
            self.verbs
                .call(target, Verb::Configure, &engine_args(engine, Some(content)))?;
        let hash = written
            .get("hash")
            .and_then(Value::as_str)
            .ok_or_else(|| HistoryError::BadResponse("configure write carries no hash".into()))?
            .to_owned();
        let message = commit_message(&target.node, engine, path, &hash, rollback_to);
        if let Err(error) = self.put_file(&repo_path, &message, content) {
            let _ = self.verbs.call(
                target,
                Verb::Configure,
                &engine_args(engine, Some(previous)),
            );
            return Err(error);
        }
        Ok((hash, message))
    }

    fn last_recorded_hash(&self, repo_path: &str) -> Result<Option<String>, HistoryError> {
        let commits = self.list_commits(repo_path, 1)?;
        Ok(commits.first().map(|entry| entry.hash.clone()))
    }

    fn list_commits(
        &self,
        path_filter: &str,
        per_page: usize,
    ) -> Result<Vec<CommitEntry>, HistoryError> {
        let url = format!(
            "{}/repos/{}/commits?path={}&per_page={per_page}",
            self.api_base,
            self.repo,
            encode_repo_path(path_filter)
        );
        let body = self.get_json("list commits", &url)?;
        let commits = body
            .as_array()
            .ok_or_else(|| HistoryError::BadResponse("commits response is not an array".into()))?;
        let mut out = Vec::with_capacity(commits.len());
        for commit in commits {
            let sha = commit
                .get("sha")
                .and_then(Value::as_str)
                .ok_or_else(|| HistoryError::BadResponse("commit carries no sha".into()))?;
            let message = commit
                .pointer("/commit/message")
                .and_then(Value::as_str)
                .ok_or_else(|| HistoryError::BadResponse("commit carries no message".into()))?;
            let date = commit
                .pointer("/commit/author/date")
                .and_then(Value::as_str)
                .unwrap_or_default();
            let parsed =
                parse_commit_message(message).ok_or_else(|| HistoryError::UnparseableMessage {
                    message: message.to_owned(),
                })?;
            out.push(CommitEntry {
                sha: sha.to_owned(),
                node: parsed.node,
                engine: parsed.engine,
                path: parsed.path,
                hash: parsed.hash,
                rolled_back_to: parsed.rolled_back_to,
                date: date.to_owned(),
                message: message.to_owned(),
            });
        }
        Ok(out)
    }

    fn put_file(&self, repo_path: &str, message: &str, content: &str) -> Result<(), HistoryError> {
        let existing = self.get_file(repo_path, None)?;
        let mut body = json!({
            "message": message,
            "content": crate::ssh::b64_encode(content.as_bytes()),
        });
        if let Some(file) = &existing {
            body["sha"] = json!(file.sha);
        }
        let url = format!(
            "{}/repos/{}/contents/{}",
            self.api_base,
            self.repo,
            encode_repo_path(repo_path)
        );
        let payload = serde_json::to_string(&body)?;
        let (status, response) = self.request(&url, Some(&payload))?;
        if !(200..300).contains(&status) {
            return Err(HistoryError::Api {
                operation: "commit file",
                status,
                message: api_error(&response),
            });
        }
        Ok(())
    }

    fn get_file(
        &self,
        repo_path: &str,
        at_ref: Option<&str>,
    ) -> Result<Option<GhFile>, HistoryError> {
        let mut url = format!(
            "{}/repos/{}/contents/{}",
            self.api_base,
            self.repo,
            encode_repo_path(repo_path)
        );
        if let Some(reference) = at_ref {
            url.push_str("?ref=");
            url.push_str(reference);
        }
        let (status, body) = self.request(&url, None)?;
        if status == 404 {
            return Ok(None);
        }
        if !(200..300).contains(&status) {
            return Err(HistoryError::Api {
                operation: "fetch file",
                status,
                message: api_error(&body),
            });
        }
        let value: Value = serde_json::from_str(&body)
            .map_err(|e| HistoryError::BadResponse(format!("file response: {e}")))?;
        let content = value
            .get("content")
            .and_then(Value::as_str)
            .and_then(|b64| crate::ssh::b64_decode(&b64.split_whitespace().collect::<String>()))
            .ok_or_else(|| {
                HistoryError::BadResponse("file response carries no decodable content".into())
            })?;
        let sha = value
            .get("sha")
            .and_then(Value::as_str)
            .ok_or_else(|| HistoryError::BadResponse("file response carries no sha".into()))?
            .to_owned();
        Ok(Some(GhFile { content, sha }))
    }

    fn get_json(&self, operation: &'static str, url: &str) -> Result<Value, HistoryError> {
        let (status, body) = self.request(url, None)?;
        if !(200..300).contains(&status) {
            return Err(HistoryError::Api {
                operation,
                status,
                message: api_error(&body),
            });
        }
        Ok(serde_json::from_str(&body)?)
    }

    fn request(&self, url: &str, body: Option<&str>) -> Result<(u16, String), HistoryError> {
        let pat = self.github_pat()?;
        let auth = format!("Bearer {}", pat.expose());
        let mut response = match body {
            Some(body) => self
                .agent
                .put(url)
                .header("Authorization", &auth)
                .header("User-Agent", USER_AGENT)
                .header("Accept", "application/vnd.github+json")
                .header("Content-Type", "application/json")
                .send(body)?,
            None => self
                .agent
                .get(url)
                .header("Authorization", &auth)
                .header("User-Agent", USER_AGENT)
                .header("Accept", "application/vnd.github+json")
                .call()?,
        };
        let status = response.status().as_u16();
        let text = response.body_mut().read_to_string()?;
        Ok((status, text))
    }

    fn github_pat(&self) -> Result<Secret, HistoryError> {
        self.secrets.github_pat()?.ok_or(HistoryError::NoPat)
    }

    fn guard_content(&self, content: &str) -> Result<(), HistoryError> {
        if self
            .secrets
            .github_pat()?
            .is_some_and(|pat| content.contains(pat.expose()))
        {
            return Err(HistoryError::SecretInContent {
                what: "the GitHub PAT",
            });
        }
        for node in self.secrets.list_nodes()? {
            if self
                .secrets
                .node_key(&node)?
                .is_some_and(|key| content.contains(key.expose()))
            {
                return Err(HistoryError::SecretInContent {
                    what: "a stored Node private key",
                });
            }
        }
        if has_hf_token_shape(content) {
            return Err(HistoryError::SecretInContent {
                what: "an HF_TOKEN-shaped value",
            });
        }
        Ok(())
    }
}

struct GhFile {
    content: Vec<u8>,
    sha: String,
}

fn commit_message(
    node: &str,
    engine: &str,
    path: &str,
    hash: &str,
    rollback_to: Option<&str>,
) -> String {
    match rollback_to {
        Some(to) => format!(
            "config rollback: node={node} engine={engine} path={path} sha256={hash} to={to}"
        ),
        None => format!("config: node={node} engine={engine} path={path} sha256={hash}"),
    }
}

fn parse_commit_message(msg: &str) -> Option<ParsedCommit> {
    let rest = msg.strip_prefix("config")?.trim_start();
    let rest = match rest.strip_prefix("rollback:") {
        Some(r) => r.trim_start(),
        None => rest.strip_prefix(':')?,
    };
    let (node, rest) = take_value(rest, "node=")?;
    let (engine, rest) = take_value(rest, "engine=")?;
    let anchor = " sha256=";
    let pos = rest.find(anchor)?;
    if !rest.starts_with("path=") {
        return None;
    }
    let path = rest.get("path=".len()..pos)?;
    if path.is_empty() {
        return None;
    }
    let rest = &rest[pos + anchor.len()..];
    let (hash, tail) = match rest.split_once(char::is_whitespace) {
        Some((h, t)) => (h, t.trim_start()),
        None => (rest, ""),
    };
    if hash.is_empty() {
        return None;
    }
    let rolled_back_to = if tail.is_empty() {
        None
    } else {
        Some(tail.strip_prefix("to=")?.to_owned())
    };
    Some(ParsedCommit {
        node: node.to_owned(),
        engine: engine.to_owned(),
        path: path.to_owned(),
        hash: hash.to_owned(),
        rolled_back_to,
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ParsedCommit {
    node: String,
    engine: String,
    path: String,
    hash: String,
    rolled_back_to: Option<String>,
}

fn engine_args(engine: &str, content: Option<&str>) -> Args {
    let mut args = Args::new();
    args.insert("engine".to_owned(), json!(engine));
    if let Some(content) = content {
        args.insert("content".to_owned(), json!(content));
    }
    args
}

fn take_value<'a>(s: &'a str, key: &str) -> Option<(&'a str, &'a str)> {
    let s = s.trim_start();
    let rest = s.strip_prefix(key)?;
    let (value, tail) = match rest.split_once(char::is_whitespace) {
        Some((v, t)) => (v, t.trim_start()),
        None => (rest, ""),
    };
    if value.is_empty() {
        return None;
    }
    Some((value, tail))
}

fn api_error(body: &str) -> String {
    serde_json::from_str::<Value>(body)
        .ok()
        .and_then(|value| {
            value
                .get("message")
                .and_then(Value::as_str)
                .map(str::to_owned)
        })
        .unwrap_or_else(|| body.chars().take(200).collect())
}

fn has_hf_token_shape(content: &str) -> bool {
    let bytes = content.as_bytes();
    let mut i = 0;
    while i + 3 <= bytes.len() {
        if bytes[i..i + 3] == *b"hf_" {
            let mut run = 0;
            let mut j = i + 3;
            while j < bytes.len() && bytes[j].is_ascii_alphanumeric() {
                run += 1;
                j += 1;
            }
            if run >= HF_TOKEN_MIN_RUN {
                return true;
            }
        }
        i += 1;
    }
    false
}

fn repo_path(node: &str, engine: &str, path: &str) -> Option<String> {
    let basename = path.rsplit(['/', '\\']).next()?;
    if basename.is_empty() || basename == "." || basename == ".." {
        return None;
    }
    Some(format!("{node}/{engine}/{basename}"))
}

fn encode_segment(segment: &str) -> String {
    let mut out = String::with_capacity(segment.len());
    for byte in segment.as_bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            out.push(*byte as char);
        } else {
            let _ = write!(out, "%{byte:02X}");
        }
    }
    out
}

fn encode_repo_path(repo_path: &str) -> String {
    repo_path
        .split('/')
        .map(encode_segment)
        .collect::<Vec<_>>()
        .join("/")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};

    const PAT: &str = "test-pat";
    const NODE_KEY: &str = "NODEKEY-material-do-not-leak";

    #[derive(Clone)]
    struct FakeNode {
        configs: std::collections::HashMap<String, std::path::PathBuf>,
        running: Vec<String>,
        calls: Arc<Mutex<Vec<(Verb, String)>>>,
    }

    impl NodeVerbs for FakeNode {
        fn call(&self, _target: &SshTarget, verb: Verb, args: &Args) -> Result<Value, DispError> {
            let engine = args
                .get("engine")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned();
            self.calls
                .lock()
                .expect("calls")
                .push((verb, engine.clone()));
            match verb {
                Verb::Configure => {
                    let path = self.configs.get(&engine).cloned().ok_or_else(|| {
                        DispError::VerbRefused {
                            verb: "configure".into(),
                            code: "unconfigured".into(),
                            message: format!("engine {engine} has no config_path"),
                        }
                    })?;
                    match args.get("content") {
                        None => {
                            let content = std::fs::read_to_string(&path)
                                .map_err(|e| DispError::BadResponse(e.to_string()))?;
                            Ok(json!({
                                "hash": sha256_hex(content.as_bytes()),
                                "content": content,
                                "path": path.display().to_string(),
                            }))
                        }
                        Some(Value::String(content)) => {
                            std::fs::write(&path, content)
                                .map_err(|e| DispError::BadResponse(e.to_string()))?;
                            Ok(json!({ "hash": sha256_hex(content.as_bytes()) }))
                        }
                        Some(other) => Err(DispError::VerbRefused {
                            verb: "configure".into(),
                            code: "validation".into(),
                            message: format!("content must be a string, got {other}"),
                        }),
                    }
                }
                Verb::Restart => {
                    if self.running.iter().any(|e| *e == engine) {
                        Ok(json!({ "restarted": [] }))
                    } else {
                        Err(DispError::VerbRefused {
                            verb: "restart".into(),
                            code: "validation".into(),
                            message: format!("engine {engine} has no running process to restart"),
                        })
                    }
                }
                other => panic!("fake node: unexpected verb {other:?}"),
            }
        }
    }

    #[derive(Default)]
    struct GithubState {
        pat: String,
        files: Mutex<std::collections::HashMap<String, GhFileRec>>,
        commits: Mutex<Vec<GithubCommit>>,
        calls: Mutex<Vec<(String, String)>>,
        seq: Mutex<usize>,
    }
    #[derive(Clone)]
    struct GhFileRec {
        content: Vec<u8>,
        sha: String,
    }

    struct GithubCommit {
        sha: String,
        message: String,
        path: String,
        content: Vec<u8>,
        date: String,
    }

    impl GithubState {
        fn dispatch(
            &self,
            method: &str,
            url_path: &str,
            query: &str,
            authorization: &str,
            body: &[u8],
        ) -> (u16, String) {
            if authorization != format!("Bearer {}", self.pat) {
                return (401, json!({ "message": "Bad credentials" }).to_string());
            }
            let query: std::collections::HashMap<String, String> = query
                .split('&')
                .filter(|pair| !pair.is_empty())
                .filter_map(|pair| {
                    let (key, value) = pair.split_once('=')?;
                    Some((decode_segment(key)?.to_lowercase(), decode_segment(value)?))
                })
                .collect();
            self.calls
                .lock()
                .expect("calls")
                .push((method.to_owned(), url_path.to_owned()));
            let stripped = match url_path.strip_prefix("/repos/") {
                Some(stripped) => stripped,
                None => return not_found(),
            };
            let rest = match stripped
                .split_once('/')
                .and_then(|(_, rest)| rest.split_once('/'))
            {
                Some((_, rest)) => rest,
                None => return not_found(),
            };
            if let Some(file_part) = rest.strip_prefix("contents/") {
                let repo_path = match decode_path(file_part) {
                    Some(repo_path) => repo_path,
                    None => return (400, json!({ "message": "Bad request" }).to_string()),
                };
                match method {
                    "GET" => self.get_contents(&repo_path, query.get("ref")),
                    "PUT" => self.put_contents(&repo_path, body),
                    _ => method_not_allowed(),
                }
            } else if rest == "commits" && method == "GET" {
                self.list_commits(query.get("path"), query.get("per_page"))
            } else if let Some(sha) = rest.strip_prefix("commits/") {
                if method == "GET" {
                    self.get_commit(sha)
                } else {
                    method_not_allowed()
                }
            } else {
                not_found()
            }
        }

        fn get_contents(&self, repo_path: &str, at_ref: Option<&String>) -> (u16, String) {
            let file = match at_ref {
                None => self.files.lock().expect("files").get(repo_path).cloned(),
                Some(reference) => self.at_commit(repo_path, reference),
            };
            match file {
                Some(file) => (
                    200,
                    json!({
                        "name": repo_path.rsplit('/').next().unwrap_or_default(),
                        "path": repo_path,
                        "sha": file.sha,
                        "size": file.content.len(),
                        "content": b64_wrapped(&file.content),
                        "encoding": "base64",
                    })
                    .to_string(),
                ),
                None => not_found(),
            }
        }

        fn at_commit(&self, repo_path: &str, reference: &str) -> Option<GhFileRec> {
            let commits = self.commits.lock().expect("commits");
            let idx = commits.iter().position(|c| c.sha == reference)?;
            let mut found = None;
            for commit in &commits[..=idx] {
                if commit.path == repo_path {
                    found = Some(GhFileRec {
                        content: commit.content.clone(),
                        sha: sha256_hex(&commit.content),
                    });
                }
            }
            found
        }

        fn put_contents(&self, repo_path: &str, body: &[u8]) -> (u16, String) {
            let value: Value = match serde_json::from_slice(body) {
                Ok(value) => value,
                Err(_) => return (422, json!({ "message": "Invalid JSON" }).to_string()),
            };
            let message = match value.get("message").and_then(Value::as_str) {
                Some(message) => message,
                None => return (422, json!({ "message": "message is required" }).to_string()),
            };
            let content = match value
                .get("content")
                .and_then(Value::as_str)
                .and_then(|b64| crate::ssh::b64_decode(b64))
            {
                Some(content) => content,
                None => {
                    return (
                        422,
                        json!({ "message": "content is not valid base64" }).to_string(),
                    );
                }
            };
            let requested_sha = value.get("sha").and_then(Value::as_str);
            {
                let files = self.files.lock().expect("files");
                match (files.get(repo_path), requested_sha) {
                    (Some(current), Some(requested)) if requested == current.sha => {}
                    (Some(_), _) => return (422, json!({ "message": "sha mismatch" }).to_string()),
                    (None, Some(_)) => {
                        return (422, json!({ "message": "file does not exist" }).to_string());
                    }
                    (None, None) => {}
                }
            }
            let sha = sha256_hex(&content);
            self.files.lock().expect("files").insert(
                repo_path.to_owned(),
                GhFileRec {
                    content: content.clone(),
                    sha: sha.clone(),
                },
            );
            let mut seq = self.seq.lock().expect("seq");
            *seq += 1;
            let commit_sha = format!("c{:039x}", *seq);
            self.commits.lock().expect("commits").push(GithubCommit {
                sha: commit_sha.clone(),
                message: message.to_owned(),
                path: repo_path.to_owned(),
                content,
                date: "2026-12-23T00:00:00Z".to_owned(),
            });
            (
                200,
                json!({ "content": { "sha": sha }, "commit": { "sha": commit_sha } }).to_string(),
            )
        }

        fn list_commits(&self, path: Option<&String>, per_page: Option<&String>) -> (u16, String) {
            let filter = path.cloned().unwrap_or_default();
            let limit = per_page
                .and_then(|value| value.parse::<usize>().ok())
                .unwrap_or(30);
            let commits = self.commits.lock().expect("commits");
            let matched: Vec<Value> = commits
                .iter()
                .rev()
                .filter(|c| {
                    filter.is_empty()
                        || c.path == filter
                        || c.path.starts_with(&format!("{filter}/"))
                })
                .take(limit)
                .map(|c| {
                    json!({
                        "sha": c.sha,
                        "commit": {
                            "message": c.message,
                            "author": { "name": "test", "email": "test@local", "date": c.date },
                        },
                    })
                })
                .collect();
            (200, serde_json::to_string(&matched).expect("serialize"))
        }

        fn get_commit(&self, sha: &str) -> (u16, String) {
            let commits = self.commits.lock().expect("commits");
            match commits.iter().find(|c| c.sha == sha) {
                Some(commit) => (
                    200,
                    json!({ "sha": commit.sha, "commit": { "message": commit.message } })
                        .to_string(),
                ),
                None => not_found(),
            }
        }

        fn commit_count(&self) -> usize {
            self.commits.lock().expect("commits").len()
        }

        fn all_bodies(&self) -> Vec<(String, Vec<u8>)> {
            self.commits
                .lock()
                .expect("commits")
                .iter()
                .map(|c| (c.message.clone(), c.content.clone()))
                .collect()
        }
    }

    fn not_found() -> (u16, String) {
        (404, json!({ "message": "Not Found" }).to_string())
    }

    fn method_not_allowed() -> (u16, String) {
        (405, json!({ "message": "Method Not Allowed" }).to_string())
    }

    fn serve_conn(stream: TcpStream, state: Arc<GithubState>) {
        let mut reader = BufReader::new(stream.try_clone().expect("clone"));
        let mut writer = stream;
        loop {
            let mut line = String::new();
            match reader.read_line(&mut line) {
                Ok(0) | Err(_) => break,
                Ok(_) => {}
            }
            let mut parts = line.split_whitespace();
            let method = parts.next().unwrap_or_default().to_owned();
            let target = parts.next().unwrap_or_default().to_owned();
            let (url_path, query) = match target.split_once('?') {
                Some((path, query)) => (path.to_owned(), query.to_owned()),
                None => (target, String::new()),
            };
            let mut content_length = 0usize;
            let mut authorization = String::new();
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
                    match name.trim().to_ascii_lowercase().as_str() {
                        "content-length" => content_length = value.trim().parse().unwrap_or(0),
                        "authorization" => authorization = value.trim().to_owned(),
                        _ => {}
                    }
                }
            }
            let mut body = vec![0u8; content_length];
            if content_length > 0 && reader.read_exact(&mut body).is_err() {
                break;
            }
            let (status, resp) = state.dispatch(&method, &url_path, &query, &authorization, &body);
            let reason = if status == 401 {
                "Unauthorized"
            } else if status == 404 {
                "Not Found"
            } else {
                "OK"
            };
            let head = format!(
                "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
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

    struct FakeGithub {
        base_url: String,
        state: Arc<GithubState>,
        stopping: Arc<AtomicBool>,
        accept: Option<std::thread::JoinHandle<()>>,
    }

    impl FakeGithub {
        fn start(pat: &str) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").expect("bind fake github");
            listener.set_nonblocking(true).expect("nonblocking");
            let addr = listener.local_addr().expect("addr");
            let state = Arc::new(GithubState {
                pat: pat.to_owned(),
                ..Default::default()
            });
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
                base_url: format!("http://{addr}"),
                state,
                stopping,
                accept: Some(accept),
            }
        }
    }

    impl Drop for FakeGithub {
        fn drop(&mut self) {
            self.stopping.store(true, Ordering::SeqCst);
            if let Some(handle) = self.accept.take() {
                let _ = handle.join();
            }
        }
    }

    fn decode_segment(segment: &str) -> Option<String> {
        let bytes = segment.as_bytes();
        let mut out = Vec::with_capacity(bytes.len());
        let mut i = 0;
        while i < bytes.len() {
            if bytes[i] == b'%' {
                if i + 2 >= bytes.len() {
                    return None;
                }
                let hex = std::str::from_utf8(&bytes[i + 1..i + 3]).ok()?;
                out.push(u8::from_str_radix(hex, 16).ok()?);
                i += 3;
            } else {
                out.push(bytes[i]);
                i += 1;
            }
        }
        String::from_utf8(out).ok()
    }

    fn decode_path(encoded: &str) -> Option<String> {
        let mut out = String::new();
        for (i, segment) in encoded.split('/').enumerate() {
            if i > 0 {
                out.push('/');
            }
            out.push_str(&decode_segment(segment)?);
        }
        Some(out)
    }

    fn b64_wrapped(bytes: &[u8]) -> String {
        let encoded = crate::ssh::b64_encode(bytes);
        let mut wrapped = String::with_capacity(encoded.len() + encoded.len() / 60);
        for (i, ch) in encoded.chars().enumerate() {
            if i > 0 && i % 60 == 0 {
                wrapped.push('\n');
            }
            wrapped.push(ch);
        }
        wrapped
    }

    struct Fixture {
        history: ConfigHistory<FakeNode>,
        node: FakeNode,
        github: FakeGithub,
        dir: tempfile::TempDir,
        config_path: std::path::PathBuf,
        target: SshTarget,
    }

    impl Fixture {
        fn new(running: &[&str]) -> Self {
            let dir = tempfile::tempdir().expect("tmp dir");
            let config_path = dir.path().join("vllm.json");
            std::fs::write(&config_path, "v1\n").expect("write v1");
            let github = FakeGithub::start(PAT);
            let secrets = HubSecrets::open(dir.path());
            secrets.put_github_pat(&Secret::new(PAT)).expect("pat");
            secrets
                .put_node_key("gym", &Secret::new(NODE_KEY))
                .expect("node key");
            let node = FakeNode {
                configs: std::collections::HashMap::from([(
                    "vllm".to_owned(),
                    config_path.clone(),
                )]),
                running: running.iter().map(|e| e.to_string()).collect(),
                calls: Arc::new(Mutex::new(Vec::new())),
            };
            let history =
                ConfigHistory::with_verbs(node.clone(), secrets, "owner/repo", &github.base_url);
            let target = SshTarget {
                node: "gym".into(),
                addr: "gym.test".into(),
                user: "hlm".into(),
            };
            Self {
                history,
                node,
                github,
                dir,
                config_path,
                target,
            }
        }

        fn node_content(&self) -> String {
            std::fs::read_to_string(&self.config_path).expect("read config")
        }
    }

    #[test]
    fn apply_drift_checks_the_node_hash_before_writing() {
        let fixture = Fixture::new(&["vllm"]);

        let error = fixture
            .history
            .apply(&fixture.target, "vllm", "v2\n", Some(&"0".repeat(64)))
            .expect_err("drift");
        assert!(matches!(error, HistoryError::Drift { .. }));
        assert_eq!(fixture.node_content(), "v1\n");
        assert_eq!(fixture.github.state.commit_count(), 0);

        let v1_hash = sha256_hex(b"v1\n");
        let write = fixture
            .history
            .apply(&fixture.target, "vllm", "v2\n", Some(&v1_hash))
            .expect("apply");
        assert_eq!(fixture.node_content(), "v2\n");
        assert_eq!(write.hash, sha256_hex(b"v2\n"));
        assert_eq!(fixture.github.state.commit_count(), 1);

        fixture
            .history
            .apply(&fixture.target, "vllm", "v3\n", None)
            .expect("apply seeded");
        assert_eq!(fixture.github.state.commit_count(), 2);

        std::fs::write(&fixture.config_path, "out-of-band\n").expect("tamper");
        let error = fixture
            .history
            .apply(&fixture.target, "vllm", "v4\n", None)
            .expect_err("drift");
        assert!(matches!(error, HistoryError::Drift { .. }));
        assert_eq!(fixture.node_content(), "out-of-band\n");
        assert_eq!(fixture.github.state.commit_count(), 2);
    }

    #[test]
    fn history_lists_one_commit_per_change_with_node_engine_path() {
        let fixture = Fixture::new(&[]);
        fixture
            .history
            .apply(&fixture.target, "vllm", "v2\n", None)
            .expect("apply v2");
        fixture
            .history
            .apply(&fixture.target, "vllm", "v3\n", None)
            .expect("apply v3");

        let entries = fixture.history.history("gym", None).expect("history");
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].hash, sha256_hex(b"v3\n"));
        assert_eq!(entries[1].hash, sha256_hex(b"v2\n"));
        for entry in &entries {
            assert_eq!(entry.node, "gym");
            assert_eq!(entry.engine, "vllm");
            assert_eq!(entry.path, fixture.config_path.display().to_string());
            assert!(entry.message.contains("node=gym"));
            assert!(entry.message.contains("engine=vllm"));
            assert!(
                entry
                    .message
                    .contains(&format!("path={}", fixture.config_path.display()))
            );
            assert!(!entry.date.is_empty());
        }
        assert_eq!(
            fixture
                .history
                .history("gym", Some("vllm"))
                .expect("h")
                .len(),
            2
        );
        assert!(
            fixture
                .history
                .history("gym", Some("sglang"))
                .expect("h")
                .is_empty()
        );
    }

    #[test]
    fn rollback_reapplies_a_past_commit_and_restarts() {
        let fixture = Fixture::new(&["vllm"]);
        fixture
            .history
            .apply(&fixture.target, "vllm", "v2\n", None)
            .expect("apply v2");
        fixture
            .history
            .apply(&fixture.target, "vllm", "v3\n", None)
            .expect("apply v3");
        let commits = fixture.history.history("gym", None).expect("history");
        let v2_sha = commits[1].sha.clone();

        fixture.node.calls.lock().expect("calls").clear();

        let report = fixture
            .history
            .rollback(&fixture.target, &v2_sha)
            .expect("rollback");
        assert_eq!(fixture.node_content(), "v2\n");
        assert!(report.restarted);
        assert_eq!(report.hash, sha256_hex(b"v2\n"));

        let entries = fixture.history.history("gym", None).expect("history");
        assert_eq!(entries.len(), 3);
        assert_eq!(entries[0].rolled_back_to.as_deref(), Some(v2_sha.as_str()));
        assert!(entries[0].message.starts_with("config rollback:"));

        let calls = fixture.node.calls.lock().expect("calls");
        let verbs: Vec<Verb> = calls.iter().map(|(verb, _)| *verb).collect();
        assert_eq!(verbs, [Verb::Configure, Verb::Configure, Verb::Restart]);
    }

    #[test]
    fn rollback_reports_an_unrunning_engine_honestly() {
        let fixture = Fixture::new(&[]);
        fixture
            .history
            .apply(&fixture.target, "vllm", "v2\n", None)
            .expect("apply v2");
        fixture
            .history
            .apply(&fixture.target, "vllm", "v3\n", None)
            .expect("apply v3");
        let commits = fixture.history.history("gym", None).expect("history");
        let v2_sha = commits[1].sha.clone();

        let report = fixture
            .history
            .rollback(&fixture.target, &v2_sha)
            .expect("rollback");
        assert_eq!(fixture.node_content(), "v2\n");
        assert!(!report.restarted);
        assert!(
            report
                .restart_note
                .expect("note")
                .contains("no running process")
        );
        assert_eq!(fixture.history.history("gym", None).expect("h").len(), 3);
    }

    #[test]
    fn rollback_refuses_a_commit_from_another_node() {
        let fixture = Fixture::new(&[]);
        fixture
            .history
            .apply(&fixture.target, "vllm", "v2\n", None)
            .expect("apply");
        let commits = fixture.history.history("gym", None).expect("history");
        let mut other = fixture.target.clone();
        other.node = "den".into();
        let error = fixture
            .history
            .rollback(&other, &commits[0].sha)
            .expect_err("cross-node");
        assert!(matches!(error, HistoryError::Validation(_)));
    }

    #[test]
    fn secrets_never_reach_the_history_repo() {
        let fixture = Fixture::new(&[]);

        let error = fixture
            .history
            .apply(&fixture.target, "vllm", &format!("pat = {PAT}\n"), None)
            .expect_err("pat leak");
        assert!(matches!(error, HistoryError::SecretInContent { .. }));
        let error = fixture
            .history
            .apply(
                &fixture.target,
                "vllm",
                &format!("key = {NODE_KEY}\n"),
                None,
            )
            .expect_err("key leak");
        assert!(matches!(error, HistoryError::SecretInContent { .. }));
        let error = fixture
            .history
            .apply(
                &fixture.target,
                "vllm",
                "token = hf_abcdefghijklmnopqrstuvwxyz012345\n",
                None,
            )
            .expect_err("hf leak");
        assert!(matches!(error, HistoryError::SecretInContent { .. }));
        assert_eq!(fixture.node_content(), "v1\n");
        assert_eq!(fixture.github.state.commit_count(), 0);

        fixture
            .history
            .apply(&fixture.target, "vllm", "clean\n", None)
            .expect("apply clean");
        for (message, content) in fixture.github.state.all_bodies() {
            let content = String::from_utf8(content).expect("utf8");
            assert!(!message.contains(PAT));
            assert!(!message.contains(NODE_KEY));
            assert!(!message.contains("hf_"));
            assert!(!content.contains(PAT));
            assert!(!content.contains(NODE_KEY));
            assert!(!content.contains("hf_"));
        }
    }

    #[test]
    fn commit_message_names_node_engine_path_and_hash() {
        let msg = commit_message(
            "gym",
            "vllm",
            "/home/hlm/.config/vllm/vllm.json",
            "abc123",
            None,
        );
        assert_eq!(
            msg,
            "config: node=gym engine=vllm path=/home/hlm/.config/vllm/vllm.json sha256=abc123"
        );
    }

    #[test]
    fn commit_message_roundtrips_through_the_parser() {
        let plain = commit_message("gym", "vllm", "/cfg/vllm.json", "abc123", None);
        let parsed = parse_commit_message(&plain).expect("parse plain");
        assert_eq!(
            parsed,
            ParsedCommit {
                node: "gym".into(),
                engine: "vllm".into(),
                path: "/cfg/vllm.json".into(),
                hash: "abc123".into(),
                rolled_back_to: None,
            }
        );

        let rollback = commit_message(
            "gym",
            "vllm",
            "/cfg/with space.json",
            "def456",
            Some("deadbeef"),
        );
        let parsed = parse_commit_message(&rollback).expect("parse rollback");
        assert_eq!(parsed.path, "/cfg/with space.json");
        assert_eq!(parsed.hash, "def456");
        assert_eq!(parsed.rolled_back_to.as_deref(), Some("deadbeef"));
    }

    #[test]
    fn foreign_commit_messages_do_not_parse() {
        assert!(parse_commit_message("Initial commit").is_none());
        assert!(parse_commit_message("config: node=gym engine=").is_none());
    }

    #[test]
    fn repo_path_uses_the_config_basename_under_node_engine() {
        assert_eq!(
            repo_path("gym", "vllm", "/home/hlm/.config/vllm/vllm.json").as_deref(),
            Some("gym/vllm/vllm.json")
        );
        assert_eq!(repo_path("gym", "vllm", "/"), None);
    }

    #[test]
    fn url_segments_percent_encode_odd_basenames() {
        assert_eq!(encode_segment("vllm.json"), "vllm.json");
        assert_eq!(encode_segment("my config #1"), "my%20config%20%231");
        assert_eq!(encode_repo_path("gym/vllm/vllm.json"), "gym/vllm/vllm.json");
        assert_eq!(
            decode_path(&encode_repo_path("gym/vllm/my config #1.json")).as_deref(),
            Some("gym/vllm/my config #1.json")
        );
    }

    #[test]
    fn hf_token_shape_needs_the_prefix_and_a_long_run() {
        assert!(has_hf_token_shape("hf_abcdefghijklmnopqrstuvwxyz012345"));
        assert!(!has_hf_token_shape("hf_short"));
        assert!(!has_hf_token_shape("hf_abcdefghijklmnop---qrstuvw"));
    }
}
