//! The Slack tool as an MCP server: the agent's cognition-plane seam
//! (ticket #84, umbrella #57 Family 7; ADR-0009).
//!
//! Hybrid split: the Bridge (control plane) owns the sessions' processes
//! and relays control; the agent reaches Slack through this tool, wired
//! as an MCP stdio server the harness spawns
//! (`home-lab-monitor mcp-slack`) — the seam stays harness-agnostic.
//! Structural stamping lives in the wrapper: every agent-originated post
//! carries the repo prefix ([`crate::slack::stamp_agent`]); Bridge posts
//! carry the reserved `◆ ` marker instead, so system commands are always
//! distinguishable from agent prose (ADR-0009).
//!
//! The wire is plain JSON-RPC 2.0 over stdio, one message per line — no
//! MCP SDK dependency: the handshake and two tools are a few dozen
//! lines, and stdout *is* the protocol, so this mode installs no logging
//! subscriber (like the `stub`/`dispatcher` subcommands).

use std::collections::BTreeMap;
use std::io::{BufRead, Write};
use std::sync::Mutex;

use serde::Deserialize;
use serde_json::{Value, json};

use crate::bridge::lock;
use crate::config;
use crate::secrets::{NodeSecrets, Secret};
use crate::slack::{SlackClient, SlackConfig, SlackError, repo_channel, stamp_agent};

/// MCP protocol version answered when the client names none.
const PROTOCOL_VERSION: &str = "2024-11-05";
/// shortcut: goal reads return the newest 50 top-level posts; a repo
/// channel sustaining more unread goals than that would hide older ones
/// — raise (or page) when a real cadence shows it.
const GOALS_LIMIT: u64 = 50;

/// The Slack tool the agent drives: reads goals, works threads, posts
/// status. Every post rides the stamping wrapper — the repo prefix is
/// structural, not honor-system (ADR-0009).
pub struct SlackTool {
    client: SlackClient,
    /// The Node's declared repos — the tool's closed universe.
    repos: Vec<String>,
    /// Repo channel name → id (resolved lazily, cached).
    channels: Mutex<BTreeMap<String, String>>,
}

impl SlackTool {
    /// Build against the Web API at `base_url` with the bot token.
    pub fn new(base_url: &str, token: Secret, repos: Vec<String>) -> Self {
        Self {
            client: SlackClient::new(base_url, token),
            repos,
            channels: Mutex::new(BTreeMap::new()),
        }
    }

    /// The id of a declared repo's channel, resolved once and cached.
    ///
    /// # Errors
    /// [`SlackError::UnknownChannel`] when the repo is not declared or
    /// its channel was never provisioned/listed.
    fn channel_id(&self, repo: &str) -> Result<String, SlackError> {
        let name = repo_channel(repo);
        if !self.repos.iter().any(|r| r == repo) {
            return Err(SlackError::UnknownChannel(name));
        }
        if let Some(id) = lock(&self.channels).get(&name).cloned() {
            return Ok(id);
        }
        // shortcut: one page of 1000; a workspace past that would miss
        // channels — paginate when a homelab ever grows that many.
        let body = self
            .client
            .call("conversations.list", &json!({ "limit": 1000 }))?;
        let mut cache = lock(&self.channels);
        if let Some(channels) = body.get("channels").and_then(Value::as_array) {
            for channel in channels {
                if let (Some(channel_name), Some(id)) = (
                    channel.get("name").and_then(Value::as_str),
                    channel.get("id").and_then(Value::as_str),
                ) {
                    cache.insert(channel_name.to_owned(), id.to_owned());
                }
            }
        }
        cache
            .get(&name)
            .cloned()
            .ok_or_else(|| SlackError::UnknownChannel(name))
    }

    /// Read the repo's goals: its newest top-level posts (a top-level
    /// post in a served repo's channel is a Goal, spec #57), newest
    /// first, each with its ts, text, and reply count.
    pub fn read_goals(&self, repo: &str) -> Result<Vec<Value>, SlackError> {
        let channel = self.channel_id(repo)?;
        let body = self.client.call(
            "conversations.history",
            &json!({ "channel": channel, "limit": GOALS_LIMIT }),
        )?;
        let mut goals = Vec::new();
        if let Some(messages) = body.get("messages").and_then(Value::as_array) {
            for m in messages {
                goals.push(json!({
                    "ts": m.get("ts"),
                    "text": m.get("text"),
                    "reply_count": m.get("reply_count").and_then(Value::as_u64).unwrap_or(0),
                }));
            }
        }
        Ok(goals)
    }

    /// Post a status in the agent's own words — top-level (which opens
    /// a thread) or inside `thread_ts` (which works one). The wrapper
    /// stamps the repo prefix onto the post; returns the new ts.
    pub fn post_status(
        &self,
        repo: &str,
        text: &str,
        thread_ts: Option<&str>,
    ) -> Result<String, SlackError> {
        let channel = self.channel_id(repo)?;
        let mut params = json!({ "channel": channel, "text": stamp_agent(repo, text) });
        if let Some(ts) = thread_ts {
            params["thread_ts"] = json!(ts);
        }
        let body = self.client.call("chat.postMessage", &params)?;
        Ok(body
            .get("ts")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned())
    }
}

/// Tool-call arguments, parsed and validated at the boundary.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ReadGoalsArgs {
    repo: String,
}

/// Tool-call arguments, parsed and validated at the boundary.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct PostStatusArgs {
    repo: String,
    text: String,
    #[serde(default)]
    thread_ts: Option<String>,
}

/// The JSON-RPC-MCP stdio loop: one message per line in, one response
/// per line out. Notifications (no `id`) draw no response; EOF ends the
/// session; a vanished client ends it.
pub fn serve(reader: impl BufRead, mut writer: impl Write, tool: &SlackTool) {
    for line in reader.lines() {
        let Ok(line) = line else { break };
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let Ok(request) = serde_json::from_str::<Value>(line) else {
            continue;
        };
        let Some(response) = handle(&request, tool) else {
            continue;
        };
        let Ok(out) = serde_json::to_string(&response) else {
            continue;
        };
        if writeln!(writer, "{out}").is_err() || writer.flush().is_err() {
            break;
        }
    }
}

/// One request → the response to write (None: notification or the
/// request carried no id, which draws nothing).
fn handle(request: &Value, tool: &SlackTool) -> Option<Value> {
    let id = request.get("id").cloned()?;
    let method = request
        .get("method")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let result = match method {
        "initialize" => {
            let version = request
                .pointer("/params/protocolVersion")
                .and_then(Value::as_str)
                .unwrap_or(PROTOCOL_VERSION);
            json!({
                "protocolVersion": version,
                "capabilities": { "tools": {} },
                "serverInfo": {
                    "name": "home-lab-monitor-slack",
                    "version": env!("CARGO_PKG_VERSION"),
                },
            })
        }
        "ping" => json!({}),
        "tools/list" => json!({ "tools": [read_goals_schema(), post_status_schema()] }),
        "tools/call" => call_tool(request, tool),
        other => {
            return Some(json!({
                "jsonrpc": "2.0",
                "id": id,
                "error": { "code": -32601, "message": format!("method not found: {other}") },
            }));
        }
    };
    Some(json!({ "jsonrpc": "2.0", "id": id, "result": result }))
}

/// One `tools/call`: dispatch by name; tool failures and bad arguments
/// come back as `isError` content (the MCP convention), not protocol
/// errors.
fn call_tool(request: &Value, tool: &SlackTool) -> Value {
    let name = request
        .pointer("/params/name")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let arguments = request
        .pointer("/params/arguments")
        .cloned()
        .unwrap_or(Value::Null);
    let outcome = match name {
        "read_goals" => match serde_json::from_value::<ReadGoalsArgs>(arguments) {
            Ok(args) => match tool.read_goals(&args.repo) {
                Ok(goals) => Ok(json!(goals).to_string()),
                Err(e) => Err(e.to_string()),
            },
            Err(e) => Err(format!("invalid arguments: {e}")),
        },
        "post_status" => match serde_json::from_value::<PostStatusArgs>(arguments) {
            Ok(args) => match tool.post_status(&args.repo, &args.text, args.thread_ts.as_deref()) {
                Ok(ts) => Ok(format!("posted (ts {ts})")),
                Err(e) => Err(e.to_string()),
            },
            Err(e) => Err(format!("invalid arguments: {e}")),
        },
        other => Err(format!("unknown tool: {other}")),
    };
    let (text, is_error) = match outcome {
        Ok(text) => (text, false),
        Err(text) => (text, true),
    };
    json!({
        "content": [{ "type": "text", "text": text }],
        "isError": is_error,
    })
}

fn read_goals_schema() -> Value {
    json!({
        "name": "read_goals",
        "description": "Read the newest goals (top-level posts) in a repo's #repo-<name> channel, newest first. Each goal carries its ts, text, and reply count.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "repo": { "type": "string", "description": "Declared repo name" },
            },
            "required": ["repo"],
            "additionalProperties": false,
        },
    })
}

fn post_status_schema() -> Value {
    json!({
        "name": "post_status",
        "description": "Post a status message in your own words to a repo's channel: omit thread_ts to post top-level (which opens a thread), pass it to work inside a goal's thread. The tool stamps every post with the repo prefix.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "repo": { "type": "string", "description": "Declared repo name" },
                "text": { "type": "string", "description": "The status message" },
                "thread_ts": { "type": "string", "description": "Slack thread ts to reply in; omit for top-level" },
            },
            "required": ["repo", "text"],
            "additionalProperties": false,
        },
    })
}

/// The `mcp-slack` subcommand: serve the Slack tool over stdio MCP for
/// the Node's harness. Config + 0600-store token at startup; stdout is
/// the protocol, so no logging subscriber is installed.
pub fn cmd_mcp_slack() -> Result<(), Box<dyn std::error::Error>> {
    let resolution = config::load(&config::Flags::default())?;
    for warning in &resolution.warnings {
        // stdout is the MCP protocol; diagnostics ride stderr (the
        // `print_stderr` lint bans the macro — the stub's write pattern
        // is the house way).
        let _ = std::io::stderr().write_all(format!("warning: {warning}\n").as_bytes());
    }
    let token = NodeSecrets::open_default()?
        .slack_token()?
        .ok_or("no slack bot token in the 0600 store; provision it first (ADR-0009)")?;
    let repos: Vec<String> = resolution
        .config
        .repos
        .iter()
        .map(|r| r.name.clone())
        .collect();
    let tool = SlackTool::new(SlackConfig::DEFAULT_BASE_URL, token, repos);
    let stdin = std::io::stdin();
    let stdout = std::io::stdout();
    serve(stdin.lock(), stdout.lock(), &tool);
    Ok(())
}

#[cfg(test)]
#[cfg(unix)]
mod tests {
    use super::*;
    use crate::slack::fake::{FakeSlack, calls_of, token, wait_until};
    use std::io::{BufRead, BufReader, Write};
    use std::os::unix::net::UnixStream;
    use std::time::Duration;

    /// An in-process MCP client over two unix socketpair halves; the
    /// server thread owns the other ends.
    fn spawn_server(
        fake: &FakeSlack,
        repos: Vec<String>,
    ) -> (
        UnixStream,
        BufReader<UnixStream>,
        std::thread::JoinHandle<()>,
    ) {
        let (client_tx, server_rx) = UnixStream::pair().expect("socketpair");
        let (server_tx, client_rx) = UnixStream::pair().expect("socketpair");
        let tool = SlackTool::new(&fake.base_url, token(), repos);
        let handle = std::thread::spawn(move || serve(BufReader::new(server_rx), server_tx, &tool));
        (client_tx, BufReader::new(client_rx), handle)
    }

    /// One request in, one response line out.
    fn request(client: &mut UnixStream, reader: &mut BufReader<UnixStream>, req: Value) -> Value {
        writeln!(client, "{req}").expect("write request");
        client.flush().expect("flush");
        let mut line = String::new();
        reader.read_line(&mut line).expect("read response");
        serde_json::from_str(line.trim()).expect("response JSON")
    }

    #[test]
    fn mcp_handshake_lists_the_slack_tools() {
        let fake = FakeSlack::start();
        let (mut client, mut reader, handle) = spawn_server(&fake, vec!["webapp".to_owned()]);
        let init = request(
            &mut client,
            &mut reader,
            json!({
                "jsonrpc": "2.0", "id": 1, "method": "initialize",
                "params": {
                    "protocolVersion": "2024-11-05",
                    "capabilities": {},
                    "clientInfo": { "name": "test", "version": "0" },
                },
            }),
        );
        assert_eq!(init["result"]["protocolVersion"], json!("2024-11-05"));
        assert_eq!(init["result"]["capabilities"]["tools"], json!({}));
        assert_eq!(
            init["result"]["serverInfo"]["name"],
            json!("home-lab-monitor-slack")
        );
        // The initialized notification draws no response: the next
        // request's reply proves the loop skipped it.
        writeln!(
            client,
            "{}",
            r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#
        )
        .expect("write");
        client.flush().expect("flush");
        let list = request(
            &mut client,
            &mut reader,
            json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/list" }),
        );
        let names: Vec<&str> = list["result"]["tools"]
            .as_array()
            .expect("tools")
            .iter()
            .map(|t| t["name"].as_str().expect("name"))
            .collect();
        assert_eq!(names, ["read_goals", "post_status"]);
        drop(client);
        handle.join().expect("server thread");
    }

    #[test]
    fn slack_tool_reads_goals_and_posts_stamped_status() {
        let fake = FakeSlack::start();
        fake.state
            .listed
            .lock()
            .expect("listed")
            .push(("repo-webapp".to_owned(), "Crepo-webapp".to_owned()));
        fake.state.histories.lock().expect("hist").insert(
            "Crepo-webapp".to_owned(),
            vec![
                json!({ "ts": "2.2", "text": "goal two", "reply_count": 1 }),
                json!({ "ts": "1.1", "text": "goal one", "reply_count": 0 }),
            ],
        );
        let (mut client, mut reader, handle) = spawn_server(&fake, vec!["webapp".to_owned()]);

        // post_status: stamped with the repo prefix, top-level.
        let posted = request(
            &mut client,
            &mut reader,
            json!({
                "jsonrpc": "2.0", "id": 1, "method": "tools/call",
                "params": {
                    "name": "post_status",
                    "arguments": { "repo": "webapp", "text": "tests are green" },
                },
            }),
        );
        assert_eq!(posted["result"]["isError"], json!(false));
        let posts = calls_of(&fake.state, "chat.postMessage");
        assert_eq!(posts.len(), 1);
        assert_eq!(posts[0].params["channel"], json!("Crepo-webapp"));
        assert_eq!(posts[0].params["text"], json!("[webapp] tests are green"));
        assert!(posts[0].params.get("thread_ts").is_none());

        // Work a thread: thread_ts rides through, stamp unchanged.
        request(
            &mut client,
            &mut reader,
            json!({
                "jsonrpc": "2.0", "id": 2, "method": "tools/call",
                "params": {
                    "name": "post_status",
                    "arguments": { "repo": "webapp", "text": "on it", "thread_ts": "1.1" },
                },
            }),
        );
        let posts = calls_of(&fake.state, "chat.postMessage");
        assert_eq!(posts[1].params["thread_ts"], json!("1.1"));
        assert_eq!(posts[1].params["text"], json!("[webapp] on it"));

        // read_goals: the channel's top-level posts, newest first.
        let goals = request(
            &mut client,
            &mut reader,
            json!({
                "jsonrpc": "2.0", "id": 3, "method": "tools/call",
                "params": { "name": "read_goals", "arguments": { "repo": "webapp" } },
            }),
        );
        assert_eq!(goals["result"]["isError"], json!(false));
        let text = goals["result"]["content"][0]["text"]
            .as_str()
            .expect("text");
        assert!(
            text.contains("goal one") && text.contains("goal two"),
            "goals ride the result: {text}"
        );
        let history_calls = calls_of(&fake.state, "conversations.history");
        assert_eq!(history_calls[0].params["channel"], json!("Crepo-webapp"));

        // An undeclared repo is refused (closed set), not resolved.
        let refused = request(
            &mut client,
            &mut reader,
            json!({
                "jsonrpc": "2.0", "id": 4, "method": "tools/call",
                "params": {
                    "name": "post_status",
                    "arguments": { "repo": "ghost", "text": "x" },
                },
            }),
        );
        assert_eq!(refused["result"]["isError"], json!(true));

        drop(client);
        handle.join().expect("server thread");
    }

    #[test]
    fn a_vanished_client_ends_the_session() {
        let fake = FakeSlack::start();
        let (client, _reader, handle) = spawn_server(&fake, vec!["webapp".to_owned()]);
        drop(client);
        // The server must notice EOF and return, not hang.
        assert!(
            wait_until(Duration::from_secs(5), || { handle.is_finished() }),
            "serve() must end when the client hangs up"
        );
    }
}
