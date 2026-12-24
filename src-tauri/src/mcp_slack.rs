use std::collections::BTreeMap;
use std::io::{BufRead, Write};
use std::sync::Mutex;

use serde::Deserialize;
use serde_json::{Value, json};

use crate::bridge::lock;
use crate::config;
use crate::secrets::{NodeSecrets, Secret};
use crate::slack::{SlackClient, SlackConfig, SlackError, repo_channel, stamp_agent};

const PROTOCOL_VERSION: &str = "2024-11-05";
const GOALS_LIMIT: u64 = 50;

pub struct SlackTool {
    client: SlackClient,
    repos: Vec<String>,
    channels: Mutex<BTreeMap<String, String>>,
}

impl SlackTool {
    pub fn new(base_url: &str, token: Secret, repos: Vec<String>) -> Self {
        Self {
            client: SlackClient::new(base_url, token),
            repos,
            channels: Mutex::new(BTreeMap::new()),
        }
    }

    fn channel_id(&self, repo: &str) -> Result<String, SlackError> {
        let name = repo_channel(repo);
        if !self.repos.iter().any(|r| r == repo) {
            return Err(SlackError::UnknownChannel(name));
        }
        if let Some(id) = lock(&self.channels).get(&name).cloned() {
            return Ok(id);
        }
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

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ReadGoalsArgs {
    repo: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct PostStatusArgs {
    repo: String,
    text: String,
    #[serde(default)]
    thread_ts: Option<String>,
}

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

pub fn cmd_mcp_slack() -> Result<(), Box<dyn std::error::Error>> {
    let resolution = config::load(&config::Flags::default())?;
    for warning in &resolution.warnings {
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
        assert!(
            wait_until(Duration::from_secs(5), || { handle.is_finished() }),
            "serve() must end when the client hangs up"
        );
    }
}
