# Agent session observation & control surfaces (ticket #42)

**Question:** how does the Hub observe and drive AI agent sessions — omp-style orchestrators and
their subagents running client-side on a Node against the local Engine (Basalt) — so the user can
watch and answer from a phone (Slack preferred) while mobile/on untrusted networks, with the Node
staying a passive loopback monitor?

**Verdict, up front.** "Blocked waiting for a human answer" exists **only agent-side** — confirmed,
and worse than the ticket assumed: at Basalt v0.10.0 the Engine cannot even attribute a turn to a
session (the request ring carries no session id, `docs/future-work.md:31-32`, verified in source
`serve/monitor.py:139-152`), so engine-side inference bottoms out at _working vs quiet_ and quiet
cannot be read as blocked. Both target agents ship purpose-built control surfaces that carry the
full question text: **omp (oh-my-pi)** exposes an RPC mode (stdio JSON-lines: `prompt`/`steer`/
`abort`/`new_session` in; `extension_ui_request` out — the blocked-with-question frame — plus
`prompt_result`/`session_settled` for done), a hook/extension event API, on-disk session JSONL
(per-subagent files), and **Collab** (browser/terminal join links with full-control or view-only
access, mintable from another terminal via `omp collab list/link`). **Claude Code** exposes hooks
(including a `Notification` event with `permission_prompt`/`idle_prompt`/`agent_needs_input`/
`agent_completed` types, and **HTTP hook handlers that POST the event to a URL**), continuous
plaintext transcripts under `~/.claude/projects/`, `stream-json` headless output, and the Agent
SDK (`canUseTool`, `interrupt`). Recommended path: **agent-side surface as the detection crux,
Engine-side polling kept as the cheap liveness/activity signal only**; deliver it over the existing
Hub→Node SSH control plane (#38 precedent) — Tier 1 for Hub-owned sessions (RPC over SSH), Tier 2
for the user's interactive sessions (Collab links or a node-side reporter spool/push). Question
**content** is surfaceable (not just a flag) from every agent-side surface. Details and tradeoffs
below.

Method: every external claim fetched 2026-12-21 from primary sources — omp docs (omp.sh, Stencil
Labs) and source (github.com/can1357/oh-my-pi), Claude Code docs (code.claude.com), Codex source
(github.com/openai/codex), Basalt **source and docs at the pinned v0.10.0 install on this Node**
(`~/tools/basalt-v0.10.0-linux-x64`, the version `docs/local-llm.md` runs), plus live probes of
the local omp v19.8.6 binary. Claims that could not be verified are flagged UNKNOWN. Companion
docs: `engine-management-surfaces.md` (#37, SSH recipes), `control-plane-threat-model.md` (#38,
SSH control-plane security), `engine-metric-surfaces.md` (#28, monitor side),
`hub-precedents-transport.md` (#29, transport families).

---

## 0. Ticket-premise corrections & clarifications (verified 2026-12-21)

1. **"omp-style agents" are identifiable and documented: omp = oh-my-pi** (can1357/oh-my-pi,
   docs at [omp.sh/docs](https://omp.sh/docs), "a coding agent with the IDE wired in", Stencil
   Labs). Local install: v19.8.6. It is not a private tool — its RPC protocol, hooks, session
   format and Collab are all documented publicly, which is what makes the Hub integration plan
   below buildable.
2. **Basalt's session-id surface is real but narrower than it looks.** The Engine recognizes
   session headers and routes a conversation to a slot by them (verified, §1.1), and it tracks
   _live_ requests by session internally (`serve/live.py`) — but that tracker is exposed **only**
   through `POST /v1/answer_now`, not as a listing (§1.3). And the `/api/monitor` ring — the
   Hub's Turn source — records **no session id** (§1.2). So: turns are visible, sessions are not.
3. **"Blocked" cannot be inferred from Engine activity, full stop.** A session that stops sending
   turns is equally consistent with (a) the agent thinking/deciding its next step (no API call in
   flight), (b) blocked on a human answer, (c) finished, (d) crashed. The Engine sees only
   request arrival/completion. This is structural, not a Basalt gap to file: the blocked state is
   _inside the agent client_, and no Engine-side surface can mint it.
4. **The ring does carry turn _content_** — `input`/`output`/`reasoning`/`response` text per
   request, truncated at 128 KiB per field (`serve/monitor.py:16,23-24`) — unattributed to
   sessions and in-memory only. The monitor's `turn_row` today stores ids/timings/usage only, not
   text (`engine-metric-surfaces.md:106-112`). So content is _reachable_ engine-side but useless
   for session-state detection, and the Hub does not persist it today.

---

## 1. What the Engine (Basalt v0.10.0) actually exposes

All Basalt facts verified against the pinned install's source + docs
(`~/tools/basalt-v0.10.0-linux-x64`, tag-equivalent to v0.10.0 per `docs/local-llm.md`).

### 1.1 Session identity & slot affinity — VERIFIED

- Recognized headers, in source order (`serve/handler.py:168-169`):
  `x-opencode-session-id`, `x-opencode-session`, `x-llm-flow-id`, `x-claude-code-session-id`,
  `x-session-id`, `x-session-affinity`, `x-grok-conv-id`, `x-grok-session-id`; then config-added
  `session-headers` (comma-separated, `docs/configuration/index.md:101`); then the request body's
  `session_id` field (`serve/handler.py` `_session_id`; `docs/api.md` "Basalt's fields beyond
  OpenAI's"). The first set header wins.
  - Note: `docs/running.md:80-82` lists a slightly different order and omits the two
    `x-opencode-*` headers — the source is authoritative; docs lag.
- **Affinity**: a request naming its session goes to the slot holding that conversation's K/V;
  no session id → longest-shared-prefix then LRU (`docs/running.md:78-86`).
- **Subagents**: "A session may hold several slots: a client may send one session id for a session
  and its parallel subagents (Claude Code's `x-claude-code-session-id`, OpenCode's `X-Session-Id`
  and `x-session-affinity`, which name the parent session), and each conversation keeps the slot
  its K/V is in" (`docs/running.md:83-85`; same fact in `docs/local-llm.md:244-245`). So the
  Engine's session notion is _whatever id the client sends_ — parent-vs-subagent is a client
  convention, invisible to Basalt unless the client differentiates.
- `x-session-conversations: 1` pins one session to a single slot, serializing a conversation on a
  batched engine (`docs/api.md:25-26`; `serve/handler.py` `_pin_session`).
- **Does omp send these headers to a custom OpenAI-compatible provider like Basalt?** UNKNOWN.
  The v19.8.6 binary contains the machinery (strings: `x-session-id`, `x-opencode-session`,
  `X-Claude-Code-Session-Id`, `x-session-affinity`, `x-client-session-id`; functions
  `applySessionHeader`, `applyInferenceHeaders`, `setHeaderIfAbsent`), but when (or whether) they
  are applied for a user-configured `openai-completions` provider was not determinable from the
  binary. Verify with a capture or provider-side logging before relying on affinity with omp.

### 1.2 `/api/monitor` ring — VERIFIED (source)

`GET /api/monitor` → `gather()` (`serve/handler.py:448-456`, `serve/monitor.py:445-457`): latest
**100 requests per model**, in-memory until restart (`serve/monitor.py:15`). Per record
(`serve/monitor.py:139-152`): `id`, `path`, `model`, `started_at`, `finished_at`, `state`
(`queued`→`generating`→`completed`/`error`), `stream`, `response_format`, **`input`** (the request
body pretty-printed, truncated), **`output`**, **`reasoning`**, **`response`** (each 128 KiB cap,
`serve/monitor.py:16,23-24`), `tools` (≤128 offered), `tool_calls` (≤64), `error`, `http_status`,
`usage`, `timings`, `wallclock_s`, `first_token_s`. **No session field** — confirms
`docs/future-work.md:31-32` ("`/api/monitor` records carry no session id. If Basalt adds one,
group turns by conversation") and `engine-metric-surfaces.md:122-123`.

### 1.3 Live-request tracking & `/v1/answer_now` — VERIFIED (source)

`serve/live.py` keeps every running request as `LiveRequest{id, session, client_id, state}` with
states `queued`/`prompt`/`thinking`/`answering`/`finished` (`serve/live.py:9-22`), registered per
request with its session id (`serve/handler.py` `_open_live`). The **only** HTTP exposure is
`POST /v1/answer_now` (`serve/handler.py:729-734`): target a request by id (Basalt's or the
client's `x-client-request-id`) **or by session header** ("the session's newest",
`serve/live.py:_find`), and Basalt asks the running request "to end its thinking and answer"
(`serve/live.py:83-96`). Refusals: 404 `unknown_session`/`unknown_request`, 409 `not_thinking`
(with the request's state in the error body). There is **no GET listing of live sessions** — the
state machine exists in-process but is not a read surface.

What this buys the Hub: a _session-addressable engine control_ — "stop overthinking, answer now"
for a named session — and nothing more. It is not human-answer delivery (the agent client never
sees it; it steers sampling inside one in-flight request), and it cannot observe blocked state.

### 1.4 Engine-side inference: what the Hub can conclude today

From the four polled endpoints (`engine-metric-surfaces.md:49-67`): `/v1/status`
(`activity.in_flight`, `concurrency.running`), `/slots` (per-slot `state`
`prefill`/`decoding`/`reading`/`generating`, `tok_s`, `ctx_used`; no session id at the Python
layer — `serve/handler.py:557-559` → `serve/router_status.py:27-31` → engine `slot_view` with an
`owner` thread id, `serve/service_status.py:80-120`), the `/api/monitor` ring, and Prometheus
metrics. Detectable: **working** (in_flight > 0, slot decoding) vs **quiet**. Not detectable:
which session, whether quiet means blocked/done/crashed, subagent structure, or question content
(beyond the unattributed ring text of §1.2/§0.4).

**Conclusion: the Engine is a liveness + throughput oracle, never a session-state oracle.** Any
detection design that starts from Basalt dies at §0.3.

---

## 2. What omp exposes (observation)

### 2.1 RPC mode — the full session-state surface — VERIFIED (docs + local binary)

`omp --mode rpc` (optionally `--no-session`, `--no-ui`) runs a long-lived headless process
speaking **one JSON object per line** over stdio
([omp.sh/docs/rpc](https://omp.sh/docs/rpc)):

- **Done**: `prompt_result` per prompt — `status: completed|aborted|error`, plus `sessionSettled`;
  a separate `session_settled` frame fires "when nothing can wake the session again" (background
  jobs/subagents included). `agent_end.isTerminal` marks run ends.
- **Working**: `agent_start`/`agent_end`, `turn_start`/`turn_end`, `message_update` (streamed
  `text_delta`/`thinking_delta`/tool-call steps), `tool_execution_start/update/end` (which tool,
  progress, result), `auto_retry_start`, `auto_compaction_start`, `queue_update`, `notice`.
- **Blocked-needs-input — the key frame**: `extension_ui_request` — omp **waits** on it
  ("Keep reading stdout while your own commands are pending, or a turn can stall on a question you
  never saw"). Tool approvals arrive as `method: "select"` (options = approval choices); the
  agent's own questions via its `ask` tool arrive as `form` (rpc-ui mode) or `ask` requests
  (after `set_ask_dialog`), carrying `title`, the question fields, and an optional `timeout` —
  on timeout omp answers with a default and sends `cancel`. The host replies
  `extension_ui_response` with the same `id`. "An unanswered `form` blocks the turn."
  **This frame carries the actual question text** — see §5.
- **State reads**: `get_state` (model, thinking level, session file, queue, context usage),
  `get_messages_page` (paged transcript), `get_subagents`, `get_session_stats`, `get_tree`.
- **Subagent observation**: off by default; `set_subagent_subscription` `progress` adds
  `subagent_lifecycle` + `subagent_progress` frames, `events` additionally forwards each
  subagent's own events as `subagent_event`.
- Transport limits: 1 MiB frames (protocol v1), v2 chunking to 64 MiB; **one process per
  session**. Client libraries exist for TypeScript (`RpcClient` in `@oh-my-pi/pi-coding-agent`),
  Python (`omp-rpc`), **Rust (`sdk/rust/omp-rpc` crate)** and Go — the Rust crate matters because
  the Hub core is Rust. Whole protocol is schema'd: `rpc-wire.schema.json` in the repo.

### 2.2 Hooks / extensions — VERIFIED (source, `main` branch)

`--hook`/`--extension` load TS/JS files; `pi.on(event, handler)` subscribes
([omp.sh/docs/extension-authoring](https://omp.sh/docs/extension-authoring); event union in
`packages/coding-agent/src/extensibility/hooks/types.ts`, fetched from `main` — the pinned 19.8.6
may differ slightly, flagged). Events (types.ts:383-415): `session_start`, `session_switch`,
`session_clear`, `session_branch`, `session_before_compact`/`session.compacting`/`session_compact`,
`session_shutdown`, `session_before_tree`/`session_tree`, `context` (mutate messages),
`before_agent_start` (**carries the user's prompt text**), `agent_start`/`agent_end`,
`turn_start`/`turn_end`, `auto_compaction_*`, `auto_retry_*`, `ttsr_triggered`, `todo_reminder`,
`tool_call` (**can block the call**; carries tool name + input), `tool_result`. HookAPI also gives
`sendMessage` (optionally `triggerTurn`, delivered as `steer`/`followUp`), `appendEntry` (persist
hook state in the session file), `registerCommand`, `exec`, and UI methods (`select`/`confirm`/
`input`/`notify`/`setStatus`).

Notable gaps vs Claude Code: **no HTTP hook handler type** (a reporter extension must push itself
via `exec`/fetch — extension-side fetch availability not verified), and **no explicit
"agent asked the user" event** in the hook union — the `ask` tool presumably surfaces through
`tool_call` _[INFERENCE — unverified]_, while RPC hosts see it directly as `extension_ui_request`
(§2.1).

### 2.3 On-disk session store — VERIFIED (local inspection)

`~/.omp/agent/sessions/<encoded-cwd>/<timestamp>_<session-uuid>.jsonl` — the full transcript as
typed events (`session`, `message`, `custom`, `model_usage`, `compaction`, `title`, …; observed
live in this repo's session dir), with **subagent transcripts as sibling files named by agent id**
(`<AgentName>.jsonl` inside the session's directory — observed: one file per subagent of the
current session). Format documented at
[omp.sh/docs/session-format](https://omp.sh/docs/session-format). A Hub reading these over SSH
sees complete conversation content — including any question the agent asked — but the store is a
transcript, not a state machine: whether a _pending_ approval/question is visible before it is
answered is UNKNOWN (unverified; likely not, since the turn is blocked mid-loop).

### 2.4 Collab — remote join with control — VERIFIED (docs + local CLI)

`/collab` in an interactive session hosts it; guests join from another terminal (`omp join
"<link>"`) or **any web browser** (`my.omp.sh/#<link>`, no omp install needed)
([omp.sh/docs/collab](https://omp.sh/docs/collab)):

- **Full-control link**: guests "Read the whole session, send prompts, interrupt the agent with
  Esc, **answer questions the agent asks**, and steer, kill, or revive your subagents in the Agent
  Hub." View-only link (`/collab view`): read everything live including subagent transcripts, no
  action.
- **Minting from another terminal** (the Hub-side hook): `omp collab list` (instance ID, PID,
  directory, model — no links) and `omp collab link <instanceId|pid> [--view]`, both `--json`
  (probed live: `omp collab list --json` → `{"version":1,"hosts":[]}`; help text matches docs).
  `collab.autoStart: off|view|control` hosts every interactive session automatically.
- **Transport & trust**: relay `wss://my.omp.sh` by default, configurable (`collab.relayUrl`,
  `/collab <relay>`); session data "encrypted on your machine before it is sent. The relay passes
  messages between you and your guests but cannot read them. **The key is part of the link, so the
  link is the only thing protecting the session**" — treat the link as a password. Guests receive
  the earlier conversation on join. Whether the relay server itself is self-hostable: UNKNOWN
  (the URL is configurable; no relay software found in docs/repo).
- Related one-way surfaces: `omp stream` (broadcast terminal to `live.omp.sh/<username>` with
  chat, viewers cannot type; Stencil account required), `/record` + `omp play`/`omp clip`
  (recordings), `/share` (snapshot link).

### 2.5 Headless & guards — VERIFIED (docs + local help)

`omp -p` (text out) / `--mode json` (session header + every event as JSONL) for one-shot runs
([omp.sh/docs/headless](https://omp.sh/docs/headless)); `--mode rpc` for held sessions. Launch
guards relevant to unattended Hub-driven runs: `--max-time`, `--max-cost` (stops sending requests
at spend; print mode exits 3), `--warn-cost`, `--auto-approve`, `--approval-mode
always-ask|always-ask-cached|write|yolo`, `--wait-async` (wait for background jobs before exit),
`omp ps` — daemon-supervised background processes with state/lease/uptime
(probed live). `omp session` transfers/imports/checks ownership of saved sessions;
`--from-claude` imports Claude Code sessions.

---

## 3. What Claude Code exposes (observation & control)

Primary source: [code.claude.com/docs](https://code.claude.com/docs/en/hooks) (hooks reference,
fetched 2026-12-21) and the Agent SDK docs.

### 3.1 Hooks — the blocked-state signal, with a push channel — VERIFIED (docs)

Hook handlers are user-defined **shell commands, HTTP endpoints, MCP tool calls, LLM prompts, or
subagents** firing at lifecycle points. The events that matter here:

| Event                                                                                                                      | Fires when                                                                                                                                                            | Use for                                    |
| -------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------ |
| `Notification` / `permission_prompt`                                                                                       | Claude needs a tool/network approval and the prompt "has waited about six seconds" (terminal: each keystroke defers; SDK `canUseTool` sessions: fires ~6 s undelayed) | **blocked-needs-input**, immediate-ish     |
| `Notification` / `idle_prompt`                                                                                             | "Claude finished responding about 60 seconds ago and you haven't typed since" and no background agent is running                                                      | **blocked-or-done heuristic** (60 s quiet) |
| `Notification` / `agent_needs_input`                                                                                       | "A background session starts waiting on your input while agent view is open" (also teammate setup questions)                                                          | background-session blocked                 |
| `Notification` / `agent_completed`                                                                                         | "A background session finishes or fails" (while agent view open)                                                                                                      | background-session done                    |
| `PermissionRequest`                                                                                                        | "the moment Claude asks for permission to use a tool" (no 6 s wait)                                                                                                   | blocked, immediate                         |
| `Stop` / `StopFailure` / `Interrupt`                                                                                       | Claude finishes responding / API-error turn end / interrupt                                                                                                           | done                                       |
| `SubagentStart` / `SubagentStop`                                                                                           | subagent spawned / finished; input carries `agent_id`, `agent_type`; hooks run inside subagents too                                                                   | subagent tracking                          |
| `SessionStart` / `SessionEnd`, `UserPromptSubmit`, `PreToolUse` (can block), `TeammateIdle`, `TaskCreated`/`TaskCompleted` | lifecycle                                                                                                                                                             | session bookkeeping                        |

**HTTP hooks** (`type: "http"`) "send the event's JSON input as an HTTP POST request to a URL. The
endpoint communicates results back through the response body using the same JSON output format as
command hooks" — with `headers` (e.g. `Authorization: Bearer $MY_TOKEN` via `allowedEnvVars`).
Observational events (`Notification`, `SessionEnd`) don't wait for the server. **This is a
built-in push reporter**: a Node running Claude Code can POST every blocked/done signal to a Hub
listener with no Node-side code beyond settings JSON.

### 3.2 Transcripts, resume, headless — VERIFIED (docs)

- Sessions "are saved continuously to local transcript files":
  `~/.claude/projects/<project>/<session-id>.jsonl`, **plaintext**, retained 30 days by default
  (`cleanupPeriodDays`) ([data-usage](https://code.claude.com/docs/en/data-usage),
  [sessions](https://code.claude.com/docs/en/sessions)). `CLAUDE_CODE_SESSION_ID` is set in every
  Bash tool call; `--continue`/`--resume <id>` reopen.
- Headless: `claude -p --output-format json|stream-json [--verbose --include-partial-messages]`;
  subagent messages appear in the stream tagged by `parent_tool_use_id` (main-conversation
  messages carry `null`; nesting tree rebuildable), `--forward-subagent-text` adds their text/
  thinking ([headless](https://code.claude.com/docs/en/headless)). Exit 0 success, 143 on SIGTERM
  (send SIGINT or SDK `interrupt()` to end the turn cleanly).
- **Agent SDK**: `canUseTool` callback "fires whenever Claude needs user input, receiving the tool
  name and input as arguments" ([handle-approvals](https://code.claude.com/docs/en/agent-sdk/handle-approvals));
  streaming-input mode sends follow-ups and `interrupt()` to a running session; the SDK wraps the
  CLI over a local pipe with a bidirectional **control protocol** (Python/TS packages; a Rust
  crate exists — docs.rs `claude-agent-sdk`).
- **OpenTelemetry**: Claude Code exports OTel metrics/spans (token usage, sessions, code edits,
  tool calls, cost) to an OTLP endpoint ([monitoring-usage](https://code.claude.com/docs/en/monitoring-usage))
  — a usage-metrics channel, not a blocked-state channel.
- Cloud/web sessions exist ("Claude Code on the web", agent view, background sessions) — vendor-hosted,
  outside this lab's loopback posture; noted for completeness only.

### 3.3 Codex (secondary engine, for pattern completeness) — VERIFIED (source)

Codex CLI has an external **`notify`** program: "Codex will spawn this program after each completed
_turn_" with a JSON argument appended — e.g. `notify-send Codex
'{"type":"agent-turn-complete","turn-id":"12345"}'` (`codex-rs/core/src/config/mod.rs:892-905`,
`main`). Turn-complete only in the documented payload; approval-wait notification exists in TUI
settings but the programmatic surface is thinner than Claude Code's hooks.

---

## 4. Control: delivering answers, starting, stopping

### 4.1 omp — VERIFIED (RPC docs command tables)

Over the RPC stdio channel (or a Collab guest link, §2.4):

| Want                                       | omp command                                                                                                                                             |
| ------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Answer a blocked question / approve a tool | `extension_ui_response` to the pending `extension_ui_request` id (`value`/`confirmed`/`data`/`answers`; `"cancelled": true` dismisses)                  |
| Inject guidance mid-run                    | `steer` (delivered "at its next safe point") or `follow_up` (queued for when the agent would stop); `prompt` with `streamingBehavior`                   |
| Stop                                       | `abort` (running turn → `status: "aborted"`), `abort_and_prompt`, `abort_bash`, `cancel_subagent`, close stdin (clean shutdown: saves session, exits 0) |
| Start new                                  | `new_session`, `open_session` (sessionDir, continue newest), `switch_session` (sessionPath), or launch flags `--session-id`/`--resume`/`--restore`      |
| Steer a subagent                           | `steer_subagent` (subagentId + message), `cancel_subagent`                                                                                              |
| Goals                                      | `goal` op `get                                                                                                                                          | create | resume | pause | drop` |
| Model/thinking                             | `set_model`, `set_thinking_level`, `cycle_model`                                                                                                        |
| Shell without the model                    | `bash` command                                                                                                                                          |

Collab guests get the phone-native subset: prompt, Esc-interrupt, answer questions, subagent
steer/kill/revive — no model changes, no compaction, no shell (§2.4).

### 4.2 Claude Code — VERIFIED (docs)

- **Answer a blocked session**: Agent SDK `canUseTool` resolves the pending permission with full
  tool input context; streaming-input mode sends follow-up messages; `interrupt()` ends a response.
  Hooks can _decide_ (`PreToolUse` deny/allow) but hooks are not the answer channel — the SDK/
  control protocol is.
- **Start/stop**: `claude -p`/`--resume <id>` per task; SIGINT (or SDK interrupt) then SIGTERM
  (143) to stop; `SessionEnd` hooks fire on termination.
- Remote-answer UX precedents: the Slack bridges in §6 do exactly this (Slack message → SDK/CLI
  session).

### 4.3 Basalt's one session-addressable control — VERIFIED (source)

`POST /v1/answer_now` (§1.3): "end its thinking and answer" for a request named by id or session
header. Engine-level steering of an in-flight request — the agent client never sees it. Useful as
a Hub-side "this session is rambling, force the answer" verb; **not** a human-answer channel.

---

## 5. Question content: flag only, or the actual question?

**The actual question + context is surfaceable from every agent-side path** — the user can answer
from the phone with real content, not a bare "needs input" flag:

| Surface                    | What the Hub/user sees                                                                                                                                      | Source                                          |
| -------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------- |
| omp RPC                    | `extension_ui_request`: `title`, `message`/question text, `options` (approvals), whole `html` form (`ask` tool), `timeout`                                  | §2.1; omp.sh/docs/rpc "Dialog fields by method" |
| omp Collab                 | Guests "answer questions the agent asks" in the joined transcript; full conversation visible on join                                                        | §2.4                                            |
| omp session JSONL          | Entire transcript incl. asked questions (post-hoc; pending-state visibility UNKNOWN)                                                                        | §2.3                                            |
| Claude Code hooks          | `Notification` input carries `message` (notification text) + `title` + `notification_type`; `PermissionRequest`/`PreToolUse` carry `tool_input`             | §3.1; hooks reference "Notification input"      |
| Claude Code transcripts    | `~/.claude/projects/**/*.jsonl`, plaintext, full history                                                                                                    | §3.2                                            |
| Basalt ring (unattributed) | Turn `input`/`output` text (128 KiB caps) — the model's last reply may _contain_ the question, but no session grouping, no persistence by the monitor today | §1.2                                            |

Caveat for the phone path: question text is **conversation content** — it inherits the #38 threat
model's C6/C7 concerns (untrusted output rendered in Hub UI; traffic metadata on untrusted
networks). The overlay/transport decision (#31) and the Hub-UI auth gate apply verbatim; nothing
here changes them.

---

## 6. Precedents: remote monitoring/control of agent sessions

- **ChatGPT in Slack (official, OpenAI)** — "Mention `@ChatGPT` in a Slack channel to start a
  request… delegate repository work to Codex Cloud"
  ([developers.openai.com/codex/integrations/slack](https://developers.openai.com/codex/integrations/slack)).
  Vendor-blessed ChatOps shape; cloud-delegation oriented, not local-session. The Codex Slack
  plugin is outbound-only today; inbound "wake a thread from a DM" is an open request
  ([openai/codex#20475](https://github.com/openai/codex/issues/20475)).
- **SlackAgentBridge** ([github.com/SergioTCG/SlackAgentBridge](https://github.com/SergioTCG/SlackAgentBridge))
  — "Control local Claude Code and Codex CLI sessions from Slack with private channels and
  resumable terminals." The closest open-source analogue to this ticket's ask: Slack ↔ local
  session bridge.
- **codex-slack** ([github.com/panzhang83/codex-slack](https://github.com/panzhang83/codex-slack))
  — Slack Socket Mode → local server → `codex-app-server-sdk`; watches session threads and posts
  changes back to Slack. Same shape, Codex-specific.
- **anotifier** ([anotifier.io/slack](https://anotifier.io/slack)) — hosted notifier: Slack posts
  "the moment Claude Code, Codex, Cursor, or Gemini CLI finishes a task or stops to ask for…"
  input. Notification-only (no control), third-party hosted.
- **agent-notify** ([github.com/hellolib/agent-notify](https://github.com/hellolib/agent-notify)) —
  self-hosted config tool hooking "the lifecycle events of AI coding agents (Claude Code, Codex,
  OpenCode, … **OMP/oh-my-pi**, …)" and pushing to phone/desktop (Feishu, WeCom, DingTalk, system
  notifications). Evidence the hook→phone-push pattern is agent-agnostic and already spans omp.
- **omp's own session tooling** — Collab (browser/terminal join, control links, Agent Hub for
  subagents), `omp stream` (live broadcast), `/record`+`omp play`/`omp clip`, `/share`, `omp ps`
  (§2.4-2.5). The Agent Hub (subagent steering UI) is what collab guests drive.
- **Transport families** (repo's own precedent survey, `hub-precedents-transport.md`): every
  mature hub splits into agent-push (Beszel WS, Netdata child streaming, Komodo Periphery),
  hub-pull-over-SSH (Beszel SSH mode, Glances), and mesh addressing underneath. A node-side agent
  reporter is family 1/2; Hub-driven RPC-over-SSH is family 2 with a command channel instead of a
  metrics endpoint.

---

## 7. Node posture options & ADR implications

Standing constraints: ADR-0001 (frozen served dashboard), ADR-0002 (Hub pulls each Node's frozen
`/api/*`; "Node **push** is not assumed"; API frozen-and-additive), ADR-0003 (loopback-only
default posture), #38 (SSH control plane: dedicated non-root user, `restrict` + forced-command
dispatcher, **user data via stdin never shell-interpolated**; "The Node agent stays a passive
monitor"), #29 (transport families).

| Option                                 | How                                                                                                                                                                  | Node stays passive?                                                                                                     | Blocked detection?                                                                                                                                                       | Question content?                          | Control?                                          | ADR/threat notes                                                                                                                                                                                                                                                                                                          |
| -------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ------------------------------------------ | ------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **A. Hub-owned RPC over SSH**          | Hub spawns `ssh <node> -- omp --mode rpc …` (or `claude -p --output-format stream-json`), speaks the protocol on the SSH stdio channel                               | Yes — sshd only; no Node-side addition                                                                                  | **Full** (RPC frames / hook-free stream events)                                                                                                                          | **Yes** (ui_request text; stream messages) | **Full** (§4.1-4.2)                               | Fits #38 exactly: RPC frames are stdin JSON data, structurally injection-proof; Rust client crates exist (`sdk/rust/omp-rpc`; `claude-agent-sdk`). Limits: Hub must _own_ the session (launch it); cannot attach to the user's interactive TUI session; one process per session                                           |
| **B. Collab links via SSH minting**    | `collab.autoStart` on the Node; Hub runs `omp collab list --json` / `omp collab link <pid>` over SSH, hands the link to the phone (browser at my.omp.sh)             | Yes (listen-wise) — but session content **egresses to a vendor relay** (E2E vs relay; link = secret)                    | Via the joined room (guest sees state live)                                                                                                                              | Yes                                        | Yes (guest control subset, §4.1)                  | New egress path outside the overlay — an ADR-0003-adjacent _content-egress_ decision, not an exposure one; relay self-hosting UNKNOWN; link hygiene = password hygiene                                                                                                                                                    |
| **C. Node-side reporter (spool-pull)** | A hook/extension (omp) or command hook (Claude Code) writes state events to a spool file; Hub pulls it over the existing SSH channel (or reads transcripts directly) | Yes — reporter lives in the _agent's_ config/process, not in home-lab-monitor; monitor app + frozen dashboard untouched | **Yes** if the reporter emits blocked/done events (Claude Code hooks make this trivial; omp hooks cover agent_end/tool_call but lack an explicit asked-user event, §2.2) | Partial (hook payloads + transcript files) | No (observation only; control still needs A or B) | Pure pull = ADR-0002-compatible; new SSH dispatcher verbs (`agent-state`, path-validated); transcripts are plaintext on the Node — SSH read access implies content access (#38 C1 radius grows)                                                                                                                           |
| **D. Node-side reporter (HTTP push)**  | Claude Code `type: "http"` hooks POST events to a Hub listener (token auth)                                                                                          | Mostly — Node dials _out_ to the Hub (Beszel-family-1 precedent); monitor app still untouched                           | **Yes, immediate** (permission_prompt ~6 s, agent_needs_input, Stop)                                                                                                     | Yes (`message` in hook payload)            | No                                                | **Departs from ADR-0002's "Node push is not assumed"** — a new additive Hub channel; needs the Hub to be reachable (overlay/#31) + token auth (#38 C3: an unauthenticated listener on an untrusted network is the whole control plane open); omp has no HTTP hook type, so omp needs C or an extension that pushes itself |
| **E. Pure Engine-side inference**      | Poll Basalt as today; heuristics on in_flight/ring silence                                                                                                           | Yes                                                                                                                     | **No** — working vs quiet only; quiet ≠ blocked (§0.3, §1.4)                                                                                                             | Ring text only, unattributed (§1.2)        | `/v1/answer_now` only (§4.3)                      | Zero additions; insufficient alone for this ticket; keep as the liveness/throughput layer underneath whatever else is chosen                                                                                                                                                                                              |

**ADR-0001** is untouched by all options: the agent UI is a **new Hub surface**, not the Node's
served dashboard — the same exemption the management UI already took
(`control-plane-threat-model.md:45-46`: "The management UI is a new Hub surface, not bound by
ADR-0001"). **ADR-0002**: options A/C/E preserve pull-only; D is the one that forces an
additive-channel decision (record it, don't silently merge push into the telemetry path).
**ADR-0003**: all options keep the Node's _listeners_ loopback; B adds vendor-relay egress and D
adds Node→Hub egress — both are outbound, both ride the #31 overlay decision.

---

## 8. Recommended path

**Detection crux: the agent's own control surface. Engine: liveness + metrics only.**

1. **Now (Tier 1 — Hub-owned sessions): RPC-over-SSH (option A).** When the Hub starts a session
   (the natural shape for "steer my agents from my phone" — the Hub is the orchestrator's owner),
   speak omp RPC over the SSH stdio channel: `extension_ui_request` gives working/blocked/done
   _and_ the question text; `steer`/`abort`/`extension_ui_response`/`new_session` give control;
   `set_subagent_subscription: "events"` gives subagent tracking; `session_settled` is the done
   barrier. Use the Rust client crate (`sdk/rust/omp-rpc`) or the wire schema directly — no new
   Node-side component, data-via-stdin matches #38's injection-proof pattern, and the dedicated
   SSH user/dispatcher gets two new verbs (`agent-run`, `agent-state`). Claude Code equivalents:
   `stream-json` + SDK control over the same channel.
   Tradeoff: the user's _own_ interactive TUI sessions are out of reach — that's Tier 2.
2. **Interactive sessions (Tier 2), preferred order:**
   - **C (spool-pull reporter)** for detection-first: Claude Code command hooks (or an omp
     extension) append state events to a spool file; the Hub pulls it with the existing SSH
     channel. Cheapest, most posture-compatible, no new listener. Control then rides back as
     dispatcher verbs that re-enter the session (Claude: `--resume` + stream-json; omp: RPC can't
     attach, so control of interactive sessions means… B).
   - **B (Collab)** when phone-native UX matters most: `collab.autoStart: control`, Hub mints
     `omp collab link --json` over SSH, phone opens the browser link — full control incl.
     answering questions and the subagent Agent Hub, zero Hub-side protocol code. Cost: vendor
     relay egress + link-as-password hygiene; decide it as an explicit egress/privacy tradeoff
     (#31-adjacent), and check relay self-hosting before committing.
   - **D (HTTP push)** only if immediate push latency outweighs the new-listener cost; it is the
     one option that amends ADR-0002's pull assumption.
3. **Keep Basalt polling as-is** for Engine liveness/throughput (option E underneath everything):
   `/v1/status` in_flight + slot states answer "is the Node's engine working"; consider persisting
   ring text only if a feature ever needs turn content (today's `turn_row` drops it). Do **not**
   build blocked-detection on engine silence, and do not expect `/api/monitor` to gain session ids
   soon — the upstream fix would be a Basalt feature request (ring records carrying the request's
   session id), which `docs/future-work.md:31-32` already anticipates.
4. **Slack delivery** (ChatServiceControl's lane, noted for wiring): the established shape is
   agent-hook/event → Hub → Slack (webhook for alerts; bot with Socket Mode/Events API for
   inbound answers — the SlackAgentBridge/codex-slack pattern). The Hub's Slack egress inherits
   #38's C6 (render untrusted agent text as Slack markdown, escaped) and C7 (metadata) concerns;
   question content in Slack is conversation content leaving the overlay — flag it in the ticket
   that decides the Slack surface.

**Subagent tracking, answered concretely**: omp — per-subagent transcript files on disk (§2.3) +
opt-in RPC `subagent_lifecycle`/`subagent_progress`/`subagent_event` frames + `get_subagents`/
`steer_subagent`/`cancel_subagent` (§2.1). Claude Code — `SubagentStart`/`SubagentStop` hooks with
`agent_id`/`agent_type`, stream messages tagged `parent_tool_use_id` (§3.1-3.2). Basalt — slot
affinity follows whichever session id the client sends; shared parent id = subagents ride the
parent's slot group, distinct ids = their own conversations (§1.1). The Engine can count
conversations/slots; only the agent client knows the parent-child tree.

---

## 9. Open items (UNKNOWN / verify before building)

1. **omp session headers on custom providers** — machinery present in the v19.8.6 binary, behavior
   for `openai-completions` providers unverified (§1.1). Matters for slot affinity + any future
   ring session-attribution.
2. **Collab relay self-hosting** — `collab.relayUrl` is configurable but no relay server software
   surfaced in docs/repo (§2.4). If unhostable, option B's egress is permanent vendor dependency.
3. **Pending-question visibility in omp's JSONL** — whether a blocked `ask`/approval is written
   before it is answered (§2.3). Determines whether spool-pull can detect blocked from files alone
   without a reporter hook.
4. **omp `ask` tool through hooks** — presumed to surface as `tool_call` in TUI mode; unverified
   (§2.2).
5. **Hooks types.ts is `main`, not 19.8.6** — the event union may differ slightly at the pinned
   version (§2.2).
6. **Claude Code version floor** — several Notification types carry minimum versions
   (`agent_needs_input` teammate case v2.1.248+, quota types v2.1.234+); pin against the version
   the Nodes actually run.

---

## Sources

- omp: [omp.sh/docs/rpc](https://omp.sh/docs/rpc), [omp.sh/docs/collab](https://omp.sh/docs/collab),
  [omp.sh/docs/headless](https://omp.sh/docs/headless),
  [omp.sh/docs/extension-authoring](https://omp.sh/docs/extension-authoring); source
  [can1357/oh-my-pi](https://github.com/can1357/oh-my-pi) `packages/coding-agent/src/extensibility/hooks/types.ts`
  (main, fetched 2026-12-21); local binary v19.8.6 (`omp --help`, `omp collab list --json`,
  `omp ps`, session-dir inspection, embedded-bundle strings).
- Claude Code: [hooks reference](https://code.claude.com/docs/en/hooks),
  [headless](https://code.claude.com/docs/en/headless),
  [handle-approvals](https://code.claude.com/docs/en/agent-sdk/handle-approvals),
  [data-usage](https://code.claude.com/docs/en/data-usage),
  [sessions](https://code.claude.com/docs/en/sessions),
  [monitoring-usage](https://code.claude.com/docs/en/monitoring-usage) (all fetched 2026-12-21).
- Codex: [openai/codex](https://github.com/openai/codex) `codex-rs/core/src/config/mod.rs`
  (main); [ChatGPT in Slack](https://developers.openai.com/codex/integrations/slack);
  [openai/codex#20475](https://github.com/openai/codex/issues/20475).
- Basalt v0.10.0 (local install `~/tools/basalt-v0.10.0-linux-x64`): `serve/handler.py`
  (SESSION_HEADERS :168-169, `_session_id`, `_pin_session`, `/api/monitor` :448-456, `/slots`
  :557-559, `/v1/answer_now` :729-734), `serve/live.py` (LiveRequest, answer_now),
  `serve/monitor.py` (record fields :139-152, limits :15-24, gather :445-457),
  `serve/service_status.py:80-120`, `serve/router_status.py:27-31`, `docs/api.md`,
  `docs/running.md` (session affinity :78-86), `docs/configuration/index.md:101`.
- Precedents: [SlackAgentBridge](https://github.com/SergioTCG/SlackAgentBridge),
  [codex-slack](https://github.com/panzhang83/codex-slack),
  [anotifier](https://anotifier.io/slack), [agent-notify](https://github.com/hellolib/agent-notify).
- Repo: `GLOSSARY.md` · `docs/local-llm.md:229-267` (slots/sessions) · `docs/future-work.md:31-32`
  · `docs/research/engine-metric-surfaces.md:49-126` · `docs/research/engine-management-surfaces.md`
  · `docs/research/control-plane-threat-model.md:9-27,45-46,157-207` ·
  `docs/research/hub-precedents-transport.md` · `docs/adr/0001…0003`.

map issue #27 notes · tickets #28, #29, #37, #38, #42
