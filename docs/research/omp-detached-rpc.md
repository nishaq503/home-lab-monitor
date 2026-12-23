# Live-probe: omp detached RPC driveability (ticket #52)

**Question:** can a Node-side bridge own and drive a detached `omp --mode rpc` session
end-to-end — the feasibility crux of the Node-direct architecture (fork C, #44)?

**Verdict, up front: YES — the C bridge model holds, with one design constraint.** A Node
driver spawned `omp --mode rpc` (v19.8.6, local binary `~/.local/bin/omp`) over plain stdio
pipes and drove the full lifecycle: `ready` → `prompt` → streaming frames → blocked
`extension_ui_request` (approval `select` **and** ask-tool `form`, question text included) →
`extension_ui_response` → `prompt_result`/`session_settled`, plus mid-turn `abort`/`steer`,
subagent frames, and clean shutdown. The constraint: **the omp process is strictly
pipe-owned by its spawner** — when the owning process dies, stdin hits EOF and omp shuts
down within ~0.5 s. It does _not_ outlive the bridge. What survives is the **session**:
omp flushes the transcript on the way out, and a fresh process reopens it losslessly with
`--resume <id|path>`. A blocked question is **not re-asked and not defaulted** — the
interrupted tool call is resumed as "outcome unknown" and the session sits idle until the
bridge prompts again. So the bridge contract is: _own the process while alive; on restart,
respawn + `--resume`; treat `prompt_result`/`session_settled` as the sync barriers; re-issue
anything that was pending at crash time._

Method: live probes 2026-12-21 (local; session timestamps UTC 2026-12-22) against the
installed binary, driven by a throwaway Node driver (`child_process.spawn`, stdio pipes,
JSON-lines both ways; every frame logged). Engine: Basalt `basalt/qwen4`
(`openai-completions`, `auth: none`, localhost) — all model calls local, ~1–3 s/turn.
Six prompts total, all tiny. Frame shapes cross-checked against omp.sh/docs/rpc (fetched
2026-12-21). Every finding below is labeled **VERIFIED** (probe evidence quoted),
**INFERENCE**, or **UNKNOWN**. Companion doc: `agent-session-surfaces.md` (#42).

---

## 1. Detached residency

**VERIFIED — omp runs headless under a Node driver with no TTY**, and **VERIFIED — owner
death kills the process but not the session**:

- Spawn: `omp --mode rpc --session-dir <dir> --cwd <workdir>` from Node; first stdout frame:
  `{"type":"ready","protocolVersion":1,"supportedProtocolVersions":[1,2],"maxFrameBytes":1048576,"maxReassembledFrameBytes":67108864,"supportsBashExcludeFromContext":true}`.
- Owner death test: driver `SIGKILL`s itself while omp is alive (once mid-turn, once
  blocked on an approval). A detached observer recorded omp exiting **<0.5 s** after the
  owner died (stdin EOF → shutdown; matches the documented "close stdin → finish accepted
  commands, reject pending questions, save session, exit 0"). Every scenario ended
  `exit code=0`.
- Session persistence at death: the blocked-run transcript was on disk mid-block (47,583 B)
  and grew on the shutdown flush (48,023 B after death). One caveat: a run killed **before
  its first session entry was written** left no file at all — the session id announced by
  `get_state` (`sessionFile`) is created lazily on first write, so a very early crash is
  unrecoverable (nothing to resume).
- **Bridge restart survival: the process does not survive; the session does.** See §3 for
  resume semantics.

**INFERENCE** — SIGHUP/`setsid` specifics were not probed separately: with the write end of
the stdin pipe held by any surviving process, omp has no reason to exit; EOF on stdin is
the documented and observed trigger. An SSH disconnect that only kills the shell (pipe
owner) produces the same EOF path.

Implication for the bridge: do not design for the omp process outliving the bridge. Design
for **respawn + resume**, and persist the session id as soon as `get_state` reports it.

## 2. Driveability

All VERIFIED against v19.8.6 over stdio JSON-lines (envelope: every command carries an
optional string `id`; exactly one `{"type":"response","command":...,"success":...}` echoes
it; events stream alongside):

- **Happy path**: `{"id":"p1","type":"prompt","message":"..."}` →
  `{"id":"p1","type":"response","command":"prompt","success":true}` → `agent_start`,
  `turn_start`, `message_start`/`message_update`(`text_delta`/`thinking_delta`/
  `toolcall_delta`)/`message_end`, `turn_end`, `agent_end`,
  `{"id":"p1","type":"prompt_result","agentInvoked":true,"status":"completed","sessionSettled":true}`
  → `{"type":"session_settled"}`. Matches docs exactly.
- **Blocked question, approval flavor** (`--approval-mode always-ask`, plain `--mode rpc`):
  `{"type":"extension_ui_request","id":"15fe3dc3487d6a15","method":"select","title":"Allow tool: bash\nCommand: echo hello-from-probe","options":["Approve","Approve bash for this session","Deny"],"approval":true,"toolCallId":"call_701a..."}`
  → reply `{"type":"extension_ui_response","id":"...","value":"Approve"}` → tool ran →
  `prompt_result status:"completed"`. The question frame carries the command text.
- **Blocked question, ask-tool flavor** (`--mode rpc-ui`): the agent's `ask` tool arrives as
  `{"type":"extension_ui_request","method":"form","html":"<form>…<legend>tea or coffee?</legend>…<input type=\"radio\" name=\"drink\" value=\"tea\">…</form>"}`
  → reply `{"type":"extension_ui_response","id":"...","data":{"drink":"tea"}}` → turn
  completed with the answer consumed. Note: the form arrives as **HTML**, not structured
  fields — the bridge must parse the HTML (or drive `set_ask_dialog`) to render it.
  Caveat: in plain `--mode rpc` ask-tool questions are **not** forwarded (docs: they arrive
  as `form` requests only in `rpc-ui`); a bridge that must answer agent questions needs
  `--mode rpc-ui`.
- **Cancel semantics**: replying `{"cancelled":true}` to a pending `form` ended the turn with
  `prompt_result status:"aborted"` (no hang, no default answer).
- **Inform-only UI frames**: plugins/extensions emit `extension_ui_request` with
  `method:"setStatus"` (and docs list `notify`/`setWidget`/`set_editor_text`/`open_url`) that
  expect **no reply**. The bridge must filter on `method`; answering them is wrong (docs:
  "Nothing").
- **Mid-turn abort**: `abort` during a streaming turn → `{"command":"abort","success":true}`,
  then `prompt_result status:"aborted", sessionSettled:true` in ~30 ms. Idle `abort` also
  `success:true`.
- **Mid-turn steer**: `steer` during a turn → `queue_update` frames
  `{"steering":["<msg>"],"liveSteered":0}` → `liveSteered:1`; turn completed normally. Idle
  `steer` accepted (`success:true`).
- **`--no-ui` trap**: with `--no-ui` + `--approval-mode always-ask`, the approval was
  **auto-denied silently** (no `extension_ui_request` at all; the model saw a blocked tool
  call and worked around it). A bridge that wants approval dialogs must **not** pass
  `--no-ui`.
- **Shutdown**: closing stdin → omp finishes accepted commands, rejects pending questions,
  saves the session, exits 0; stdout stays readable until the end. Verified in every
  scenario.
- Wire schema: the URL embedded in the binary, `https://omp.sh/schemas/rpc-wire.json`,
  **404s** (2026-12-21); frames were verified live against the binary instead, and match
  omp.sh/docs/rpc.

## 3. Resume semantics

VERIFIED. After the owner-death probe killed the driver while omp sat blocked on an
approval:

- `omp --mode rpc --resume <full-session-path>` and `--resume <bare-session-uuid>` both
  reopen the session: `ready` → `get_state` OK → `get_messages_page` replays history.
- **The pending blocked question is lost, not re-asked and not defaulted.** The dangling
  tool call resumes with a synthetic result — observed verbatim in the replayed transcript:
  `{"type":"text","text":"Previous OMP process exited before this tool returned; its outcome is unknown."}`
  The session then sits **idle**: no automatic turn continuation, no `prompt_result`, no
  re-emitted `extension_ui_request`. The bridge must decide what to re-issue (or use
  `--restore`, whose help says it resumes "then go on with what its last process left
  unfinished" — behavior **not** probed, UNKNOWN).
- Owner death **mid-turn before any block** (first owner-death attempt): same story — no
  frames delivered after the kill; on resume the interrupted exchange is present up to the
  last flush.
- Crash-window caveat from §1: death before the first session write leaves nothing on disk.

## 4. Asked-user coverage for observe-only paths (closes #42 open items 3–4)

VERIFIED on 19.8.6:

- **Pending approval IS written to the session JSONL before it is answered** (#42 item 3).
  Snapshot taken while blocked (owner still alive, question unanswered) ends with:
  `{"type":"custom","customType":"tool_execution_start","data":{"toolCallId":"call_f4f...","toolName":"bash","startedAt":"...","args":{"command":"echo ownerdeath-probe"}}}`
  followed by
  `{"type":"custom","customType":"tool_approval_requested","data":{"toolCallId":"call_f4f...","toolName":"bash","approvalMode":"always-ask","requestedAt":"..."}}`.
  A file-watching reporter can therefore detect _blocked-on-approval_ from the transcript
  alone. The assistant `toolCall` message entry is likewise written when the call is emitted.
- **The `ask` tool surfaces through hooks** (#42 item 4 — #42 had this as INFERENCE). A
  trivial extension (`pi.on('tool_call'|'tool_result', …)`) logged
  `tool_call {toolName:"ask", toolCallId, input:{html:"<form>…tea or coffee?…"}}` and,
  after the answer, `tool_result {toolName:"ask", content:[…], isError:false}`. Also
  observed: `before_agent_start` carries the full user prompt and system prompt. So an
  asked-user **event** for a spool-pull reporter exists via hooks even where RPC is not
  attached.
- **INFERENCE** — the ask-tool _pending_ variant (killed while blocked on the form) follows
  the same write path (the `toolCall` message is persisted at emission); not directly
  probed, the approval evidence above is the mechanism.

## 5. Subagent frames on 19.8.6

VERIFIED with a real subagent (`set_subagent_subscription {level:"events"}`, then a prompt
that spawned one `task` subagent):

- `set_subagent_subscription` → `{"command":"set_subagent_subscription","success":true,"data":{"level":"events"}}` (also `"progress"`).
- All three frame kinds observed: **`subagent_lifecycle`**, **`subagent_progress`**,
  **`subagent_event`**. Sample lifecycle frame:
  `{"type":"subagent_lifecycle","payload":{"id":"Pinger","agent":"task","parentToolCallId":"call_351b...","detached":true,"agentSource":"bundled","status":"started","sessionFile":"<sessiondir>/<session>/Pinger.jsonl","index":0}}`.
- `get_subagents` while running: `{"subagents":[{"id":"Pinger","index":0,"agent":"task","agentSource":"bundled","status":"running","sessionFile":"…/Pinger.jsonl","parentToolCallId":"…","lastUpdate":…}]}`.
- `steer_subagent` with a bogus id → clean error response
  (`"Subagent not running: nope-not-real"`); `cancel_subagent` bogus id →
  `{"success":true,"data":{"cancelled":false}}`. Verbs exist and validate; steering/cancelling
  a _live_ subagent was not probed (UNKNOWN — cheap to add in #53 harness).
- Subagent transcripts land as sibling files named by agent id inside the session
  directory (matches #42 §2.3).

## 6. Risks & constraints for #53 (Node-direct re-grill)

1. **Process ownership is the bridge's**: bridge death ⇒ EOF ⇒ omp down in ~0.5 s, mid-turn
   work lost (session keeps everything flushed so far). No daemon supervision observed for
   RPC sessions. Supervise/respawn in the bridge; persist the session id early.
2. **Crash-time pending questions are silently dropped** (§3): the bridge must re-issue or
   `--restore`; nothing re-asks by itself.
3. **Ask-tool questions need `--mode rpc-ui`** and arrive as HTML forms; plain `--mode rpc`
   never forwards them. Slack rendering must convert HTML → question text/options.
4. **`--no-ui` silently auto-denies approvals** — do not pass it in the bridge.
5. **Filter inform-only `extension_ui_request` methods** (`setStatus` et al.) — user
   plugins emit them on stdout.
6. **Protocol is version-pinned in practice**: the published schema URL 404s; observed
   frames match docs at 19.8.6, but a future omp upgrade can drift. Pin the binary version
   per Node and re-run this probe suite on upgrade.
7. One process per session (docs); RPC cannot attach to a user-run TUI session — unchanged
   from #42 (Tier 2 paths there still apply).

## 7. Open items (not probed)

- `--restore` continuation semantics after an interrupted turn.
- `steer_subagent`/`cancel_subagent` against a live subagent.
- Protocol v2 chunk negotiation (all observed frames < 1 MiB; unused).
- `host_tool_call` / `host_uri_request` frames (documented; not exercised).
- `set_ask_dialog` → `ask`-method requests (observed default was `form`).
- Whether SIGHUP-to-process-group (SSH disconnect) changes the EOF-only shutdown picture
  when stdin is held open by another process (INFERENCE says no).

## Probe artifacts

Throwaway Node driver + frame log lived in `/tmp/omp-probe/` (deleted after write-up; not
committed). Reproduce: spawn `omp --mode rpc --session-dir <d> --cwd <w>`, read `ready`,
send JSON-lines commands, log frames. Scenarios exercised: basic lifecycle, approval
round-trip, ask-tool round-trip (rpc-ui + hook extension), owner-death (SIGKILL of pipe
owner, blocked and mid-turn), resume by path and by bare id, mid-turn abort/steer, real
subagent with `events` subscription. Model budget: six small prompts against local Basalt.

## Sources

- Local binary `~/.local/bin/omp` v19.8.6 (`--version`, `--help`), live RPC probes above.
- [omp.sh/docs/rpc](https://omp.sh/docs/rpc) (fetched 2026-12-21); embedded schema URL
  `https://omp.sh/schemas/rpc-wire.json` (404 at fetch time).
- `docs/research/agent-session-surfaces.md` (ticket #42) — surfaces inventory, posture
  options, open items 3–4 closed here.
