# Chat service for remote agent control (ticket #43)

**Question:** which chat service should carry remote agent control from the user's phone, and how
does a loopback/mobile Hub integrate with it? The user prefers Slack; Discord or similar are
acceptable. Any chat service is a cloud dependency that cuts against the loopback posture
(ADR-0003) and feeds the mobile-Hub threat model (#38).

**Verdict: Slack, via Socket Mode, in a single-member free workspace.** Slack is the only
candidate that satisfies all four hard requirements at once: (1) **dial-out integration** —
Socket Mode is a Hub-initiated WebSocket that delivers Events API payloads and interactive
payloads "_without_ exposing a public HTTP Request URL", and it is the platform's own documented
answer for an app that has "no ability to receive external HTTP requests"; (2) **reply auth** —
every message event carries a stable `user` ID and `team_id`, and a private workspace makes
membership the access control; (3) **control UX** — Block Kit buttons/sections render agent
questions and confirmations, threads carry per-session drill-down, and the free plan is enough
(10-app install limit, 90-day visibility — the Hub keeps its own audit anyway); (4) **the user's
stated preference**. The real costs: one new WebSocket dependency (the repo's `ureq` 3.6 cannot
do WSS, and the only HTTP alternative — an Events API Request URL — is inbound and rejected), and
Socket Mode's behavior while the Hub is disconnected is **not documented** — design for
`conversations.history` backfill on reconnect instead of assuming a queue.

Runners-up, with switch triggers: **Telegram** is the minimal-effort fallback (plain HTTPS
long-polling works with the existing `ureq`; the server keeps updates up to 24 h, the best
offline queue of the four) but its bots are globally DM-able, so auth is a chat-id allowlist with
no membership control. **Self-hosted Matrix** is the sovereignty option (Olm/Megolm E2EE hides
content from the homeserver operator) but moves the dependency to a homeserver the _phone_ must
reach — inbound exposure or an overlay — cutting against the one-binary loopback posture.
**Discord** is acceptable but adds the heaviest protocol (gateway lifecycle, heartbeat/resume,
privileged `MESSAGE_CONTENT` intent), has no offline queue for message events, and buys nothing
over Slack here. **ntfy** is one-way push (no replies) — a ping complement at best, not a control
channel.

---

## 1. Repo facts and assumptions (verified this session)

- **No chat code exists.** `rg -il "slack|discord|telegram|matrix|chat|websocket"` over
  `src-tauri/src`, `src-tauri/Cargo.toml`, `docs/agents` matches only the `/v1/chat/completions`
  test fixtures in `src-tauri/src/collector.rs:647,676`. Everything below is forward-looking.
- **Deps that matter**: `ureq 3.6.0` (plain HTTP client, rustls default — certificate verification
  on; #38 §1) and `rusqlite 0.44`. No WebSocket or async-runtime dependency is declared in
  `src-tauri/Cargo.toml` (grep: no `tokio`/`tungstenite` entries); the headless CLI is sync.
- **Posture**: ADR-0003's host guardrail — a non-loopback bind is "honored but persistently
  warned … 'Localhost-only' is the default posture, not a hard lock"
  (`docs/adr/0003-config-surface.md:11`). #38 keeps the Node a passive monitor: "everything below
  is Hub-side code plus Node-side ops artifacts" (`docs/research/control-plane-threat-model.md:25`).
  A chat channel fits that split exactly: the **Node never touches the chat cloud; the Hub relays**.
- **#38 machinery this ticket reuses**: W6 (verb allowlist + regex validation + no shell
  interpolation — chat text is untrusted control-plane input, same class), W8 (audit rows carry the
  originating surface — "management UI vs CLI" becomes a third value, `chat`), W9 (fail-closed
  reachability — the chat cloud must never become a fallback path to Nodes), W5's shape
  (revocation = delete one line; here: uninstall/rotate the bot).
- **Map intent** (issue #27 notes): the phone is "a remote surface over chat (Slack preferred; the
  service is undecided — a research ticket settles it)"; settled intent is "hybrid notifications
  (time-sensitive/blocking agents get a soft ping, routine ones a batched digest); defer =
  snooze-and-remind"; and "Hub reachability while the user is away … rides the Hub scope &
  transport ticket (#31)".
- **Agent sessions** are owned by the agent-session observation ticket, not this one: Basalt models
  concurrency via session-id headers (`x-session-id`, `x-claude-code-session-id`, …), parallel
  slots (`max-running: 1–64`), and "subagents may share the parent's session id or carry their own"
  (`docs/local-llm.md:229-267`). This ticket decides only the chat pipe.
- **Keep-alive precedent**: `docs/future-work.md` already carries a systemd user-service pattern
  ("run the monitor at login so history never gaps") — the same mechanism keeps the Hub relay
  alive while the user is out.

## 2. Candidates

|                                           | **Slack**                                                                                                                                                                      | **Discord**                                                                                                                                                   | **Telegram**                                                                                                     | **Matrix (self-hosted)**                                                               |
| ----------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------- |
| Dial-out transport                        | Socket Mode WS (Hub→Slack)                                                                                                                                                     | Gateway WS (Hub→Discord)                                                                                                                                      | `getUpdates` long-poll (Hub→api.telegram.org)                                                                    | `/sync` long-poll (Hub→homeserver)                                                     |
| Inbound needed?                           | No (WS out)                                                                                                                                                                    | No (WS out)                                                                                                                                                   | No (HTTPS out)                                                                                                   | No **for the Hub** — but the _phone_ must reach the homeserver (exposure/overlay)      |
| Setup friction                            | Create app → toggle Socket Mode → app-level token (`xapp-`) + bot token (`xoxb-`); granular permissions only                                                                   | Developer Portal app → bot token → enable `MESSAGE_CONTENT` privileged intent → invite bot to a guild                                                         | @BotFather → token; no portal toggles                                                                            | Run + secure a homeserver (Synapse/Continuwuity/Tuwunel) — a new persistent service    |
| Rate limits (homelab scale)               | 1 msg/s per channel + bursts; per-method tiers; **unlisted apps get Tier 1 limits** on some read methods                                                                       | 50 req/s global + per-route buckets; parse headers, never hard-code                                                                                           | 1 msg/s per chat; 20/min per group; ~30/s broadcast                                                              | Homeserver-defined; negligible for one user                                            |
| Interactivity                             | Block Kit: buttons, sections, select menus; threads (`thread_ts`)                                                                                                              | Components v2 (buttons), embeds; threads                                                                                                                      | Inline-keyboard buttons; no threads in the 1:1 sense                                                             | Plain messages (HTML-capable); **no native button/component model**                    |
| Message size                              | ~4,000 chars advised; >40,000 truncated; `markdown_text` ≤12,000                                                                                                               | 2,000 chars content; embeds ≤10 / 6,000 chars total                                                                                                           | Platform cap (~4,096 chars; not re-verified this session)                                                        | Event-size limits per server config                                                    |
| Offline queue while Hub asleep            | HTTP mode: 3 retries (immediately, 1 min, 5 min) + opt-in "Delayed Events" hourly for 24 h; **Socket Mode disconnect behavior UNKNOWN** → backfill via `conversations.history` | Gateway `Resume` replays missed events only within the session window ("timeout after a few minutes"); message events otherwise lost                          | **Updates stored server-side up to 24 h**                                                                        | `/sync` `since`/`next_batch`: server retains history; client catches up on reconnect   |
| Membership control (= reply-auth surface) | Private workspace: members are who you invite; single-member is the standard personal pattern                                                                                  | Private guild; note bots can only DM users who **share a server** (error 50007/50278)                                                                         | **None** — any Telegram user can find the bot and DM it; auth must be a chat-id allowlist                        | Room invites + you are the homeserver admin                                            |
| Mobile UX                                 | Polished app; push via Slack's infra (Hub needs no FCM/APNs) _[INFERENCE]_                                                                                                     | Polished app; push via Discord's infra _[INFERENCE]_                                                                                                          | Excellent app + notifications; inline buttons work well                                                          | Element and others; E2EE device management adds friction _[INFERENCE]_                 |
| Cloud sees content                        | Yes (plaintext to Slack)                                                                                                                                                       | Yes — precedent project's own warning: "Discord holds it without end-to-end encryption, and server administrators can read every channel" (ClaudeTalk README) | Yes (plaintext to Telegram)                                                                                      | **No, in E2EE rooms** — Olm/Megolm; the homeserver operator cannot read content        |
| Self-hostable                             | No                                                                                                                                                                             | No                                                                                                                                                            | No (a local Bot API server exists for file-size limits, but delivery still rides Telegram's cloud) _[INFERENCE]_ | Yes — the whole point                                                                  |
| Rust cost on this stack                   | New WS client dep (ureq can't do WSS)                                                                                                                                          | New WS client + gateway state machine (heartbeat/resume/intents)                                                                                              | **Zero new deps** — plain HTTPS, existing ureq                                                                   | Zero new deps for raw `/sync`+send; `matrix-rust-sdk`/`Ruma` exist but are heavy/async |

Honorable mentions, rejected as the control channel: **ntfy** — "send push notifications to your
phone … via simple HTTP PUT or POST" (`docs.ntfy.sh`): one-way, no replies, and on the shared
instance "topic names are public, so it's wise to choose something that cannot be guessed
easily"; a fine low-friction ping complement, self-hostable, but it cannot carry a conversation.
**Mattermost/IRC** — self-hostable chat, same phone-reachability problem as Matrix plus a server
to run; no advantage over the four above for a single user. **Incoming webhooks** (Slack/Discord)
are post-only one-way at ~1/s and carry no events — not a control channel.

## 3. Integration shape: dial-out beats inbound, structurally

The ticket's framing — poll/dial-out vs inbound webhook — decides itself against inbound for this
repo: an inbound webhook requires the Hub to have a stable public address, which a loopback-default
laptop on café Wi-Fi or a phone hotspot does not have and must not acquire (#38's C3 logic applied
to a new surface; ADR-0003 posture). Every candidate below has a **Hub-initiated** mode; the
inbound modes exist but are rejected:

- **Slack Socket Mode** (recommended): call `apps.connections.open` with the app-level token →
  get a `wss://` URL → connect; Events API payloads _and_ interactive payloads (button clicks)
  arrive over that one WebSocket; URLs "refresh regularly" so the client must be ready to
  reconnect. Slack's own comparison page: Socket Mode "is a great option if you're building an
  on-premise integration, have no ability to receive external HTTP requests", and "if it is a
  requirement that you work behind a firewall and do not have the ability to expose HTTP
  endpoints, Socket Mode is there for you". Limits to design around: **10 concurrent WebSocket
  connections per app**, and Slack recommends HTTP for _production team_ apps — a non-issue for a
  single-user on-prem relay that never lists on the Marketplace (Socket Mode apps "are _not_
  currently allowed" there anyway). HTTP mode's alternative auth — signing secrets + Request URL —
  is inbound and rejected.
- **Discord Gateway**: fetch the gateway URL → WS → Hello (heartbeat interval) → Identify (token +
  intents) → Ready; heartbeat/ACK keeps it alive; `Resume` with `session_id` + last sequence
  replays missed events _within the session window_. Reading message content requires the
  privileged `MESSAGE_CONTENT` intent, toggled in the Developer Portal (apps with fewer than 10,000
  users may enable it there; verification is required at 100+ guilds — irrelevant for one private
  guild). Protocol weight is the highest of the four.
- **Telegram**: `getUpdates` long-polling with an `offset` to confirm processed updates; mutually
  exclusive with webhooks; "incoming updates are stored on the server until the bot receives them
  … but they will not be kept longer than 24 hours" — the only candidate with a _verified_
  server-side queue matching the Hub-while-away case. Plain HTTPS: works with `ureq` as-is.
- **Matrix**: `GET /_matrix/client/v3/sync` with `since` + `timeout` (long-poll); the server
  retains room history, so a reconnecting client catches up from its last `next_batch` token —
  effectively the strongest queue, at the cost of running a homeserver the phone must reach.

**Rendering agent questions and fleet summaries.** The map's settled intent (always-ping for
blocking questions, batched digest for routine) maps onto concrete primitives:

- Agent question → a message with the question text + **buttons/select menu for the offered
  choices** (Slack Block Kit actions; Discord components; Telegram inline keyboard) plus "reply in
  thread for free text". Precedent: ClaudeTalk renders "Claude's questions … as select menus with
  the choices it offered and a field for your own words", and a **Stop** button ends a turn.
- Fleet summary → one digest message per interval (rate-limit-safe: Slack wants ≤1 msg/s per
  channel), per-Node sections; drill-down in a **thread per session/Node** (`thread_ts`).
- Ping policy precedent with numbers: ClaudeTalk's `PING_AFTER_SECONDS` (default 120) — "a
  question or an approval request always pings. `0` never pings an answer"; a long turn's answer
  pings only if the user was away. That is the hybrid-notification intent, already shipped by a
  precedent project; steal the shape, tune the numbers later.

## 4. Reply auth and the #38 tie-in

**Principle: anyone who can post to the bot's surface can steer the agents.** Two structural
layers, both cheap:

1. **Membership control.** A single-member private Slack workspace (free plan: up to 10 app
   installs; 90-day message visibility; >1-year-old data may be deleted on a rolling basis —
   irrelevant because the Hub's audit, not Slack, is the durable record). Discord: one private
   guild. Matrix: room invites, and you admin the homeserver. Telegram has **no** membership
   control — every Telegram user can message any bot — which is why its auth layer must be a
   hard chat-id allowlist.
2. **Identity pinning, host-side.** Every platform stamps the sender on the event: Slack
   `event.user` + `team_id` (message-event doc: "`user` property is the ID of the user";
   `channel_type: "im"` for DMs); Discord `author.id`; Telegram `from.id`/`chat.id`; Matrix
   `sender`. The Hub pins the user's IDs in config (ADR-0003's TOML pattern) and ignores everyone
   else. The precedent pattern is explicit about _where_ the pin lives: ClaudeTalk sets owners in
   `.env` — "Owners are set on the host, in `DISCORD_OWNER_IDS`, and **nothing inside Discord can
   add or remove one**". Do the same: chat must never be able to widen its own allowlist.

**Residual risk the pins do not close: platform account takeover.** ClaudeTalk states it plainly
(for Discord; the shape generalizes): "A compromised account is a way in, and 2FA does not close
it. A stolen Discord session token is enough on its own: it carries no password prompt and no
second factor." A stolen Slack/Telegram account steers the agents exactly like the user would.
Mitigations, all #38-shaped:

- **Confirmations on destructive verbs** (#40's "confirmations and rate limits before destructive
  verbs" ride here): a Block Kit button tap on the Hub's own message, not free text — an attacker
  with a stolen account still has to act, and every action is audited.
- **Audit**: every chat-originated control operation logged with `surface=chat` under #38's W8
  field list (timestamp, node, verb, sanitized args, result, surface). Chat history in the cloud
  is _not_ the audit log (Hubot-era ChatOps lesson, §6).
- **Revocation playbook** (W5's shape): Slack — uninstall the app / rotate the bot token in the
  private workspace (one workspace, one admin: minutes); Discord — reset the bot token in the
  Developer Portal; Telegram — revoke the token via @BotFather. Equivalent of deleting one
  `authorized_keys` line.
- **Validation**: chat text is untrusted control-plane input. #38's W6 applies verbatim — fixed
  verb allowlist, model-name/path regex, length caps, and C2's stdin discipline (never interpolate
  chat-derived strings into shell/SSH command strings).

**New threat rows this channel adds to #38's inventory** (severity = blast radius × likelihood,
single-user homelab):

| #   | Severity | Finding                                                     | Preconditions                                                                              | Impact                                                                                                                                   |
| --- | -------- | ----------------------------------------------------------- | ------------------------------------------------------------------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------- |
| CH1 | **High** | Chat-account takeover → agent steering                      | Stolen platform session token (2FA doesn't cover token theft)                              | Attacker issues control commands as the user; blast radius = whatever the pinned verbs allow                                             |
| CH2 | Med      | Membership creep                                            | Workspace/guild invite widened; or Telegram (no membership control at all)                 | Strangers can address the bot; mitigated by identity pins + private workspace                                                            |
| CH3 | Med      | Content exposure to the cloud provider                      | Hub posts fleet summaries / agent Q&A                                                      | Node names, model names, liveness, prompts leave the homelab; Slack/Discord/Telegram see plaintext — only Matrix E2EE hides it           |
| CH4 | Med      | Command injection via chat text                             | Chat-derived strings reach a shell/SSH path                                                | Same class as #38 C2; closed by W6 + stdin discipline                                                                                    |
| CH5 | Low-Med  | Rogue agent output → chat markup injection / secret leakage | Compromised Node or hostile engine emits crafted content; agent transcripts posted to chat | Markup injection in chat; secrets repeated by the agent become chat messages — ClaudeTalk's redaction is "a safety net, not a guarantee" |

**Payload scoping is the CH3 mitigation**: post summaries and questions, not raw transcripts;
treat everything the agents say as potentially secret-bearing. This is the accepted cloud
dependency the ticket names — the posture survives because the Hub accepts **zero inbound** and
the Nodes never touch the cloud (§5, §7).

## 5. Hub-while-away: reliability on mobile/untrusted networks (#31 constraints)

The relay chain is: phone ↔ chat cloud ↔ **Hub (awake, outbound)** ↔ overlay ↔ Node. Consequences:

- **The Hub must be awake and online.** A laptop asleep in a bag kills the relay silently — the
  cloud doesn't know, the phone sees a bot that stopped answering. Keep-alive is an ops concern
  with a repo precedent: the systemd user-service item in `docs/future-work.md` ("run the monitor
  at login so history never gaps") plus a platform sleep inhibitor while relaying _[INFERENCE —
  standard laptop power-management behavior; no source fetched]_.
- **Outbound traversal is the easy case.** A Hub-initiated WS/HTTPS connection works through NAT
  and CGNAT (hotspot, hotel, car) without any inbound reachability _[INFERENCE — general property
  of outbound TCP/TLS through NAT]_. The hostile case is the **captive portal**: unauthenticated
  hotspot networks block non-browser traffic until a browser sign-in, taking the relay down with
  no app-layer fix _[INFERENCE]_. Mitigation is behavioral: reconnect with backoff, and surface
  "relay down" to the user out-of-band when possible.
- **Offline queue differs per platform** (table in §2): Telegram queues updates 24 h server-side
  (verified); Matrix catches up from `since` tokens (verified); Slack's HTTP mode retries 3× and
  can retry hourly for 24 h with Delayed Events enabled (verified) — but **Socket Mode delivery
  while disconnected is not documented (UNKNOWN)**; the design must not assume a queue: on
  reconnect, backfill with `conversations.history` (`im:history` scope) and dedupe by `ts`, and
  treat the digest as the recovery mechanism. Discord's `Resume` covers only a few minutes
  (verified: "the session remains active and timeout after a few minutes") — messages sent while
  the Hub sleeps are lost; acceptable only if digests compensate.
- **Fail-closed, per #38 W9**: the chat cloud is a notification/control path, never a Node
  reachability path. If the overlay is down, chat reports "unreachable" — it never falls back to
  dialing LAN addresses.
- **Traffic analysis**: the provider sees the Hub's IP, connection timing, and volume — homelab
  liveness metadata leaks to the cloud regardless of content protection. Inherent, not
  app-fixable; the same shape as #38 C7 _[INFERENCE]_.
- **Push delivery to the phone is the platform's job** (Slack/Discord/Telegram apps receive
  cloud push); the Hub never talks to FCM/APNs _[INFERENCE — standard push architecture]_. This
  is why "soft ping" notifications cost the Hub nothing extra.

## 6. Precedents

- **ChatOps lineage**: Hubot, "commissioned by GitHub" (`hubot.github.com`; GitHub's 2011
  announcement), made "ChatOps" the term for operating infrastructure through a chat bot (TechCrunch
  2013; WIRED 2015). The durable lesson xOps-school-style guidance repeats: allow-list typed
  commands, never wrap a shell, gate risky commands, and **keep your own audit record — chat
  history is not an audit log**. This repo's W6/W8 already encode that.
- **ClaudeTalk** (Discord, self-hosted bridge to Claude Code — the closest _behavioral_ precedent):
  one Discord channel per conversation, resumable from the terminal afterwards; owner IDs pinned
  host-side in `.env`, "everyone else is ignored: messages dropped, commands refused"; tool
  approvals on by default with **Approve once / Deny / Approve the rest of this turn** buttons in
  the channel; hard guard rules (force-push refused, out-of-folder writes ask the owner) with the
  honest caveat that they "catch an accident and a careless model. It is not containment"; ping
  policy per §3; and the security warnings quoted in §4 (session-token theft, content stored
  plaintext on Discord). Also notes Claude Code's own **Remote Control** feature "drives a local
  session from claude.ai or the mobile apps, and also needs the process alive" — the vendor
  alternative to a chat bridge, cloud-vendor-bound rather than chat-service-bound.
- **SlackAgentBridge** (Slack — the closest _architectural_ precedent): Socket Mode with an
  `xapp-` app token (`connections:write` scope) and `xoxb-` bot token; **a private Slack channel
  per native session**; `/sab-claim` binds the bridge to its owner; provider processes live in
  tmux so closing every terminal doesn't kill sessions. Its warning banner is the right tone for
  this whole family: "**This is remote code execution by design.** … Anyone able to act as the
  bridge owner can steer processes with that Mac user's privileges." Notably it is also building
  the same Hub/Node split as this repo: "one Slack-facing coordinator and enrolled execution
  nodes", with the node listener loopback-off by default (`SAB_NODE_LISTEN`).
- **Multi-platform bridges** (agent-connect, OpenACP, vibe-remote, ode, agent-anywhere): the
  pattern is uniform — mention the bot, pick a project, stream the agent's progress back into the
  chat thread; the chat app is a thin remote over a locally-running agent (several bridge
  [ACP](https://agentclientprotocol.com/)-speaking agents). None of them changes the integration
  verdict: they all still need a dial-out transport from the machine running the agent.
- **Monitoring → chat alerting**: Gatus ships alerting providers for Slack, Discord, Telegram,
  Mattermost, Matrix, and more (`gatus.io/docs/alerting-getting-started` + per-provider pages) —
  the one-way notification precedent this repo's alerts family will likely mirror. The control
  channel here is the two-way extension of the same idea; the map's alerts family and this
  control family may end up sharing one app or splitting (open question, §8).

## 7. Recommendation

**Slack via Socket Mode**, with these design constraints (cheapest-wins order, #38 style):

| #   | Win                                                                                                                                                                              | Kills / bounds                                                       | Cost                                |
| --- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------- | ----------------------------------- |
| R1  | Single-member free workspace; one app: Socket Mode on, bot token `chat:write` + `im:history`, app-level token `connections:write`                                                | CH2 (membership = auth); zero inbound                                | App creation, minutes               |
| R2  | Pin the user's Slack ID + team ID in `config.toml` (ADR-0003 pattern); ignore all other senders; **nothing changeable from chat**                                                | CH2 residual; ClaudeTalk's owner-pin pattern                         | A few lines + config keys           |
| R3  | Destructive verbs behind Block Kit confirmation buttons; W6 validation (verb allowlist, regex, caps) on every chat-originated command; C2 stdin discipline                       | CH1 blast radius; CH4                                                | Rides #40's confirmation list       |
| R4  | Audit rows with `surface=chat` (W8 fields); cloud chat history explicitly _not_ the audit record                                                                                 | CH1 detectability                                                    | Tracing calls already wired         |
| R5  | Thread per agent session; batched digest for routine; questions/approvals always ping, answers ping only after absence (ClaudeTalk's 120 s as the starting number)               | Map's hybrid-notification intent; rate limits (≤1 msg/s per channel) | Message-shaping code                |
| R6  | WS client decision: a minimal WSS client or `tokio-tungstenite` (new dep; the sync headless CLI runs it on a dedicated thread) _[INFERENCE — effort estimate]_                   | The one real build cost of Slack                                     | New crate or hand-rolled frame loop |
| R7  | Reconnect with backoff; on reconnect, backfill via `conversations.history` (`ts` dedupe); digest is the recovery mechanism; Socket Mode offline behavior assumed lossy (UNKNOWN) | Hub-while-away gaps                                                  | Polling/backoff code                |
| R8  | Payload scope: summaries + questions only, never raw transcripts; treat agent output as secret-bearing; redaction is a safety net                                                | CH3; CH5                                                             | Discipline, not code                |
| R9  | Revocation playbook: uninstall app / rotate bot token in the private workspace (minutes; one admin)                                                                              | CH1 window                                                           | Written procedure                   |
| R10 | Fail-closed (W9): chat outage never degrades Node reachability; keep the Hub awake while relaying (systemd user service + sleep inhibitor)                                       | C3/C7 fallback paths; silent relay death                             | Policy + ops                        |

**ADR-0003 note**: the posture survives intact — the Hub accepts zero inbound connections, the
cloud dependency is outbound-only and bounded to one app in one private workspace, and Nodes never
touch the chat cloud. What is _given up_ is content confidentiality (CH3): fleet summaries and
agent Q&A are visible to Slack in plaintext. That is the trade the ticket itself names; if it ever
becomes unacceptable, the switch trigger is self-hosted Matrix (§2), accepting a homeserver the
phone must reach plus E2EE device management on the Hub side.

**Switch triggers for the runners-up:**

- **Telegram** — if the WS dependency (R6) is refused, or the 24 h server-side queue is valued
  over Slack's undocumented Socket Mode offline behavior. Plain HTTPS fits `ureq` with zero new
  deps. Accept: no membership control (chat-id allowlist is the _only_ gate), weaker interactivity,
  and the same plaintext-to-cloud exposure.
- **Self-hosted Matrix** (Synapse, or the Rust Continuwuity/Tuwunel; `matrix-rust-sdk`/`Ruma`
  available) — only if cloud content visibility becomes unacceptable. E2EE (Olm/Megolm) hides
  message content from the homeserver operator; `/sync` gives the strongest offline catch-up.
  Accept: a new persistent service to run and secure, phone-side reachability (exposure or an
  overlay dependency on #31), and the weakest interactive-control primitives of the four.
- **Discord** — if user preference flips. Same auth pattern (private guild + pinned author IDs),
  same outbound shape (Gateway WS), but the heaviest protocol and no offline queue for message
  events; the `MESSAGE_CONTENT` privileged-intent toggle is a setup footgun (bots receive _empty_
  messages without it — ClaudeTalk's setup step 3 exists precisely for this).

## 8. Open questions handed downstream

- **WS client choice** (R6): minimal hand-rolled WSS vs `tokio-tungstenite`; how the sync headless
  CLI bridges it (dedicated thread vs adopting an async runtime). Rides the first implementation
  ticket, not this one.
- **Verb set on chat initially**: which of #39's management verbs (status/load/unload/configure/
  download/delete) are chat-addressable in v1 vs UI-only; #40 owns confirmations and rate limits.
- **Ping/snooze-remind mechanics**: the map's defer = snooze-and-remind needs a chat primitive
  (button + scheduled re-ping); ClaudeTalk's `PING_AFTER_SECONDS` is the precedent number, the
  snooze loop is unbuilt.
- **Alerts family vs control family**: one Slack app for both, or Gatus-style separate
  notification configs; the map's alerts family ticket should decide before building.
- **Subagent visibility depth** rides the agent-session observation ticket (peer research): how
  much of a subagent tree the Hub can see/drive determines what a chat thread can show.
- **Socket Mode offline behavior**: if a definitive answer matters before implementation, ask
  Slack support or prototype it (disconnect the Hub, send messages, reconnect, observe) — this
  document marks it UNKNOWN rather than guessing.

## Sources

Slack (docs.slack.dev, fetched 2026-12-21):
[Using Socket Mode](https://docs.slack.dev/apis/events-api/using-socket-mode) ·
[Comparing HTTP & Socket Mode](https://docs.slack.dev/apis/events-api/comparing-http-socket-mode) ·
[The Events API](https://docs.slack.dev/apis/events-api) (retries: 3× immediately/1 min/5 min;
Delayed Events hourly for 24 h; failure limits) ·
[Rate limits](https://docs.slack.dev/apis/web-api/rate-limits) (tiers; 1 msg/s per channel;
unlisted-app Tier 1 note) ·
[chat.postMessage](https://docs.slack.dev/reference/methods/chat.postMessage) (scopes, blocks,
threads, 4,000/40,000-char guidance, DM-by-user-id) ·
[message event](https://docs.slack.dev/reference/events/message) (`user`, `team_id`,
`channel_type: im`; `im:history` scope) ·
[Usage limits for free workspaces](https://slack.com/help/articles/115002422943-Usage-limits-for-free-workspaces)
(90-day visibility; 10-app limit; rolling deletion) ·
[Slack developer FAQ](https://docs.slack.dev/faq/) (when to choose Socket Mode)

Discord (docs.discord.com, fetched 2026-12-21):
[Gateway](https://docs.discord.com/developers/topics/gateway) (lifecycle, heartbeat, resume,
intents; privileged-intent rules: <10,000 users toggle in portal, 100+ guilds verify;
`MESSAGE_CONTENT` 1<<15) ·
[Rate Limits](https://docs.discord.com/developers/topics/rate-limits) (50 req/s global;
per-route buckets; 429 + `Retry-After`) ·
[Message Resource](https://docs.discord.com/developers/resources/message) (2,000-char content;
embeds ≤10 / 6,000 chars; components). Bot-DM constraint (shared guild required; errors 50007 / 50278) verified via error-code aggregations citing Discord's opcodes/status-codes docs
[e.g.](https://www.conferbot.com/errors/discord/50007) — secondary, flagged.

Telegram (core.telegram.org, fetched 2026-12-21):
[Bot API](https://core.telegram.org/bots/api) (HTTPS + token; `getUpdates` long-polling vs
webhooks mutually exclusive; updates stored ≤24 h; local Bot API server) ·
[Bots FAQ](https://core.telegram.org/bots/faq) (all bots receive all private-chat messages;
rate limits: 1/s per chat, 20/min per group, ~30/s broadcast)

Matrix (matrix.org + spec, fetched 2026-12-21):
[/sync spec](https://github.com/matrix-org/matrix-spec/blob/main/data/api/client-server/sync.yaml)
(`since`/`next_batch`, `timeout` long-poll) ·
[E2EE implementation guide](https://www.matrix.org/docs/matrix-concepts/end-to-end-encryption/)
(Olm/Megolm; vodozemac; device keys) ·
[Servers](https://matrix.org/ecosystem/servers/) (Synapse; Continuwuity; Tuwunel — stable) ·
[SDKs](https://matrix.org/ecosystem/sdks/) (matrix-rust-sdk, Ruma — stable, Rust)

Precedents:
[ClaudeTalk README](https://github.com/Guappa/ClaudeTalk) (channel-per-conversation; owner pin in
`.env`; approval buttons; ping policy; security warnings) ·
[SlackAgentBridge README](https://github.com/SergioTCG/SlackAgentBridge) (Socket Mode tokens;
private channel per session; `/sab-claim`; RCE-by-design warning; coordinator + enrolled nodes) ·
agent-connect ([1](https://github.com/Capsbharg/agent-connect)) ·
OpenACP ([2](https://github.com/madezmedia/openacp), [site](https://openacp.ai/)) ·
vibe-remote ([3](https://github.com/bear2u/vibe-remote)) ·
ode ([4](https://github.com/odefun/ode)) ·
agent-anywhere ([5](https://github.com/l0ng-ai/agent-anywhere)) ·
slack-acp-bridge ([6](https://github.com/biztrip-ai/slack-acp-bridge)) ·
ChatOps history: [Hubot](https://hubot.github.com/) ·
[Say Hello to Hubot (GitHub blog)](https://github.blog/news-insights/say-hello-to-hubot/) ·
[TechCrunch 2013](https://techcrunch.com/2013/01/06/irc-has-lost-60-of-its-users-since-2003-but-life-as-a-robot-is-just-beginning/) ·
[WIRED 2015](https://www.wired.com/2015/10/the-most-important-startups-hardest-worker-isnt-a-person/) ·
Monitoring→chat: [Gatus alerting](https://gatus.io/docs/alerting-getting-started) (+
[Slack](https://gatus.io/docs/alerting-slack), [Discord](https://gatus.io/docs/alerting-discord),
[Telegram](https://gatus.io/docs/alerting-telegram), [Mattermost](https://gatus.io/docs/alerting-mattermost),
[Matrix](https://gatus.io/docs/alerting-matrix)) ·
[ntfy docs](https://docs.ntfy.sh/) (one-way HTTP publish; public topic names; self-hosting)

Repo: `GLOSSARY.md:37-39` (Hub/Node) · `docs/adr/0003-config-surface.md:11` (loopback posture) ·
`docs/research/control-plane-threat-model.md` (#38: W5/W6/W8/W9, C2/C3/C7, passive-Node rule) ·
`docs/research/hub-precedents-transport.md` (#29: dial-out precedents) · `docs/local-llm.md:229-267`
(session headers, slots, subagents) · `docs/future-work.md` (systemd user service) ·
`src-tauri/Cargo.toml` (deps) · map issue #27 notes · tickets #31, #38, #43
