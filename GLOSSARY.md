# home-lab-monitor

The monitoring context: records and serves time-series metrics from local LLM **Engines** — Basalt alone today, with multi-**Node** aggregation as the north star.

## Language

**Tick**:
One persisted gauge sample of one **Engine**'s state, stamped with its **Node** and **Engine**, taken once per tick interval.
_Avoid_: sample, poll

**Turn**:
One Basalt request as recorded in history; in an agent conversation each API request is one turn.
_Avoid_: request

**Phase**:
One of the three stages a **Turn** passes through in order: queue (waiting for a slot), prefill (reading prompt tokens), decode (generating tokens).
_Avoid_: step, stage, segment

**Conversation**:
The sequence of **Turns** made for one agent conversation on the client side, identified by the id the client supplies to the **Engine**. Turns whose client supplied no id stay ungrouped.
_Avoid_: session, thread

**Prune**:
Manual deletion of **Tick** and **Turn** rows older than a chosen date, with a pre-confirmed reclaim estimate.

**Elastic ceiling**:
The upper bound of Basalt's KV pool, which moves as the expert cache and the KV pool trade VRAM.

**Engine**:
A local LLM runtime that serves models and exposes its own metrics. Basalt is the **Engine** the monitor collects from today.
_Avoid_: model

**Model**:
The weights artifact an **Engine** loads and serves — a GGUF or safetensors file, an Ollama blob, a Basalt NVFP4 conversion. Distinct from the **Engine** process: one Engine serves one or more Models.
_Avoid_: engine

**Agent harness**:
Software that runs AI agent sessions on a **Node** (e.g. omp). Distinct from an **Engine**: an Engine serves **Models**; a harness drives agents that may use Engines.
_Avoid_: agent runtime

**Agent session**:
One unit of harness-driven conversation running on a **Node** — an **Orchestrator** or a **Subagent**. Distinct from **Conversation**: a Conversation groups monitoring-side **Turns**; an Agent session is the harness-side unit that produces them.
_Avoid_: session (alone), thread

**Orchestrator**:
The primary **Agent session** for a **Repo**; may spawn any number of **Subagents**. One per active Repo — auto-start or on demand via **Spin-up**; a Node hosts several where hardware allows.
_Avoid_: main agent, parent session

**Subagent**:
An **Agent session** spawned by an **Orchestrator**; visible and steerable through the harness's own surface.
_Avoid_: child agent, worker

**Bridge**:
The Node-side component of the monitor that owns a repo session's process and shuttles Slack ↔ session: doorbells, control relays (answers, approvals, steer, abort), #alerts, digest, #logs dumps.
_Avoid_: relay, proxy, daemon

**Goal**:
A top-level post in a **Repo**'s channel asking for work from that repo's **Orchestrator** — delivered as a prompt or steer once the session is running.
_Avoid_: task, request, job

**Repo**:
A project repository declared in **Node** config; has its own #repo-<name> chat channel; runs an **Orchestrator** always (auto-start) or on demand (**Spin-up**).
_Avoid_: project, submodule

**Spin-up**:
Starting a **Repo**'s **Orchestrator** on demand: a command on the #fleet channel names the Repo, Node, and Model; the Node's **Bridge** spawns the session and points it at the Repo's channel.
_Avoid_: launch, spawn, start

**Spin-up proposal**:
A **Bridge** post in a **Repo**'s channel asking the user to authorize a **Spin-up**, naming the Repo, Node, and Model. Only the user's ✅ on that post authorizes it; an unacted proposal expires after the configured wait.
_Avoid_: approval request, confirmation prompt

**Node**:
Any device in the homelab network, monitored as a single unit. May run an **Engine** or an **agent harness**, or neither; may be designated a **Storage box**.
_Avoid_: device, host

**Node name**:
The stable, user-assigned identifier of a **Node**; set in configuration (defaults to the machine's hostname) and kept stable once recorded with the Node's data.
_Avoid_: device name, machine name

**Hub**:
A central aggregator and control plane for monitored **Nodes**: aggregates per-**Node** stats and manages the **Models** and **Engines** running on them. The multi-device north star; today's dashboard is single-**Node**.
_Avoid_: dashboard

**Storage box**:
A **Node** designated by the user to hold periodic snapshots of the **Hub** store, receive fleet pushes during Hub outages, and hold **Archived** **Models**. May run an **Engine** or an **agent harness**, or be storage-only.
_Avoid_: storage node, backup node

**Gap-pull**:
The **Hub**'s recovery read from a **Storage box**: after a Hub outage, the ticks the **Nodes** failover-pushed to the box are pulled back and merged idempotently by (**Node**, **Engine**, ts) — the outage window closes without lost or duplicated ticks.
_Avoid_: resync (this pulls a window, not a snapshot)

**Archive**:
The move of a **Model** from a full **Node**'s disk to a **Storage box**, least-recently-used first, when the Node crosses its archive threshold.
_Avoid_: offload (reserved for memory tiers), evict

**Usage ledger**:
The last-used timestamp per (**Node**, **Model**), recorded from existing collector/engine state — recency, not frequency, no pin. **Archive** ordering (least-recently-used first) and the box-full prompt read it (#98).
_Avoid_: usage counts (this is never a frequency), LRU cache (this records; it does not evict)

**Pull-back**:
The return of an **Archived** **Model** to its **Node** so the **Engine** can load it; triggered automatically by loading an archived **Model**.
_Avoid_: restore (reserved for conversation park/restore), fetch

**Pairing**:
The one-time process by which a **Node** joins the fleet: the **Hub** mints a per-Node token, the Node presents it on first contact, and the Hub pins the token to the **Node name**. Mismatches are rejected.
_Avoid_: registration, enrollment

**Basic credential**:
The username/password pair every non-loopback dashboard bind demands over HTTP Basic (#92); generated on the first exposed bind into the 0600 store, never logged. Loopback binds need none.
_Avoid_: login, dashboard password

**Alert**:
A recorded episode of a **Rule** breach — opens when the breach holds for the **Hold time**, auto-resolves when the condition clears.
_Avoid_: notification, incident, alarm

**Rule**:
A configured condition over a monitored signal — threshold stops plus a **Hold time** — evaluated by the backend each tick.
_Avoid_: trigger, alarm

**Delta rule**:
A **Rule** whose signal is the change between consecutive **Ticks** of a cumulative counter, rather than a threshold on a gauge.
_Avoid_: rate rule, counter rule

**Hold time**:
How long a breach must persist before it becomes an **Alert** — flap prevention for transient dips.
_Avoid_: debounce, min_duration

**Tier**:
The four-level status vocabulary OK / CAREFUL / WARNING / CRITICAL, used for value-cell colouring and **Alert** severity.
_Avoid_: level

**Quiet hours**:
A recurring daily window in which **Alert** delivery is suppressed; events are still recorded.
_Avoid_: silence window

**Maintenance mode**:
A manual toggle suppressing **Alert** delivery during planned work; takes precedence over **Quiet hours**.
_Avoid_: downtime mode

**Soft ping**:
An immediate chat notification for a time-sensitive agent event — a blocking question, a session error/crash. Not an **Alert**: agent events bypass the Rule engine.
_Avoid_: alert

**Digest**:
A batched chat notification collecting routine agent events — completions, progress, **Subagent** lifecycle — into one message.
_Avoid_: summary, report

**Stale-blocked**:
A deferred question whose re-ping ceiling is exhausted: dropped from the live interaction surface, handed to the **Digest**, and marked in the fleet view.
_Avoid_: expired, abandoned

**Dead-man ping**:
A periodic ping to an external service proving the monitor is alive; the service alerts when pings stop.
_Avoid_: heartbeat

**Saturation**:
The combined signal of queue build-up, KV near its ceiling, and preemptions occurring together — the correlation **Rule**'s trigger condition.
_Avoid_: overload

**Dispatcher**:
The Node-side endpoint that executes management verbs on behalf of the Hub over SSH — the only inbound command surface on a **Node**; the monitoring agent stays passive.
_Avoid_: control daemon, command server

**Management event**:
One recorded execution of a management verb — surface, verb, **Node**, target, result; persisted on the **Hub** and riding its snapshots to the **Storage box**.
_Avoid_: audit entry, operation log
