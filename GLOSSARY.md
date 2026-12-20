# local-llm-monitor

The monitoring context: records and serves time-series metrics from local LLM **Engines** — Basalt alone today, with multi-**Node** aggregation as the north star.

## Language

**Tick**:
One persisted gauge sample of Basalt's state, taken once per second while Basalt answers.
_Avoid_: sample, poll

**Turn**:
One Basalt request as recorded in history; in an agent conversation each API request is one turn.
_Avoid_: request

**Prune**:
Manual deletion of **Tick** and **Turn** rows older than a chosen date, with a pre-confirmed reclaim estimate.

**Elastic ceiling**:
The upper bound of Basalt's KV pool, which moves as the expert cache and the KV pool trade VRAM.

**Engine**:
A local LLM runtime that serves models and exposes its own metrics. Basalt is the **Engine** the monitor collects from today.
_Avoid_: model

**Node**:
One machine running an **Engine**, monitored as a single unit. Today's monitor covers exactly one **Node**.
_Avoid_: device, host

**Node name**:
The stable, user-assigned identifier of a **Node**; set in configuration (defaults to the machine's hostname) and kept stable once recorded with the Node's data.
_Avoid_: device name, machine name

**Hub**:
A central view aggregating per-**Node** stats across monitored **Nodes**. The multi-device north star; today's dashboard is single-**Node**.
_Avoid_: dashboard
