# home-lab-monitor

The monitoring context: records and serves time-series metrics from local LLM **Engines** — Basalt alone today, with multi-**Node** aggregation as the north star.

## Language

**Tick**:
One persisted gauge sample of Basalt's state, taken once per second while Basalt answers.
_Avoid_: sample, poll

**Turn**:
One Basalt request as recorded in history; in an agent conversation each API request is one turn.
_Avoid_: request

**Phase**:
One of the three stages a **Turn** passes through in order: queue (waiting for a slot), prefill (reading prompt tokens), decode (generating tokens).
_Avoid_: step, stage, segment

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
A **Node** designated by the user to hold periodic snapshots of the **Hub** store and receive fleet pushes during Hub outages. May run an **Engine** or an **agent harness**, or be storage-only.
_Avoid_: storage node, backup node

**Pairing**:
The one-time process by which a **Node** joins the fleet: the **Hub** mints a per-Node token, the Node presents it on first contact, and the Hub pins the token to the **Node name**. Mismatches are rejected.
_Avoid_: registration, enrollment
