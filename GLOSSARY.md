# local-llm-monitor

The monitoring context: records and serves time-series metrics from a local Basalt inference server.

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
