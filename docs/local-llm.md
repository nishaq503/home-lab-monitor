# Local LLM: Qwen4-35B-A3B NVFP4 on this workstation

How to run the Qwen4-35B-A3B 4-bit (NVFP4) model as a local OpenAI-compatible
agent API on this machine (RTX 5080 Laptop 16 GB, Ultra 9 275HX, 125 GiB RAM,
Arch, CUDA 13.5). Decided 2026-12-19 after comparing the three NVFP4 files
(NVIDIA, RadixArk, Basalt) and two engines (vLLM, Basalt); see "Why not vLLM"
at the bottom. Moved 2026-12-20 into the `local-llm-monitor` project — next
to the dashboard that watches this server (see "Monitoring" below).

**Stack:** [Basalt](https://github.com/jesdga95/basalt) v0.10.0 +
`jesdga/Qwen4-35B-A3B-Basalt` → `Qwen4-35B-A3B-NVFP4.basalt` (34.4 GB,
ungated). Basalt's file is Basalt's own NVFP4 conversion from the official
BF16 checkpoint (calibrated expert rounding, int8 dense, IQ4_NL n-gram table,
built-in DFlash 2 + vision tower) — same NVFP4 format family as
`nvidia/Qwen4-35B-A3B-NVFP4`, not the literal NVIDIA file.

## Prerequisites (all verified on this machine, 2026-12-19)

| Requirement                                                         | This machine      |
| ------------------------------------------------------------------- | ----------------- |
| NVIDIA driver R580+ (replies-repeat-forever bug fixed in 615.71.09) | 620.85.02 ✓       |
| CUDA 13 toolkit / cuBLAS (Basalt loads cuBLAS at run time)          | /opt/cuda, 13.5 ✓ |
| glibc ≥ 2.38, AVX2                                                  | 2.44 ✓, ✓         |
| FFmpeg 6–9 (video input)                                            | 9.1 ✓             |
| `uv` (makes the server's Python env; downloads the pack)            | ✓                 |
| RAM for spilled experts + n-gram table (~25–35 GiB above baseline)  | 125 GiB ✓         |
| Disk for release (103 MB) + pack (34.4 GB)                          | 3.1 TB free ✓     |

## Step 0 — Free the VRAM

The unsloth studio server (`llama-server`, ~14.7 GiB VRAM, port 53395) holds
most of the GPU. Stop the model in the studio UI (`http://127.0.0.1:8888`) or
stop studio itself; a killed-but-not-stopped model respawns.

::::warning
This omp session was served by that same llama-server (alias
`SC117/Qwen4-35B-A3B-abliterated-UD-GGUF`) when this step was written;
stopping it cut the chat off until the model was restarted in studio. As of
2026-12-20 the session is served by Basalt itself, so stopping _Basalt_ cuts
the chat off instead. Do this step **last**, from another terminal, after
the notes below are written down.
::::

Verify the card is free before continuing:

```sh
nvidia-smi   # expect no compute processes; ~16 GiB free
```

## Step 1 — Install Basalt

Basalt is already installed on this machine at
`~/Projects/basalt-v0.10.0-linux-x64` (as of 2026-12-20); the steps below
document a fresh install.

```sh
mkdir -p ~/Projects && cd ~/Projects
curl -sLO https://github.com/jesdga95/basalt/releases/download/v0.10.0/basalt-v0.10.0-linux-x64.tar.gz
tar xzf basalt-v0.10.0-linux-x64.tar.gz
cd basalt-v0.10.0-linux-x64
uv sync                 # creates .venv from uv.lock (Python 3.12–3.14)
bin/basalt doctor       # names each missing piece (driver, GPU, cuBLAS, Python packages) with its fix
```

## Step 2 — Download the model pack

```sh
uv tool run --from huggingface-hub hf download jesdga/Qwen4-35B-A3B-Basalt \
  Qwen4-35B-A3B-NVFP4.basalt --local-dir models
```

34.4 GB. The sibling `Qwen4-35B-A3B-MXFP8.basalt` (61.9 GB, MXFP8 experts +
Q8_0 dense, closer to BF16, slower) is the "bigger file" option for cards with
room; not needed here.

## Step 3 — Configure

Write `basalt_config.json` in the Basalt folder:

```json
{
  "version": 2,
  "models": [
    {
      "model": "models/Qwen4-35B-A3B-NVFP4.basalt",
      "alias": "qwen4",
      "gpu": "0",
      "kv": "int8",
      "max-context": 262144
    }
  ],
  "engine": {
    "ple-io": "ram",
    "vision": "dynamic"
  },
  "server": { "port": 8080 }
}
```

Why these settings:

- `kv: "int8"` — the documented recommendation for this model; halves VRAM vs
  the `fp16` default. Only 10 of 40 layers are attention layers (the rest are
  gated delta-net with fixed-size state), so 262144 cells cost ≈ 3 GiB.
- `max-context: 262144` — the 256k target. The engine supports up to
  1,048,576; the KV pool is elastic and grows with conversations.
- `ple-io: "ram"` — locks the 10.73 GiB n-gram table in RAM instead of reading
  its rows from SSD per request. This machine has the RAM to spare; on slower
  media this is the setting that matters most. (Drop to `"direct"` to reclaim
  the RAM; NVMe makes `direct` workable too.)
- `vision: "dynamic"` — images and video through the API; the encoder borrows
  expert-cache slots and holds no VRAM between images. Video needs FFmpeg
  (present). Default video budget is the model's own; `video-max-tokens`
  raises it (max 262144).
- Drafter stays at the pack default (`dmtp`: MTP + DFlash 2) — on by default,
  greedy output identical with drafting off.

## Step 4 — Serve

```sh
cd ~/Projects/basalt-v0.10.0-linux-x64
bin/basalt serve --config basalt_config.json
```

The web page and stats come up at `http://127.0.0.1:8080` at once while the
model loads behind it (`loaded` in the log; `/health` shows load percent).
Engine log: `~/.cache/basalt/<id>/engine.log`.

## Step 5 — Smoke test

```sh
curl -sS http://127.0.0.1:8080/health
curl -sS http://127.0.0.1:8080/v1/chat/completions -H 'Content-Type: application/json' \
  -d '{"model":"qwen4","messages":[{"role":"user","content":"Reply with the word ready."}],"max_tokens":32,"reasoning_effort":"none"}'
```

## Pointing agents at it

OpenAI-compatible: base URL `http://127.0.0.1:8080/v1`, model `qwen4`.
Anthropic-style paths and Kobold are served on the same port. Tool calling and
JSON schemas are held to their grammar by the engine (`grammar` on by default).
`reasoning_effort` accepts `none`, `low`, `high`, `xhigh` (checkpoint default
for thinking is `high`; sampling defaults are the checkpoint's: temp 1.0,
top-p 0.95, top-k 20). No API key needed while bound to 127.0.0.1; add
`--api-key` (command line only) before exposing `--host 0.0.0.0`.

### Pointing the omp harness at it

omp resolves models as `provider/model-id`. `~/.omp/agent/models.yml` already
holds the `unsloth` provider (studio's OpenAI-compatible endpoint on
`:8888/v1`, proxying the GGUF llama-server). The `basalt` provider is staged
alongside it:

```yaml
basalt:
  baseUrl: http://127.0.0.1:8080/v1
  api: openai-completions
  auth: none
  models:
    - id: qwen4
      name: Qwen4-35B-A3B NVFP4 (Basalt)
      reasoning: true
      thinking:
        mode: effort
        efforts: [low, medium, high, xhigh, max]
      input: [text, image]
      contextWindow: 262144
      maxTokens: 32768
```

`maxTokens` is the per-response output ceiling omp stamps on every request to
Basalt (the documented request ceiling for custom OpenAI-compatible models;
thinking tokens draw from the same budget on OpenAI-compatible endpoints).
`contextWindow` is the conversation context. Raise the ceiling if `xhigh`/`max`
answers truncate mid-thought (`end=length` in Basalt's log) — it only needs to
fit inside the context. `omitMaxOutputTokens: true` drops the ceiling and
leaves Basalt's server default (generate until stop or context end).

Confirm it lists: `omp models basalt` (works while Basalt is down). Once
step 4 is serving, select it by:

- one run: `omp --model basalt/qwen4`
- in-session: the `/model` picker → Qwen4-35B-A3B NVFP4 (Basalt)
- permanently: `modelRoles.default: basalt/qwen4` in
  `~/.omp/agent/config.yml` (currently the `unsloth/SC117/…` GGUF model)

First requests fingerprint the endpoint and probe the thinking on/off
encodings (small completions; results cached 30 days). Basalt takes
top-level `reasoning_effort` including `"none"`, so this should resolve
cleanly. If thinking-off leaks or effort is ignored, pin the wire shape with
`type: tensorrt-llm` on the provider — that engine's omp rules are exactly
Basalt's shape (top-level `reasoning_effort`, `"none"` off). Images ride
`input: [text, image]` + Basalt's `--vision dynamic`; video is raw-API-only
(omp chat sends images, not video).

## Monitoring

The `local-llm-monitor` project (`~/Projects/local-llm-monitor`) runs a
dashboard for this server: `./run.sh` → http://127.0.0.1:8090. It polls
Basalt once a second (`/metrics?format=prometheus`, `/v1/status`, `/slots`,
`/api/monitor`) and persists every sample to SQLite (`data/monitor.db`) —
Basalt keeps no time series of its own, only a 100-request ring, so the
monitor is the history. The dashboard shows prompt-ingest and decode tok/s,
VRAM/RAM with their part breakdowns, KV-context and conversation usage,
prefix- and expert-cache hit shares, GPU temp/power/util, per-turn latency,
a flat per-turn timeline (new vs cached prompt tokens, both phase speeds,
draft acceptance) and the health counters. Retention is unlimited; the
footer shows the DB size and a prune control that estimates the reclaim
before you confirm (date cutoff + VACUUM). Details in the project README.

Basalt's own surfaces, for when the dashboard isn't up: the built-in page
(http://127.0.0.1:8080/) is a chat console + request inspector (its
"monitor" tab reads request bodies, not performance);
`/metrics?format=prometheus` for raw gauges/counters; `/v1/status` for load,
machine stats and `last_timings`; `/slots` for live per-slot state;
`GET /api/monitor` for the latest 100 requests with per-request timings.

## Tuning knobs

| Knob                                   | Effect                                                                                                                                                                             |
| -------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `max-running: N` (1–64)                | parallel agent slots; default 1. Each slot reaches the full context; the KV pool grows with conversations. See [Running multiple agents](#running-multiple-agents-parallel-slots). |
| `kv: "nvfp4"`                          | ~40% less KV than int8 (7.0 vs 11.8 KB/token); costs +0.004–0.008 KLD. Try after int8 is stable.                                                                                   |
| `idle-sleep` / `idle-unload` (seconds) | free VRAM when idle — useful if the studio server must coexist on this GPU later.                                                                                                  |
| `--drafter mtp` / `--spec 0`           | drafting variants; `--spec 0` off. DFlash 2 is much faster on structured output, slightly slower on prose.                                                                         |
| `expert-profile-save`                  | persists the learned expert placement between starts.                                                                                                                              |
| `stall-seconds`                        | raise if prompt layers read experts from SSD (only relevant with `ple-io direct`).                                                                                                 |

## Running multiple agents (parallel slots)

One request runs at a time by default. To give each agent its own context
window, add `"max-running": N` (1–64) to the `engine` block of
`basalt_config.json`:

- **Slots and queue.** N slots come from one elastic KV pool; each slot holds
  one conversation up to the full `--max-context`. Requests beyond N wait in
  arrival order; a running slot that cannot grow is preempted — its cells go
  to RAM and come back as they were.
- **Affinity matters.** An agent's turns stay on its slot only when the
  request names a session: a built-in header (`x-session-id`,
  `x-claude-code-session-id`, `x-opencode-session-id`, …) or `session_id` in
  the body; custom names go in `session-headers`. Without one, Basalt routes
  by longest shared prefix, then LRU — stable in practice, not guaranteed.
  Subagents may share the parent's session id or carry their own; each
  conversation keeps the slot its K/V is in.
- **Memory math.** The pool backs what conversations actually use: int8 KV
  ≈ 11.8 KB/token, so a full 262k conversation ≈ 2.9 GiB and a 32k agent
  ≈ 0.4 GiB. The start-up `kv` line and `/v1/status`'s
  `context.elastic_kv_ceiling` state what the card backs. KV and the expert
  cache trade VRAM with each other: slots near max-context push experts to
  RAM/PCIe and slow every decode. On 16 GB, several moderate-context agents
  are cheap; every agent sitting at 256k is not. Qwen4 warns at start when
  the ceiling estimate falls short of max-context — then lower
  `max-context` or the slot count.
- **Floor vs elastic.** `kv-pool: <tokens>` (or `full` = max-running ×
  max-context) pre-allocates a floor: flat VRAM, no parking churn, but the
  expert cache shrinks by exactly that much; a floor that does not fit is
  refused with the largest that does. The default (`true`) grows and shrinks
  with conversations — the right choice on this card.
- **More conversations than slots.** `conversation-cache-mib: N` parks idle
  conversations in RAM so slot switches do not lose state (default off; with
  it off, displaced conversations move to RAM one at a time while free RAM
  allows).
- **Throughput.** Aggregate tok/s grows sub-linearly with slots (5090
  reference, structured: 1→1,059, 4→2,398, 8→3,386); batch windows make each
  agent slower than solo. Size from `/metrics?format=prometheus`: queue
  time, `basalt_kv_refused_total`, preemptions, KV fill.

## Expected performance

Community medians (conversation, NVFP4 + DFlash 2 on Basalt, from the
RepoChad video's sources, checked 2026-12-17): RTX 5080 16 GB **334 tok/s**,
5070 Ti 16 GB 291, 5060 Ti 16 GB 175. A 5090 reads 16K prompts at ~32K tok/s;
this machine spills experts to RAM, so expect somewhat less than the 5080
median. Per-request expert-cache hit (`hit=`) and PCIe share (`pcie=`) print
in the **server console's `done` line** — the stdout of `basalt serve`, e.g.
`[server] s1 done pp=96/89c 0.1s tg=1720 119.6t/s ttft=0.1s end=stop
hit=89.7% pcie=39.3%` — not in engine.log. The engine log (`~/.cache/basalt/
<id>/engine.log`) carries the per-request
`prompt N tokens = X reused + Y read in … (… tok/s), Z generated in … (… tok/s)`
line and a `decode expert cache hit rate: X% (hits / lookups)` line after
each request. Prefill of very long prompts is the slow part; conversation
checkpoints (`prompt-cache`, on by default) make multi-turn agents skip
re-reads.

## Troubleshooting

- `bin/basalt doctor` — one line per missing piece with its fix; `serve`
  re-runs the checks before starting.
- Exit code 78 at start — the settings were refused (KV floor, context or
  slots do not fit); the log names what does not fit. Lower `max-context` or
  `max-running`.
- Replies repeat forever — driver bug fixed in 615.71.09; this machine is on
  620.85.02, so only relevant after a driver downgrade.
- Startup OOM / expert refusals — the log names free RAM and what the tier
  needed; drop `ple-io` to `direct` (frees 10.73 GiB) or lower `max-context`.
- Studio server respawns and eats VRAM — stop it in studio, or run Basalt
  with `min-free-vram-mib` and let it wait; `POST /pause {"unload":true}` on
  Basalt's port yields the GPU back temporarily.
- Metrics for sizing: `curl 'http://127.0.0.1:8080/metrics?format=prometheus'`
  (queue time, KV refusals, preemptions, VRAM per card).

## Why not vLLM (the road not taken)

Nvidia's literal file (`nvidia/Qwen4-35B-A3B-NVFP4`, 46.9 GB) needs a vLLM
**nightly** (0.36.0rc1; stable 0.35.0 cannot load the checkpoint — support
landed 2026-12-04, PR #71659). On sm_120 the kernel-selection machinery is in
active flux (open capability-gate PR #75563, CUDA-graph wedges under sustained
load #52540/#54331, silent Marlin W4A16 fallback #47749), vLLM has no
hot-expert cache, so the ~26.4 GiB of GPU-resident remainder streams over
PCIe every token (est. 30–80 tok/s on this card), and video support is
unconfirmed. Basalt is purpose-built for sm_120 with adaptive expert spilling
to RAM — the measured ~334 tok/s on the same card class is 4–10× that. If
multi-user/agent _serving_ ever becomes the goal, revisit vLLM or SGLang with
RadixArk's file (newer drafter, calibrated scales); the vLLM recipe lives in
the scout research of 2026-12-19 (recipes.vllm.ai/Qwen/Qwen4-35B-A3B.md is the
upstream starting point).

## Sources

- Basalt quick start and Qwen4 pack: github.com/jesdga95/basalt (README,
  docs/models/qwen4-35b-a3b.md, docs/configuration/index.md, docs/running.md)
- File comparison and 5080 speed medians: youtu.be/T04foWtVWus (RepoChad,
  2026-12-17) and its linked community runs
- NVIDIA checkpoint card: huggingface.co/nvidia/Qwen4-35B-A3B-NVFP4
- vLLM status: recipes.vllm.ai/Qwen/Qwen4-35B-A3B.md, vllm-project/vllm
  PRs #71659, #75563, issues #52540/#54331, #47749
- Monitor project: `~/Projects/local-llm-monitor` (README, docs/future-work.md);
  Basalt observability surface verified against the live server 2026-12-20
