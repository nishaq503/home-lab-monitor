# Engine metric surfaces for the shortlisted engines

Research for the feature-wave chart map (issue #27, ticket #28). What each shortlisted
Engine exposes for the monitor to collect — `/metrics` names and types, other poll
endpoints, auth, version-churn risk — and how each fits the `EngineCollector` trait +
`BasaltCollector` pattern (ADR-0002 seam 3) against today's 52 tick columns.

Method: Basalt read from this repo (`src-tauri/src/collector.rs`,
`src-tauri/src/store.rs`, README, `docs/future-work.md`, `docs/local-llm.md`) and the
upstream engine (github.com/jesdga95/basalt, v0.10.0 per `docs/local-llm.md`). The four
external engines verified against primary sources only: engine docs, engine source
(fetched 2026-12-21 from each repo's `main`/`master`), and GitHub PR state via `gh`.

## Ticket-premise corrections (verified 2026-12-21)

Three premises in the ticket did not survive verification:

1. **Ollama's native `/metrics` is NOT merged.** PR
   [ollama/ollama#16998](https://github.com/ollama/ollama/pull/16998) ("server: add
   metrics endpoint") was created 2026-07-01 and is still **OPEN** with
   `mergeable: CONFLICTING` as of its last update 2026-11-21 (`gh pr view 16998
--repo ollama/ollama`). A search for merged metrics PRs finds nothing comparable.
   Ollama's official docs have no `/metrics` page. The metric list below is the PR's
   _proposed_ surface, not shipped behavior.
2. **llama.cpp exposes 25 `llamacpp:` series, not ~15.** The current server README
   table grew a `prompt_cache_disk_*` family (8 series, needs `--cache-disk`) and a
   per-position spec-decode series since the ticket was written.
3. **The "3-tier taxonomy Core/Operational/Diagnostic" is not in the current
   llama.cpp source or README** — no match in `tools/server/` or the docs. Treat it as
   unverified (possibly from an older doc or a design discussion).

Also verified-against-source details the ticket got right but worth pinning: llama.cpp
`prompt_tokens_total` **excludes** cached tokens
(`tools/server/server-common.h`: `bucket prompt; // only processed tokens, cached ones
are counted separately below`), so cache hit ratio = `cached / (cached + total)`; and
per-slot `n_prompt_tokens` / `n_prompt_tokens_processed` / `n_prompt_tokens_cache`
exist in `server_slot::to_json` (`tools/server/server-context.cpp`), emitted only when
a task is assigned to the slot.

---

## 1. Basalt — today's baseline

Basalt (v0.10.0, [jesdga95/basalt](https://github.com/jesdga95/basalt)) is the engine
the monitor polls today: once per tick, four HTTP GETs, no auth while bound to
127.0.0.1 (`docs/local-llm.md`; `--api-key` is a CLI-only flag before exposing
`--host 0.0.0.0`).

### Poll endpoints

| Endpoint                         | Role in harvest                                      | Failure mode                      |
| -------------------------------- | ---------------------------------------------------- | --------------------------------- |
| `GET /metrics?format=prometheus` | All tick gauge/counter values                        | Fails the tick                    |
| `GET /v1/status`                 | Load state, uptime, activity, context, machine stats | Fails the tick                    |
| `GET /slots`                     | Live per-slot state (first object only)              | Best-effort; never fails the tick |
| `GET /api/monitor`               | Request ring (latest 100) → Turn rows                | Best-effort; never fails the tick |

`/health` also exists (load percent during model load) but is not polled.

### Slot fields used (`/slots`)

`tok_s`, `ctx_used`, `reused`, `state` (`prefill`/`decoding`/`reading`/`generating`).

### Status fields used (`/v1/status`)

`model`, `engine`, `loaded`, `loading`, `asleep`, `uptime_s`,
`concurrency.running`, `activity.requests`, `activity.in_flight`, `context.*`.

### Collected metrics → tick columns

Every family below is summed over label sets (`Metrics::total`) or split by label
(`Metrics::by_label`) in `build_tick` (`src-tauri/src/collector.rs:412-508`); the 52
numeric/string columns are the `Tick` struct (`src-tauri/src/store.rs:169-277`). Types
inferred from naming (`_total` = counter, rates/values = gauge) — the collector sums
everything regardless of type.

| Basalt metric                                                            | Labels                            | Type         | Tick columns                                                                   |
| ------------------------------------------------------------------------ | --------------------------------- | ------------ | ------------------------------------------------------------------------------ |
| `basalt_prefill_tokens_per_second`                                       | —                                 | gauge (rate) | `prefill_tok_s`                                                                |
| `basalt_decode_tokens_per_second`                                        | —                                 | gauge (rate) | `decode_tok_s`                                                                 |
| `basalt_kv_cache_used_tokens` / `_capacity_tokens` / `_used_tokens_peak` | —                                 | gauge        | `kv_used`, `kv_capacity`, `kv_peak`                                            |
| `basalt_max_context_tokens`                                              | —                                 | gauge        | `max_context`                                                                  |
| `basalt_prefix_cache_hit_tokens_total` / `_query_tokens_total`           | —                                 | counter      | `cache_pct` (derived %)                                                        |
| `basalt_gpu_memory_used_bytes` / `_total_bytes` / `_used_bytes_peak`     | —                                 | gauge        | `gpu_used`, `gpu_total`, `gpu_peak`                                            |
| `basalt_gpu_memory_part_bytes`                                           | `part=experts\|kv\|other`         | gauge        | `gpu_experts`, `gpu_kv`, `gpu_other`                                           |
| `basalt_gpu_utilization_ratio` / `_temperature_celsius` / `_power_watts` | —                                 | gauge        | `gpu_util`, `gpu_temp`, `gpu_power`                                            |
| `basalt_ram_used_bytes` / `_total_bytes`                                 | —                                 | gauge        | `ram_used`, `ram_total`                                                        |
| `basalt_ram_part_bytes`                                                  | `part=experts\|page_cache\|other` | gauge        | `ram_experts`, `ram_page_cache`, `ram_other`                                   |
| `basalt_gpu_expert_slots`                                                | —                                 | gauge        | `expert_slots`                                                                 |
| `basalt_expert_lookups_total`                                            | `tier=vram\|ram\|ssd\|peer`       | counter      | `look_vram`, `look_ram`, `look_ssd`, `look_peer`, `expert_hit_pct` (derived %) |
| `basalt_preemptions_total`                                               | —                                 | counter      | `preemptions_total`                                                            |
| `basalt_requests_preempted`                                              | —                                 | gauge        | `preempted_now`                                                                |
| `basalt_kv_refused_total`                                                | `reason=admit\|grow`              | counter      | `kv_refused_admit`, `kv_refused_grow`                                          |
| `basalt_queue_refused_total`                                             | `reason=full\|timeout`            | counter      | `queue_refused_full`, `queue_refused_timeout`                                  |
| `basalt_requests_running` / `_waiting`                                   | —                                 | gauge        | `running`, `waiting`                                                           |
| `basalt_request_slots`                                                   | —                                 | gauge        | `slots`                                                                        |
| `basalt_conversation_cache_parked` / `_bytes`                            | —                                 | gauge        | `conv_parked`, `conv_bytes`                                                    |
| `basalt_conversation_cache_restores_total` / `_evictions_total`          | —                                 | counter      | `conv_restores`, `conv_evictions`                                              |
| `basalt_draft_tokens_total` / `_accepted_total`                          | —                                 | counter      | `draft_total`, `draft_accepted`, `draft_acc_pct` (derived %)                   |
| `basalt_prompt_tokens_total` / `_generation_tokens_total`                | —                                 | counter      | `prompt_tokens_total`, `generation_tokens_total`                               |

Derived (not raw metrics): `model_state` (`derive_state` from status + slot),
`uptime_s`, `requests_total`, `in_flight` (from `/v1/status`), `slot_tok_s`, `slot_ctx`,
`slot_reused` (from `/slots`). That is the 52-column set (README "What it records").

### Turn fields (`/api/monitor` ring → `turn_row`, collector.rs:512-546)

`id`, `started_at`, `finished_at`, `state`, `http_status`, `path`, `stream`, `error`,
`usage.prompt_tokens`, `usage.prompt_tokens_details.cached_tokens`,
`usage.completion_tokens`, `usage.completion_tokens_details.reasoning_tokens`,
`timings.{prompt_n, cache_n, prompt_ms, prompt_per_second, predicted_n, predicted_ms,
predicted_per_second, draft_n, draft_n_accepted}`, `wallclock_s`, `first_token_s`.
The ring keeps only the latest 100 requests; the monitor upserts every tick so stored
history outlives it.

### Known Basalt gaps (exposed but uncollected, `docs/future-work.md`)

- **PCIe share**: `/metrics` JSON carries `requests[].pcie_share` and per-GPU
  `pcie_rx_mb`/`pcie_tx_mb` history; not collected.
- **Conversation-cache disk tier**: `basalt_conversation_disk_*` appears with
  `--conversation-cache-disk-mib`; not collected.
- **Session ids absent**: `/api/monitor` records carry no conversation/session id —
  turns are ordered, not grouped.
- **Histograms**: Basalt exposes TTFT / queue-time / request-duration histograms; only
  per-turn TTFT and wall clock are stored. Quantile panels need histogram parsing.
- **Counter resets**: cumulative counters restart with Basalt; raw-counter charts dip.

### Churn risk

Low-medium and _owned_: Basalt is the user's own stack (same author family as the
model packs), the monitor pins its output through the parity harness
(`src-tauri/tests/parity/baseline/`), and column names are Basalt-shaped by design. Upstream
release notes (jesdga95/basalt) are the only churn source.

### Collector-fit

This _is_ the pattern: `BasaltCollector` (collector.rs:215-308) holds every
Basalt-specific fact — the four endpoints, the `basalt_*` family names, the label
vocabularies, the status/slot JSON shapes. Store, poll loop (`Poller`), and dashboard
stay engine-agnostic. Everything below is measured against this baseline.

---

## 2. Ollama

### `/metrics` — proposed, NOT shipped

The only primary source is
[PR ollama/ollama#16998](https://github.com/ollama/ollama/pull/16998) (open,
conflicting; created 2026-07-01, last updated 2026-11-21). Its body specifies an
opt-in Prometheus endpoint gated on `OLLAMA_METRICS=1`, deliberately without a
Prometheus-client dependency tree:

| Metric (proposed)                     | Type (per PR) | Tells you               | Basalt equivalent / GAP                          |
| ------------------------------------- | ------------- | ----------------------- | ------------------------------------------------ |
| `ollama_requests_queued`              | gauge         | Queue depth             | ≈ `waiting`                                      |
| `ollama_queue_capacity`               | gauge         | Queue ceiling           | ≈ `slots` (capacity sense)                       |
| `ollama_models_loaded`                | gauge         | Loaded model count      | ≈ `loaded` (status)                              |
| `http_requests_total`                 | counter       | HTTP request rate       | ≈ `requests_total` (status activity)             |
| `ollama_total_duration_seconds`       | counter       | Total request time      | GAP (histogram material only)                    |
| `ollama_load_duration_seconds`        | counter       | Model load / cold start | GAP — closest is conversation-restore time       |
| `ollama_prompt_eval_total`            | counter       | Prompt tokens           | ≈ `prompt_tokens_total`                          |
| `ollama_prompt_eval_duration_seconds` | counter       | Prefill time            | GAP as a rate; derivable                         |
| `ollama_eval_total`                   | counter       | Generated tokens        | ≈ `generation_tokens_total`                      |
| `ollama_eval_duration_seconds`        | counter       | Decode time             | GAP as a rate; derivable                         |
| `ollama_build_info`                   | gauge (info)  | Version label           | GAP                                              |
| `ollama_peak_memory_bytes`            | gauge         | Peak memory             | ≈ `gpu_peak`-style peak, but not GPU-partitioned |

What it **lacks** vs Basalt's 52 columns: KV/cache state (no prefix-cache metrics at
all), GPU memory/temp/power/util, preemptions, refusals, expert/conversation tiers,
drafting, per-slot state, KV capacity. It also lacks TTFT/ITL histograms — durations
are cumulative counters, so quantiles are impossible.

### What ships today (stable surface)

- **Per-response usage fields** —
  [docs.ollama.com/api/usage](https://docs.ollama.com/api/usage): `total_duration`,
  `load_duration`, `prompt_eval_count`, `prompt_eval_duration`, `eval_count`,
  `eval_duration`, plus token counts, on every `/api/generate` and `/api/chat`
  response. **Caveat for a passive poller**: these are visible only to the client
  that made the request — the monitor cannot see turns generated by other clients,
  so they cannot feed a Turns table the way `/api/monitor` does.
- **`GET /api/ps`** — loaded models with `expires_at` (keep-alive) and `size_vram`
  ([docs.ollama.com/api/ps](https://docs.ollama.com/api/ps)). Closest thing to a
  "slots/loaded" poll; no per-slot processing state, no tok/s.
- **`GET /api/tags`** — installed models
  ([docs.ollama.com/api/tags](https://docs.ollama.com/api/tags)).
- **`GET /api/version`** — server version.
- No `/v1/status`, `/slots`, or request-ring equivalent. No TTFT anywhere.

### Auth

None for the local API on `localhost:11434`
([docs.ollama.com/api/authentication](https://docs.ollama.com/api/authentication));
API keys are a cloud-ollama.com concept.

### Version-churn risk

High for `/metrics` (unmerged PR, names may shift before merge; a competing OTEL
attempt #11159 was abandoned), low for the `/api/*` endpoints and per-response usage
fields (stable for years, OpenAPI-documented).

### Apple Silicon

Runs natively; MLX-powered on Apple Silicon since the 2026-03-30 preview
([ollama.com/blog/mlx](https://ollama.com/blog/mlx)), default for supported models
from v0.40.0.

### Collector-fit

If #16998 merges, Ollama is the _easiest_ collector: one Prometheus endpoint, no auth,
plain text — `parse_prometheus` works unchanged. But the mapping is thin: ~5 of
Basalt's 52 columns have equivalents, and there is no turn source at all (per-response
fields are client-side). A polling monitor gets queue depth, load duration, and token
totals — nothing about KV, cache, GPU hardware, or per-turn latency distributions.

---

## 3. llama.cpp (`llama-server`)

Source of truth:
[tools/server/README.md](https://github.com/ggml-org/llama.cpp/blob/master/tools/server/README.md),
[unit test](https://github.com/ggml-org/llama.cpp/blob/master/tools/server/tests/unit/test_metrics.py),
`server-common.h` / `server-context.cpp` (fetched from master 2026-12-21).

### `/metrics`

Enabled with `--metrics` (env `LLAMA_ARG_ENDPOINT_METRICS=1`), **off by default**;
when disabled the endpoint answers HTTP 501 with a
`not_supported_error` JSON body. In router mode every request needs
`?model={model_id}` (400 without). The endpoint is exempt from task routing (never
triggers model reload or resets the idle timer), same as `/health`, `/props`,
`/models`.

Current series (README table + test file; 25 in the table, plus
`prompt_tokens_cached_total` which the test asserts but the README table omits):

| Metric                                                   | Type    | Tells you                                        | Basalt equivalent / GAP                                        |
| -------------------------------------------------------- | ------- | ------------------------------------------------ | -------------------------------------------------------------- |
| `llamacpp:prompt_tokens_total`                           | counter | Prompt tokens processed (**excludes cached**)    | ≈ `prompt_tokens_total` (semantics differ: Basalt's includes?) |
| `llamacpp:prompt_tokens_cached_total`                    | counter | Prompt tokens reused from cache                  | ≈ `cache_n`-style cached count; feeds hit ratio                |
| `llamacpp:prompt_seconds_total`                          | counter | Prompt process time                              | GAP as rate; derivable                                         |
| `llamacpp:prompt_tokens_seconds`                         | gauge   | Average prompt throughput tok/s                  | ≈ `prefill_tok_s`                                              |
| `llamacpp:tokens_predicted_total`                        | counter | Generation tokens                                | ≈ `generation_tokens_total`                                    |
| `llamacpp:tokens_predicted_seconds_total`                | counter | Predict process time                             | GAP as rate; derivable                                         |
| `llamacpp:predicted_tokens_seconds`                      | gauge   | Average generation throughput tok/s              | ≈ `decode_tok_s`                                               |
| `llamacpp:requests_processing`                           | gauge   | Requests in flight                               | ≈ `running` / `in_flight`                                      |
| `llamacpp:requests_deferred`                             | gauge   | Deferred (queued) requests                       | ≈ `waiting`                                                    |
| `llamacpp:n_tokens_max`                                  | counter | High-water context size observed                 | ≈ `kv_peak` (tokens)                                           |
| `llamacpp:n_decode_total`                                | counter | `llama_decode()` calls                           | GAP (batching cadence)                                         |
| `llamacpp:n_busy_slots_per_decode`                       | gauge   | Avg busy slots per decode call                   | GAP (batch efficiency)                                         |
| `llamacpp:kv_preemptions_total`                          | counter | KV-full preemptions                              | ≈ `preemptions_total`                                          |
| `llamacpp:kv_preempted_tokens_total`                     | counter | Tokens whose KV was freed                        | GAP                                                            |
| `llamacpp:spec_decode_num_drafts_total`                  | counter | Verification steps                               | ≈ `draft_total`-adjacent                                       |
| `llamacpp:spec_decode_num_draft_tokens_total`            | counter | Draft tokens generated                           | ≈ `draft_total`                                                |
| `llamacpp:spec_decode_num_accepted_tokens_total`         | counter | Drafts accepted                                  | ≈ `draft_accepted` → `draft_acc_pct`                           |
| `llamacpp:spec_decode_num_accepted_tokens_per_pos_total` | counter | Acceptance per draft position (`position` label) | GAP (finer than Basalt)                                        |
| `llamacpp:prompt_cache_disk_saves_total`                 | counter | Prompts saved to disk cache                      | ≈ `conv_restores`-family (disk tier events)                    |
| `llamacpp:prompt_cache_disk_save_bytes_total`            | counter | Bytes written                                    | ≈ conversation-cache bytes                                     |
| `llamacpp:prompt_cache_disk_save_seconds_total`          | counter | Save time                                        | GAP                                                            |
| `llamacpp:prompt_cache_disk_loads_total`                 | counter | Prompts loaded from disk cache                   | ≈ `conv_restores`                                              |
| `llamacpp:prompt_cache_disk_load_bytes_total`            | counter | Bytes read                                       | GAP                                                            |
| `llamacpp:prompt_cache_disk_load_seconds_total`          | counter | Load time                                        | GAP                                                            |
| `llamacpp:prompt_cache_disk_evictions_total`             | counter | Files evicted (max-size)                         | ≈ `conv_evictions`                                             |
| `llamacpp:prompt_cache_disk_skips_total`                 | counter | Saves skipped, `reason=lora\|min_tokens\|quota`  | ≈ refusal-by-reason family                                     |
| `llamacpp:prompt_cache_disk_files`                       | gauge   | Files in cache dir                               | GAP                                                            |
| `llamacpp:prompt_cache_disk_bytes`                       | gauge   | Cache dir size                                   | GAP                                                            |

Disk-cache series read 0 without `--cache-disk`; spec-decode series read 0 when
drafting is off. What llama.cpp **lacks** vs Basalt: KV used/capacity (only the
high-water `n_tokens_max`), GPU memory/temp/power/util, RAM tiers, expert lookups,
conversation-cache parked state, request-slot count, refusal counters for KV/queue
admission, TTFT/queue/duration histograms (no histogram type at all — everything is
counter/gauge).

### `/slots`

Enabled by default (disable: `--no-slots`); `?fail_on_no_slot=1` turns it into a 503
probe. Per-slot JSON (from `server_slot::to_json`, server-context.cpp): `id`, `n_ctx`,
`speculative`, `is_processing`, and — only when a task is assigned — `id_task`,
`n_prompt_tokens`, `n_prompt_tokens_processed`, `n_prompt_tokens_cache`, `params`,
`next_token{n_remain, n_decoded}`. This is the closest analog to Basalt's `/slots`
(`ctx_used` ≈ `n_prompt_tokens`, `reused` ≈ `n_prompt_tokens_cache`), but with no
`tok_s` and no processing-state string.

### Other endpoints

`GET /health` (public, no API-key check; `/v1/health` also works), `GET /props`
(includes sleeping status), `GET /models`, `GET /root`. No request-ring equivalent —
per-request timings exist only in OAI-completion responses (`timings` object:
`prompt_n`, `prompt_ms`, `predicted_n`, `predicted_ms`, speeds, `tokens_cached`) and
are visible only to the requesting client.

### Auth

Optional: `--api-key KEY` (comma-separated list, env `LLAMA_API_KEY`) or
`--api-key-file`. Loopback deployments typically run without.

### Version-churn risk

Medium. Fast-moving repo; the metrics surface has grown within recent memory
(disk-cache family, per-position spec-decode), the server moved from
`examples/server/` to `tools/server/`, and router mode adds a `?model=` requirement.
Names inside the `llamacpp:` namespace have been stable, but the README/test drift
(`prompt_tokens_cached_total` missing from the table) shows docs lag code. Pin the
series list against the running binary, not the README.

### Apple Silicon

Metal is enabled by default on macOS
([docs/build.md](https://github.com/ggml-org/llama.cpp/blob/master/docs/build.md),
"Metal Build"). Runs natively.

### Collector-fit

The **closest structural match** to `BasaltCollector`: `/metrics` (Prometheus text,
same parser) + `/slots` (per-slot JSON, same best-effort pattern) + `/health`/`/props`
standing in for `/v1/status`. Gaps to design around: no status ring → no Turns rows;
no KV capacity gauge → `kv_capacity`/`max_context` NULL; no GPU hardware metrics →
the whole VRAM/RAM/temp/power column group NULL unless sourced externally (DCGM or
`nvidia-smi`); hit ratio needs the `cached/(cached+total)` derivation, not Basalt's
`hit/query` pair.

---

## 4. vLLM

Source of truth:
[docs/usage/metrics.md](https://github.com/vllm-project/vllm/blob/main/docs/usage/metrics.md)
(rendered at [docs.vllm.ai](https://docs.vllm.ai/en/latest/usage/metrics.html)),
`vllm/v1/metrics/loggers.py` (44 metric definitions), `vllm/v1/metrics/spec_decode.py`
(fetched from main 2026-12-21). Dashboard-surface detail for connector families is
already captured in `.scratch/research-llm-dashboards.md`.

### `/metrics`

Exposed by default on the OpenAI-compatible API server — no flag needed. Auth:
optional `--api-key` (`vllm/entrypoints/common/cli_args.py`). No request-ring,
`/slots`, or `/v1/status` equivalent; `/health` is the liveness probe.

Core families (types verified in `loggers.py`):

| Metric                                                                                   | Type                | Tells you                                       | Basalt equivalent / GAP                                                          |
| ---------------------------------------------------------------------------------------- | ------------------- | ----------------------------------------------- | -------------------------------------------------------------------------------- |
| `vllm:num_requests_running`                                                              | gauge               | Running requests                                | ≈ `running`                                                                      |
| `vllm:num_requests_waiting`                                                              | gauge               | Queued requests                                 | ≈ `waiting`                                                                      |
| `vllm:num_requests_waiting_by_reason`                                                    | gauge               | Queue depth split by reason                     | GAP (finer than Basalt)                                                          |
| `vllm:kv_cache_usage_perc`                                                               | gauge               | KV cache utilization %                          | ≈ `kv_used/kv_capacity` as a ratio                                               |
| `vllm:engine_sleep_state`                                                                | gauge               | Sleep state                                     | ≈ `asleep`                                                                       |
| `vllm:corrupted_requests` / `watermark_requests`                                         | gauge (conditional) | Health signals                                  | GAP                                                                              |
| `vllm:prefix_cache_queries` / `_hits`                                                    | counter             | Prefix-cache traffic                            | ≈ `query_tokens_total`/`hit_tokens_total` (requests, not tokens)                 |
| `vllm:external_prefix_cache_queries` / `_hits`                                           | counter             | External (connector) cache                      | GAP                                                                              |
| `vllm:prompt_tokens` / `generation_tokens`                                               | counter             | Token totals                                    | ≈ `prompt_tokens_total`/`generation_tokens_total`                                |
| `vllm:prompt_tokens_by_source`                                                           | counter             | Prompt tokens by source                         | GAP                                                                              |
| `vllm:prompt_tokens_cached` / `_by_source`                                               | counter             | Cached tokens **by tier: device/host/disk/p2p** | Finer than Basalt's single `cache_pct`; maps to the expert-tier idea             |
| `vllm:num_preemptions`                                                                   | counter             | Preemptions                                     | ≈ `preemptions_total`                                                            |
| `vllm:admission_rejections`                                                              | counter             | Refused admissions                              | ≈ `kv_refused_*`/`queue_refused_*` (one counter)                                 |
| `vllm:request_success`                                                                   | counter             | Completed requests by finish reason             | GAP (outcome-by-reason)                                                          |
| `vllm:time_to_first_token_seconds`                                                       | histogram           | TTFT distribution                               | GAP as stored data — Basalt exposes TTFT histograms too but stores only per-turn |
| `vllm:inter_token_latency_seconds`                                                       | histogram           | ITL distribution                                | GAP                                                                              |
| `vllm:request_time_per_output_token_seconds`                                             | histogram           | TPOT distribution                               | GAP                                                                              |
| `vllm:e2e_request_latency_seconds`                                                       | histogram           | End-to-end latency                              | ≈ per-turn `wallclock_s`, but as distribution                                    |
| `vllm:request_queue_time_seconds`                                                        | histogram           | Queue wait                                      | GAP (Basalt exposes uncollected)                                                 |
| `vllm:request_inference_time_seconds` / `_prefill_time_seconds` / `_decode_time_seconds` | histogram           | Phase breakdown                                 | GAP                                                                              |
| `vllm:request_prompt_tokens` / `_generation_tokens` / `_max_num_generation_tokens`       | histogram           | Workload shape                                  | GAP                                                                              |
| `vllm:request_num_preemptions`                                                           | histogram           | Per-request preemption count                    | GAP                                                                              |
| `vllm:request_prefill_kv_computed_tokens`                                                | histogram           | KV computed per request                         | GAP                                                                              |
| `vllm:iteration_tokens_total` / `cudagraph_step_tokens` / `cudagraph_padding_tokens`     | histogram           | Per-step token counts                           | GAP                                                                              |
| `vllm:lora_requests_info` / `cache_config_info`                                          | gauge (info)        | Config info                                     | GAP                                                                              |

Speculative decoding (`vllm/v1/metrics/spec_decode.py`):
`vllm:spec_decode_num_draft_tokens_total`, `_num_accepted_tokens_total`,
`_num_drafts_total`, plus per-position
`_num_accepted_tokens_per_pos_total` / `_num_draft_tokens_per_pos_total` — the same
family shape as llama.cpp's, and ≈ Basalt's `draft_total`/`draft_accepted`.

Conditional families (feature-gated, per docs): NIXL KV connector, HiSparse
(`host_cache_usage_perc`, pending transfers, `host_to_device_bytes`), SimpleCPU
Offload (`load_blocks_total`, `save_outcomes_total`, `used_blocks`/`capacity_blocks`),
KV block lifetime/idle/reuse-gap histograms (`--kv-cache-metrics`), MFU
(`--enable-mfu-metrics`), custom histogram buckets (`--custom-histogram-buckets`).
These map onto Basalt's memory-tier story (parked/restored/expert tiers) in a
offload-heavy deployment.

What vLLM **lacks** vs Basalt: GPU memory/temp/power/util (nothing hardware-side —
those come from DCGM externally), RAM tiers, expert lookups/slots, conversation-cache
state, request-slot count, KV used/capacity in tokens (only the % gauge), per-turn
records (histograms only), TTFT as a stored scalar.

### Version-churn risk

Medium-high but _managed_: vLLM documents a deprecation policy (deprecated in X.Y,
hidden in X.Y+1 with `--show-hidden-metrics-for-version`, removed in X.Y+2), and the
V0→V1 era already renamed `gpu_cache_usage_perc` → `kv_cache_usage_perc` (noted in
`.scratch/research-llm-dashboards.md`). Conditional families appear/disappear with
flags. Verify names against the running version before pinning queries.

### Apple Silicon

Runs via the community plugin
[vllm-project/vllm-metal](https://github.com/vllm-project/vllm-metal) (MLX compute
backend, Metal GPU; [docs](https://docs.vllm.ai/projects/vllm-metal/en/latest/),
linked from vLLM's own install docs). Core vLLM does not run on macOS natively.

### Collector-fit

Prometheus text at a default-on `/metrics` → parser generalizes. But vLLM is the
_widest_ surface and the _least_ Basalt-shaped: most of its value is histograms
(Basalt stores none of them today) and tier-labeled cache counters (Basalt has
`expert_lookups_total{tier}` but vLLM's is prompt-token caching). A vLLM collector
wants a different tick shape — ratios and derived rates (`rate()` equivalents), not
52 summed scalars — and histogram parsing (the gap `docs/future-work.md` already
flags for Basalt) becomes mandatory, not optional.

---

## 5. SGLang

Source of truth:
[docs/references/production_metrics.mdx](https://github.com/sgl-project/sglang/blob/main/docs/docs/references/production_metrics.mdx),
`python/sglang/srt/observability/metrics_collector.py` (~3000 lines, 100+ metric
definitions), `http_request_metrics.py`, `scheduler_stage_metrics.py`,
`rust/sglang-server/src/api_server/core/metrics.rs`, `examples/monitoring/README.md`
(fetched from main 2026-12-21).

### `/metrics`

Enabled with `--enable-metrics`
([examples/monitoring/README.md](https://github.com/sgl-project/sglang/blob/main/examples/monitoring/README.md)
launches with it; default server port 30000). Auth: optional `--api-key`
(`python/sglang/srt/server_args.py`). Other poll endpoints: `/health`,
`/get_server_info`. No request-ring equivalent.

Core series (verified in the docs' exposition example + collector source):

| Metric                                                                                                | Type      | Tells you                                                                                                         | Basalt equivalent / GAP                        |
| ----------------------------------------------------------------------------------------------------- | --------- | ----------------------------------------------------------------------------------------------------------------- | ---------------------------------------------- |
| `sglang:prompt_tokens_total`                                                                          | counter   | Prefill tokens                                                                                                    | ≈ `prompt_tokens_total`                        |
| `sglang:generation_tokens_total`                                                                      | counter   | Generation tokens                                                                                                 | ≈ `generation_tokens_total`                    |
| `sglang:cached_tokens_total`                                                                          | counter   | Cache-hit tokens (Rust frontend labels by `cache_source` tier)                                                    | ≈ cached-token count; tier labels finer        |
| `sglang:num_requests_total` / `num_aborted_requests_total`                                            | counter   | Request outcomes                                                                                                  | ≈ `requests_total` + GAP (aborts)              |
| `sglang:spec_verify_calls_total`                                                                      | counter   | Spec-decode verifications                                                                                         | GAP                                            |
| `sglang:num_running_reqs`                                                                             | gauge     | Running requests                                                                                                  | ≈ `running`                                    |
| `sglang:num_queue_reqs`                                                                               | gauge     | Queued requests                                                                                                   | ≈ `waiting`                                    |
| `sglang:num_used_tokens`                                                                              | gauge     | KV tokens in use                                                                                                  | ≈ `kv_used`                                    |
| `sglang:token_usage`                                                                                  | gauge     | KV pool usage (bottleneck across pools; source FIXME says the name is misleading and a rename awaits deprecation) | ≈ `kv_used/kv_capacity` ratio                  |
| `sglang:gen_throughput`                                                                               | gauge     | Generation tok/s                                                                                                  | ≈ `decode_tok_s` (no prefill-rate gauge — GAP) |
| `sglang:cache_hit_rate`                                                                               | gauge     | Prefix-cache hit rate                                                                                             | ≈ `cache_pct` (precomputed, per-rank)          |
| `sglang:time_to_first_token_seconds`                                                                  | histogram | TTFT distribution                                                                                                 | GAP as stored data                             |
| `sglang:e2e_request_latency_seconds`                                                                  | histogram | E2E latency                                                                                                       | ≈ per-turn wall clock, as distribution         |
| `sglang:inter_token_latency_seconds`                                                                  | histogram | ITL                                                                                                               | GAP                                            |
| `sglang:request_time_per_output_token_seconds`                                                        | histogram | TPOT                                                                                                              | GAP                                            |
| `sglang:prompt_tokens_histogram` / `uncached_prompt_tokens_histogram` / `generation_tokens_histogram` | histogram | Workload shape                                                                                                    | GAP                                            |
| `sglang:spec_num_steps` / `spec_num_draft_tokens`                                                     | gauge     | **Active config**, not cumulative counts                                                                          | GAP vs Basalt's cumulative draft counters      |
| `sglang:startup_time_seconds` / `startup_cuda_graph_time_seconds`                                     | gauge     | Startup cost                                                                                                      | GAP                                            |
| `sglang:get_loads_duration_seconds`                                                                   | histogram | Load duration                                                                                                     | ≈ load-duration signal                         |

Feature-gated additions in the collector (not in the docs' core example): sliding-window
/SWA KV pool usage (`window_token_usage`, `swa_token_usage`,
`max_total_num_tokens_window`), retracted/paused requests (`num_retracted_reqs`,
`num_paused_reqs`), PD-disaggregation KV-transfer metrics (`kv_transfer_speed_gb_s`,
`kv_transfer_latency_ms`, …), grammar metrics, DP-attention/EPLB metrics, CUDA-graph
passes, `queue_time_seconds`, `per_stage_req_latency_seconds`, realtime token
counters. The Rust frontend (`sglang-server`) adds, per
[rust/.../metrics.rs](https://github.com/sgl-project/sglang/blob/main/rust/sglang-server/src/api_server/core/metrics.rs):

| Metric                                                                         | Type          | Labels                                      | Basalt equivalent / GAP                            |
| ------------------------------------------------------------------------------ | ------------- | ------------------------------------------- | -------------------------------------------------- |
| `sglang:frontend_queue_depth`                                                  | gauge         | `stage=intake\|tokenizer\|mm\|scheduler`    | GAP — per-stage backpressure Basalt doesn't expose |
| `sglang:frontend_queue_full_total`                                             | counter       | `stage=tokenizer\|mm\|scheduler\|mm_family` | ≈ refusal-by-reason family                         |
| `sglang:frontend_media_fetch_slot_wait_seconds`                                | histogram     | —                                           | GAP                                                |
| `sglang:http_requests_total` / `http_responses_total` / `http_requests_active` | counter/gauge | —                                           | ≈ `requests_total`                                 |

Labels on request metrics: `model_name`, `engine_type`, `is_streaming`, `tp_rank`,
`pp_rank`, `moe_ep_rank` (verified in the docs' exposition example) — multi-rank
expositions mean a single-GPU single-model monitor must sum or filter, exactly the
`Metrics::total`/`by_label` pattern `BasaltCollector` already uses.

What SGLang **lacks** vs Basalt: GPU memory/temp/power/util, RAM tiers, expert
lookups/slots (MoE-offload tiering), conversation-cache parked/restore state,
per-turn records, prefill tok/s gauge, cumulative draft acceptance counters (only
active-config gauges + verify-call counter).

### Version-churn risk

**High.** Very fast release cadence (e.g. v0.5.23: 1007 PRs from 257 contributors),
an in-flight Rust frontend rewrite that re-exports the same names plus new families,
100+ metric definitions of which most are feature-gated, and a source-level FIXME
admitting `token_usage` is misleadingly named pending an API deprecation. Pin against
the running version; expect names and gates to move.

### Apple Silicon

Runs on Apple Silicon via the opt-in MLX backend and the MPS platform
([docs.sglang.io — Apple Silicon with Metal](https://docs.sglang.io/docs/hardware-platforms/apple_metal),
`python/sglang/srt/hardware_backend/mlx/runtime.py`,
`python/sglang/srt/platforms/mps.py`).

### Collector-fit

Prometheus text → parser generalizes; label-heavy expositions fit `by_label`. But the
surface is enormous and half of it is gated, so a SGLang collector needs an explicit
"which families do we map" decision rather than Basalt's exhaustive 1:1 column list.
The per-stage frontend queue metrics are a genuinely new signal class (backpressure
localization) with no Basalt column.

---

## 6. Cross-engine comparison

### Today's 52 tick columns, grouped — coverage per engine

| Basalt column group (count)                            | Ollama (PR #16998)       | llama.cpp                                    | vLLM                                    | SGLang                               |
| ------------------------------------------------------ | ------------------------ | -------------------------------------------- | --------------------------------------- | ------------------------------------ |
| Prefill/decode tok/s (2)                               | — (derive from counters) | ✅ both gauges                               | — (derive from counters)                | decode only (`gen_throughput`)       |
| KV used/capacity/peak/max-ctx (4)                      | —                        | peak only (`n_tokens_max`)                   | usage % only                            | used tokens + usage ratio            |
| Live-slot tok/s/ctx/reused (3)                         | —                        | ctx + cached (no tok/s)                      | —                                       | —                                    |
| Prefix-cache hit % (1)                                 | —                        | ✅ via cached/total                          | ✅ (requests; token-tier version finer) | ✅ precomputed gauge                 |
| GPU mem used/total/peak/parts (7)                      | —                        | —                                            | —                                       | —                                    |
| GPU util/temp/power (3)                                | —                        | —                                            | —                                       | —                                    |
| RAM used/total/parts (5)                               | —                        | —                                            | —                                       | —                                    |
| Expert lookups/hit%/slots (6)                          | —                        | —                                            | —                                       | —                                    |
| Preemption (2)                                         | —                        | ✅ counter                                   | ✅ counter (+ histogram)                | retracted-req gauge                  |
| KV/queue refusals by reason (4)                        | —                        | disk-cache skip reasons only                 | `admission_rejections` (1)              | `frontend_queue_full_total` by stage |
| Running/waiting/slots (3)                              | queued + capacity (2)    | ✅ processing/deferred (2)                   | ✅ (+by-reason)                         | ✅ (2)                               |
| Conversation-cache parked/bytes/restores/evictions (4) | —                        | disk prompt-cache family (8, `--cache-disk`) | KV-connector families (gated)           | hicache/window (gated)               |
| Draft total/accepted/% (3)                             | —                        | ✅ full family + per-position                | ✅ full family + per-position           | config gauges only                   |
| Prompt/generation tokens (2)                           | ✅ counters              | ✅ counters                                  | ✅ counters                             | ✅ counters                          |
| model_state/uptime/requests/in_flight (4)              | loaded count + version   | `/props` + `/health` (derived)               | `/health` (liveness only)               | `/get_server_info` (derived)         |

**Hardware metrics (GPU util/temp/power, VRAM/RAM parts, expert tiers — 21 of 52
columns) have NO equivalent in any of the four external engines.** They are Basalt's
own instrumentation (its MoE offload engine reports its own tiers and reads GPU
sensors). An external-engine monitor must source them out-of-band (DCGM,
`nvidia-smi`, host metrics) or leave the columns NULL.

### The Turns table (27 columns) — Basalt-only everywhere

No shortlisted engine other than Basalt exposes a request ring a passive poller can
read. Ollama's per-response usage fields, llama.cpp's OAI `timings`, vLLM's and
SGLang's per-request histograms are all either client-side or aggregated. For
external engines the monitor's per-turn timeline either disappears or becomes
histogram-derived distributions (TTFT/ITL/e2e quantiles) — a different chart, not the
same table.

### New signals external engines add (no Basalt column)

- **Latency histograms**: TTFT, ITL, TPOT, e2e, queue/prefill/decode phase times
  (vLLM, SGLang; llama.cpp has none; Basalt exposes TTFT/queue/duration uncollected).
- **Tier-labeled cache counters**: vLLM `prompt_tokens_cached_by_source`
  (device/host/disk/p2p), SGLang `cached_tokens_total{cache_source}`.
- **Per-stage frontend queues**: SGLang `frontend_queue_depth`/`_full_total` by
  intake/tokenizer/mm/scheduler.
- **Waiting-by-reason and finish-reason outcomes**: vLLM.
- **Per-position draft acceptance**: vLLM, llama.cpp.
- **Disk prompt-cache operations**: llama.cpp's 8-series family (closest analog to
  Basalt's uncollected conversation-disk tier).
- **Model load duration**: Ollama (PR), SGLang (`get_loads_duration_seconds`).

### Churn ranking (low → high)

Basalt (owned, parity-pinned) < Ollama `/api/*` (stable) < llama.cpp (growing but
stable namespace) < vLLM (documented deprecation policy, past renames) < SGLang
(fast cadence, Rust rewrite, gated families). Ollama `/metrics` is separately
high-risk: unmerged.

### Churn-guard family marks (#94)

The churn guard (`collector.rs`'s `ChurnGuard`) warns once per absence
episode: a REQUIRED family absent `CHURN_ABSENT_TICKS` (3) consecutive
ticks logs one rate-limited `warn`; further absent ticks stay silent and
a reappearance re-arms. No new alert tier — #33's rule engine stays 11
signals. Marks are grounded in the live explorations above (#49/#86
llama.cpp, #50 vLLM, #51 SGLang); optional families are silent by
design. An engine with no `/metrics` scrape (metrics off/degraded) is
silent too — its `metrics_disabled` hint carries that state.

- **vLLM — required (9)**: the three #50-exact latency histograms
  (TTFT/TPOT/e2e — also the nine quantile columns' inputs),
  `num_requests_running`, `num_requests_waiting`, `prompt_tokens_total`,
  `generation_tokens_total`, `prompt_tokens_cached_total`,
  `engine_sleep_state`. Optional: everything else #50 catalogs (phase
  histograms, `*_by_source`/`*_by_reason` breakdowns, KV-cache gauges) —
  consumption may add columns, but absence is not churn.
- **SGLang — required (11)**: the three #51-exact latency histograms,
  `num_running_reqs`, `num_queue_reqs`, `prompt_tokens_total`,
  `generation_tokens_total`, `num_requests_total`, `kv_used_tokens`,
  `max_total_num_tokens`, `gen_throughput`. Optional: the lazy trio
  (`cached_tokens_total`, `num_aborted_requests_total`,
  `get_loads_duration_seconds` — absent until first request/load, #51)
  and the per-stage queue gauges.
- **llama.cpp — required (10)**: the #49/#86 build's steady families —
  `prompt_tokens_total`, `prompt_tokens_cached_total`,
  `prompt_tokens_seconds`, `predicted_tokens_seconds`, `n_tokens_max`,
  `requests_processing`, `requests_deferred`, `tokens_predicted_total`,
  `spec_decode_num_draft_tokens_total`,
  `spec_decode_num_accepted_tokens_total`. Optional: the five growing
  families of the pinned 15-family registry (`prompt_seconds_total`,
  `tokens_predicted_seconds_total`, `n_decode_total`,
  `spec_decode_num_drafts_total`, `n_busy_slots_per_decode`) and
  `kv_preemptions_total` (newer builds only, #86).
- **Basalt / Ollama — no guard**: Basalt is owned and parity-pinned (a
  missing column fails the parity gate, not a runtime warn); Ollama
  ships no `/metrics` at all (the PR is unmerged, §2) — its liveness
  entry and the `metrics_disabled` hint carry the state.

---

## 7. Collector-fit assessment (Engine trait + BasaltCollector pattern)

**What generalizes unchanged:**

- `parse_prometheus` + `Metrics::total` / `by_label` — all four external engines
  speak Prometheus text exposition (Ollama's PR too), and label-set summing is
  exactly what multi-rank/multi-model expositions need.
- The `Harvest` shape (tick + best-effort turns + raw status) and the `Poller` loop
  (failures degrade liveness, never kill the loop).
- Best-effort secondary endpoints (`/slots` today; `/api/ps`, `/props`,
  `/get_server_info` tomorrow) — the "never fail the tick over a bonus source" rule.
- One ureq agent + const regexes per collector impl; `Send + Sync` via owned state.

**What is engine-specific (stays behind the trait):**

- Endpoint paths and query params (`/metrics?format=prometheus` vs plain
  `/metrics` vs router-mode `?model=`), auth headers, enable flags
  (`OLLAMA_METRICS`, `--metrics`, `--enable-metrics`).
- The metric-name → column extraction (Basalt's `basalt_*` vocabularies and label
  sets; every other engine needs its own mapping table).
- Status/slot JSON shapes feeding `derive_state` and the snapshot payload.
- Turn-ring mapping (`turn_row` is Basalt's `/api/monitor` shape, full stop).

**What the pattern does NOT cover today (chart-wave design decisions):**

1. **Tick column shape.** `Tick` is 52 Basalt-shaped `Option<f64>` columns; an
   external engine writes NULL to most of them. Either each engine maps onto a
   reduced common subset (running/waiting, token totals, cache %, preemptions,
   tok/s where available) or storage grows an engine-agnostic key/value tick table.
   The trait's `Harvest.tick: Tick` signature forces this decision.
2. **Histograms.** vLLM and SGLang's main value is histograms; the collector stores
   scalars only, and `docs/future-work.md` already flags histogram parsing as the
   missing piece for Basalt's own exposed histograms. Quantile panels need it
   regardless of engine.
3. **Turns.** No external engine has a ring. The Turns table stays Basalt-only, or
   becomes histogram-derived distributions — a schema question, not a collector
   question.
4. **Counter-reset policy.** Same for every engine (all counters restart with the
   process); `docs/future-work.md`'s reset-detection item generalizes.
5. **Passive-vs-client visibility.** Ollama's per-response metrics and llama.cpp's
   OAI timings are invisible to a poller that doesn't serve traffic. A monitor that
   wants per-turn data from those engines must either proxy requests or accept
   aggregate-only.

**Closest to plug-and-play:** llama.cpp (metrics + slots + health mirrors Basalt's
harvest shape). **Widest surface, least fit:** vLLM (histogram-centric, no hardware
metrics, no ring). **Thinnest:** Ollama (queue + tokens + load duration; nothing
KV/cache/GPU/turn). **Biggest surface, highest churn:** SGLang.

---

## 8. Apple Silicon runnability (spec claim, verified)

| Engine    | Runs on Apple Silicon | How                                                                                       | Source                                                                                                                |
| --------- | --------------------- | ----------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------- |
| Basalt    | unverified here       | CUDA/NVIDIA-oriented stack per `docs/local-llm.md` (cuBLAS, NVFP4) — no macOS claim found | docs/local-llm.md                                                                                                     |
| Ollama    | ✅ native             | MLX-powered since 2026-03-30 preview; default for supported models from v0.40.0           | [ollama.com/blog/mlx](https://ollama.com/blog/mlx)                                                                    |
| llama.cpp | ✅ native             | Metal enabled by default on macOS builds                                                  | [docs/build.md](https://github.com/ggml-org/llama.cpp/blob/master/docs/build.md)                                      |
| vLLM      | ✅ via plugin         | `vllm-project/vllm-metal` (MLX backend, Metal GPU); core vLLM is not macOS-native         | [vllm-metal](https://github.com/vllm-project/vllm-metal), [docs](https://docs.vllm.ai/projects/vllm-metal/en/latest/) |
| SGLang    | ✅ opt-in             | MLX backend + MPS platform                                                                | [apple_metal docs](https://docs.sglang.io/docs/hardware-platforms/apple_metal)                                        |

The spec's claim ("all four external engines run on Apple Silicon") holds; Basalt is
the exception and is not part of that claim.

---

## Sources

- Basalt (local): `src-tauri/src/collector.rs`, `src-tauri/src/store.rs`,
  `README.md` ("What it records"), `docs/future-work.md`, `docs/local-llm.md`;
  upstream [jesdga95/basalt](https://github.com/jesdga95/basalt) v0.10.0.
- Ollama: [PR #16998](https://github.com/ollama/ollama/pull/16998) (state checked
  via `gh` 2026-12-21), [api/usage](https://docs.ollama.com/api/usage),
  [api/ps](https://docs.ollama.com/api/ps), [api/tags](https://docs.ollama.com/api/tags),
  [api/authentication](https://docs.ollama.com/api/authentication),
  [blog/mlx](https://ollama.com/blog/mlx).
- llama.cpp: [tools/server/README.md](https://github.com/ggml-org/llama.cpp/blob/master/tools/server/README.md),
  [test_metrics.py](https://github.com/ggml-org/llama.cpp/blob/master/tools/server/tests/unit/test_metrics.py),
  `server-common.h`, `server-context.cpp`, [docs/build.md](https://github.com/ggml-org/llama.cpp/blob/master/docs/build.md).
- vLLM: [docs/usage/metrics.md](https://github.com/vllm-project/vllm/blob/main/docs/usage/metrics.md),
  `vllm/v1/metrics/loggers.py`, `vllm/v1/metrics/spec_decode.py`,
  [vllm-metal](https://github.com/vllm-project/vllm-metal);
  `.scratch/research-llm-dashboards.md` (connector/dashboard detail).
- SGLang: [production_metrics.mdx](https://github.com/sgl-project/sglang/blob/main/docs/docs/references/production_metrics.mdx),
  `python/sglang/srt/observability/metrics_collector.py`,
  `rust/sglang-server/src/api_server/core/metrics.rs`,
  [examples/monitoring/README.md](https://github.com/sgl-project/sglang/blob/main/examples/monitoring/README.md),
  [apple_metal](https://docs.sglang.io/docs/hardware-platforms/apple_metal).
