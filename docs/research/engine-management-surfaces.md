# Engine management surfaces & SSH recipes

Research for the feature-wave map (issue #27, ticket #37). What the Hub — a thin laptop
control plane — can manage remotely over SSH on each shortlisted Node's engine: model
artifacts, launch & process model, SSH command recipes, download mechanics, and
post-action observability. Feeds the management-scope grilling (#39), which builds the
Hub's remote-command construction on these recipes.

Method: every engine verified against primary sources fetched 2026-12-21 — engine docs
and source at the pinned version (Basalt at tag `v0.10.0`, the version `docs/local-llm.md`
runs), `main`/`master` for the four external engines, `huggingface_hub` source for the
download pipeline, and the HF/Ollama APIs queried live. Claims that could not be verified
are flagged. Companion doc: `engine-metric-surfaces.md` (ticket #28) covers the _monitor_
side of the same engines.

Repo constraints honored throughout: one Rust binary + SQLite; Engine trait seam
(ADR-0002); loopback-only default posture (ADR-0003) — every recipe below runs **on the
Node** via SSH against a loopback port, so no engine ever needs to be exposed.

---

## Ticket-premise corrections (verified 2026-12-21)

1. **Basalt is NOT read-only over HTTP at v0.10.0.** The ticket's premise ("lifecycle
   states visible via `/v1/status` but not controllable") is wrong for the pinned version.
   Basalt ships a full model-control plane: `POST /v1/load`, `/v1/unload`, `/models/load`,
   `/models/unload`, `/load`, `/unload`, `/sleep`, `/wake`, `/pause`, `/v1/vram`,
   `/v1/cache/clear`, `/v1/trace`, `/v1/answer_now` (tag `v0.10.0`: `docs/api.md` line 13;
   `serve/handler.py` lines 66-108, 585-680). The web console's model picker has load/
   unload power icons and sleep/wake icons per model (`docs/running.md` "Start-up"). The
   control routes also predate 0.10.0 (0.9.0 changelog discusses `/sleep`/`/wake`
   behavior). **No Engine ask is needed for dynamic load/unload** — see "Engine asks"
   below for what is actually missing (persistent config-over-HTTP, downloader, service
   unit, api-key-in-file).
2. **llama.cpp is not purely static either.** Beyond single-model config+restart,
   `llama-server` has a **router mode** with a dynamic management API — `GET /models`,
   `POST /models/load`, `POST /models/unload`, `POST /models` (download, resumable),
   `DELETE /models`, `GET /models/sse` (progress events) — plus a **service daemon**
   (`llama service start/status/restart/stop`, UNIX-socket API with `/service/spawn`)
   (`tools/server/README.md` lines 2160-2767, master 2026-12-21). The map's "static
   engines load = config-write + restart (confirmed)" holds for _persistence_, but the
   runtime lifecycle of llama.cpp (and Basalt) is API-controllable.
3. **vLLM's sleep/wake HTTP endpoints are dev-mode gated.** `POST /sleep`, `/wake_up`,
   `GET /is_sleeping`, `POST /release_kv_cache_memory` exist only with
   `VLLM_SERVER_DEV_MODE=1` + `--enable-sleep-mode`
   (`vllm/entrypoints/serve/dev/sleep/api_router.py`; docs `features/sleep_mode` "Online
   Serving"), and the docs warn these endpoints "should not be exposed to users". Usable
   by the Hub over SSH on loopback; not a sanctioned LAN surface.
4. **`HF_HUB_ENABLE_HF_TRANSFER` is deprecated.** The Hub is Xet-backed: all transfers go
   through the `hf-xet` package; the high-performance knob is now
   `HF_XET_HIGH_PERFORMANCE=1` (huggingface_hub docs, environment variables page).
5. **llama.cpp's default download cache is the HF hub cache**, not a llama.cpp-specific
   directory: resolution order `LLAMA_CACHE` → `HF_HUB_CACHE` → `HUGGINGFACE_HUB_CACHE` →
   `$HF_HOME/hub` → `$XDG_CACHE_HOME/huggingface/hub` → `~/.cache/huggingface/hub`
   (`common/hf-cache.cpp` lines 34-62, master). The README's `/models` example path
   (`~/Library/Caches/llama.cpp/...`) does not match the source's resolution; pin against
   `LLAMA_CACHE` if the Hub wants a deterministic location.

---

## Cross-cutting: how the Hub drives a Node

- **Transport**: SSH into the Node, run the engine's own CLI or `curl` against its
  loopback port (`ssh <node> 'curl -sS http://127.0.0.1:8080/...'`). No engine exposure,
  no port-forward, consistent with ADR-0003 and map ticket #30 (Nodes stay loopback).
  The Node agent stays a passive monitor; management traffic is a separate SSH channel.
- **Sanitization** (#39 owns this): every recipe interpolates a model name, path, or URL
  into a remote shell command. Validate against per-engine name grammars before quoting
  (Ollama `^[A-Za-z0-9./:_-]+$`, HF `^[A-Za-z0-9._-]+/[A-Za-z0-9._-]+$`, filesystem paths
  under a configured models dir) and pass via `ssh host -- <argv>` style exec, never
  string-concatenated shell.
- **Two config layers** (map #27): engine _launch args_ (how the process starts: ports,
  paths, GPU, memory knobs) and _per-model params_ (context, KV, sampling defaults).
  Each engine's persistence story differs — dynamic APIs vs config-file-write + restart —
  per the table below.
- **Universal lifecycle mapping** (verified per engine below):

| Engine    | Artifact                     | Process model                                           | Config surface                         | Dynamic load/unload?                            | "Load" over SSH                                        | "Kill"                                        |
| --------- | ---------------------------- | ------------------------------------------------------- | -------------------------------------- | ----------------------------------------------- | ------------------------------------------------------ | --------------------------------------------- |
| Basalt    | `.basalt` pack (NVFP4/MXFP8) | bare `bin/basalt serve` (foreground), engine subprocess | `basalt_config.json` (JSON v2)         | **Yes** (HTTP controls)                         | `POST /v1/load` or config-write + restart              | `POST /v1/unload`; SIGTERM for process        |
| Ollama    | registry blob (GGUF inside)  | systemd `ollama.service`                                | env vars only (systemd `Environment=`) | **Yes** (native)                                | `ollama pull` + `ollama run`/`keep_alive`              | `ollama stop`; `systemctl restart` for config |
| llama.cpp | GGUF file(s)                 | bare `llama-server` / `llama service` daemon / docker   | CLI args + INI presets                 | **Yes in router mode**; no in single-model mode | `POST /models/load` (router) or config-write + restart | `POST /models/unload`; SIGINT/SIGTERM         |
| vLLM      | HF safetensors repo          | bare `vllm serve` / docker                              | CLI args + YAML `--config`             | sleep/wake only (dev mode); no model swap       | config-write + restart                                 | process signal + respawn                      |
| SGLang    | HF safetensors repo          | bare `sglang serve` / docker                            | CLI args + YAML `--config`             | weight reload only (admin key); no model swap   | config-write + restart                                 | process signal + respawn                      |

---

## 1. Basalt (jesdga95/basalt v0.10.0)

### 1.1 Model artifact

- **Format**: `.basalt` pack — Basalt's own container, _not_ GGUF or safetensors. 64 KiB
  header (magic `BASALTMF`, version 2 = one file, version 3 = parts), up to 511 named
  sections each with offset, size and **SHA-256**, 2 MiB alignment. One file holds
  weights, tokenizer, chat template, MTP/DSpark drafter, hyper-connection copies, vision
  projector, and GGUF metadata with default sampling (`docs/model-file.md`, v0.10.0;
  authoritative: `include/basalt/core/model_format.hpp`).
- **Quantization family**: NVFP4 and MXFP8 packs (Qwen4-35B-A3B: `Qwen4-35B-A3B-NVFP4.basalt`
  34.4 GB, `Qwen4-35B-A3B-MXFP8.basalt` 61.9 GB — HF API, ungated, queried 2026-12-21).
  Large packs split into parts `NAME-01.basalt`, `NAME-02.basalt`, ...; `--model` takes
  part 1 only, siblings found by name (`docs/model-file.md` "Packs in parts").
- **On-disk location**: wherever the operator puts it; config `model` paths are relative
  to the config file (`docs/configuration/index.md`). `docs/local-llm.md` uses
  `models/` inside the install folder.
- **Identification**: by file path/alias. The engine cache folder is keyed by a 16-hex
  digit `<id>` taken from the file (`docs/running.md` "The console log"):
  `~/.cache/basalt/<id>/engine.log` + conversation cache live there. The API names models
  by `alias` (config) or the file's name; `/v1/models` lists each entry with status
  `starting`/`loaded`/`loading`/`unloaded`/`failed` (+ `running`, `queued`,
  `context_length`, `kv.supported`, `reasoning.supported_efforts`, `parked_mib`)
  (`docs/configuration/models.md`).

### 1.2 Launch & process model

- **Launch**: `bin/basalt serve --config basalt_config.json` or
  `bin/basalt serve MODEL.basalt [flags]` — a foreground process (`docs/running.md`,
  `docs/install.md`). The Python server spawns the engine as a subprocess
  (`lifeline.popen([engine_bin, "--serve", ...])`, `serve/engine/process.py:364` v0.10.0)
  and talks to it over pipes; a vision sidecar (`bin/basalt-vision`) may run beside it.
- **Service manager**: none shipped — no systemd unit in the repo tree (checked 2026-12-21).
  A Node wraps it in its own unit; `ple-io ram` notes systemd `LimitMEMLOCK` does not cap
  the driver-held lock (`docs/configuration/index.md`).
- **Config surface**: one JSON file, `version: 2`, `//` comments allowed; blocks `models`
  (list of entries: `model` path, `alias`, `gpu`, `kv`, `max-context`, per-model engine
  flags), `engine` (shared flags), `server` (`host` default `127.0.0.1`, `port` 8080,
  `web-host`/`web-port`, `lazy`, `idle-sleep`, `idle-unload`, `max-loaded-models`,
  `model-cache-mib`, `max-queue`, `queue-timeout`, `min-free-vram-mib`, `health-loading`,
  `totals-file`, ...). Precedence: command line > config file > defaults. **`api-key`
  is command-line only** — it cannot live in the file
  (`docs/configuration/index.md` "How settings are given", "Server"). JSON Schema at
  `docs/configuration/basalt_config.schema.json`. A refused start (KV floor/context/slots
  do not fit) exits **code 78** and does not retry; later load failures retry after 15 s
  (`docs/running.md` "Start-up").
- **Clean restart**: SIGTERM takes the Ctrl+C path — it sends QUIT to the engine so a
  container or `systemctl stop` does not orphan it, and a second TERM is ignored so the
  engine's QUIT is not cut short (`serve/server.py:914-922` v0.10.0). Conversations on
  disk survive (written at exit when `conversation-cache-disk-mib` is on); RAM-parked
  conversations are lost (`docs/running.md` "Conversations on disk").

### 1.3 SSH command recipes

All remote commands run on the Node; loopback only. Control routes need
`Content-Type: application/json`; **no `Origin` header is fine** (curl passes: "no Origin
is fine", `serve/handler.py:216-233` v0.10.0) and a loopback IP `Host` passes the
DNS-rebinding check (`serve/security.py:174-181`: "IPs ... pass too"). With `--api-key`
set, add `-H "Authorization: Bearer KEY"` (or `x-api-key`) — the key guards both
listeners (`docs/api.md`).

```sh
# list models + state (alias, status loaded/loading/unloaded/failed, running, queued)
ssh <node> 'curl -sS http://127.0.0.1:8080/v1/models'
ssh <node> 'curl -sS http://127.0.0.1:8080/v1/status'        # loaded/loading/asleep, external_sleep, startup{state,total,checked,failed}, loaded_models, queue_limits

# load a model (router: swap ahead of a request; {} = the shown model)
ssh <node> 'curl -sS -X POST -H "Content-Type: application/json" -d "{\"model\": \"qwen4\"}" http://127.0.0.1:8080/v1/load'
# → 200 {"status": "loaded"}; 404 unknown name; 409 busy; 503 GPU/engine

# unload (frees VRAM; live engine state discarded)
ssh <node> 'curl -sS -X POST -H "Content-Type: application/json" -d "{\"model\": \"qwen4\"}" http://127.0.0.1:8080/v1/unload'

# sleep / wake: {} = every loaded model, held until /wake (external GPU ownership);
#              {"model": NAME} = that model only, idle-sleep style, next request wakes it
ssh <node> 'curl -sS -X POST -H "Content-Type: application/json" -d "{}" http://127.0.0.1:8080/sleep'
ssh <node> 'curl -sS -X POST -H "Content-Type: application/json" -d "{}" http://127.0.0.1:8080/wake'

# pause admission (503 + Retry-After for new inference/load; {"unload": true} also releases models)
ssh <node> 'curl -sS -X POST -H "Content-Type: application/json" -d "{\"unload\": true}" http://127.0.0.1:8080/pause'

# empty the conversation cache (RAM + disk tiers) of every loaded model
ssh <node> 'curl -sS -X POST -H "Content-Type: application/json" -d "{}" http://127.0.0.1:8080/v1/cache/clear'

# edit config (static change): write the JSON file, then restart the process
ssh <node> 'cat > ~/basalt/basalt_config.json' <<'JSON'
{ "version": 2, "models": [...], "engine": {...}, "server": {"port": 8080} }
JSON
ssh <node> 'sudo systemctl restart basalt'        # or: kill -TERM <pid> && respawn

# download a model pack (no built-in downloader — HuggingFace CLI on the Node)
ssh <node> 'cd ~/basalt && uv tool run --from huggingface-hub hf download \
  jesdga/Qwen4-35B-A3B-Basalt Qwen4-35B-A3B-NVFP4.basalt --local-dir models'
```

Route placement caveat: with `--web-port` split from `--port`, the model controls
(`/load`, `/unload`, `/sleep`, `/wake`, `/pause`, `/models/load`, `/models/unload`,
`/v1/load`, `/v1/unload`, `/v1/vram`, `/v1/trace`, `/v1/cache/clear`) live on the **web**
listener and the client APIs (`/v1/*`, Anthropic, Kobold, `/metrics`, `/props`, `/slots`)
on the **API** listener; each answers 404 for the other's routes; `/health` answers on
both (`docs/running.md` "The page on its own port"; `serve/handler.py` `WEB_PATHS`
v0.10.0). Default single-port deployments need no adjustment.

### 1.4 Download mechanics

- **Source**: HuggingFace only — published packs live in `jesdga/Qwen4-35B-A3B-Basalt`
  (ungated; NVFP4 34,384,266,513 B, MXFP8 61,871,688,510 B; HF API
  `api/models/jesdga/Qwen4-35B-A3B-Basalt?blobs=true`, 2026-12-21). Community STQ packs
  also published (`florian862-art/Qwen4-35B-A3B-STQ-Basalt`, `docs/models/qwen4-35b-a3b.md`).
- **Tool**: `hf download` (huggingface-hub CLI; Basalt docs run it via
  `uv tool run --from huggingface-hub hf download ... --local-dir models`). Mechanics in
  the shared section below: resume, Xet CAS, disk-space _warning_, gated-token story
  (moot for these packs — ungated).
- **Format rule**: `.basalt` only. vLLM/Basalt-style NVFP4 safetensors files
  (`nvidia/Qwen4-35B-A3B-NVFP4`) are _not_ Basalt packs — Basalt reads its own conversion
  (`docs/local-llm.md`; pack built from GGUF via `tools/convert/convert.py`,
  `docs/model-file.md`).
- **Disk space**: check free space against the pack size before downloading — the
  install doc says so explicitly (`docs/install.md` step 3); `hf download` only warns
  (below).

### 1.5 Post-action observability

- **Load**: `POST /v1/load` answers `200 {"status": "loaded"}` only after the load
  completes, or the model shows `loading` in `/v1/models`; `/health` reports
  `loaded: false` + `load.percent` / `load.gib` during a load (with
  `health-loading 503` it answers 503 + `progress` 0..1 + `Retry-After` — designed for
  proxies, works as a poll); `/v1/status` carries `loaded`/`loading`/`asleep` and a
  `startup` object while config checks run (`docs/running.md`, `docs/configuration/models.md`).
- **Unload/sleep/wake**: the control answers are the confirmation —
  `200 {"status": "unloaded"|"asleep"|"awake"|"paused"}`; refusals keep their status code
  (`409 busy`, `501 unsupported`, `503 no ram`/`not loaded`) and add a `reason`
  (`docs/running.md` "External GPU ownership"). `/v1/status` reports `external_sleep`
  and disables `auto_load` while held.
- **Config change**: a refused config exits 78 at start (log names what does not fit);
  an accepted one prints the start-up legend (`ready`, `loaded`, `kv`, `slots` lines) to
  the console; `/v1/models` reflects new entries (status `starting` until checked).
- **Process**: engine log `~/.cache/basalt/<id>/engine.log` (10 MiB rotation); console
  `[server]` lines (swap, queue, done); a dead engine writes `basalt crash: error: ...`
  and the server quotes it with the exit status (`docs/running.md`).
- **Ring/turns**: `GET /api/monitor` (latest 100 requests) — the monitor's Turn source
  (see `engine-metric-surfaces.md` §1).

---

## 2. Ollama

### 2.1 Model artifact

- **Format**: registry model = a **manifest** (Docker media type
  `application/vnd.docker.distribution.manifest.v2+json`; Ollama manifest-list variant
  `application/vnd.ollama.manifest.list.v2+json`) plus **content-addressed blobs**;
  the weight layer is **GGUF** internally (`ModelFormat` "" or `"gguf"`,
  `server/images.go:105-107`). MLX variants exist for Apple Silicon (runner metadata in
  manifests, `manifest/manifest.go` `RunnerMLX`).
- **On-disk location**: `$OLLAMA_MODELS` (default per platform: Linux systemd
  `/usr/share/ollama/.ollama/models`, macOS `~/.ollama/models`, Windows
  `C:\Users\<user>\.ollama\models` — docs FAQ "Where are models stored?"). Layout
  (source `manifest/paths.go`, `manifest/manifest.go`):
  - blobs: `<models>/blobs/sha256-<64 hex>` (`blobFilenamePattern`), `.tmp` suffix while
    downloading;
  - manifests: `<models>/manifests/<host>/<namespace>/<model>/<tag>/manifest` (legacy
    store) and `<models>/manifests-v2/...` (v2 store; canonical host `ollama.com`).
- **Identification**: model name `[host/][namespace/]model[:tag]`; defaults host
  `registry.ollama.ai`, namespace `library`, tag `latest`, scheme https
  (`types/model/name.go:38-43`).

### 2.2 Launch & process model

- **Launch**: `ollama serve` (foreground). The Linux installer creates a systemd unit
  `/etc/systemd/system/ollama.service` — `ExecStart=/usr/bin/ollama serve`,
  `User=ollama`, `Group=ollama`, `Restart=always`, `RestartSec=3`,
  `WantedBy=multi-user.target` (docs "Linux"). Docker image also published (docs "Docker").
- **Config surface**: **environment variables only** — no config file. On systemd:
  `systemctl edit ollama.service` → `[Service] Environment="KEY=VALUE"` lines (or
  `/etc/systemd/system/ollama.service.d/override.conf`), then `systemctl daemon-reload
&& systemctl restart ollama` (docs FAQ "How do I configure Ollama server?"; docs
  "Linux" "Customizing"). Key vars: `OLLAMA_HOST` (default `127.0.0.1:11434`),
  `OLLAMA_MODELS`, `OLLAMA_KEEP_ALIVE` (default **5 minutes**; negative = infinite,
  0 = none — `envconfig/config.go:126-137`), `OLLAMA_MAX_LOADED_MODELS` (default 3 ×
  GPUs, or 3 on CPU), `OLLAMA_NUM_PARALLEL` (default 1; Metal picks a conservative
  default), `OLLAMA_MAX_QUEUE` (default 512), `OLLAMA_FLASH_ATTENTION`,
  `OLLAMA_KV_CACHE_*` (docs FAQ).
- **Clean restart**: `sudo systemctl restart ollama` (unit has `Restart=always`).
  Logs: `journalctl -e -u ollama` (docs "Linux" "Viewing logs").

### 2.3 SSH command recipes

Ollama is the fully dynamic engine — the map's "Ollama stays dynamic (pull/run/stop)"
holds exactly. CLI and HTTP API are equivalent; API on loopback needs no auth
(docs "API" — API keys are an ollama.com cloud concept; keep `OLLAMA_HOST` loopback:
CVE-2024-28224 is the exposure precedent, map #30).

```sh
# list installed models / loaded models + state
ssh <node> 'ollama list'                       # or: curl -sS http://127.0.0.1:11434/api/tags
ssh <node> 'ollama ps'                         # or: curl -sS http://127.0.0.1:11434/api/ps
#   /api/ps rows: name, model, size_vram, expires_at, context_length, quantization

# download a model (streams NDJSON progress; non-blocking alternative: stream=false)
ssh <node> 'ollama pull llama3.2'
ssh <node> 'curl -sS http://127.0.0.1:11434/api/pull -d "{\"model\": \"llama3.2\", \"stream\": false}"'
#   PullRequest: {model (required), insecure, stream (default true)}; StatusEvent:
#   {status, digest, total, completed} (docs/openapi.yaml, ollama/ollama main)

# load a model (preload and keep in memory; empty prompt + keep_alive -1)
ssh <node> 'ollama run llama3.2 ""'
ssh <node> 'curl -sS http://127.0.0.1:11434/api/generate -d "{\"model\": \"llama3.2\", \"keep_alive\": -1}"'
#   keep_alive: duration string ("10m"), seconds, negative = forever, 0 = unload after response (docs FAQ)

# unload / stop a loaded model
ssh <node> 'ollama stop llama3.2'
ssh <node> 'curl -sS http://127.0.0.1:11434/api/generate -d "{\"model\": \"llama3.2\", \"keep_alive\": 0}"'

# delete / copy / inspect
ssh <node> 'ollama rm llama3.2'                # or: curl -X DELETE .../api/delete -d "{\"model\": \"llama3.2\"}"
ssh <node> 'ollama cp llama3.2 my-copy'        # POST /api/copy {source, destination}
ssh <node> 'ollama show llama3.2'              # POST /api/show {model} — modelfile, parameters, template
ssh <node> 'curl -sS http://127.0.0.1:11434/api/version'

# edit config (env vars) + restart
ssh <node> 'printf "[Service]\nEnvironment=\"OLLAMA_KEEP_ALIVE=30m\"\n" | sudo tee /etc/systemd/system/ollama.service.d/override.conf'
ssh <node> 'sudo systemctl daemon-reload && sudo systemctl restart ollama'

# import a local HF model instead of the registry (GGUF or safetensors directory)
ssh <node> 'printf "FROM /srv/models/model-Q4_K_M.gguf\n" > /tmp/Modelfile && ollama create my-model -f /tmp/Modelfile'
#   split GGUF: keep original shard names, FROM /path/model-*.gguf;
#   safetensors: FROM <directory with the weights>; no quantization during import (docs "Importing a Model")
```

### 2.4 Download mechanics

- **Source**: the Ollama registry — `registry.ollama.ai`, Docker registry v2 API:
  `GET /v2/<namespace>/<model>/manifests/<tag>` and `GET /v2/<namespace>/<model>/blobs/<digest>`
  (`server/images.go:1120,1489,1662`). Shared blobs dedupe across models by digest.
- **Incremental**: "To update a model, pull it again with the same tag. Ollama downloads
  only the files missing from the local server." (openapi `x-mint` on `/api/pull`.)
- **Resume + checksum** (source `transfer/download.go:198-349`): blobs at or above the
  resume threshold keep a `<dest>.tmp` partial; a retry sends `Range: bytes=<size>-`
  (206 PartialContent continues, a 200 resets); sha256 is streamed _during_ download —
  resumed prefixes are re-hashed — and a digest or size mismatch deletes the `.tmp` and
  fails with `digest mismatch`. Content-addressed storage makes re-pulls cheap.
- **Format rule**: registry models are GGUF-based; for HF-origin weights use the import
  path (`ollama create` + Modelfile `FROM`), quantizing GGUFs first with e.g.
  `llama-quantize` (docs "Importing a Model").
- **Push/share**: `POST /api/push` / `ollama push` to ollama.com under a signed-in
  username namespace (openapi; docs "Importing a Model" "Sharing").

### 2.5 Post-action observability

- **Pull**: NDJSON `StatusEvent`s (`status`, `digest`, `total`, `completed`) while
  streaming; `stream: false` answers `{"status": "success"}` at the end. Afterwards the
  model appears in `ollama list` / `GET /api/tags` and `GET /api/show`.
- **Load**: the model appears in `ollama ps` / `GET /api/ps` with `expires_at` (the
  keep-alive deadline) and `size_vram`; a generation response carries `load_duration`
  (client-side only — a passive poller cannot see other clients' turns, per
  `engine-metric-surfaces.md` §2).
- **Stop**: the model disappears from `/api/ps`; `keep_alive: 0` unloads immediately
  after the response.
- **Config/restart**: `systemctl is-active ollama`, `journalctl -u ollama` (start lines
  name the model directory and listeners), `GET /api/version` after restart.
- **No `/metrics`** in shipped Ollama — PR ollama/ollama#16998 is open + conflicting
  (verified in `engine-metric-surfaces.md` §2, re-checked via that doc's `gh` state
  2026-12-21). Observability = `/api/ps`, `/api/tags`, `/api/version`, journal.

---

## 3. llama.cpp (`llama-server`)

### 3.1 Model artifact

- **Format**: **GGUF** — single file, multi-shard (`NAME-00001-of-0000N.gguf`), plus
  optional sidecars: `mmproj` (multimodal projector, filename must start with `mmproj`),
  draft heads (`mtp`, `dflash`, `eagle3`, `dspark`) (README "Model sources", "GET /models").
- **On-disk location**: three sources (README "Model sources"): the **cache** (default
  resolution: `LLAMA_CACHE` → `HF_HUB_CACHE` → `HUGGINGFACE_HUB_CACHE` → `$HF_HOME/hub` →
  `$XDG_CACHE_HOME/huggingface/hub` → `~/.cache/huggingface/hub`; `common/hf-cache.cpp:34-62`),
  a **`--models-dir`** directory (single GGUFs at the root; multimodal/shard groups in
  subdirectories), or **`--models-preset`** INI entries.
- **Identification**: model id `user/repo:quant` for HF-sourced models (quant
  case-insensitive, default `Q4_K_M`, fallback first file in repo), file path or
  `--alias` otherwise; `GET /v1/models` `id` is the `-m` path or the alias
  (README "Common params", "GET /v1/models").

### 3.2 Launch & process model

- **Launch**: bare `llama-server` process. Defaults: `--host 127.0.0.1`, **`--port 9931`**
  (README "Server-specific params" lines 199-200). Docker: `ghcr.io/ggml-org/llama.cpp:server`
  / `:server-cuda` (README "Docker"). Two daemon-ish shapes:
  - **Router mode**: start `llama-server` **without a model** — it spawns one child
    `llama-server` per loaded model and forwards requests by the `model` field (README
    "Using multiple models"). Knobs: `--models-max N` (default 4, 0 = unlimited),
    `--models-memory-margin N` (LRU-unload until the new model fits with N MiB free per
    device), `--models-autoload/--no-models-autoload` (default on; per-request
    `?autoload=true|false`), `--service-sock PATH`.
  - **Service mode**: `llama service start --host ... --port ... --models-max ...`
    (background router), `llama serve -hf ...` attaches a model to the running service,
    `llama service status|restart|stop`; **`llama service run`** is the foreground form
    for systemd/launchd (README "Service mode"). Service files: `~/.config/llama.cpp/`
    (`service.sock`, `service.json` PID/address/args, `service.log`). **Security**: anyone
    with socket access gets the whole router API _without_ the API key — keep the socket
    directory private (README "Service socket and endpoints").
- **Config surface**: **CLI args only** (every arg has an `LLAMA_ARG_*` env equivalent);
  router models additionally take an **INI preset file** (`--models-preset`): sections
  per model id or `[custom_name]`, keys = arg names without dashes (`c = 4096`,
  `n-gpu-layers = 123`), a global `[*]` section, plus preset-only keys `load-on-startup`,
  `stop-timeout` (default 10 s before force-kill after unload), `dedup-cache-models`.
  Precedence: CLI > model preset > global preset (README "Model presets").
- **Clean restart**: SIGINT and SIGTERM both run the graceful `shutdown_handler`; a
  **second** interrupt terminates immediately (`tools/server/server.cpp:399-410` +
  `signal_handler`). Under a service: `llama service restart` reuses the running
  service's arguments; new arguments _replace the entire previous set_ (README "Manage
  the service").

### 3.3 SSH command recipes

```sh
# --- router mode (dynamic) ---
# start the router once (systemd unit wrapping `llama-server --models-dir /srv/models --port 9931`,
# or `llama service start --host 127.0.0.1 --port 9931 --models-max 4`)

# list models + state (status: unloaded/loading/loaded/sleeping/downloading/incomplete/failed+exit_code;
#                            memory{min,max,effective}; sidecars; ?reload=1 refreshes from sources)
ssh <node> 'curl -sS http://127.0.0.1:9931/models'
ssh <node> 'curl -sS "http://127.0.0.1:9931/models?reload=1"'
ssh <node> 'curl -sS -N http://127.0.0.1:9931/models/sse'   # live events: model_status,
#   download_progress {url: {done, total}}, download_finished/download_failed ({stopped:true} on pause),
#   model_memory, model_remove, models_reload

# load / unload
ssh <node> 'curl -sS -X POST http://127.0.0.1:9931/models/load -H "Content-Type: application/json" \
  -d "{\"model\": \"ggml-org/gemma-3-4b-it-GGUF:Q4_K_M\"}"'          # → {"success": true}
ssh <node> 'curl -sS -X POST "http://127.0.0.1:9931/models/unload?wait=1" -H "Content-Type: application/json" \
  -d "{\"model\": \"ggml-org/gemma-3-4b-it-GGUF:Q4_K_M\"}"'          # ?wait=1 = answer after the child exits

# download a model (non-blocking; progress via /models/sse; sidecars default ["mmproj"])
ssh <node> 'curl -sS -X POST http://127.0.0.1:9931/models -H "Content-Type: application/json" \
  -d "{\"model\": \"ggml-org/gemma-3-4b-it-GGUF:Q4_K_M\", \"sidecars\": [\"mmproj\"]}"'
#   pause = POST /models/unload (keeps partials, status "incomplete"); re-post resumes;
#   cancel + drop files = DELETE /models?model=NAME

# delete from cache (cache-stored models only, never preset entries)
ssh <node> 'curl -sS -X DELETE "http://127.0.0.1:9931/models?model=ggml-org%2Fgemma-3-4b-it-GGUF%3AQ4_K_M"'

# edit config: rewrite the INI preset, then restart the router (presets are read at start;
# a loaded model updated on disk is unloaded by GET /models?reload=1)
ssh <node> 'cat > /srv/llama/models.ini' <<'INI'
[*]
c = 8192
n-gpu-layers = 8
[ggml-org/MY-MODEL-GGUF:Q8_0]
c = 4096
INI
ssh <node> 'llama service restart'          # or: systemctl restart llama-router

# --- single-model mode (static) ---
ssh <node> 'pkill -TERM -f "llama-server -m /srv/models/model.gguf"'   # graceful; second SIGINT = immediate
ssh <node> 'nohup llama-server -m /srv/models/model.gguf -c 8192 --port 9931 >>/var/log/llama-server.log 2>&1 &'
# one-shot HF download at start instead of a cache dir:
ssh <node> 'llama-server -hf ggml-org/GLM-4.7-Flash-GGUF:Q4_K_M --no-mmproj'   # -hft TOKEN (env HF_TOKEN), -mu URL, -dr docker-repo
```

Idle behavior: `--sleep-idle-seconds N` sleeps the model (unloads model + KV from RAM;
next task reloads); sleeping status readable from `GET /props`; `/health`, `/props`,
`/models`, `/metrics` never wake it or reset the timer (README "Sleeping on Idle").

### 3.4 Download mechanics

- **Built into the server**: `-hf/-hfr user/repo[:quant]` (default quant `Q4_K_M`,
  fallback first file; `mmproj` downloaded automatically unless `--no-mmproj`),
  `-hff FILE` (exact file), `-hft TOKEN` (env `HF_TOKEN`), `-mu URL` (any download URL),
  `-dr [repo/]model[:quant]` (Docker Hub, default `ai/`, `:latest`) (README "Common
  params" lines 103-107). Router: `POST /models` downloads HF-style names in the
  background — **resumable** (interrupted downloads stay "incomplete" with partial files;
  re-posting resumes from disk; `DELETE /models` drops them), per-URL progress
  `{done, total}` over SSE (README "POST /models", "GET /models").
- **GGUF from HuggingFace**: quantized repos (e.g. `ggml-org/*-GGUF`) are the norm;
  generic HF mechanics (resume, checksums, disk space, gated tokens) in the shared
  section below apply to `hf download` as an alternative to the built-ins.
- **Offline**: `--offline` forces cache use, prevents network access (README "Common
  params").

### 3.5 Post-action observability

- **Load/unload**: `GET /models` status field flips `loading` → `loaded` / `unloaded`;
  `POST /models/unload?wait=1` answers only after the child process exited; failures
  surface as `status.unloaded` + `failed: true` + `exit_code` (README "GET /models").
- **Download**: SSE `download_progress` (bytes per URL), terminal
  `download_finished`/`download_failed` events, then `GET /models` lists the new model
  (README "POST /models" procedure).
- **Config/preset change**: `GET /models?reload=1` re-reads sources (running model
  updated/removed on disk is unloaded; new entries listed, not loaded unless
  `load-on-startup`); a `models_reload` SSE event announces list refreshes.
- **Health/state**: `GET /health` (public, no API-key check), `GET /props` (includes
  sleeping status), `GET /slots`, `GET /metrics` (with `--metrics`; series list in
  `engine-metric-surfaces.md` §3). Service mode: `llama service status`,
  `GET /service/status` over the socket, `GET /service/logs?model=NAME&follow=1`.
- **Process**: graceful shutdown on first SIGINT/SIGTERM; log lines on stdout
  (`--log-file`, `--log-jsonl` available).

---

## 4. vLLM

### 4.1 Model artifact

- **Format**: **HuggingFace checkpoint repo** — safetensors weight shards +
  `config.json` (its `architectures` field drives model resolution,
  `docs/configuration/model_resolution.md`) + tokenizer files + optional
  `generation_config.json` (applied by default; `--generation-config vllm` opts out —
  `docs/serving/online_serving/openai_compatible_server.md`). Quantized variants are
  safetensors too (NVFP4: `nvidia/Qwen4-35B-A3B-NVFP4` — `docs/local-llm.md`; FP8:
  `Qwen/Qwen4-35B-A3B-FP8`).
- **On-disk location**: HF hub cache by default (`~/.cache/huggingface/hub`,
  `models--org--repo` layout) or a `--download-dir`; the model argument is a repo id or
  a local path.
- **Identification**: repo id (or local path) as the model name; `--served-model-name`
  renames what the API serves.

### 4.2 Launch & process model

- **Launch**: `vllm serve MODEL [args]` — a foreground process. Defaults: **host
  `0.0.0.0`** (`host: str | None` → `addr or "0.0.0.0"`,
  `vllm/entrypoints/launchers/launcher.py:496`), **port 8000**
  (`vllm/entrypoints/common/cli_args.py:317`). A UNIX domain socket is available
  (`--uds`, launcher.py:492). Docker: `vllm/vllm-openai:{latest,v<version>,nightly}`
  (+ `-rocm`, `-cpu`, `-xpu` variants; short `vllm/vllm` names from v0.33.0 —
  `docs/deployment/docker.md`).
- **Config surface**: CLI args, **or a YAML config file**: `vllm serve --config
config.yaml` with long-form argument keys (`model:`, `host:`, `port:`,
  `uvicorn-log-level:` ...); precedence command line > config file > defaults;
  recipes.vllm.ai converts a recipe into `config.yaml` + `env.sh`
  (`docs/configuration/serve_args.md`). Env vars: `VLLM_*` prefixed
  (`docs/configuration/env_vars.md`).
- **Clean restart**: no bundled daemon — kill + respawn (systemd/docker wrap it).
  One model per server process; serving a second model = a second process/port.

### 4.3 SSH command recipes

```sh
# start / restart (static config model)
ssh <node> 'sudo systemctl restart vllm'                 # unit wraps: vllm serve Qwen/Qwen3-0.6B --port 8000 --api-key KEY
ssh <node> 'vllm serve --config /etc/vllm/config.yaml'   # YAML config variant

# edit config: rewrite the YAML, then restart (CLI > file > defaults)
ssh <node> 'cat > /etc/vllm/config.yaml' <<'YAML'
model: Qwen/Qwen3-0.6B
host: "127.0.0.1"
port: 8000
YAML
ssh <node> 'sudo systemctl restart vllm'

# list served model + state
ssh <node> 'curl -sS http://127.0.0.1:8000/v1/models'    # served model names
ssh <node> 'curl -sS http://127.0.0.1:8000/health'       # liveness
ssh <node> 'curl -sS http://127.0.0.1:8000/health_generate'  # readiness (generates)

# sleep / wake — dev-mode endpoints: server must run with
#   VLLM_SERVER_DEV_MODE=1 vllm serve MODEL --enable-sleep-mode
ssh <node> 'curl -sS -X POST "http://127.0.0.1:8000/sleep?level=1"'   # level 1: weights→CPU RAM, KV dropped
ssh <node> 'curl -sS -X POST "http://127.0.0.1:8000/sleep?level=2"'   # level 2: parameters discarded too
ssh <node> 'curl -sS -X POST "http://127.0.0.1:8000/wake_up"'          # ?tags=weights to wake only weights
ssh <node> 'curl -sS http://127.0.0.1:8000/is_sleeping'

# download a model (pre-stage into the HF cache; serve auto-downloads on first start otherwise)
ssh <node> 'hf download Qwen/Qwen3-0.6B'                # or: HF_TOKEN=... hf download <gated-repo>
```

Security notes for the Hub: `--api-key` (or `VLLM_API_KEY`) authenticates **only**
`/v1`, `/v2`, `/inference`, `/cohere` prefixes — `/invocations` and the rest are
unauthenticated even with a key set (`docs/serving/online_serving/openai_compatible_server.md`
warning). Sleep/wake are documented as development endpoints that "should not be exposed
to users" — loopback-over-SSH is the sanctioned use. The checkpoint router
(`/checkpoint/prepare`, `/checkpoint/restore`, `/checkpoint/status`) also appears when
sleep mode is on (`vllm/entrypoints/serve/checkpoint/api_router.py`).

### 4.4 Download mechanics

- **Automatic**: `vllm serve <repo-id>` downloads the checkpoint from HuggingFace at
  start (huggingface_hub under the hood) — first start pays the download; restarts hit
  the cache.
- **Gated models**: a token with access — `HF_TOKEN` env var (or `HF_TOKEN_PATH`, or
  `hf auth login`, stored in `$HF_HOME/token`); without it the hub raises
  `GatedRepoError`/403 (`huggingface_hub/file_download.py:32,1170,1900`).
- **Pre-download tooling**: `hf download <repo> [--include ...] [--local-dir ...]` —
  resume, checksums, disk-space warning per the shared section below.
- **Transfer backend**: Xet is now the default for all files (`hf-xet` package);
  `HF_HUB_ENABLE_HF_TRANSFER` is deprecated; `HF_XET_HIGH_PERFORMANCE=1` for
  bandwidth-saturating mode (huggingface_hub env-vars docs).
- **Format rule**: safetensors HF repos only (GGUF is not a vLLM input).

### 4.5 Post-action observability

- **Start/restart**: `GET /health` (liveness) and `GET /health_generate` (readiness —
  `vllm/entrypoints/serve/instrumentator/health.py:21,42`); `GET /v1/models` lists the
  served name once up; startup log lines name the frontend choice
  (`Frontend selection: frontend=...`, openai_compatible_server.md) and model load.
- **Sleep/wake**: `GET /is_sleeping` (dev mode) → `{"is_sleeping": true}`; the
  `vllm:engine_sleep_state` gauge on `/metrics` (default-on Prometheus endpoint) tracks
  it without dev mode (`engine-metric-surfaces.md` §4).
- **Load failure**: the process exits with the refusal in its log (vLLM has no
  exit-code-78 convention like Basalt; a config refusal is a startup error in stdout).
- **Metrics**: `/metrics` exposed by default on the API server (no flag) — the
  monitoring side is `engine-metric-surfaces.md` §4.

---

## 5. SGLang

### 5.1 Model artifact

- **Format**: **HuggingFace checkpoint repo** (safetensors) via `--model-path`, or a
  local directory; ModelScope alternative with `SGLANG_USE_MODELSCOPE=true`
  (`docs/references/environment_variables.mdx`). Quantized variants (NVFP4, FP8, MXFP4)
  are HF repos too (Cookbook catalog in `python/sglang/cli/_commands/*.json` lists them,
  e.g. `nvidia--Qwen4-35B-A3B-NVFP4.json`).
- **On-disk location**: HF hub cache (`~/.cache/huggingface/hub` default; `HF_HOME` /
  `HF_HUB_CACHE` override) — same mechanics as vLLM.
- **Identification**: the `--model-path` string is what requests name in the OpenAI
  `model` field (quickstart uses the repo id as the model name); `/model_info` reports
  the loaded model.

### 5.2 Launch & process model

- **Launch**: `sglang serve MODEL_PATH [flags]` — the CLI prints the Cookbook-recommended
  command for the detected GPUs and waits at an interactive prompt (edit flags, `e` for
  `$EDITOR`, Enter to launch; `--dry-run` prints the command without starting)
  (`docs/basic_usage/cli_guide.mdx`). Classic form: `python3 -m sglang.launch_server
--model-path MODEL --port 30000`. Docker: `docker run --rm --gpus all --ipc=host
-p 30000:30000 lmsysorg/sglang:latest sglang serve MODEL_PATH --host 0.0.0.0 --port
30000` (`docs/get-started/quickstart.mdx`). Other CLI subcommands: `sglang generate`,
  `sglang version`, `sglang list` (models the Cookbook has commands for)
  (`python/sglang/cli/main.py:27-48`). Readiness marker: the log line
  `The server is fired up and ready to roll!` (quickstart; cli guide).
- **Config surface**: CLI args, **or a YAML config file**: `--config FILE` — "Read CLI
  options from a config file. Must be a YAML file with configuration options."
  (`python/sglang/srt/server_args.py:457-461`; merged by `ConfigArgumentMerger`,
  `python/sglang/srt/utils/server_args_config_parser.py`). Default port 30000, host
  args `--host`/`--port` per quickstart/Cookbook commands.
- **Clean restart**: foreground process (Ctrl+C) or container; systemd/docker wrap it.
  One model per server; swapping models = restart with a new `--model-path`.

### 5.3 SSH command recipes

```sh
# start / restart (static config model)
ssh <node> 'sudo systemctl restart sglang'      # unit wraps: sglang serve Qwen/Qwen3-0.6B --host 127.0.0.1 --port 30000
ssh <node> 'sglang serve MODEL_PATH --config /etc/sglang/config.yaml'   # YAML variant (non-interactive: flags passed through)

# edit config: rewrite the YAML, then restart
ssh <node> 'cat > /etc/sglang/config.yaml' <<'YAML'
model-path: Qwen/Qwen3-0.6B
host: 127.0.0.1
port: 30000
YAML
ssh <node> 'sudo systemctl restart sglang'

# list models + state
ssh <node> 'curl -sS http://127.0.0.1:30000/model_info'      # loaded model info (old alias /get_model_info deprecated)
ssh <node> 'curl -sS http://127.0.0.1:30000/server_info'     # server internals (alias /get_server_info)
ssh <node> 'curl -sS http://127.0.0.1:30000/ready'           # 200 when accepting; 503 while starting/paused/unhealthy/shutting down
ssh <node> 'curl -sS http://127.0.0.1:30000/health'          # generates one token by default (SGLANG_ENABLE_HEALTH_ENDPOINT_GENERATION=false → plain 200)
ssh <node> 'curl -sS http://127.0.0.1:30000/v1/models'       # Rust frontend (sglang-server) only — see 5.5

# dynamic lever: reload weights in place (same architecture + size; auto-flushes the radix cache)
ssh <node> 'curl -sS -X POST http://127.0.0.1:30000/update_weights_from_disk -H "Authorization: Bearer $ADMIN_KEY" -d "{...}"'
#   admin routes need SGLANG_ADMIN_API_KEY=<key> (or --admin-api-key) at launch;
#   /flush_cache also requires the admin key once one is set (docs native_api note)

# download a model (no built-in downloader; pre-stage via HF CLI, or let first start auto-download)
ssh <node> 'hf download Qwen/Qwen3-0.6B'
```

Endpoint inventory (Python server, `python/sglang/srt/entrypoints/http_server.py` +
`docs/basic_usage/native_api.mdx`): `/generate`, `/model_info`, `/server_info`,
`/health`, `/health_generate`, `/ready`, `/ping`, `/flush_cache`,
`/update_weights_from_disk`, `/update_weights_from_tensor`,
`/update_weights_from_distributed`, `/encode`, `/v1/rerank`, `/v1/score`, `/classify`,
`/tokenize`, `/detokenize`, expert-distribution recording routes; OpenAI-compatible
`/v1/chat/completions`, `/v1/completions`, `/v1/responses`, `/v1/messages` (Anthropic),
embeddings, audio. Admin-gated (`SGLANG_ADMIN_API_KEY`/`--admin-api-key` +
`Authorization: Bearer`): `/update_weights_from_disk`, `/*_expert_distribution_record`,
and `/flush_cache` once any admin key is set. `--api-key` guards the regular API.

### 5.4 Download mechanics

- **Automatic at start**: `--model-path <repo-id>` pulls the checkpoint from
  HuggingFace into the hub cache on first launch (same huggingface_hub mechanics as
  vLLM: gated tokens via `HF_TOKEN`, Xet transfer, resume).
- **No download command** in the SGLang CLI (`serve`/`generate`/`version`/`list` only,
  `python/sglang/cli/main.py`) — use `hf download` on the Node, or the first start.
- **ModelScope**: `SGLANG_USE_MODELSCOPE=true` switches the source
  (`docs/references/environment_variables.mdx`).
- **Format rule**: safetensors HF repos (or ModelScope) — no GGUF input.

### 5.5 Post-action observability

- **Start**: wait for `The server is fired up and ready to roll!` in the log, then
  `GET /ready` → 200 (503 while starting/paused/unhealthy/shutting down —
  `docs/basic_usage/native_api.mdx` "Health Check").
- **Model identity after restart**: `/model_info` names the loaded model; `/server_info`
  carries server state.
- **Weight reload**: the update endpoint answers success/failure with parameter-size and
  name checks; a successful update auto-triggers `/flush_cache` (native_api "Update
  Weights From Disk").
- **Models list**: `/v1/models` exists on the **Rust frontend**
  (`rust/sglang-server/src/api_server/http/openai/models.rs`); the Python server's
  inventory is `/model_info` + `/server_info`. Which frontend a Node runs is a
  deploy-time fact the Hub should record per Node (the Rust rewrite is in flight —
  `engine-metric-surfaces.md` §5).
- **Metrics**: `/metrics` with `--enable-metrics` (series in `engine-metric-surfaces.md`
  §5, incl. `sglang:get_loads_duration_seconds` as the load-duration signal).

---

## 6. HuggingFace download mechanics (shared by Basalt packs, llama.cpp GGUFs, vLLM/SGLang safetensors)

All from `huggingface_hub` source (main, 2026-12-21) and the official docs
(`docs/huggingface_hub` guides/download + package_reference/environment_variables).

- **CLI**: `hf download <repo> [files...]` — multiple files show a progress bar and
  return the snapshot path; `--include`/`--exclude` glob patterns; `--dry-run` lists
  every file with its size and whether it is cached ("Will download 11 files (out of 26)
  totalling 5.6G"); `hf://[<TYPE>/]<ID>[@<REVISION>][/<PATH>]` URIs replace
  `--repo-type`/`--revision`. Legacy name: `huggingface-cli` (renamed `hf`).
- **Two destinations**: default = hub cache `$HF_HOME/hub` (default
  `~/.cache/huggingface/hub`), `models--org--repo/snapshots/<commit>/<file>` layout with
  a shared blob store `<CACHE_DIR>/blobs/<prefix>/<xet_hash>` symlinked into repo
  caches (dedup across repos; `HF_HUB_DISABLE_SHARED_BLOBS=1` off, `HF_HUB_DISABLE_XET=1`
  falls back to repo-local). `--local-dir DIR` = plain files in DIR (structure
  preserved) + a `.cache/huggingface/` metadata folder at its root that prevents
  re-downloading up-to-date files (safe to delete; git-ignored).
- **Gated/private repos**: a token with access is required — `HF_TOKEN` env var,
  `HF_TOKEN_PATH`, or `hf auth login` (stored at `$HF_HOME/token`). Without a valid
  token the hub raises `GatedRepoError` / treats the repo as not-found
  (`file_download.py:32,1170,1900`). Gating status is visible in the public API:
  `GET https://huggingface.co/api/models/<repo>` → `"gated"` field (queried live
  2026-12-21 for the Basalt pack: `gated: false`, with per-file sizes under
  `?blobs=true`).
- **Resume**: partial downloads are kept as `<etag>.incomplete` (cache) / blob
  `.incomplete` files; retries send `Range: bytes=<resume_size>-` and continue
  (`file_download.py:342-497`); a server ignoring Range (HTTP 200) resets to a full
  download; on completion a **size consistency check** compares written bytes against
  `expected_size` and fails the download on mismatch (`:447,494-497`).
- **Checksums**: for LFS files the etag **is the content sha256**
  (`REGEX_SHA256`, `:84-85`); cached files are validated against it
  (`_local_file_matches_sha256_etag`, `:610-619`, used at `:1495`); Xet storage is
  content-addressed — the client queries the CAS with the LFS SHA256 and assembles the
  file from xorbs with presigned URLs (docs download guide, "Xet" section). Fresh HTTP
  downloads get the size check + recorded etag; the sha256 match is enforced on cache
  reuse and by Xet CAS.
- **Disk space**: `_check_disk_space(expected_size, target_dir)` checks `shutil.disk_usage`
  on the target dir and each parent and **only warns** ("Not enough free disk space to
  download the file...") — it never aborts (`file_download.py:792-813`). A Hub download
  pipeline that must not fill a Node's disk needs its own pre-flight check (e.g.
  `df --output=avail` vs the repo's total size from the API) — this is exactly the
  "disk-space check" fog item in map #27.
- **Transfer backend**: Xet (`hf-xet`) now carries all transfers;
  `HF_HUB_ENABLE_HF_TRANSFER` is **deprecated** ("hf_transfer can't be used anymore");
  `HF_XET_HIGH_PERFORMANCE=1` is the modern saturate-the-link mode; files are written
  sequentially since hf_xet 1.3.0 (env-vars docs).
- **Per-engine format rule**: Basalt = `.basalt` packs (HF, ungated); llama.cpp = GGUF
  (HF quant repos, or its built-in `-hf`/`POST /models`); Ollama = registry blobs
  (GGUF inside; HF weights only via `ollama create` import); vLLM/SGLang = safetensors
  HF repos (auto-download at start, or `hf download` pre-staging).

## 7. Ollama registry mechanics (shared by `ollama pull`)

- **Registry**: `registry.ollama.ai` (default host; namespace `library`; tag `latest`;
  https — `types/model/name.go:38-43`), speaking the Docker registry v2 API:
  `GET /v2/<ns>/<model>/manifests/<tag>`, `GET /v2/<ns>/<model>/blobs/<digest>`
  (`server/images.go:1120,1489,1662`).
- **Content-addressed**: blobs are `sha256-<64 hex>` files under `$OLLAMA_MODELS/blobs`,
  shared across models; a pull fetches the manifest then **only the missing blobs**
  (openapi `x-mint`: "Ollama downloads only the files missing from the local server";
  re-pull with the same tag = update).
- **Resume + integrity**: blobs ≥ the resume threshold keep a `.tmp` partial and resume
  via `Range:`; sha256 is computed during download (resumed prefix re-hashed); digest or
  size mismatch deletes the partial and errors (`transfer/download.go:198-349`). Pruning
  removes unreferenced blobs and partial-download leftovers (`server/images.go`
  `PruneLayers`).
- **No gating/tokens** for library models; pushing to ollama.com needs a signed-in
  account (`POST /api/push`, username namespace — docs "Importing a Model").

---

## 8. Engine asks & management gaps

What the Hub cannot do today with the engines' own surfaces, per engine — the "blocked
on Engine" markers the spec (#27 destination) would carry:

| Engine    | Gap                                                                                                        | Ask / workaround                                                                                            |
| --------- | ---------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------- |
| Basalt    | Persistent config changes need a file write + process restart; no HTTP config API, no config-reload signal | Workaround: SSH file write + `systemctl restart`. Ask (optional): a config-reload route or `SIGHUP` re-read |
| Basalt    | No built-in model downloader; packs come from HF                                                           | Workaround: `hf download` over SSH. Ask (optional): a download route or registry                            |
| Basalt    | No service unit shipped; foreground process                                                                | Workaround: Node-side systemd unit; document `LimitMEMLOCK` for `ple-io ram`                                |
| Basalt    | `api-key` is command-line only — changing auth = restart                                                   | Workaround: keep loopback (no key needed); ask: key-in-file                                                 |
| llama.cpp | Single-model mode has no load/unload API; service socket = full API without key                            | Workaround: use router mode for dynamic management; keep `~/.config/llama.cpp` private (0700)               |
| vLLM      | Sleep/wake endpoints are dev-mode gated ("not exposed to users")                                           | Workaround: loopback-only over SSH; ask: a non-dev lifecycle route if the Hub needs sanctioned control      |
| vLLM      | No runtime model swap; `/invocations` unauthenticated even with `--api-key`                                | Workaround: restart per model; keep loopback                                                                |
| SGLang    | No model-swap API; `/v1/models` only on the Rust frontend; weight reload is admin-key gated                | Workaround: restart per model; `/model_info` for state; record frontend kind per Node                       |
| Ollama    | env-var config requires a systemd restart to apply; no `/metrics` shipped                                  | None blocking — restart is cheap; monitoring rides `/api/ps` + journal                                      |

No ask is needed for the core lifecycle anywhere: **every** shortlisted engine can be
listed, loaded, unloaded/killed, configured, and downloaded over SSH today. Basalt and
llama.cpp additionally offer _runtime_ (no-restart) load/unload; Ollama is natively
dynamic; vLLM/SGLang are restart-static with narrow dynamic levers (sleep/wake, weight
reload).

---

## 9. Cross-engine comparison (management axes)

| Axis              | Basalt                                                           | Ollama                                               | llama.cpp                                                 | vLLM                                      | SGLang                                               |
| ----------------- | ---------------------------------------------------------------- | ---------------------------------------------------- | --------------------------------------------------------- | ----------------------------------------- | ---------------------------------------------------- |
| Artifact format   | `.basalt` pack (NVFP4/MXFP8)                                     | registry blob (GGUF inside)                          | GGUF (+ mmproj/draft sidecars)                            | safetensors repo                          | safetensors repo                                     |
| Artifact location | operator dir (config-relative)                                   | `$OLLAMA_MODELS/blobs` + `manifests`                 | cache / `--models-dir` / presets                          | HF cache / `--download-dir`               | HF cache                                             |
| Identified by     | alias / file path (+ 16-hex cache id)                            | `[host/][ns/]model[:tag]`                            | `repo:quant` / path / alias                               | repo id / `--served-model-name`           | `--model-path` string                                |
| Process           | foreground `bin/basalt serve` + engine subprocess                | systemd `ollama.service`                             | bare / router / `llama service` daemon / docker           | bare `vllm serve` / docker                | bare `sglang serve` / docker                         |
| Config file       | JSON v2 (`//` comments)                                          | none (env vars)                                      | INI presets (router) + CLI args                           | YAML `--config`                           | YAML `--config`                                      |
| Config apply      | restart                                                          | `systemctl restart`                                  | restart / `?reload=1`                                     | restart                                   | restart                                              |
| List + state      | `/v1/models`, `/v1/status`                                       | `ollama list` / `/api/tags`, `ollama ps` / `/api/ps` | `GET /models` (router), `/props`, `/v1/models`            | `/v1/models`, `/health`                   | `/model_info`, `/ready`, `/v1/models` (Rust FE)      |
| Dynamic load      | `POST /v1/load`                                                  | `ollama run` / `keep_alive`                          | `POST /models/load`                                       | — (restart)                               | — (restart)                                          |
| Dynamic unload    | `POST /v1/unload`, `/sleep`, `/pause`                            | `ollama stop` / `keep_alive: 0`                      | `POST /models/unload`                                     | `/sleep` (dev mode)                       | —                                                    |
| Kill              | SIGTERM → engine QUIT                                            | `systemctl stop`                                     | SIGINT/SIGTERM (2nd = force)                              | process signal                            | process signal                                       |
| Download          | HF (`hf download`)                                               | registry pull (resume + sha256)                      | built-in `-hf`/`POST /models` (resumable) / `hf download` | auto at start / `hf download`             | auto at start / `hf download`                        |
| Download progress | tqdm (CLI)                                                       | NDJSON `{status,digest,total,completed}`             | SSE `download_progress`                                   | hf CLI progress                           | hf CLI progress                                      |
| Confirm load      | `200 {"status":"loaded"}`, `/health` percent                     | `/api/ps` row + `expires_at`                         | `/models` status, `?wait=1`, SSE                          | `/health_generate`, `/v1/models`          | `The server is fired up...`, `/ready`, `/model_info` |
| Confirm kill      | `200 {"status":"unloaded"}`, `/v1/status`                        | gone from `/api/ps`                                  | `/models` status, process gone                            | `/is_sleeping`, metrics                   | `/ready` 503, log                                    |
| Loopback auth     | none needed (Origin/Host checks pass curl); `--api-key` CLI-only | none on localhost                                    | `--api-key` optional; service socket = no-key             | `--api-key` partial (`/v1` prefixes only) | `--api-key` + `--admin-api-key`                      |

---

## Sources

- **Basalt** (tag `v0.10.0` unless noted; repo jesdga95/basalt, fetched 2026-12-21):
  `docs/running.md` (start-up, sleep/wake/pause, `/v1/vram`, `/v1/trace`,
  `/v1/cache/clear`, web-port split, console log, engine log), `docs/api.md` (control
  route list, auth), `docs/model-file.md` (pack format, parts), `docs/install.md`
  (install, `hf download` pack step), `docs/configuration/index.md` (config file,
  precedence, server flags), `docs/configuration/models.md` (router, `/v1/models`
  statuses, parking), `docs/models/qwen4-35b-a3b.md` (packs), `docs/changelog/0.9.0.md`
  - `0.10.0.md` (control-route age), `serve/handler.py` (route tables, control bodies,
    origin/host checks), `serve/security.py` (`host_allowed`, `origin_allowed`),
    `serve/server.py:914-922` (SIGTERM path), `serve/engine/process.py:364` (engine
    subprocess), HF API `api/models/jesdga/Qwen4-35B-A3B-Basalt?blobs=true` (pack files,
    ungated). Repo-local: `docs/local-llm.md`, `docs/research/engine-metric-surfaces.md` §1.
- **Ollama**: docs.ollama.com — `/cli` (commands incl. `stop`, `launch`), `/linux`
  (systemd unit, customize, logs), `/faq` (env vars, keep_alive, model directory,
  concurrency), `/import` (safetensors/GGUF import), `/api/pull`, `/api/ps`, `/api/tags`;
  `docs/openapi.yaml` (main: PullRequest/StatusEvent/DeleteRequest schemas, pull
  incremental note); source (main): `types/model/name.go:38-43` (registry defaults),
  `server/images.go:105-107,1120,1489,1662` (GGUF format, registry v2 paths),
  `manifest/paths.go` (blobs/manifests layout, `BlobsPath`), `manifest/manifest.go:23`
  (blob filename pattern), `transfer/download.go:198-349` (resume, sha256 verify),
  `envconfig/config.go:126-137` (keep-alive default 5 m).
- **llama.cpp**: `tools/server/README.md` (master, fetched 2026-12-21): common params
  (`-m`, `-mu`, `-hf/-hfr/-hff/-hft`, `-dr`, `--offline`, `--host`/`--port` defaults
  127.0.0.1:9931, `--api-key`, `--alias`, `--sleep-idle-seconds`), router mode
  (`--models-dir`, `--models-preset`, `--models-max`, `--models-memory-margin`,
  `--models-autoload`, INI presets, memory-based unloading), `GET /models`,
  `POST /models/load|unload`, `GET /models/sse`, `POST /models`, `DELETE /models`,
  service mode (`llama service start/status/restart/stop/run`, `llama serve`,
  service socket + `/service/*` endpoints, socket security note), Sleeping on Idle;
  `tools/server/server.cpp:399-410` (SIGINT/SIGTERM handlers); `common/hf-cache.cpp:34-62`
  (cache resolution order).
- **vLLM**: `docs/serving/online_serving/openai_compatible_server.md` (APIs, `--api-key`
  coverage warning, frontend selection), `docs/configuration/serve_args.md` (YAML
  `--config`, precedence, recipes conversion), `docs/configuration/model_resolution.md`
  (architectures resolution), `docs/features/sleep_mode` (levels, `VLLM_SERVER_DEV_MODE=1`
  - `--enable-sleep-mode`, curl examples, dev-endpoint warning),
    `docs/deployment/docker.md` (image names), source (main):
    `vllm/entrypoints/serve/dev/sleep/api_router.py` (`/sleep`, `/wake_up`, `/is_sleeping`,
    `/release_kv_cache_memory`), `vllm/entrypoints/serve/checkpoint/api_router.py`
    (`/checkpoint/*`), `vllm/entrypoints/serve/instrumentator/health.py:21,42`
    (`/health`, `/health_generate`), `vllm/entrypoints/launchers/launcher.py:492-497`
    (UDS, `0.0.0.0` default), `vllm/entrypoints/common/cli_args.py:313-318` (port 8000).
- **SGLang**: `docs/docs/basic_usage/cli_guide.mdx` (`sglang serve` guide, `--dry-run`),
  `docs/docs/get-started/quickstart.mdx` (docker/uv launch, readiness line),
  `docs/docs/basic_usage/native_api.mdx` (endpoint inventory, admin-key gating,
  deprecated aliases), `docs/docs/references/environment_variables.mdx`
  (`SGLANG_USE_MODELSCOPE`); source (main): `python/sglang/srt/server_args.py:457-461`
  (`--config` YAML), `python/sglang/srt/utils/server_args_config_parser.py`
  (ConfigArgumentMerger), `python/sglang/srt/entrypoints/http_server.py:804-1521`
  (route registrations), `python/sglang/cli/main.py:27-48` (subcommands),
  `rust/sglang-server/src/api_server/http/openai/models.rs` (`/v1/models`).
- **HuggingFace**: `huggingface_hub` source (main): `file_download.py` (resume
  `:342-497`, incomplete paths `:1325,1533-1558,2064-2085`, sha256 etag `:84-85,610-619,1495`,
  disk-space warning `:792-813`, gated handling `:32,1170,1900`); docs
  `huggingface_hub` guides/download (`hf download`, `--dry-run`, `hf://` URIs,
  `--local-dir` metadata, Xet CAS section) + package_reference/environment_variables
  (`HF_TOKEN`, `HF_TOKEN_PATH`, `HF_HOME`, `HF_HUB_CACHE`, shared blob store,
  `HF_HUB_ENABLE_HF_TRANSFER` deprecated, `HF_XET_HIGH_PERFORMANCE`); live API query
  `huggingface.co/api/models/jesdga/Qwen4-35B-A3B-Basalt?blobs=true` (2026-12-21).
- **Repo-local**: `docs/local-llm.md` (Basalt install/config/run on the reference Node,
  NVFP4 pack facts, vLLM road-not-taken), `docs/research/engine-metric-surfaces.md`
  (monitor-side surfaces; Ollama #16998 state), ADR-0002 (Engine seam), ADR-0003
  (loopback posture), map issue #27 + tickets #37/#39.
