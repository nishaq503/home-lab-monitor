# Hub precedents & transport patterns (ticket #29)

**Question:** how do peer projects solve multi-Node aggregation, and what transport fits a thin
portable laptop Hub (little hardware of its own) that drives agents across devices?

**Context.** GLOSSARY: a **Hub** is a central view aggregating per-**Node** stats; a **Node** is one
machine running an Engine; today's monitor is single-Node. ADR-0002 reserves the seams a Hub needs:
`--node-name` (stamped once), composite `(node, ts)` PKs + migration, the Engine trait + runtime
registry, a frozen-and-additive API, and an inert `--cors-origin`. `docs/future-work.md` "Hub
transport fog" leaves transport, token auth, and Node discovery as Hub-era decisions with no ticket.
This file feeds the Hub scope & transport decision (ticket #31).

**Verdict, up front.** Every mature precedent splits into three transport families: **agent-push to a
hub listener** (Beszel WebSocket, Netdata child streaming, Komodo Periphery outbound, Alloy
remote-write), **hub-pull from a node endpoint** (Beszel SSH mode, Glances server, Prometheus
federation), and **tailnet/mesh as the addressing layer under either** (not a protocol any of these
projects ships, but the standard answer for a roaming control plane). For a thin laptop Hub the
affordable shape is **push-to-hub ingestion into the existing SQLite store** (family 1), with
**LAN pull as a degenerate fast path** (family 2) and **tailnet/SSH-tunnel addressing** (family 3)
for when the laptop is off-home-LAN. Node discovery is manual token minting in every precedent —
nobody auto-discovers across networks. A TSDB-weight control plane (Prometheus, Netdata parent) is
the wrong weight class for a laptop; the Beszel-class hub (single small binary + SQLite, ~15 MB
image) is the right one.

---

## 1. Beszel — hub + thin agents on PocketBase

**Topology.** Two components: a **hub** (web app on [PocketBase](https://pocketbase.io/), i.e. a Go
binary with an embedded SQLite-backed backend) and a thin **agent** per system that "communicates
system metrics to the hub" ([What is Beszel?](https://www.beszel.dev/guide/what-is-beszel)).

**Transport — two directions, deliberately.** The hub and agent talk over **either** of
([Security guide](https://beszel.dev/guide/security)):

1. **Agent-initiated WebSocket** to the hub URL at `/api/beszel/agent-connect` (hub port 8090).
   The agent dials out, so the hub can sit behind NAT/reverse proxy and the agent needs no inbound
   port. The docs explicitly recommend this mode with an HTTPS hub URL for untrusted networks.
2. **Hub-initiated SSH** to the agent's SSH server (agent port 45876). The hub generates an ED25519
   key on first start; the agent accepts only that key, with no PTY and no input, so a stolen hub
   key cannot execute commands. The hub does **not** verify the agent host key — SSH mode assumes a
   trusted network path; an interceptor can't read data but can feed the hub false metrics.

Over the WebSocket the protocol is **CBOR-encoded request/response** where the **hub drives**:
action codes like `GetData`, `GetSmartData`, `GetSystemdInfo` are sent hub→agent and answered
agent→hub ([`internal/common/common-ws.go`](https://github.com/henrygd/beszel/blob/main/internal/common/common-ws.go)).
So Beszel is "push transport, pull cadence": the agent-initiated connection survives NAT, the hub
polls over it.

**Node discovery / registration.** No autodiscovery. A human mints a **per-system token** in the
hub UI; the agent presents it as an `X-Token` HTTP header during the WebSocket upgrade. Then a
mutual-auth handshake: the hub **signs the token with its private key** and the agent verifies with
the hub's public key (proves the hub is the one the token belongs to); the agent then sends a
**machine fingerprint** — a secure hash of unique machine identifiers that locks the registration
to that physical machine — and the hub refuses a mismatch
([`internal/hub/agent_connect.go`](https://github.com/henrygd/beszel/blob/main/internal/hub/agent_connect.go)).
A **universal token** lets an unknown machine register itself as a new system; it is ephemeral by
default (expires after an hour) and shared-store based, meant to be enabled only while adding
systems ([agent_connect.go](https://github.com/henrygd/beszel/blob/main/internal/hub/agent_connect.go),
[Security guide](https://beszel.dev/guide/security)). Behind a reverse proxy the proxy must pass
WebSocket upgrades ([Reverse proxy guide](https://beszel.dev/guide/reverse-proxy)).

**Aggregation storage.** Hub-side only, in PocketBase/SQLite. History is **downsampled into
retention tiers** rather than kept at full resolution: 1-minute records kept 1 h, 10-minute records
12 h, 20-minute records 24 h, 2-hour records 7 days, 8-hour records 30 days
([`internal/records/records_deletion.go`](https://github.com/henrygd/beszel/blob/main/internal/records/records_deletion.go)).
That is the whole aggregation model: one SQLite file, periodic rollup, tiered deletion.

**Resource footprint.** Measured 2026-12-21 via the Docker Hub registry API: hub image **~14.6 MB**
compressed, agent image **~4.7 MB** (amd64). The agent is a small static Go binary; the hub is one
Go process. This is the "thin control plane is real" data point.

## 2. Netdata — parent/child streaming, vnodes, spaces/rooms

**Topology.** A **Parent** is an ordinary Netdata Agent configured to receive streaming data;
**Children** push metrics continuously to it; the Parent stores, processes, and visualizes
everything; Children keep collecting locally even when disconnected, and **replicate history** to
the Parent when a connection is (re)established
([Parents: your centralization points](https://learn.netdata.cloud/docs/netdata-parents),
[src/streaming/README.md](https://github.com/netdata/netdata/blob/master/src/streaming/README.md)).

**Transport.** A **custom binary protocol over TCP — not HTTP** — on port **19999**, multiplexed
with the web API (the server detects protocol from the handshake). TLS is optional via a `:SSL`
suffix on the destination; compression (ZSTD/LZ4/Brotli/Gzip, profile-dependent), a 10 MB default
send buffer, and a 5 s reconnect delay are built in. Streaming is **push**: children send, parents
receive ([src/streaming/README.md](https://github.com/netdata/netdata/blob/master/src/streaming/README.md)).

**Node discovery.** Static config: a child lists its parents in `[stream] destination` in
`stream.conf`; multiple destinations give failover/HA, and parents can form active-active clusters
([PARENT-CLUSTERS.md](https://github.com/netdata/netdata/blob/master/src/streaming/PARENT-CLUSTERS.md)).
Above that, Netdata Cloud organizes fleets into **Spaces** (primary collaboration environment,
members + access levels) and **Rooms** (grouping units inside a Space; a node belongs to exactly one
Space, any number of Rooms). **Virtual nodes (vnodes)** split one multi-component machine into
separate monitorable node identities from a single agent — the precedent for "one machine, several
reported nodes" ([organize doc](https://github.com/netdata/netdata/blob/master/docs/netdata-agent/configuration/organize-systems-metrics-and-alerts.md)).
Host labels stream child→parent automatically, so the Parent learns node metadata without extra
calls (same doc).

**Token auth.** Per-`[API_KEY]` sections on the parent: `type = api`, `allow from` IP allowlist,
plus optional TLS and per-child `[MACHINE_GUID]` overrides; Cloud claiming uses one-time keys
([src/streaming/README.md](https://github.com/netdata/netdata/blob/master/src/streaming/README.md)).
`is ephemeral node = yes` drops a child from the parent after inactivity — the precedent for
laptop Nodes that come and go.

**Aggregation storage.** Parent-side. Per-API-key `retention` (default 1 h in RAM) and `db =
dbengine`, i.e. tiered memory→disk storage with its own retention policy; replication backfills up
to a `replication period` (default 1 d) at a `replication step` (default 10 m)
([src/streaming/README.md](https://github.com/netdata/netdata/blob/master/src/streaming/README.md)).

**Resource footprint.** Netdata's own README claims "under 5% of one CPU core and about 200 MB of
RAM on a typical server, with machine learning enabled" and "~30 MiB of RAM on edge devices
configured as a lightweight Child" ([README](https://github.com/netdata/netdata/blob/master/README.md)).
But a Parent is a full agent: collectors + dbengine + alerts. That is a server-class, not
laptop-class, control plane — fine as a design reference, wrong weight for the thin-Hub budget.

## 3. Prometheus — federation (pull) vs remote_write (push)

**Federation is pull.** Any Prometheus serves `/federate`, which returns the **current value** of
series matched by `match[]` selectors; a central Prometheus scrapes it as an ordinary job with
`honor_labels: true`. Use cases: hierarchical trees (per-DC servers keep instance detail, global
servers keep aggregates) and cross-service pulls. Federation copies **instantaneous samples only,
not history** — each tier keeps its own retention
([Federation docs](https://prometheus.io/docs/prometheus/latest/federation/)). Targets come from
static config or service discovery (file/consul/k8s/HTTP SD) — nothing discovers peers by itself.
`/federate` has no auth of its own; TLS/basic auth is a deployment concern
([HTTPS and authentication](https://prometheus.io/docs/prometheus/latest/configuration/https/)).

**Remote write is push.** Every ingested sample is copied to a remote endpoint — batched,
snappy-compressed protobuf ([Remote-Write 1.0 spec](https://prometheus.io/docs/specs/prw/remote_write_spec/),
[2.0 spec](https://prometheus.io/docs/specs/prw/remote_write_spec_2_0/)). Prometheus
[Agent Mode](https://prometheus.io/docs/prometheus/latest/prometheus_agent/) is the thin shape:
scrape + remote_write, no local TSDB. Thanos/VictoriaMetrics push the same way via sidecars/vmagent
into object storage with a global query layer — powerful, but a cluster-scale answer.

**Fit for a thin laptop.** Prometheus-class footprint (TSDB + WAL + query engine) and pull-only
federation targeting static, always-reachable addresses are both wrong for a roaming laptop. The
_pattern_ worth stealing is remote_write's: **node-side scrape, push to a dumb receiver**, with
auth/TLS/retries configured on the sender.

## 4. Uptime Kuma — single instance, no hub

One self-hosted Node.js process does everything: it checks all targets itself (HTTP/TCP/PING/DNS/
push/…, 20-second intervals), stores history in its data volume (SQLite by default), and serves the
UI over Socket.IO. There is **no hub/agent split and no multi-node aggregation** — the "fleet" is
just URLs
([README](https://github.com/louislam/uptime-kuma/blob/master/README.md)).

The one remote-node pattern it has is the **Push/heartbeat monitor**: an external system phones
home to a per-monitor token URL and Kuma marks it up. That is the cheapest possible "Node" —
inbound token ping, no agent, no storage on the reporting side. For a laptop Hub it validates a
tiered idea: _liveness_ of a Node can be established by heartbeat without any agent at all;
metrics need more.

## 5. Grafana Alloy (ex-Grafana Agent) — node-side collector, push to center

Grafana Agent is deprecated in favor of **Alloy**, a distribution of the OpenTelemetry Collector
([migration doc](https://grafana.com/docs/alloy/latest/set-up/migrate/from-operator)). Alloy
scrapes Prometheus targets **locally on each node** and forwards them with
[`prometheus.remote_write`](https://grafana.com/docs/alloy/latest/reference/components/prometheus/prometheus.remote_write)
to any Prometheus-compatible store. Grafana's own guidance names the **push-to-proxy** pattern —
edge instances push to a pool of proxies/center — as the most common and recommended topology
([proxy/aggregation layer doc](https://grafana.com/docs/alloy/latest/configure/proxy)). Same
lesson as §3: the center should only have to **receive and store**; collection stays on the nodes.

## 6. Komodo — Core + Periphery, the homelab fleet pattern

**Topology.** **Core** is the web server/API/UI (state in MongoDB); every managed server runs
**Periphery**, "a small, stateless binary" that receives commands from Core over a bi-directional
WebSocket ([connect-servers doc](https://komo.do/docs/setup/connect-servers),
[What is Komodo?](https://komo.do/docs/intro)). Komodo is a deploy/command plane, not a metrics
TSDB — but its topology and auth are directly transferable to a Hub.

**Transport — both directions again.** Since v2, Periphery can operate **outbound**: given
`core_address` it dials Core over WebSocket (NAT-friendly; a new server just needs to reach Core)
([v2.0.0 release notes](https://komo.do/docs/releases/v2.0.0),
[periphery.config.toml](https://github.com/moghtech/komodo/blob/main/config/periphery.config.toml)).
Without `core_address` it accepts **inbound** connections from Core on port 8120
([connect-servers](https://komo.do/docs/setup/connect-servers)).

**Node discovery.** Manual, same as everyone: a human creates an **onboarding key** in Core,
installs Periphery with that key (and `--connect-as="$(hostname)"`), and the server appears in
Core. The onboarding key is single-use in practice (removed after onboarding; reusable, but the
docs say delete it) ([connect-servers](https://komo.do/docs/setup/connect-servers)).

**Token auth — the strongest precedent here.** On first connection Periphery generates its own
keypair and sends the public key to Core; Core pins it per server. All later traffic uses a
Noise-protocol-style handshake (X25519 + ML-KEM-768 key agreement) plus, from v2.4, a
post-quantum signature (ML-DSA-65) on each side; after the handshake every message is encrypted
and authenticated — protection that works even without TLS
([connect-servers §Authentication and Key Rotation](https://komo.do/docs/setup/connect-servers)).
Token-mint-then-pin-public-key is the pattern to copy if the Hub ever needs mutual auth beyond a
bearer token.

**Aggregation storage.** MongoDB on Core — configuration and state, not time series. Not a
metrics-storage model to copy, but it shows the hub-store can be a boring single database.

**Footprint.** Periphery is a small static binary; Core is Go + MongoDB. MongoDB is the heavy part;
the Hub equivalent is "we already have SQLite".

## 7. Glances — central browser mode, pull-only, no storage

**Topology.** Each machine runs `glances -s` (server mode): a FastAPI REST API at `/api/5` plus a
web UI on port **61208**, binding loopback by default
([quickstart](https://glances.readthedocs.io/en/latest/quickstart.html)). A client (`glances -c
@server`) or browser reads one server at a time. The **Central Glances Browser** (`--browser`)
aggregates a **static `[serverlist]`** from `glances.conf`, or auto-discovers Glances servers on
the LAN via **zeroconf** (mDNS, needs the `browser` extra) — and the docs warn that zeroconf
announcements are spoofable and passwords travel over clear HTTP, so verify addresses
([quickstart](https://glances.readthedocs.io/en/latest/quickstart.html)).

**Transport.** Plain LAN-direct HTTP(S) pull; servers behind a TLS reverse proxy are addressable by
URL in the serverlist. No tunnel, no mesh, no push.

**Auth.** Optional: `--set-password` writes a salted hash into `[outputs] password`; the API/UI
then require HTTP Basic or a JWT bearer from `/api/5/token`; clients keep per-host passwords in a
`[passwords]` section (quickstart, above).

**Aggregation storage.** **None.** Server mode is a live snapshot; history only exists if an
exporter pushes it elsewhere (InfluxDB/Prometheus/CSV). The central browser is a pure view — the
precedent for "Hub keeps no long-term store, Nodes keep their own".

**Footprint.** Python process per node; the aggregator is a TUI/WebUI tab. v5 replaced the v4
XML-RPC server with the REST API and dropped v4 client compatibility
([v5.0.0 release notes](https://github.com/nicolargo/glances/releases/tag/v5.0.0)) — a warning
about frozen-protocol drift, relevant to ADR-0002's frozen-and-additive API.

---

## 8. Comparison table

| Project           | Topology                                                         | Transport                                                                                 | Node discovery                                                                                                        | Token auth                                                                                                            | Aggregation storage                                                                        | Footprint (control plane)                                                                   |
| ----------------- | ---------------------------------------------------------------- | ----------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------- |
| **Beszel**        | Hub + thin agents; push transport, hub-driven poll cadence       | Agent→hub WebSocket (CBOR) **or** hub→agent SSH (ED25519, no PTY); reverse-proxy friendly | Manual: per-system token minted in hub; universal token (1 h ephemeral) for onboarding                                | Token header + hub challenge signature + machine-fingerprint pinning                                                  | Hub SQLite (PocketBase), tiered downsample: 1m/1h, 10m/12h, 20m/24h, 2h/7d, 8h/30d         | ~15 MB hub image, ~5 MB agent image; one Go process                                         |
| **Netdata**       | Parent ← Children (streaming + history replication)              | Custom binary protocol over TCP :19999 (not HTTP), optional TLS, compressed               | Static `destination` list in `stream.conf`; multiple parents = failover; Cloud spaces/rooms; vnodes split one machine | `[API_KEY]` + `allow from` IP allowlist + TLS; ephemeral-node option                                                  | Parent dbengine, RAM→disk tiers, per-key retention (1 h RAM default), replication backfill | Full agent per node; parent claims <5% of one core / ~200 MB RAM (own README); server-class |
| **Prometheus**    | Federation: pull tree; remote_write: push                        | HTTP scrape of `/federate` (instant samples only) / remote-write protobuf push            | Static config or SD (file/consul/k8s/HTTP); no peer discovery                                                         | None on `/federate` itself; reverse proxy / basic auth / TLS at deploy                                                | Each tier's own TSDB; federation copies no history                                         | TSDB + WAL + query engine; heavy                                                            |
| **Uptime Kuma**   | Single instance, no hub                                          | Instance checks targets directly; heartbeat/Push monitors = inbound token URL             | N/A (no nodes)                                                                                                        | Per-monitor token URL for push monitors                                                                               | SQLite in data volume                                                                      | One small Node.js process                                                                   |
| **Grafana Alloy** | Node-side collector → push to center (push-to-proxy recommended) | `prometheus.remote_write` (Prometheus wire protocol)                                      | Static scrape configs                                                                                                 | Configured per endpoint (basic/bearer/TLS)                                                                            | None — forwards to a remote store                                                          | Small collector process per node                                                            |
| **Komodo**        | Core + stateless Periphery agents                                | Bi-directional WebSocket; v2+ Periphery dials Core **outbound** (or Core→:8120 inbound)   | Manual: onboarding key minted in Core; `connect-as` hostname                                                          | Onboarding key → keypair pinning; Noise-style handshake X25519+ML-KEM-768, PQ signatures v2.4, per-message encryption | MongoDB on Core (config/state, not TSDB)                                                   | Small static agent binary; Core = Go + Mongo                                                |
| **Glances**       | Each node serves itself; central browser aggregates views        | LAN-direct HTTP pull (REST `/api/5` :61208); zeroconf autodiscovery on LAN only           | Static `[serverlist]` or mDNS (LAN-only, spoofable)                                                                   | Optional salted password → Basic auth or JWT                                                                          | None — live snapshots only; history via exporters                                          | Python process per node; aggregator is a view                                               |

Patterns across the table:

- **Push transport wins wherever the center may be unreachable-by-inbound** (Beszel WS, Komodo
  outbound, Netdata children, Alloy). Pull-only designs (Prometheus federation, Glances, Beszel
  SSH mode) all assume the center can reach the nodes — i.e. same trusted network.
- **Discovery is manual everywhere.** Token minting (Beszel, Komodo) or a static list
  (Netdata `destination`, Glances `[serverlist]`, Prometheus configs). The only autodiscovery is
  mDNS/zeroconf, which is LAN-bound and explicitly untrusted (Glances docs).
- **Auth converges on: per-node secret + identity pinning.** Beszel pins a machine fingerprint;
  Komodo pins a public key; Netdata pins an IP allowlist. A bare bearer token is the floor, not
  the ceiling.
- **The hub store stays boring**: SQLite with tiered downsampling (Beszel) or nothing at all
  (Glances). Nobody's thin hub runs a TSDB.

## 9. Transport shapes that fit a thin portable laptop Hub

Constraints that make the laptop special: little spare hardware (no TSDB, no DB engine, no room
for a collector fleet), and portability (IP changes, home LAN not always available, sometimes
behind NAT). ADR-0002 already reserves the storage and identity seams: composite `(node, ts)` PKs
in the existing SQLite, `--node-name` stamped once, frozen-and-additive API, inert `--cors-origin`.

**Shape A — push-to-hub ingestion (recommended core).** Each Node runs a thin agent (or the app
itself grows one) that dials the Hub's HTTP/WS listener and posts tick batches; the Hub is one
listener + the existing SQLite with `(node, ts)` PKs. Precedents: Beszel WebSocket, Komodo
outbound Periphery, Netdata children, Alloy remote-write. Properties: works over any addressing
that reaches the laptop (home LAN, tailnet hostname, or an SSH reverse tunnel — `ssh -R` needs no
new daemon); nodes need no inbound ports; Hub needs no knowledge of node IPs; registration
naturally carries `--node-name` + a token, mirroring Beszel's token+fingerprint and Komodo's
onboarding-key+keypin. Storage cost is zero new engines — exactly the future-work.md position that
"N Nodes × 1 Hz is a trivial single-writer SQLite workload; the lever is the pull loop, not the
driver."

**Shape B — LAN pull from the node's existing endpoint (fast path / fallback).** The Hub polls each
Node's already-exposed metrics endpoint (today: Basalt `/metrics`, `/v1/status`, `/slots`,
`/api/monitor`) over LAN HTTP, reusing the existing collector code — the Glances/Beszel-SSH/
Prometheus-federation family. Cheapest to build and it needs no node-side changes, but it only
works while laptop and Nodes share a network, and it forces a discovery story (static node list at
minimum; mDNS optional, LAN-only). Treat it as a mode of the same pull loop, not a second system:
identical storage, different addressing.

**Shape C — tailnet/mesh as the addressing layer, not a protocol.** Tailscale/WireGuard (or a
plain SSH reverse tunnel as the zero-dependency version) gives the laptop a stable address that
follows it between home, work, and travel, with NAT traversal and encryption handled outside the
app. No precedent project ships this — they all assume LAN or a reverse proxy — but it is the
standard homelab answer for a roaming control plane, and it composes with A and B: Shape A over a
tailnet address is indistinguishable from Shape A on LAN. App-layer token auth is still required
on top (Beszel's own docs warn its SSH mode assumes a trusted path and recommend WS+HTTPS on
untrusted networks).

**Recommendation shape for ticket #31:** A as the durable design (push ingestion, token+name
registration, SQLite `(node, ts)`), B as the LAN-only convenience reusing today's collector, C as
the deployment answer for the portable case. Manual token-minted discovery in all three — no
precedent supports cross-network autodiscovery, and the ADR-0002 seams (`--node-name`, frozen
additive API) already anticipate exactly this registration flow. The inert `--cors-origin` seam
matters only if the Hub UI pulls node APIs directly cross-origin; push ingestion sidesteps it.

## Sources

- Beszel: [What is Beszel?](https://www.beszel.dev/guide/what-is-beszel) ·
  [Security guide](https://beszel.dev/guide/security) ·
  [Reverse proxy guide](https://beszel.dev/guide/reverse-proxy) ·
  [`internal/hub/agent_connect.go`](https://github.com/henrygd/beszel/blob/main/internal/hub/agent_connect.go) ·
  [`internal/common/common-ws.go`](https://github.com/henrygd/beszel/blob/main/internal/common/common-ws.go) ·
  [`internal/records/records_deletion.go`](https://github.com/henrygd/beszel/blob/main/internal/records/records_deletion.go) ·
  image sizes via Docker Hub registry API (henrygd/beszel, henrygd/beszel-agent), measured 2026-12-21
- Netdata: [Parents: your centralization points](https://learn.netdata.cloud/docs/netdata-parents) ·
  [src/streaming/README.md](https://github.com/netdata/netdata/blob/master/src/streaming/README.md) ·
  [PARENT-CLUSTERS.md](https://github.com/netdata/netdata/blob/master/src/streaming/PARENT-CLUSTERS.md) ·
  [organize-systems-metrics-and-alerts.md](https://github.com/netdata/netdata/blob/master/docs/netdata-agent/configuration/organize-systems-metrics-and-alerts.md) ·
  [README.md](https://github.com/netdata/netdata/blob/master/README.md) (footprint claims)
- Prometheus: [Federation](https://prometheus.io/docs/prometheus/latest/federation/) ·
  [Remote-Write 1.0 spec](https://prometheus.io/docs/specs/prw/remote_write_spec/) ·
  [Remote-Write 2.0 spec](https://prometheus.io/docs/specs/prw/remote_write_spec_2_0/) ·
  [Agent Mode](https://prometheus.io/docs/prometheus/latest/prometheus_agent/) ·
  [HTTPS and authentication](https://prometheus.io/docs/prometheus/latest/configuration/https/)
- Uptime Kuma: [README](https://github.com/louislam/uptime-kuma/blob/master/README.md)
- Grafana Alloy: [migrate from Grafana Agent](https://grafana.com/docs/alloy/latest/set-up/migrate/from-operator) ·
  [prometheus.remote_write](https://grafana.com/docs/alloy/latest/reference/components/prometheus/prometheus.remote_write) ·
  [proxy/aggregation layer](https://grafana.com/docs/alloy/latest/configure/proxy)
- Komodo: [connect-servers](https://komo.do/docs/setup/connect-servers) ·
  [What is Komodo?](https://komo.do/docs/intro) ·
  [v2.0.0 release notes](https://komo.do/docs/releases/v2.0.0) ·
  [periphery.config.toml](https://github.com/moghtech/komodo/blob/main/config/periphery.config.toml)
- Glances: [quickstart](https://glances.readthedocs.io/en/latest/quickstart.html) ·
  [v5.0.0 release notes](https://github.com/nicolargo/glances/releases/tag/v5.0.0)
- Repo context: `GLOSSARY.md`, `docs/adr/0002-multi-node-seam-reservations.md`,
  `docs/future-work.md` ("Hub transport fog", "Hub-era store bridge")
