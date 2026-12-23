# Peer auth & exposure models + loopback threat model (ticket #30)

**Question:** what auth/exposure models do peer monitoring/observability apps use, and what would
changing home-lab-monitor's no-auth stance require — given the loopback single-binary dashboard,
the frozen vanilla-JS frontend (ADR-0001 "zero changes to the frontend"), and ADR-0002's recorded
rejection of v1 token enforcement?

**Verdict: peers use three distinct models, and home-lab-monitor sits at the open end of two of
them.** (1) _Accounts + sessions + RBAC_ for multi-user web UIs — Beszel, Uptime Kuma, Grafana,
Langfuse. (2) _Shared-secret machine tokens on the data path + an open (or Cloud-gated) read-only
local dashboard_ — Netdata streaming keys, Netdata agent defaults, Ollama's origin allowlist.
(3) _Network-layer access control with no app auth_ — Tailscale tailnet ACLs, SSH tunnels.

The no-auth stance is not the problem in itself — every peer keeps an open local surface for the
loopback case — but the current server has **two exploitable holes that no tunnel fixes**, because
loopback traffic never leaves the machine: an unauthenticated destructive `POST /api/prune`
reachable as a blind cross-site write from any web page (no Origin check, simple-request content
types skip preflight, server ignores `Content-Type`), and DNS rebinding reads/writes (server never
validates `Host`). The cheap, frontend-independent fix is Host-allowlist + Origin-on-POST
validation (~server.rs only). Full app-level token auth is only frozen-frontend-compatible via
cookie sessions with a server-served login page, or HTTP Basic — header/query tokens break the
frozen `app.js` exactly as ADR-0002 recorded.

Charting archaeology (established, not re-derived here): no-auth is inherited from initial commit
`007951e`, never weighed on merits; the only recorded reason is ADR-0002's frozen-frontend rejection
of v1 token enforcement; ADR-0003's posture is non-loopback honored-but-warned, never locked.

---

## 1. Current stance (repo facts)

- **Bind/default**: `DEFAULT_HOST = "127.0.0.1"` — "Default dashboard bind address: loopback only,
  no auth" ([src-tauri/src/config.rs](../../src-tauri/src/config.rs) L40-41). `is_loopback()` accepts
  `localhost`/IPv4/IPv6 loopback; anything else "counts as exposed" (L341-347). Non-loopback host is
  honored but raises a persistent warning signal (`Resolution::non_loopback_host` → tray tooltip +
  settings banner). README: "Keep `host` on loopback: the dashboard has no auth."
- **Server surface**: six API routes (`/api/snapshot`, `/api/history`, `/api/turns`, `/api/db`,
  `POST /api/prune/estimate`, `POST /api/prune`) + embedded static dashboard
  ([src-tauri/src/server.rs](../../src-tauri/src/server.rs)). `handle_request` reads only URL,
  method, and body — **no `Host`, `Origin`, `Cookie`, or `Authorization` handling anywhere**; the
  only response headers are `Server`, `Content-Type`, `Cache-Control`.
- **Destructive route**: `route_post` JSON-parses the body regardless of `Content-Type` and runs
  `store.prune(before)` → `DELETE FROM ticks/turns WHERE ts/started_at < before` + `VACUUM`
  ([src-tauri/src/store.rs](../../src-tauri/src/store.rs) L669-686). No auth, no confirmation
  server-side (the confirm dialog is frontend-only), no rate limit. A far-future `before` epoch
  deletes all history; `VACUUM` makes it unrecoverable.
- **CORS**: `cors_origin` is parsed into config but **never served** — zero references in
  `server.rs`; the flag is inert by design (ADR-0002 reservation) and currently dead config.
- **CSP**: `"csp": null` in [src-tauri/tauri.conf.json](../../src-tauri/tauri.conf.json) (Tauri
  shell WebView gets no CSP injection); the served dashboard carries no CSP/`X-Frame-Options`/
  `X-Content-Type-Options` headers either.
- **Fronted fetch behavior** ([src-tauri/web/app.js](../../src-tauri/web/app.js) L863-877):
  `jget(u)` = bare `fetch(u)` — default `credentials: "same-origin"`, so cookies would ride
  automatically; no `Authorization` header, no query token. `jpost` sets
  `Content-Type: application/json`.
- **Engine precedent**: Basalt itself ships `--api-key` (command line only) _before_
  `--host 0.0.0.0` — "No API key needed while bound to 127.0.0.1 … before exposing"
  ([docs/local-llm.md](../local-llm.md) L144). The monitored engine has stricter exposure
  discipline than the monitor watching it.
- **ADR record**: ADR-0001 keeps the vanilla-JS frontend unchanged ("zero changes to the
  frontend"); ADR-0002 rejected "**Token-auth enforcement in v1** — the frozen vanilla-JS frontend
  fetches `/api/*` without auth, so enforcement breaks the dashboard unless the frontend changes";
  ADR-0003: host exposure "warned, not locked … a future hard localhost-only lock would be a spec
  change, not a code tweak."

## 2. Peer auth models (primary sources)

### Beszel — accounts + roles (hub), mutual-auth tokens (agent link)

Hub user management runs on PocketBase: an initial user is created during setup; roles are
**Admin / User / Read-only**; systems are shared by adding users to the system record; admin
config-export leaks every system's agent token, so admin = whole-hub trust
([beszel.dev/guide/user-accounts](https://beszel.dev/guide/user-accounts)). Hub↔agent link is
either SSH (hub-generated ED25519 key, agent accepts only that key, no PTY — command execution
impossible even if the key leaks) or WebSocket with a **mutual-authentication handshake**: agent
presents a per-system registration `token`, hub proves identity by signing the token with its
private key, agent answers with a machine `fingerprint` locking registration to the host
([beszel.dev/guide/security](https://beszel.dev/guide/security)). A **universal token** enables
self-registration of new systems; default ephemeral mode expires after an hour, persistent mode is
explicit opt-in ("anyone with the token can register new systems under your account while it's
active"). OAuth/OIDC login is documented. _Buys:_ multi-user hub with per-system sharing,
controlled enrollment, machine identity for every agent.

### Uptime Kuma — mandatory login, sessions, opt-in keys

First launch forces a setup page (account creation); every socket connection resolves a session
from cookies or an API key via better-auth unless the opt-in `disableAuth` setting is on; **every
state-changing handler calls `checkLogin(socket)`**
([server/server.js](https://github.com/louislam/uptime-kuma/blob/master/server/server.js), master).
API keys (since 1.21.0) secure the Prometheus `/metrics` endpoint: HTTP basic auth with the key as
password, shown once at creation, expiry support, "cannot be used to access the web interface"
([wiki: Prometheus API Keys](https://github.com/louislam/uptime-kuma/wiki/Prometheus-API-Keys)).
In 2.x/3.x the same keys also work as a socket login when the API & MCP feature is enabled
(`server.js`: "API keys only work as a socket login when the API & MCP is enabled"). Public status
pages are read-only by slug — a deliberate no-auth surface for sharing. _Buys:_ default-deny for
the management UI, a narrow machine credential for metrics scraping, zero-auth public sharing.

### Netdata — open local dashboard, token-gated streaming, Cloud-gated sensitive data

The closest structural analogue. **Streaming** (child→parent) uses a custom binary protocol over
TCP :19999, authenticated by a **shared API key**: child sets `api key` in `[stream]`, parent
defines `[API_KEY]` sections with `allow from` IP lists, per-machine-GUID sections override,
optional TLS ([src/streaming/README.md](https://github.com/netdata/netdata/blob/master/src/streaming/README.md)).
The **local dashboard is open by default**: anonymous access gets all metrics, charts, anomaly
detection, alerts, and "public" functions; _sensitive_ functions (processes incl. command lines,
systemd journal, network connections, DB queries, logs) are blocked unless signed in through
Netdata Cloud, with RBAC/SSO on paid plans
([access control](https://learn.netdata.cloud/docs/security-and-privacy-design/access-control-and-feature-availability)).
Opt-in hardening: `[web] allow connections from` IP restrictions, and **bearer token protection** —
one setting redirects dashboard visitors to Cloud SSO, issues 24 h tokens carrying Cloud roles,
and protects _all_ data APIs while static files stay public so the dashboard can render the
redirect ([bearer token protection](https://learn.netdata.cloud/docs/netdata-agent/configuration/securing-agents/bearer-token-protection)).
_Buys:_ zero-friction local read-only monitoring, sensitive data gated behind an identity
provider, machine-to-machine streaming keyed per parent. Note the design honesty: Netdata
explicitly documents _why_ anonymous gets metrics but not processes/logs — the same sensitivity
split home-lab-monitor would make if it ever added auth.

### Grafana — full IAM spectrum

Login form with basic auth by default; **anonymous access** is an explicit opt-in mode; IdP
integration (OAuth/SAML/LDAP) with role/team/organization sync; **service account tokens** are the
machine credential for the HTTP API (they fully replaced deprecated API keys in 2025); organization
roles Admin/Editor/Viewer (+ empty base role) and a server-admin role; fine-grained **RBAC** is
Enterprise/Cloud-only. ([configure access](https://grafana.com/docs/grafana/latest/setup-grafana/configure-access/),
[service accounts](https://grafana.com/docs/grafana/latest/administration/service-accounts/),
[RBAC](https://grafana.com/docs/grafana/latest/administration/roles-and-permissions/access-control/)).
_Buys:_ everything from "open viewer" to enterprise IAM — the spectrum, not a single model.

### Langfuse — RBAC hierarchy + scoped, user-independent API keys

Users authenticate via SSO/email; access is organized Owner/Admin/Member/Viewer/None across
organizations and projects (plus groups and project-level role overrides). **API keys**
(`pk-lf-…`/`sk-lf-…`) authenticate the public API, SDKs, and MCP server; they are "not tied to a
user", scoped to a project (or org), shown once, stored hashed, optionally expiring, and — since
2026-10 — carry **per-key permission presets** (Full access / Developer / Viewer / Application /
Scores ingestion). Public API auth = secret key as Bearer token + `langfuse-project-id` header
([RBAC](https://langfuse.com/docs/administration/rbac),
[public API](https://langfuse.com/docs/api-and-data-platform/features/public-api)).
_Buys:_ least-privilege machine access independent of any human account — the pattern a Hub
pulling Node `/api/*` would mirror.

### Ollama — no auth, one CVE, origin allowlist (precedent for this exact repo)

Ollama serves an unauthenticated API on `127.0.0.1`. **CVE-2024-28224**: DNS rebinding let a
visited web page reach the full API — chat with the model, delete a model, exhaust resources
(CVSS 6.6 MEDIUM per NVD; CWE-346). Patched in **0.1.29**
([GHSA-5jx5-hqx5-2vrj](https://github.com/advisories/GHSA-5jx5-hqx5-2vrj),
[NVD](https://nvd.nist.gov/vuln/detail/CVE-2024-28224)). Ollama's standing CORS/origin posture:
"Ollama allows cross-origin requests from `127.0.0.1` and `0.0.0.0` by default. Additional origins
can be configured with `OLLAMA_ORIGINS`" ([docs/faq.mdx](https://github.com/ollama/ollama/blob/main/docs/faq.mdx)).
An LLM-runtime peer hit precisely the rebinding hole home-lab-monitor still has open — with a
destructive verb (model delete ≈ `prune`).

## 3. Threat model: the loopback dashboard, ranked

Threat actor baseline: a malicious **web page** the user visits in any browser on the same
machine (plus, for lower ranks, LAN peers and other local processes). Loopback binding excludes
remote attackers only — `127.0.0.1:8090` is reachable from every page, every tab, and every local
process on the machine. "Localhost" ≠ "trusted local."

| #   | Severity        | Finding                                         | Preconditions                                                 | Impact                                                                                                                         |
| --- | --------------- | ----------------------------------------------- | ------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------ |
| T1  | **High**        | CSRF blind-write to `POST /api/prune`           | monitor running; user visits attacker page                    | all history deleted, `VACUUM`d — unrecoverable                                                                                 |
| T2  | **Medium-High** | DNS rebinding → full API read + write           | attacker controls a domain w/ short-TTL DNS; user visits page | telemetry exfil (node name, 52 tick metrics, per-turn timing, DB stats) + T1 with readable responses                           |
| T3  | **Medium**      | Non-loopback exposure (user opts in via `host`) | user sets non-loopback host; warning is non-blocking          | full read + destructive write from anywhere routable, no auth                                                                  |
| T4  | **Medium-Low**  | Direct localhost fetch from malicious page      | user visits attacker page                                     | writes land blind (=T1); response _reads_ blocked by SOP (no `Access-Control-Allow-Origin` served); fingerprinting oracle only |
| T5  | **Low-Medium**  | No security headers / CSP off                   | XSS or framing vector                                         | stored XSS via `innerHTML` of API data (model/node names, turn rows); clickjacking of the prune confirm stacks on T1           |
| T6  | **Info**        | Version + inventory disclosure                  | any request                                                   | `Server: home-lab-monitor/0.1`; `/api/db` row counts/size; no rate limiting                                                    |

**T1 — CSRF on the destructive POST.** A cross-origin `fetch(url, {method:"POST",
headers:{"Content-Type":"text/plain"}, body:'{"before":99999999999}'})` (or `sendBeacon`) is a
_simple request_: no CORS preflight, so it is sent. The server never inspects `Content-Type` —
`route_post` JSON-parses the raw body — never checks `Origin`, and has no token or cookie to check.
The dashboard's own confirm dialog is frontend-only; the API accepts the write directly. `before`
is an unvalidated `f64` epoch: a far-future value satisfies `ts < before` for every row. OWASP
WSTG-CLNT-19 names this pattern explicitly: "check whether the service accepts state-changing
requests that any page can send cross-origin without a preflight, such as a simple `POST` with a
`text/plain` body … a blind write that works without DNS rebinding"
([WSTG](https://wstg.owasp.org/latest/15-Client-side/19-DNS_Rebinding)). The dashboard's own
`jpost` uses `application/json` (preflighted cross-origin) — but the attacker is not the dashboard.

**T2 — DNS rebinding.** Same-origin policy compares scheme+hostname+port, not the resolved IP: a
page on `rebind.attacker.com` whose DNS later answers `127.0.0.1` issues same-origin-looking
requests to the monitor; the request carries `Host: rebind.attacker.com:8090` and **the server
never reads `Host`** (WSTG-CLNT-19; [GitHub's localhost dangers write-up](https://github.blog/security/application-security/localhost-dangers-cors-and-dns-rebinding/)).
Attacker script then _reads_ `/api/snapshot|history|turns|db` responses and exfiltrates them —
telemetry metadata (node name, all 52 metric columns, per-turn token/speed/TTFT stats, DB size and
row counts; no conversation content — turns store metrics, not text). Mitigating layer: Chrome's
**Local Network Access** permission prompt (launching in Chrome 142, announced 2025-06-09) gates
public→loopback requests behind a user permission
([Chrome blog](https://developer.chrome.com/blog/local-network-access)) — but WSTG is blunt: "A
service that is only protected by a browser prompt is still at risk from users who accept it and
from browsers that do not show it." Ollama's CVE-2024-28224 is the same shape against a more
destructive API. Primary defense per WSTG: **validate the `Host` header** — reject names the
service does not serve.

**T3 — exposure by config.** `host = "0.0.0.0"` is honored with a persistent warning and nothing
else: no auth, no TLS, no token, no Origin gate. Every LAN peer gets T1+T2 minus the browser
requirement — direct raw HTTP. Compare Basalt's own rule (`--api-key` before `--host 0.0.0.0`,
docs/local-llm.md L144): the engine the monitor watches is stricter than the monitor.

**T5 — headers/CSP.** `"csp": null` disables Tauri's CSP injection for the shell WebView; the
HTTP server sends no CSP/`X-Frame-Options`/`X-Content-Type-Options` on dashboard assets. `app.js`
renders API-derived strings through `innerHTML` (status line, banner, tile/turn rows), so any
attacker-influenced value (a hostile Basalt endpoint, a crafted node name) executes unrestricted.
Framing the dashboard allows clickjacking the prune-confirm button on top of T1's social path.

**What loopback binding _does_ buy:** exclusion of remote/LAN attackers (T3 class) and internet-wide
scanning. It buys nothing against T1/T2/T4 — those originate in the user's own browser, on the
same machine, which is exactly where the trust boundary was assumed to be.

## 4. Homelab norm: tunnel vs app-level auth

The dominant homelab pattern is **network-layer access control**: Tailscale (tailnet = SSO
identity + WireGuard mesh; ACLs/grants are deny-by-default, directional, _locally enforced_ at
each device, and — verbatim — "ACLs do not affect what a device can or cannot access on its local
network"; an empty policy file defaults to allow-all) or a plain SSH tunnel (`ssh -L 8090:127.0.0.1:8090`,
key-authenticated, port stays loopback-bound). Under either, _who can reach the port_ is answered
by the network layer, and app auth looks redundant — for the remote-exposure question it is.
[Tailscale ACLs](https://tailscale.com/docs/features/access-control/acls).

But the tunnel model has three gaps this repo's threat surface actually lives in:

1. **Browser-based localhost attacks (T1/T2/T4)** never traverse the tunnel — loopback traffic
   doesn't leave the machine. Tailscale gating says nothing about a malicious page in the user's
   browser. Only app-level checks (Host allowlist, Origin-on-POST, or a credential) close these.
2. **Other local users/processes** can reach `127.0.0.1:8090` regardless of tailnet membership.
3. **Hub-era machine clients** (ticket #31): when a Hub pulls Node `/api/*` across the tailnet,
   the network layer says "who _can_ connect"; peers still pair it with a credential saying "who
   _is_ calling" — Beszel's per-system registration tokens, Netdata's per-parent streaming keys,
   Langfuse's `sk-lf-` keys. Network identity and data-path identity are different layers, and
   every peer that matters runs both.

Peer pattern synthesis: **open (or lightly gated) local read surface + token-gated machine/data
path + identity-gated sensitive actions** — Netdata is the purest expression; Beszel and Kuma add
human accounts because they are multi-user products; home-lab-monitor is a single-user tray app,
so the human-accounts layer is the one it can legitimately skip.

## 5. Cost of opt-in token auth under the frozen-frontend constraint

Constraint sources: ADR-0001 ("keeps the vanilla-JS frontend unchanged"), ADR-0002's rejected
option ("enforcement breaks the dashboard unless the frontend changes"), ADR-0002's additive rule
(new routes/fields OK), and the frozen `app.js` fetch behavior (§1): bare same-origin `fetch`, no
header, no query token, cookies would ride automatically.

| Mechanism                                                            | Frozen `app.js` survives?                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      | Kills                                                                                                                           | Cost / caveats                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| -------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **a. Bearer/query token on `/api/*`**                                | **No** — app.js sends neither; every route 401s                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                | T3, T2, T4                                                                                                                      | Exactly ADR-0002's rejected option; requires frontend change → new ADR amending ADR-0001. Fine for _future Hub machine clients_ (separate process can set headers) — the breakage is only the Node's own dashboard.                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| **b. Cookie session + server-served login page**                     | **Yes** — additive route; login HTML served by the _server_ (not a `src-tauri/web/` change); app.js rides on automatic same-origin cookies                                                                                                                                                                                                                                                                                                                                                                                                     | T3; T1 via `SameSite=Strict` + Origin check; T2 partially (cookies are per-hostname, so a rebound domain carries no session)    | Login route + minimal page, session issue/validate, `HttpOnly`+`SameSite=Strict` cookie, constant-time compare, gate on routes, logout. CSRF re-introduced → OWASP: SameSite alone is insufficient (Lax leaks top-level safe-method navigations; Strict breaks legit cross-site links — acceptable here) and Origin verification is the defense-in-depth layer ([CSRF cheat sheet](https://cheatsheetseries.owasp.org/cheatsheets/Cross-Site_Request_Forgery_Prevention_Cheat_Sheet.html)). Parity harness: unauthenticated `/api/*` now 401 → harness must authenticate or whitelist (ADR-0002's whitelist machinery exists for declared divergences). |
| **c. HTTP Basic auth**                                               | **Mostly** — browser prompts once on navigation to `http://127.0.0.1:8090/`; MDN: same-origin fetch includes "HTTP cookies … The Authorization … headers" as credentials ([Using Fetch](https://developer.mozilla.org/en-US/docs/Web/API/Fetch_API/Using_Fetch)), and Chrome sends the cached credential on subsequent same-origin fetches. **Caveat: `fetch()` itself never triggers the prompt, and cross-browser caching of Basic credentials is not something this research verified — a 15-minute spike must confirm before committing.** | T1/T4 (cross-origin pages get no credential — no prompt, different origin), T2 (rebound origin ≠ localhost → no credential), T3 | ~30 lines (401 + `WWW-Authenticate` + compare). No logout/rotation UX, no reader/writer split, base64 ≠ encryption (fine on loopback, not on LAN without TLS).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| **d. TLS**                                                           | Yes (transparent)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              | T2 (rebound hostname won't match the cert — WSTG remediation)                                                                   | Cert management across 3 platforms + WebView trust store; does **not** fix T1 (CSRF works over TLS). Heavy for a homelab.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| **e. Network layer (Tailscale/firewall/SSH tunnel)**                 | Yes (zero code)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                | T3 class only                                                                                                                   | **Does not fix T1/T2/T4** — loopback traffic never crosses the tunnel boundary (§4).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| **f. Host-allowlist + Origin-on-POST validation** _(no auth at all)_ | Yes (zero frontend diff, zero config change)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   | T2 (Host check), T1 (Origin check: modern browsers send `Origin` on all cross-origin POSTs incl. `sendBeacon`/form posts)       | ~20 lines in `server.rs`; the two WSTG-primary defenses, independent of any auth decision. Existing server tests send `Host: test` → test fixtures need updating. This is the cheapest real hardening available and does not touch ADR-0001/0002/0003 at all.                                                                                                                                                                                                                                                                                                                                                                                           |

**Assessment.** Under the frozen-frontend constraint, "opt-in token auth" decomposes:

- _Token as the frozen dashboard's credential_ → only (b) or (c) work; (a) is ADR-0002's rejection
  verbatim. (b) is the honest build (~login page + sessions + cookie hardening); (c) is the cheap
  hack with an unverified browser-caching assumption.
- _Token as the Hub-era machine credential_ → (a) is fine **if enforcement is scoped**: a Hub
  client is a new surface (not the frozen dashboard), so header tokens for Hub pulls violate
  nothing — the breakage only occurs if enforcement is global. A coherent policy: **enforce auth
  only when bound non-loopback** ("exposed ⇒ credential required"), mirroring Basalt's own
  `--api-key`-before-`0.0.0.0` rule; loopback stays open so the frozen dashboard works. Residual:
  T1/T2/T4 survive on the open loopback surface — which is why (f) should land regardless of any
  auth decision, and why ADR-0003's warn-not-lock posture should probably become
  warn-and-require-credential rather than staying "warned, never locked."

## 6. Findings summary (for ticket #31's Hub scope & transport decision)

1. **Peer spectrum**: human accounts+RBAC (Beszel/Kuma/Grafana/Langfuse) for multi-user products;
   machine tokens (Beszel registration tokens, Netdata streaming keys, Langfuse `sk-lf-`, Grafana
   service-account tokens) for data paths; network layer (Tailscale/SSH) for reachability. No peer
   relies on the network layer alone where a browser can reach the port.
2. **Ranked threats**: T1 CSRF-prune (High) > T2 rebinding (Med-High) > T3 exposed-no-auth
   (Medium) > T4 blind localhost writes (Med-Low) > T5 headers/CSP (Low-Med) > T6 disclosure (Info).
   T1/T2 are open today and tunnel-proof; (f) Host+Origin validation closes both for ~20 lines.
3. **Opt-in auth cost**: frozen-frontend-compatible = cookie-session+login page (real build) or
   Basic (spike first); header/query tokens = ADR-0002's rejection unless enforcement is scoped to
   non-loopback binds or to Hub machine clients.
4. **Tunnel-vs-token**: tunnel answers "who can reach the port" (and is the homelab norm, making
   app auth redundant _for LAN/remote exposure_); token/Host/Origin answers "who is calling and is
   this request intended" — the layer a tailnet cannot cover, because the attack surface here is
   the user's own browser on the loopback interface.
5. **Unverified**: Basic-auth credential caching in `fetch()` across browsers (spike); Chrome LNA
   is Chrome-only and user-bypassable; Ollama's exact 0.1.29 patch mechanism cited via GHSA/NVD,
   not source-read.

## Sources

Peer docs/source: [Beszel security](https://beszel.dev/guide/security) · [Beszel user accounts](https://beszel.dev/guide/user-accounts) ·
[Uptime Kuma server.js](https://github.com/louislam/uptime-kuma/blob/master/server/server.js) · [Kuma API-keys wiki](https://github.com/louislam/uptime-kuma/wiki/Prometheus-API-Keys) ·
[Netdata streaming README](https://github.com/netdata/netdata/blob/master/src/streaming/README.md) · [Netdata access control](https://learn.netdata.cloud/docs/security-and-privacy-design/access-control-and-feature-availability) ·
[Netdata bearer token protection](https://learn.netdata.cloud/docs/netdata-agent/configuration/securing-agents/bearer-token-protection) ·
[Grafana IAM strategy](https://grafana.com/docs/grafana/latest/setup-grafana/configure-access/) · [Grafana service accounts](https://grafana.com/docs/grafana/latest/administration/service-accounts/) ·
[Grafana RBAC](https://grafana.com/docs/grafana/latest/administration/roles-and-permissions/access-control/) ·
[Langfuse RBAC](https://langfuse.com/docs/administration/rbac) · [Langfuse public API](https://langfuse.com/docs/api-and-data-platform/features/public-api) ·
[Ollama FAQ (OLLAMA_ORIGINS)](https://github.com/ollama/ollama/blob/main/docs/faq.mdx) · [GHSA-5jx5-hqx5-2vrj](https://github.com/advisories/GHSA-5jx5-hqx5-2vrj) · [NVD CVE-2024-28224](https://nvd.nist.gov/vuln/detail/CVE-2024-28224)

Security references: [OWASP WSTG-CLNT-19 DNS Rebinding](https://wstg.owasp.org/latest/15-Client-side/19-DNS_Rebinding) ·
[OWASP CSRF Prevention Cheat Sheet](https://cheatsheetseries.owasp.org/cheatsheets/Cross-Site_Request_Forgery_Prevention_Cheat_Sheet.html) ·
[Chrome: Local Network Access](https://developer.chrome.com/blog/local-network-access) · [WICG Local Network Access spec](https://wicg.github.io/local-network-access/) ·
[MDN: Using Fetch — credentials](https://developer.mozilla.org/en-US/docs/Web/API/Fetch_API/Using_Fetch) · [GitHub Security Blog: localhost dangers](https://github.blog/security/application-security/localhost-dangers-cors-and-dns-rebinding/) ·
[Tailscale ACLs](https://tailscale.com/docs/features/access-control/acls)

Repo: `README.md` · `src-tauri/src/server.rs` · `src-tauri/src/config.rs` · `src-tauri/src/store.rs` ·
`src-tauri/tauri.conf.json` · `src-tauri/web/app.js` · `docs/adr/0001-tauri-v2-rust-core.md` ·
`docs/adr/0002-multi-node-seam-reservations.md` · `docs/adr/0003-config-surface.md` · `docs/local-llm.md`
