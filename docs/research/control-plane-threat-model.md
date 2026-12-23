# Control-plane threat model: Hub-as-SSH-control-plane on untrusted networks (ticket #38)

**Question:** extend the closed peer-auth threat model (#30, `docs/research/peer-auth-threat-model.md`)
to the Hub-as-SSH-control-plane, assuming the Hub is a **mobile** laptop often on **untrusted
networks** (public Wi-Fi, phone cellular hotspot): untrusted local network, Hub as theft/loss
target, command injection into remote SSH commands, host-key pinning + DNS/cert validation,
blast radius & audit, and Hub-UI auth as the gate to the whole control plane.

**Verdict: the control plane's security rests on four cheap, structural wins, none of which need
a new dependency or an ADR change.** (1) A dedicated non-root SSH user per Node with a
`restrict` + forced-command dispatcher, with all user-supplied data passed **via stdin, never
interpolated into a shell string** — because `ssh` concatenates arguments with bare spaces and the
remote shell re-parses them, so even "argv not shell" on the Hub side does **not** prevent
injection (premise correction §5.1). (2) Out-of-band host-fingerprint delivery at provisioning +
`StrictHostKeyChecking=yes` — SSH's own first-connection trust is TOFU and cannot see a MITM at
first connect. (3) Per-Node keys in the OS keychain (passphrase- or FIDO2-protected), never agent
forwarding, and a written revocation-on-loss playbook (delete one `authorized_keys` line per Node;
optional CA + short-lived certificates to bound the window). (4) The Hub UI defaults to loopback
and requires the #31/#30 token whenever it is exposed — the charting notes already anticipate
"Hub UI is the LAN-facing surface", and an unauthenticated UI there hands fleet control to anyone
on the café Wi-Fi.

Reachability to Nodes from anywhere is assumed to ride a **secure overlay**; the mechanism is
ticket #31's call and is not decided here. Public Node exposure stays out of bounds (ADR-0003
posture, #30). The Node agent stays a passive monitor: everything below is Hub-side code plus
Node-side **ops artifacts** (sshd config, a dispatcher script, sudoers) — no change to the Node
app or its frozen dashboard is required.

This file feeds ticket #40 (management safety & auth), which is blocked by this ticket.

---

## 1. Repo facts and assumptions (verified this session)

- **No SSH code exists yet.** `rg -il "ssh|keyring|keychain|secret|credential"` over
  `src-tauri/src`, `src-tauri/Cargo.toml`, `docs/agents` returns zero matches. Everything below is
  forward-looking planning; there is no credential storage to audit today.
- **Existing deps that matter**: `ureq 3.6.0` (HTTP client for Basalt polls; docs.rs: "For TLS,
  ureq uses rustls or native-tls", and "The default enabled features are: rustls and gzip" —
  i.e. certificate verification is on by default), `rusqlite 0.44` (bundled; the audit-table
  option in §4 reuses it), `tracing`/`tracing-subscriber` per ADR-0004 (stdout, structured
  fields, `node = ...` convention), `regex 1.13`, `tauri 2.13`.
- **UI surfaces**: `src-tauri/web/` is the frozen Node dashboard (`app.js` renders API-derived
  strings through `innerHTML` — #30 T5); `frontend/` holds the settings window + first-run wizard
  (ADR-0003's shell-owned UI). The **management UI is a new Hub surface, not bound by ADR-0001**
  (map #27 notes) — so a header-token auth scheme is viable there without amending ADR-0001/0002.
- **Management operation set** (map #27 + ticket #39): per-Node load / unload-kill / configure /
  download / delete of Models and Engines, executed "over SSH from the Hub"; fleet-wide batch is
  fog. Config = engine launch args + per-model params, applied on restart. Downloads =
  HuggingFace + Ollama registry first.
- **Standing posture**: Hub = "thin portable laptop control plane" that "drives agents across
  devices"; "The Hub holding SSH credentials to every Node makes it a theft/loss target" (#27
  notes); Nodes stay loopback, no public Node exposure; the overlay mechanism is #31's.
- **Overlay assumption**: this document assumes an encrypted overlay (WireGuard-class: "an
  extremely simple yet fast and modern VPN that utilizes state-of-the-art cryptography … Noise
  protocol framework, Curve25519, ChaCha20, Poly1305" — [wireguard.com](https://www.wireguard.com/))
  carries Hub→Node traffic. It does **not** assume the overlay hides Node identity from the SSH
  layer: host-key verification (§3 C4) must still hold end-to-end, because a malicious or
  compromised overlay provider is inside the threat envelope of any overlay decision #31 makes.
- **Untrusted-network baseline**: NCSC: "When you use public Wi-Fi hotspots (for example in
  hotels or coffee shops), there is no way to easily find out who controls the hotspot, or to
  prove that it belongs to who you think it does" ([NCSC Small Business Guide v4, Oct 2020,
  Tip 5](https://www.ncsc.gov.uk/files/NCSC_A5_Small_Business_Guide_v4_OCT20.pdf)). NCSC's zero-trust
  principle 7 says the same structurally: "Don't trust any network, including your own"
  ([ncsc.gov.uk](https://www.ncsc.gov.uk/collection/zero-trust/architecture-design-principles/dont-trust-any-network)
  — page is JS-rendered; text confirmed via search-index snippet of the same URL, flagged).
- **OpenSSH versions cited**: current release 10.3, "released on 2026-04-02"
  ([openssh.com](https://www.openssh.com/txt/release-10.3)); Debian bookworm ships 9.2p1 (man-page
  footers). Man-page quotes below are from the OpenSSH portable man pages (Debian bookworm /
  OpenBSD), fetched 2026-12-21.

## 2. Threat inventory: ranked

Threat actors: (a) an attacker on the **untrusted local network** (café Wi-Fi, hotspot, rogue AP);
(b) a **thief** of the Hub laptop; (c) a **compromised Node** (or a malicious engine on one);
(d) **malware on the Hub** running as the user; (e) a **malicious web page / LAN peer** reaching
an exposed Hub UI. Severity = blast radius × likelihood for a single-user homelab tool.

| #   | Severity                 | Finding                                                                                                                                | Preconditions                                                                                       | Impact                                                                                                                         |
| --- | ------------------------ | -------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------ |
| C1  | **High**                 | Hub loss/theft/compromise → fleet compromise (it holds SSH credentials to every Node)                                                  | laptop stolen, or malware as user, or unattended unlocked session                                   | all Nodes' engines/models/configs driven by attacker; telemetry store exfiltrated                                              |
| C2  | **High**                 | Command injection: user-supplied values (model names, paths, config) re-parsed by the remote shell                                     | any code path that interpolates input into an `ssh` command string                                  | arbitrary command execution on the Node as the SSH user; with sloppy sudo, root                                                |
| C3  | **High** (if UI exposed) | Unauthenticated Hub UI on an untrusted LAN = the whole control plane is open                                                           | Hub UI bound non-loopback on café/hotspot network (charting's "LAN-facing surface" outcome)         | anyone on the network can kill engines, rewrite configs, delete models — #30's T1/T2 classes now front fleet-destructive verbs |
| C4  | **Med-High**             | Host-key MITM: first-connect TOFU, or `StrictHostKeyChecking` loosened, or DNS hijack of Node names                                    | attacker on path at first connect, or config drift to `no`/`ask`-accept                             | commands executed against an attacker "Node"; telemetry poisoned; stolen-command replay                                        |
| C5  | **Med**                  | Lateral movement & over-privilege: agent forwarding (`ssh -A`) or a root/broad-sudo SSH user turns one compromised Node into the fleet | forwarding enabled, or SSH user has broad sudo                                                      | compromised Node uses the Hub's agent/credentials against other Nodes                                                          |
| C6  | **Med**                  | Rogue output → Hub-UI XSS: remote stdout/config values rendered into the Hub WebView                                                   | a compromised Node (or hostile engine) emits crafted bytes; UI uses `innerHTML` (precedent: #30 T5) | script runs in the control-plane UI → drives C1/C3 against the fleet                                                           |
| C7  | **Low-Med**              | Traffic analysis on the untrusted network: fleet size, Node liveness, command timing/volume observable                                 | any local-network observer                                                                          | metadata disclosure; inference-schedule fingerprinting. Content/destinations hidden by the overlay (mechanism-dependent, #31)  |
| C8  | **Low-Med**              | Download-pipeline abuse: arbitrary URL/path/disk on the Node (SSRF into Node LAN, path traversal, disk exhaustion)                     | management download feature without validation (#39/#40 scope)                                      | Node-internal probes, overwrite of Node files, filled disks                                                                    |

## 3. Threat analysis

### C1 — The Hub is a theft/loss target: credentials at rest, protection, revocation

The Hub holds (or can reach) SSH credentials to **every** Node; loss of the laptop is fleet
compromise (#27 notes say exactly this). Decompose:

**At rest.** Three layers, cheapest first:

1. **OS full-disk encryption is the baseline assumption**, not a feature to build: FileVault —
   "FileVault protects your organization's data if a Mac is lost or stolen by making its contents
   unreadable without valid credentials" ([Apple Platform Deployment: Intro to FileVault](https://support.apple.com/guide/deployment/intro-to-filevault-dep82064ec40/web));
   BitLocker on Windows ([Microsoft Learn](https://learn.microsoft.com/en-us/windows/security/operating-system-security/data-protection/bitlocker/));
   LUKS/dm-crypt on Linux ([cryptsetup](https://gitlab.com/cryptsetup/cryptsetup)). Without it,
   "credential protection at rest" below is moot — disk off, laptop gone, fleet gone.
2. **Passphrase-protected keys + the OS keychain/secret store.** The `keyring` crate (v4.2.0,
   [crates.io](https://crates.io/crates/keyring)) "gives your application the ability to set, get,
   and delete both plain-text and binary secrets in the native secure stores on Mac, Windows, and
   \*nix operating systems, using exactly the same API" — one code path, three platforms (macOS
   Keychain, Windows Credential Manager, Linux Secret Service via the platform store). For the SSH
   keys themselves the boring answer is equally cheap: per-Node `IdentityFile`s under `~/.ssh`
   with per-key passphrases, unlocked through `ssh-agent` (or the platform ssh agent) rather than
   stored decryptable-by-disk alone.
3. **The agent socket is not a secret boundary.** ssh-agent(1): the socket "is accessible only to
   the current user, but is easily abused by root or another instance of the same user." Malware
   running **as the user** (threat actor (d)) can therefore _use_ the keys without extracting them
   — keychain storage raises the bar (OS prompt/Touch ID on macOS) but does not stop a same-user
   process on an unlocked, logged-in session. This is the residual risk no at-rest measure fully
   closes; §4's revocation playbook bounds it in time.

**Theft resistance upgrade (optional, cheap):** FIDO2/security-key-backed SSH keys. OpenSSH 8.2
(released **2020-02-14**) added `ecdsa-sk`/`ed25519-sk` key types: "FIDO tokens also generally
require the user explicitly authorise operations by touching or tapping them," and keys are usable
"so long as the hardware token is attached when the keys are used"
([release-8.2](https://www.openssh.com/txt/release-8.2); ssh-keygen(1) FIDO AUTHENTICATOR section,
including resident-key download). A stolen laptop **without the token** cannot authenticate.
Trade-off to record: a _resident_ key on a token that travels with the laptop just moves the
fleet-key to the token — token loss = fleet compromise, mitigated by the same revocation playbook.

**Revocation on loss (playbook, not code):**

- **Per-Node keys, not one fleet key.** Loss then means deleting one `authorized_keys` line on the
  affected Node(s) — a per-Node, minute-scale operation — instead of a fleet-wide re-key. Per-Node
  keys also make sshd's auth logs attribute activity to a Node-pair, and match the peer norm:
  Beszel's hub-generated ED25519 key accepted only by that agent, Komodo's per-server keypair
  pinning (#29 §1/§6).
- **Short-lived user certificates bound the window.** With a small CA (`TrustedUserCAKeys`:
  "public keys of certificate authorities that are trusted to sign user certificates for
  authentication" — sshd_config(5)), the Hub signs per-Node user certificates with
  `ssh-keygen -s ca -n principal -V +<interval>` (ssh-keygen(1): `-V` takes "a single time … or
  … two times separated by a colon"). A stolen cert expires on its own; immediate revocation is
  `RevokedKeys` ("Keys listed in this file will be refused for public key authentication",
  sshd_config(5)), which accepts a text file or a KRL.
- **Host keys have the same tooling**: `RevokedHostKeys` in ssh_config(5) ("Specifies revoked host
  public keys. Keys listed in this file will be refused for host authentication", text or KRL —
  added in OpenSSH **6.8**, [release-6.8](https://www.openssh.com/txt/release-6.8); KRL format:
  [PROTOCOL.krl](https://github.com/openssh/openssh-portable/blob/master/PROTOCOL.krl)), and
  `@revoked` lines in `known_hosts` are "never accepted for authentication or as certification
  authorities" (sshd(8), SSH_KNOWN_HOSTS FILE FORMAT).
- **The Hub's own store** (consolidated telemetry, ADR-0002 merge) is exfiltrated with the laptop
  regardless of SSH revocation — disk encryption is the only mitigation there; note it in the
  loss playbook.

**Fail-closed rule:** if the overlay is down or a Node is unreachable, management operations
should fail, never fall back to dialing LAN addresses over the current untrusted network (§3 C7,
§4 W9).

### C2 — Command injection: the remote shell is the injection point

**The mechanics, verbatim.** Two parsing stages, and the naive fix fails at the second:

1. Hub → ssh: ssh(1): "If supplied, the arguments will be appended to the command, **separated by
   spaces**, before it is sent to the server to be executed." Note: _separated by spaces_ — ssh
   does **not** quote or escape them.
2. ssh → remote shell: sshd(8): the client "requests an interactive shell or execution of a
   non-interactive command, which sshd **will execute via the user's shell using its -c
   option**."

So `Command::new("ssh").arg(node).arg("status").arg(model_name)` on the Hub still delivers
`status <model_name>` as one string to the Node's shell, which re-splits and re-interprets it. A
model name of `x; rm -rf ~` executes `rm -rf ~`. **Passing values as separate argv elements to ssh
is necessary but not sufficient** — the quoting must target the _remote_ shell, or the data must
never touch a shell at all. (OWASP makes the same shape of point about `Runtime.exec(String)` vs
shell: [OS Command Injection Defense Cheat Sheet](https://cheatsheetseries.owasp.org/cheatsheets/OS_Command_Injection_Defense_Cheat_Sheet.html).)

**Defenses, in OWASP's order** (same cheat sheet):

- **Option 1 — avoid OS commands / structured alternative.** The structural version for SSH: a
  **forced-command dispatcher** on the Node. `command="…"` in `authorized_keys` "Specifies that
  the command is executed whenever this key is used for authentication. The command supplied by
  the user (if any) is ignored," and "The command originally supplied by the client is available
  in the `SSH_ORIGINAL_COMMAND` environment variable" (sshd(8)); `ForceCommand` does the same
  server-side (sshd_config(5)). The Hub runs the fixed dispatcher with **no command argument** and
  pipes the operation as data on **stdin** (e.g. a JSON line: verb + validated fields). The remote
  shell ever sees only the fixed dispatcher path; user data never passes through _any_ shell. This
  is the cheapest structurally-injection-proof design and costs one small script per Node (an ops
  artifact, not app code).
- **Option 2 — escaping**, if a shell string is unavoidable: POSIX single-quote wrapping with the
  `'\''` break-escape (the `escapeshellarg()` pattern). OWASP's caveat applies verbatim: "Even
  though escapeshellarg() prevents OS Command Injection, an attacker can still pass a single
  argument to the command" — escaping stops injection, not **argument injection**.
- **Option 3 — parameterization + input validation**: "these [commands] must be validated against
  a list of allowed commands"; arguments via "Positive or allowlist input validation" or an
  "Allowlist Regular Expression" excluding metacharacters — OWASP Note A lists them:
  ``& | ; $ > < ` \ ! ' " ( )`` — plus length limits; and "For commands that support it, use `--`
  to end option parsing." Concretely for this repo: a model-name/path regex like
  `^[A-Za-z0-9._-]{1,128}$` (the repo already depends on `regex`), a fixed verb allowlist
  (`status|load|unload|restart|configure|download|delete`), and `--` before positional values.
- **Additional defenses** (same sheet): "Applications should run using the lowest privileges that
  are required … create isolated accounts with limited privileges that are only used for a single
  task." → the dedicated non-root SSH user (§4 W1).

**sudo is the same trap one level up.** sudo(8) (1.9.13): "If a command is specified, it is passed
to the shell as a simple command using the -c option. The command and any args are concatenated,
separated by spaces, after escaping each character … except for alphanumerics, underscores,
hyphens, and **dollar signs**." So sudo rules must pin **exact** commands — `Cmnd_Alias` with
literal unit names and `NOPASSWD` (sudoers(5)) — never wildcards, and the dispatcher must map a
verb to a fixed unit name from its allowlist rather than passing user input to sudo at all.

**Adjacent: output is untrusted too** — the same data path runs in reverse (remote stdout/config
values rendered by the Hub UI). That threat and its fix live under C6 below.

### C3 — Untrusted local network: MITM, rogue AP, traffic analysis

- **What the transport already buys.** SSH is "intended to provide secure encrypted communications
  between two untrusted hosts over an insecure network" (ssh(1)) — content confidentiality survives
  a rogue AP _provided host keys are verified_ (C4) and the overlay/transport is end-to-end.
  NCSC's advice for the hotspot itself ("Don't connect to unknown Wi-Fi Hotspots", §1) is the
  user-level baseline; the app cannot fix who controls the AP.
- **The overlay is the reachability answer, and #31 owns it.** This ticket decides nothing about
  tailnet-vs-VPN-vs-relay. What the threat model requires of whichever mechanism #31 picks:
  (1) encryption end-to-end between Hub and Node (not merely to a relay); (2) Node addresses
  resolvable only inside the overlay — a Node's sshd/dashboard must never be dialable from the
  public internet or the local café LAN (ADR-0003/#30 posture: no public Node exposure); (3) the
  Hub fails closed when the overlay is down (§3 C1). Peer precedent for why app-layer auth still
  rides on top: Beszel's docs warn its SSH mode "assumes a trusted network path" and recommend
  WS+HTTPS on untrusted networks (#29 §1); Tailscale's own docs note "ACLs do not affect what a
  device can or cannot access on its local network" (#30 §4) — the network layer answers _reach_,
  not _identity_.
- **DNS on untrusted networks.** If Node addressing uses names, resolution must ride the overlay's
  resolver, never public DNS from the hotspot network (a rogue AP answering DNS is the classic
  path to C4's "fake Node"). Addressing Nodes by overlay-provided address/IP removes the DNS
  layer from the attack surface entirely — cheapest option, and it composes with any #31 outcome.
- **Traffic analysis (C7) is inherent and cannot be app-fixed.** Encryption hides content; the
  local network still observes peers, timing, and volume. _[INFERENCE — general property of
  encrypted transport on shared media; no primary source fetched for this specific claim.]_ What
  the overlay _may_ add is destination-hiding (a mesh hides per-Node destinations behind overlay
  endpoints; a relay topology hides even more) — mechanism-dependent, so #31's decision carries a
  privacy consequence worth stating there. Residual exposure today: fleet size and command timing
  are metadata a café observer collects regardless.
- **The Hub UI on that same network is the real hole** — unauthenticated exposure is the C3 row
  in §2; the gate requirements are §3 C6 and §6.

### C4 — Host-key pinning + DNS/cert validation

- **The pinning primitive.** `known_hosts` lines carry an optional marker: "@cert-authority" (a CA
  key) or "@revoked" (a key that "must not ever be accepted"), hostnames may be stored hashed
  ("start with a '|' character"), and patterns support `*`/`?` wildcards and `!` negation
  (sshd(8), SSH_KNOWN_HOSTS FILE FORMAT). Hashing hides names "should the file's contents be
  disclosed" — privacy, not security.
- **Strictness.** ssh_config(5), `StrictHostKeyChecking`: `yes` "will never automatically add host
  keys … and refuses to connect to hosts whose host key has changed. This provides maximum
  protection against man-in-the-middle (MITM) attacks"; `accept-new` auto-adds new keys but still
  refuses changed ones; `ask` is the default; and "The host keys of known hosts will be verified
  automatically in all cases." **Requirement for the control plane: `yes`**, with keys pre-seeded
  (§4 W3).
- **The TOFU gap is structural.** With `ask`/`accept-new` (or a bare first connect), the _first_
  connection is trusted on first sight — a MITM present at that moment is indistinguishable from
  the real Node, and everything after inherits the poison. No OpenSSH setting closes this; the
  only fix is **out-of-band fingerprint delivery at provisioning** (read the Node's host key
  fingerprint over a channel the attacker doesn't control — console, existing trusted link, QR —
  and seed `known_hosts` before the first management connection). This is the cheapest win in the
  whole document and it is pure ops.
- **Rotation & revocation.** `UpdateHostKeys` "supports graceful key rotation by allowing a server
  to send replacement public keys before old ones are removed" (ssh_config(5)); stolen/retired
  host keys go in `RevokedHostKeys` (text or KRL, §3 C1). Node re-installs (new host keys) must
  be a deliberate, re-pin operation — never silently accepted.
- **Certificates for downloads.** Model downloads (HuggingFace/Ollama registry, #39) ride HTTPS
  through the repo's existing `ureq` 3.6, whose default features include `rustls` — certificate
  verification on by default (docs.rs, §1). Requirement: never disable it, and validate the
  download **URL and target path** against allowlists before the Node fetches (C8; #39/#40 own the
  pipeline details).
- **Overlay does not replace pinning.** If #31 picks an overlay whose provider could be compromised
  (or a relay path), end-to-end host-key verification is the last line that still tells the Hub
  it is talking to _its_ Node. Pinning survives every overlay decision.

### C5 — Blast radius & lateral movement

**What one compromised Hub can do** (threat actor (b)/(d)): drive every engine on every Node —
kill/restart all inference (fleet DoS), rewrite configs (persistence: a config write survives
reboots, so a malicious launch arg is a backdoor), download arbitrary models (disk exhaustion,
arbitrary content if URLs/paths are unvalidated), delete models (costly data loss), read anything
the SSH user can read on each Node, and exfiltrate the Hub's consolidated telemetry store.

**What one rogue command can do** is the same set scoped to one Node — _if_ the SSH user is
powerful. Bound it:

- **Dedicated non-root SSH user per Node** (`hlm-ctl`-class), owning only what management needs:
  engine unit files/config paths, model directories. OWASP's "isolated accounts with limited
  privileges … only used for a single task" (§3 C2).
- **`restrict` on the key.** sshd(8)'s `restrict` "Enable[s] all restrictions, i.e. disable port,
  agent and X11 forwarding, as well as disabling PTY allocation and execution of ~/.ssh/rc" — one
  option covers forwarding, PTY, and rc files; the control plane never needs any of them. (If the
  key options are ever loosened, sshd(8) also notes "one must not request a pty or should specify
  no-pty" for an 8-bit-clean channel.)
- **Never agent-forward.** ssh(1) on `-A`: "Agent forwarding should be enabled with caution. Users
  with the ability to bypass file permissions on the remote host … can access the local agent
  through the forwarded connection. An attacker cannot obtain key material from the agent, however
  they can perform operations on the keys" — i.e. a compromised **Node** could authenticate to
  **other Nodes** as the Hub. With per-Node `IdentityFile`s + `IdentitiesOnly` (ssh_config(5)) and
  no `-A`, a compromised Node holds only its own key. This is a one-line policy with a large
  blast-radius delta.
- **sudo, pinned.** Only the exact unit-restart commands the dispatcher needs, via `Cmnd_Alias` +
  `NOPASSWD` (sudoers(5)); the dispatcher maps verb → fixed unit name (§3 C2). No `sudo su`, no
  wildcard commands, no user input through sudo.
- **Audit integrity depends on the above.** If the SSH user can write Node logs, a compromised Hub
  erases its tracks. A dedicated non-root user with no log-write rights keeps the Node-side
  record (journald/sshd logs) intact even under Hub compromise — this is the structural argument
  for W1 beyond least privilege.
- **Per-Node scoping** matches the map: management is "per-Node drill-down only; fleet-wide batch
  = fog" (#27). Keep the API/verbs per-Node so one UI action cannot address the fleet at once;
  confirmations and rate limits are #40's call (blocked by this ticket).

**What must be logged** (feeds #40's audit decision):

- **Hub-side, every control-plane operation**: timestamp, Node, verb, sanitized target/arguments,
  result (success/failure), and originating surface (management UI vs CLI). ADR-0004's convention
  applies — structured tracing fields and spans (`node = …`), "never interpolated strings" — but
  stdout logs rotate and can be lost; an **audit** record should persist. Cheapest durable option:
  an append-only SQLite table via the existing `rusqlite` dep (additive schema, consistent with
  ADR-0002's migration machinery). #40 decides store-vs-stdout; the field list above is the
  requirement either way.
- **Node-side**: sshd auth logs already exist (journald; `FingerprintHash` selects "the hash
  algorithm used when logging key fingerprints" — sshd_config(5), so auth events carry key
  fingerprints for attribution). The dispatcher should log accepted verb+arguments as a second,
  Node-side opinion of every command — intact under Hub compromise per §3 C5 above.
- **Config writes**: log the before/after (or a hash) so a config backdoor is detectable after
  the fact; where config persists (Node files vs Hub store) is #39's decision, but the audit
  requirement rides with it.

### C6 — Hub-UI gate: output injection and auth

**Output injection.** Remote stdout/config values come back as bytes the Hub renders. A compromised
Node or hostile engine can emit crafted content; the Hub UI is a Tauri WebView and the frozen
dashboard already renders API-derived strings via `innerHTML` (#30 T5). Rule: every remote-derived
string goes through output encoding / text-node insertion, never `innerHTML` — OWASP
[XSS Prevention Cheat Sheet](https://cheatsheetseries.owasp.org/cheatsheets/Cross_Site_Scripting_Prevention_Cheat_Sheet.html)
(Output Encoding). Script in the control-plane UI drives C1/C3 against the fleet — the gate fails
from this side too.

**Auth gate.** The management UI is the only human interface to C1–C5; whoever authenticates to it
authenticates to every Node. Requirements (the mechanism rides #31's token decision and #30's
options — decided there, required here):

1. **Loopback by default**, mirroring ADR-0003's Node posture; non-loopback binds honored-but-warned
   at minimum, credential-required ideally (#30 §5's "exposed ⇒ credential required" policy maps
   onto the Hub UI directly).
2. **If the UI is LAN-facing** (charting's likely outcome, #27 notes): on an untrusted network that
   means the token is the _only_ thing between the café LAN and fleet control. #30's frozen-frontend
   constraint **does not bind this UI** — the management UI is a new Hub surface (#27 notes), so a
   header/bearer token is viable without amending ADR-0001/0002; if the Hub UI reuses frozen
   dashboard assets, #30's cookie-session/Basic options still govern that part.
3. **#30's cheapest win (f) — Host-allowlist + Origin-on-POST validation — applies to the Hub UI
   too**, and its severity escalates: a blind cross-site write that used to mean "wipe history"
   (T1) now means "kill engine / rewrite config / delete model" on a Node. CSRF and DNS-rebinding
   defenses are not optional once destructive verbs sit behind the UI.
4. **Physical layer**: an unlocked, logged-in laptop at a café is already C1; UI auth protects the
   _network_ path, not the physical one. Screen-lock policy and the revocation playbook (§3 C1)
   cover the rest.
5. **Alternative worth putting to #31**: expose the Hub UI only on the overlay (tailnet address),
   not the LAN — then "LAN-facing surface" becomes "tailnet-facing surface" and the network-layer
   gate does most of the work. That is a #31/#40 decision; the threat model only requires that
   _some_ gate exists before the UI is reachable off-box.

## 4. Cheapest wins (ranked, #30-style)

| #   | Win                                                                                                                                                                                                                                 | Kills / bounds                                    | Cost                                                          | Decided by                         |
| --- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------- | ------------------------------------------------------------- | ---------------------------------- |
| W1  | Dedicated non-root SSH user per Node; `authorized_keys` entry with `restrict` (+`no-pty`); forced-command dispatcher (`command=`/`ForceCommand`) reading operations from **stdin**, fixed verb allowlist                            | C2 structurally; C5 blast radius; audit integrity | One ops script + sshd config per Node; **zero Node app code** | #40 (scope), ops (provisioning)    |
| W2  | Hub spawns ssh via `std::process::Command` argv only (`Command::new(program)` — no local shell, [rust docs](https://doc.rust-lang.org/std/process/struct.Command.html)); per-Node `IdentityFile` + `IdentitiesOnly`; **never `-A`** | C5 lateral movement; local-shell injection        | A few lines + config policy                                   | #40                                |
| W3  | Out-of-band host-fingerprint delivery at provisioning → pre-seeded `known_hosts`; `StrictHostKeyChecking=yes`; `UpdateHostKeys` for rotation; `RevokedHostKeys`/KRL playbook                                                        | C4 (changed-key + TOFU-at-provision classes)      | Provisioning step + config; no code                           | #40 / ops                          |
| W4  | Credentials: per-Node passphrase-protected keys; OS keychain via `keyring` crate (4.2.0) or `~/.ssh` + agent; FIDO2 `*-sk` keys optional; FDE baseline (FileVault/BitLocker/LUKS)                                                   | C1 at-rest                                        | Crate dep or zero-dep file convention; FDE is OS config       | #40                                |
| W5  | Revocation-on-loss playbook: delete one `authorized_keys` line per Node; optional CA + short-lived certs (`ssh-keygen -s … -V …`) + `RevokedKeys`; host-key KRL                                                                     | C1 window                                         | Written procedure; CA optional                                | #40                                |
| W6  | Validation layer: verb allowlist; model-name/path regex (OWASP Note A metacharacters excluded) + length cap; `--` before positionals; sudoers `Cmnd_Alias` exact-unit `NOPASSWD`                                                    | C2 argument-injection residual; sudo trap         | Small validator module (repo has `regex`)                     | #40                                |
| W7  | Hub UI: loopback default; token when exposed (rides #31/#30); Host+Origin validation (#30 win f); output-encode every remote-derived string (no `innerHTML`)                                                                        | C3; C6/XSS                                        | #30's (f) is ~20 lines precedent; UI encoding is discipline   | #31 (token), #40 (UI)              |
| W8  | Audit: structured tracing events (`node`, verb, target, result, surface) per ADR-0004 + persistent audit table via existing `rusqlite` (decision for #40); dispatcher logs Node-side                                                | C5 detectability                                  | Tracing calls already wired; table is additive                | #40                                |
| W9  | Fail-closed reachability: management dials only overlay addresses; no fallback to LAN/public paths when the overlay is down                                                                                                         | C3/C4 fallback paths; C7 exposure                 | Policy + address validation                                   | #31 (mechanism), #40 (enforcement) |

**Assessment.** W1–W3 are the structural core and are mostly _ops_ (user, sshd config,
provisioning) — they cost Node-side setup time, not Hub code. W4–W6 are small Hub-side code
(policy + validation + storage convention). W7 rides decisions #31/#30 already own; W8–W9 are
policy. Nothing here requires a new ADR: ADR-0001 is untouched (Node dashboard frozen; management
UI is a new surface), ADR-0002's seams are respected (additive audit table fits the migration
machinery), ADR-0003's posture extends naturally to the Hub UI, ADR-0004's tracing convention
carries the audit fields.

## 5. Premise corrections & surprises

1. **"Use argv, not shell strings" is not sufficient for SSH.** ssh concatenates arguments with
   bare spaces before sending (ssh(1)), and sshd executes the result via the remote user's shell
   `-c` (sshd(8)). The remote shell re-parses everything; local argv separation changes nothing
   about injection. Quoting must target the remote shell, or data must bypass the shell entirely
   (stdin + forced-command dispatcher — W1). This is the single most important correction for
   #39/#40's "SSH orchestration" work.
2. **#30's frozen-frontend constraint does not bind the management UI.** Map #27 records the
   management UI as "a new Hub surface (not bound by ADR-0001)" — so header-token auth is viable
   there; ADR-0001/0002's constraint governs only the Node's frozen dashboard. #30's cookie/Basic
   analysis still applies if the Hub UI reuses frozen assets.
3. **#30's T1/T2 classes re-emerge at higher severity.** CSRF blind-write and DNS rebinding against
   the Hub UI now front fleet-destructive verbs (kill/restart/config/delete) instead of history
   prune. #30's win (f) (Host+Origin) is a prerequisite for the management UI, not optional
   polish.
4. **Traffic analysis is not fixable at the app layer**, and the overlay's destination-hiding is
   mechanism-dependent (#31). Stated as inherent metadata exposure; flagged as _[INFERENCE]_ in
   §3 C3/C7.
5. **FIDO2 keys protect a stolen laptop only if the token is not with it**; resident keys move the
   fleet key onto the token. Either way the revocation playbook (W5) is the real answer to loss.
6. **SSH's first-connect TOFU cannot be configured away** — `StrictHostKeyChecking=yes` only helps
   if keys are pre-seeded out-of-band (W3). A "pin on first use" policy is pinning the attacker's
   key if the MITM is present at first connect.
7. **The overlay assumption has a limit**: an overlay (or relay) provider inside the trust envelope
   sees traffic metadata and, if compromised, can MITM _unless_ end-to-end host-key verification
   holds (C4). Pinning is the control that survives every #31 outcome.
8. **Version facts** (verified): FIDO2/sk- keys landed in OpenSSH 8.2 (2020-02-14);
   `RevokedHostKeys` in 6.8; KRL format in PROTOCOL.krl; current release 10.3 (2026-04-02);
   Debian bookworm ships 9.2p1. Any Node/Hub OS older than 8.2 lacks security-key support.

## 6. Open questions handed to #40 (and #31 where noted)

- Dispatcher protocol shape: stdin JSON vs quoted-argv; which verbs; where the dispatcher script
  is provisioned and versioned (#39 owns operation semantics, #40 owns safety).
- Credential storage decision: `keyring` crate vs `~/.ssh` + agent vs FIDO2-only; per-Node keys
  mandatory?; CA + short-lived certs worth the moving parts, or is the delete-one-line playbook
  enough for a homelab?
- Audit store: tracing-to-stdout only (ADR-0004 v1 position) vs additive SQLite audit table;
  retention; whether the Node-side dispatcher log is required.
- Hub UI exposure: loopback-only vs overlay-only vs LAN+token (#31 rides); confirmations and rate
  limits before destructive verbs (#40's explicit list).
- Download pipeline validation (URL allowlist, path traversal, disk-space check) — #39's pipeline,
  #40's safety gate; C8 above is the threat it must close.
- Overlay mechanism and whether Node addressing is by overlay name or IP (#31) — this document
  requires only: end-to-end encryption, no public Node reachability, fail-closed, DNS off the
  untrusted path.

## Sources

OpenSSH man pages (portable; Debian bookworm 9.2p1 / OpenBSD, fetched 2026-12-21):
[ssh(1)](https://manpages.debian.org/bookworm/openssh-client/ssh.1.en.html) ·
[sshd(8)](https://manpages.debian.org/bookworm/openssh-server/sshd.8.en.html) ·
[sshd_config(5)](https://manpages.debian.org/bookworm/openssh-server/sshd_config.5.en.html) ·
[ssh_config(5)](https://manpages.debian.org/bookworm/openssh-client/ssh_config.5.en.html) ·
[ssh-keygen(1)](https://manpages.debian.org/bookworm/openssh-client/ssh-keygen.1.en.html) ·
[ssh-agent(1)](https://manpages.debian.org/bookworm/openssh-client/ssh-agent.1.en.html)

OpenSSH release notes: [8.2 (FIDO2, 2020-02-14)](https://www.openssh.com/txt/release-8.2) ·
[6.8 (RevokedHostKeys)](https://www.openssh.com/txt/release-6.8) ·
[10.3 (2026-04-02)](https://www.openssh.com/txt/release-10.3) ·
[KRL format: PROTOCOL.krl](https://github.com/openssh/openssh-portable/blob/master/PROTOCOL.krl)

Security guidance: [OWASP OS Command Injection Defense](https://cheatsheetseries.owasp.org/cheatsheets/OS_Command_Injection_Defense_Cheat_Sheet.html) ·
[OWASP XSS Prevention](https://cheatsheetseries.owasp.org/cheatsheets/Cross_Site_Scripting_Prevention_Cheat_Sheet.html) ·
[NCSC Small Business Guide v4 (Tip 5: unknown Wi-Fi hotspots)](https://www.ncsc.gov.uk/files/NCSC_A5_Small_Business_Guide_v4_OCT20.pdf) ·
[NCSC Zero Trust principle 7](https://www.ncsc.gov.uk/collection/zero-trust/architecture-design-principles/dont-trust-any-network) (JS-rendered; text via search snippet) ·
[WireGuard](https://www.wireguard.com/)

Platform/docs: [Rust std::process::Command](https://doc.rust-lang.org/std/process/struct.Command.html) ·
[ureq 3.6 docs.rs (rustls default)](https://docs.rs/ureq/3.6.0/ureq/) ·
[keyring crate 4.2.0](https://crates.io/crates/keyring) ([README](https://github.com/open-source-cooperative/keyring-rs)) ·
[sudo(8) 1.9.13](https://manpages.debian.org/bookworm/sudo/sudo.8.en.html) ·
[sudoers(5)](https://manpages.debian.org/bookworm/sudo/sudoers.5.en.html) ·
[Apple: Intro to FileVault](https://support.apple.com/guide/deployment/intro-to-filevault-dep82064ec40/web) ·
[Microsoft: BitLocker](https://learn.microsoft.com/en-us/windows/security/operating-system-security/data-protection/bitlocker/) ·
[cryptsetup](https://gitlab.com/cryptsetup/cryptsetup)

Repo: `docs/research/peer-auth-threat-model.md` (#30) · `docs/research/hub-precedents-transport.md` (#29) ·
`docs/adr/0001-tauri-v2-rust-core.md` · `docs/adr/0002-multi-node-seam-reservations.md` ·
`docs/adr/0003-config-surface.md` · `docs/adr/0004-logging-stack.md` · `GLOSSARY.md` ·
map issue #27 notes · tickets #31, #38, #39, #40 · `src-tauri/Cargo.toml` · `src-tauri/web/app.js` · `frontend/`
