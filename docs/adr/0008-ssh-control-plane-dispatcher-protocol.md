# SSH control plane: forced-command Dispatcher protocol

Hub→Node management rides a per-Node forced-command **Dispatcher** (map ticket #40, resolved 2026-12-21; threat model #38): one request per SSH session, verb + JSON arguments on **stdin**, JSON result on stdout — never argv interpolation. A closed verb allowlist (list/state, load, unload, kill, restart, configure + drift-hash read, download, archive, pull-back, box-cleanup delete, df pre-flight, version handshake) with per-verb validation: model-name charset, path containment under the models dir, download host allowlist = HuggingFace + Ollama registry. The Dispatcher is provisioned by the Hub-assisted one-time key injection (#31), version-pinned at provisioning, and checked by the Hub at connect — a mismatch refuses verbs and prompts re-provision. It is the Node's only inbound command surface; the loopback monitoring agent stays passive (#31).

The structural rationale (#38, verified against ssh(1)/sshd(8)): ssh(1) appends arguments separated by spaces and sshd(8) executes the command via the user's shell `-c` — the remote shell re-parses, so argv-alone quoting is necessary but not sufficient. Data on stdin is never interpolated. Blast radius is bounded by a dedicated non-root SSH user, `restrict`, never agent-forwarding (#38); every verb targets exactly one Node.

## Considered Options

- **Quoted argv with shell escaping** — rejected: #38's premise correction shows the remote shell re-parses; argv alone is not an injection defense.
- **Pull-based command queue** (Node polls the Hub for commands) — rejected: #39 settled the plane as Hub→SSH; it would make the Node agent an active command consumer, contradicting "passive monitor" (#31).
- **Full shell access with Hub-composed commands** — rejected: no structural injection defense; blast radius unbounded beyond the verb set.

## Consequences

- The verb set is frozen by allowlist; adding a verb is a protocol change, not an ad-hoc addition.
- Validation lives at the trust boundary, per verb: charset/containment/allowlist reject malformed input before any engine API call.
- Version skew is handled by the connect-time handshake; no partial-verb execution across versions.
- #30's Host+Origin validation remains a prerequisite gate in front of kill/config/delete at the Hub UI (#38).
- Confirmations (kill/restart, box-cleanup delete) and the audit table sit above the protocol, not inside it.
- The **Storage box** is a Node like any other; `box-cleanup delete` (ADR-0007) rides this protocol, while the box's snapshot and failover-receiving roles do not depend on it (ADR-0005).
