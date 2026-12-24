# Model archiving and fleet secrets

When a Node's disk crosses its archive threshold, the least-recently-used Models are archived to the Storage box — and the Node pushes the bytes itself, holding the box's SSH key, rather than routing gigabyte-scale transfers through the thin laptop Hub (map ticket #39, resolved 2026-12-21). This deliberately deviates from the control-plane threat model's all-credentials-on-the-Hub principle (#38): a compromised or lost Node exposes the box's key, and the box holds archived models plus fleet snapshots. Both directions ride the one credential: push = archive, pull = pull-back on load.

Every machine in the fleet — the **Hub** included — stores only the secrets it needs, in a uniform 0600 file store in its config directory (map ticket #40, resolved 2026-12-21) (amended by the #57 review: **hub_token** — the Node's Hub-ingest Bearer (#91/#83) — is the recorded exception, spec-driven: the spec has the user paste it into the Node's `config.toml`, which the repo leaves at default perms with full-disk encryption as the at-rest baseline; the `--hub-token` flag form warns at load, argv being readable from `/proc/<pid>/cmdline`; ingest itself rides the tailnet only, ADR-0005). The Hub holds one ed25519 private key per **Node** plus the GitHub PAT; a **Node** holds its **Storage box** key's private half, its HF_TOKEN, and per-engine read tokens — loopback engine credentials, never held by the Hub (monitoring is a Node-local pull; management rides SSH); the box holds public halves only. Full-disk encryption is the at-rest baseline; the `keyring` crate is a later laptop-only upgrade. This extends the archiving principle — a machine's loss exposes only what that machine holds — and narrows #38's all-credentials-on-the-Hub posture: hub loss now exposes Node reach + the PAT, never Node-local secrets. The Hub keeping per-Node private keys is unavoidable under SSH client auth.

## Considered Options

- **Hub-relayed archive transfer** (Hub SSHes both ends; all credentials stay on the Hub) — rejected: GB-scale transfers would crawl through a laptop on untrusted networks and require the Hub to be online.
- **Box-pulls-from-Node** — rejected: the box is the richer theft target, and it would hold Node keys instead.
- **Hub-central credential store** (#38's leaning) — rejected: hub loss becomes full-fleet exposure including Node-local secrets; contradicts the per-machine reframing settled in #40.
- **`keyring` crate everywhere** — rejected for now: headless Linux Nodes often lack a session bus (no Secret Service), forcing a second mechanism; same-user malware bypasses OS stores anyway (#38), so FDE is the real baseline. Kept as a later laptop-only upgrade.
- **~/.ssh + passphrase + ssh-agent** (#38's alternative) — rejected: agent daemon + passphrase prompts are awkward on headless Nodes; moving parts over 0600 + FDE with no gain.
- **CA + short-lived certificates** — rejected: moving parts; the delete-one-`authorized_keys`-line playbook is enough for a homelab (#38).

## Consequences

- Node-held box-key provisioning, rotation, and revocation are settled here (#40); sha256 verification on arrival keeps every move integrity-checked.
- Archiving happens only when a Storage box is configured; deletion never exists as a Node-side verb — cleanup runs as a prompted flow on the box only (the `box-cleanup` Dispatcher verb, ADR-0008).
- Revocation playbook: hub loss → delete per-Node `authorized_keys` lines + revoke the PAT on github.com; Node loss → delete the box-key line on the box. Rotation = manual regenerate + swap.
- HF_TOKEN never leaves its Node: the Dispatcher (ADR-0008) reads it at download time; it never crosses SSH, never rides argv, never lands in audit, never in the config-history repo. Provisioned by the user pasting it into the Node's store (#31 pairing precedent).
- The GitHub PAT is fine-grained (contents:write on the config repo only), Hub-local, and used via the Contents API over ureq only — never over SSH.
- Uniform 0600 files keep the store testable on headless Nodes without OS-keyring support.
