# Node SSH setup

The Hub manages Nodes over SSH (ADR-0008): a dedicated non-root user, a
`restrict` key line, a pinned host key, and never agent-forwarding. The
Hub-side posture is code-enforced (`src-tauri/src/ssh.rs`, ticket #64);
this guide is the Node-side half.

## 1. Dedicated non-root user

Create a dedicated account for Hub management — never root, never a
personal account (#38 blast radius):

```sh
sudo useradd --create-home --shell /bin/sh hlm
```

The shell must be a real one (`/bin/sh` or similar): sshd executes remote
commands via the user's shell `-c`, and a nologin shell would block them.
`restrict` (below) already disables pty, forwarding, and rc files.

## 2. One-time key injection

The Hub mints an ed25519 keypair per Node and produces the exact
authorized_keys line:

```text
restrict ssh-ed25519 AAAA… hlm-hub@<node>
```

`restrict` = no-agent-forwarding + no-X11-forwarding + no-port-forwarding +
no-pty + no-user-rc (authorized_keys(5)) — the Node-side half of "never
agent-forwarding"; the Hub's client additionally refuses to forward
anything (`ClearAllForwardings=yes`).

Install the line in the `hlm` account's `~/.ssh/authorized_keys`
(directory 0700, file 0600). Two ways:

- **Hub-executed (ssh-copy-id equivalent):** temporarily authorize a
  one-time key on the `hlm` account itself, hand its path to the Hub's
  provisioning (`OneTimeAccess`), and remove it afterwards. The Hub
  appends the line through that identity — fixed remote command, the
  line on stdin (#38: data never rides the command).
- **Manual paste:** append the line yourself via console or existing
  access.

Either way, confirm with the Hub's `verify_node`: it connects with the
provisioned key and refuses a root answer.

The forced-command Dispatcher (#72, ADR-0008) is the Node's only inbound
command surface: wrap the key line with `command=` so sshd runs the
Dispatcher binary no matter what the client sends:

```text
command="/usr/local/bin/home-lab-monitor dispatcher",restrict ssh-ed25519 AAAA… hlm-hub@<node>
```

The forced command is fixed template text — an absolute path to the
binary, no Node data ever interpolated (#38). With the wrap installed
the Hub's client command is ignored; without it the Hub falls back to
`home-lab-monitor dispatcher` on the SSH user's PATH. The Dispatcher
reads one JSON request per SSH session on stdin and writes one JSON
response on stdout (`src-tauri/src/dispatcher.rs`). After provisioning
the Hub pins the Node's Dispatcher version (the version handshake,
`HubDispatcher::pin_version`); a later mismatch refuses verbs and
prompts re-provisioning.

## 3. Host-key pinning (out-of-band fingerprint)

TOFU first-connect is structural — replace it with explicit delivery
(#38). On the Node, read the host-key fingerprint on its console:

```sh
sudo ssh-keygen -lf /etc/ssh/ssh_host_ed25519_key.pub
# 256 SHA256:… root@node (ED25519)
```

Capture the public-key line over the network (`ssh-keyscan -t ed25519
<addr>` from the Hub side) and give the Hub both: the captured line and
the console fingerprint. The Hub refuses to pin on mismatch, and every
connection afterwards uses the pinned file as its only host-key source
with `StrictHostKeyChecking=yes` — a changed key refuses the connection.

## 4. Revocation and rotation (ADR-0007)

- **Hub loss:** delete each Node's `authorized_keys` line for that Node's
  key. The Hub's revocation checklist (`HubSecrets::list_nodes`) names
  the Nodes; the provisioning report's fingerprint identifies the line.
- **Rotation:** regenerate and re-provision (both key and pin are
  overwritten); delete the old line on the Node.

## 5. Dispatcher deployment facts (dispatcher.toml)

`<config dir>/dispatcher.toml` (the `hlm` account's config directory)
carries the Dispatcher's Node facts — kept separate from the monitor's
`config.toml` so the shell UI's engine save (which rewrites `[[engines]]`)
never drops them:

```toml
models_dir = "~/models" # optional; default ~/models — the containment
                        # root for path-carrying verbs

[[engines]]
id = "basalt"
config_path = "~/Projects/basalt/basalt_config.json" # optional; the
                        # configure verb's target file
```

Verbs run as the `hlm` user — no sudo, ever (#38 blast radius): kill /
restart signal only same-uid engine processes (Linux `/proc` discovery),
and `configure` writes only files this account owns. An engine the
Dispatcher cannot reach with those bounds answers an honest refusal,
never a fake success.

The `download` verb (#81) runs the native tools as the same user: `hf`
(HuggingFace CLI) and `ollama` must be on the SSH user's PATH. HF_TOKEN
is read at download time from this account's 0600 secret store
(`<config dir>/secrets/node/hf_token`) and rides only the child process's
environment — never argv, never SSH, never audit (ADR-0007).

## 6. Storage box key lifecycle (archive + pull-back, #102)

A Node that archives Models to a Storage box rides a dedicated box-key
pair: the Node pushes (archive), the box streams models back (pull-back),
and the box-full cleanup deletes — both directions ride this one
credential (ADR-0007). The Hub generates the pair at box designation
(`storage_box::provision_box_key`, Hub side; the designation UI is #106):

- **Public half** → the box's `authorized_keys`, behind the forced command
  `command="home-lab-monitor archive-receive",restrict,no-agent-forwarding,no-port-forwarding`
  — the key can do nothing but the transfer endpoint's closed op allowlist
  (`receive`, `send`, `cleanup_delete`).
- **Private half** → pushed to the Node's 0600 store
  (`<config dir>/secrets/node/box_key`) — key material never rides the
  wire, never argv, never logs.
- **Host keys**: the box's host keys are pinned Node-side under
  `<config dir>/ssh/known_hosts/<box-node>` (section 3's rule).

The endpoint (`home-lab-monitor archive-receive` on the box) reads one
request envelope from stdin (op + model + hashes + size); file bytes ride
stdin/stdout after the envelope line — never argv. sha256 is verified on
arrival in both directions; a mismatch refuses and leaves nothing behind.
Archiving is a move: the Node's local copy is deleted only after the box
confirms the verified arrival.

**Revocation:** delete the box's `authorized_keys` line — the
provisioning report's fingerprint identifies it. **Rotation:**
regenerate and re-provision both halves; delete the old line on the box.
