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

The forced-command Dispatcher (`command=…` wrapping) lands with #72 —
until then the line stays `restrict`-only.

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
