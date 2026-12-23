//! Storage box (#93, spec #57 §Hub, ADR-0005): the Hub-side snapshot
//! push and the box-side receiving gate.
//!
//! Steady state: the Hub pushes consistent snapshots — local
//! `VACUUM INTO` + SFTP push, keep last N, **no remote command on the
//! box**. The box runs the same binary with receiving enabled:
//! snapshots arrive as SFTP file placement (the sshd sftp subsystem
//! drops files into the receive directory) — the box executes nothing
//! of ours, and the Dispatcher (#72, ADR-0008) is not involved.
//! Snapshots and gap-pull are deliberately independent of the
//! Dispatcher protocol.
//!
//! Transport follows the #64 precedent: the system `sftp` client as a
//! subprocess — no SFTP crate (named-dependencies constraint). The
//! batch rides stdin (`-b -`); batch lines are protocol verbs
//! (`put`/`ls`/`rm`/`mkdir`/`chmod`), never a shell command.
//! Credentials are the designated box Node's #64-provisioned ssh key +
//! pinned host keys — a plain receiving credential. The Node→box
//! archive direction rides the #102 box key (private half in the
//! Node's 0600 store, forced-command public half on the box); the
//! lifecycle below generates and provisions that pair.
//!
//! The pairing registry rides the snapshot (spec #57 §Hub pairing):
//! the box validates failover pushes against it (#100 consumes it).

use std::fmt::Write as _;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::config::{self, StorageBoxConfig};
use crate::hub::{self, TokenRegistry};
use crate::ssh::{self, HubSsh, SshError, SshTarget};
use crate::store::Store;

/// Why a snapshot push failed. Messages carry names, paths, and
/// output-encoded remote output — never key material.
#[derive(Debug, thiserror::Error)]
pub enum BoxPushError {
    /// The local `VACUUM INTO` copy failed.
    #[error(transparent)]
    Store(#[from] crate::store::StoreError),
    /// The ssh store, a validation boundary, or the sftp transport
    /// failed.
    #[error(transparent)]
    Ssh(#[from] SshError),
    /// Filesystem failure at a local path.
    #[error("io at {path}: {source}")]
    Io {
        /// Path the OS failed on.
        path: PathBuf,
        /// Underlying OS error.
        source: std::io::Error,
    },
}

/// Why receiving-enabled mode failed to prepare.
#[derive(Debug, thiserror::Error)]
pub enum BoxReceiveError {
    /// `storage_box.dir` starts with `~` but no home directory is
    /// known.
    #[error("storage_box.dir: home directory unknown; use an absolute path")]
    HomeUnknown,
    /// The receive directory could not be created.
    #[error("io at {path}: {source}")]
    Io {
        /// Path the OS failed on.
        path: PathBuf,
        /// Underlying OS error.
        source: std::io::Error,
    },
}

/// Receiving-enabled mode (spec #57 §Hub): the box prepares its receive
/// directory at startup — the Hub's snapshots land there as SFTP file
/// placement: no remote command runs on the box and no Dispatcher is
/// involved (#93). Returns the resolved directory.
///
/// # Errors
/// [`BoxReceiveError::HomeUnknown`] when `dir` starts with `~` and no
/// home directory is known, or [`BoxReceiveError::Io`] when the
/// directory cannot be created.
pub fn prepare_receive(dir: &str) -> Result<PathBuf, BoxReceiveError> {
    let path = config::expand_tilde(dir).ok_or(BoxReceiveError::HomeUnknown)?;
    fs::create_dir_all(&path).map_err(|source| BoxReceiveError::Io {
        path: path.clone(),
        source,
    })?;
    Ok(path)
}

/// The fixed remote command writing the box-key private half into the
/// archiving Node's 0600 store (#102): `umask 077` + `cat >` — the half
/// rides stdin, never argv (#38) — overwriting on rotation. The path is
/// fixed template text (the Linux config dir relative to the SSH user's
/// home, carrying no Node data); non-Linux Nodes fall back to the manual
/// paste path (docs/node-ssh-setup.md).
const WRITE_BOX_KEY_COMMAND: &str = "umask 077 && mkdir -p .config/home-lab-monitor/secrets/node && cat > .config/home-lab-monitor/secrets/node/box_key";

/// Why the box-key lifecycle failed.
#[derive(Debug, thiserror::Error)]
pub enum BoxKeyError {
    /// The ssh store, validation, or transport failed.
    #[error(transparent)]
    Ssh(#[from] SshError),
    /// The Node store refused the private half.
    #[error(transparent)]
    Secret(#[from] crate::secrets::SecretError),
}

/// One box-key designation's report (#102): the minted public material
/// and the exact authorized_keys line installed on the box.
#[derive(Debug, Clone, PartialEq)]
pub struct BoxKeyReport {
    /// The public key line body (`ssh-ed25519 <blob> <comment>`).
    pub public_key: String,
    /// Its fingerprint — the out-of-band identity of the box-key line.
    pub fingerprint: String,
    /// The full authorized_keys line (forced-command wrap + options).
    pub authorized_keys_line: String,
}

/// The authorized_keys line for the box key's public half (#102, spec
/// #57 §Transfer): the forced-command wrap — only the archive-receive
/// endpoint runs for this key (archive push, pull-back, cleanup-delete;
/// the closed op allowlist lives at the endpoint) — plus `restrict` and
/// explicit no-forwarding options (#38 blast radius: no agent, no port
/// forwarding). The key's comment rides inside the public line from
/// ssh-keygen.
pub fn box_authorized_line(pair: &ssh::NodeKeyPair) -> String {
    format!(
        "command=\"{}\",restrict,no-agent-forwarding,no-port-forwarding {}",
        crate::archive::BOX_TRANSFER_COMMAND,
        pair.public
    )
}

/// Provision the box-key pair at box designation (#102, ADR-0007
/// lifecycle): generate the pair (system ssh-keygen), push the private
/// half to the archiving Node's 0600 store, and append the
/// forced-command public line to the box account's authorized_keys.
/// Both rides go over the Hub's per-Node keys — both machines are
/// provisioned Nodes — and the data rides stdin, never argv (#38).
///
/// Rotation = manual regenerate + run again: `cat >` overwrites the
/// private half; the old authorized_keys line is deleted manually (the
/// revocation playbook). Revocation = delete the box's line +
/// [`crate::secrets::NodeSecrets::revoke_box_key`] on the Node.
///
/// # Errors
/// Invalid box Node name, ssh-keygen failure, or ssh transport failure
/// during either ride.
pub fn provision_box_key(
    ssh: &HubSsh,
    node_target: &SshTarget,
    box_target: &SshTarget,
    box_node: &str,
) -> Result<BoxKeyReport, BoxKeyError> {
    crate::secrets::validate_name(box_node, "box node name")?;
    let pair = ssh::generate_box_keypair(box_node)?;
    let line = box_authorized_line(&pair);
    // Private half → the archiving Node's 0600 store (0600 via umask).
    ssh.run(
        node_target,
        WRITE_BOX_KEY_COMMAND,
        pair.private.expose().as_bytes(),
    )?;
    // Public half → the box account's authorized_keys (forced-command line).
    ssh.run(box_target, ssh::INJECT_COMMAND, line.as_bytes())?;
    tracing::info!(
        node = %box_node,
        fingerprint = %pair.fingerprint,
        "box key provisioned"
    );
    Ok(BoxKeyReport {
        public_key: pair.public,
        fingerprint: pair.fingerprint,
        authorized_keys_line: line,
    })
}

/// The box-side archive directory (#102): `storage_box.archive_dir`
/// tilde-expanded, default `~/archive`. The archive-receive endpoint
/// and box-cleanup-delete resolve model paths under it; `None` when the
/// default needs a home dir and none is known.
pub fn archive_dir(cfg: &StorageBoxConfig) -> Option<PathBuf> {
    let raw = cfg.archive_dir.as_deref().unwrap_or("~/archive");
    config::expand_tilde(raw)
}

/// Hub-side snapshot pusher: every interval, `VACUUM INTO` a consistent
/// local copy of the central store, SFTP-push it to the designated
/// Storage box keeping the last N, and sync the pairing registry so the
/// box can validate failover pushes (#100 consumes it). Inert unless a
/// box is designated (`storage_box.node`).
pub struct BoxPusher {
    store: Arc<Store>,
    target: SshTarget,
    dir: String,
    keep: usize,
    interval_s: f64,
    ssh: HubSsh,
    registry_path: Option<PathBuf>,
    /// Test seam (the download.rs `tools_dir` pattern): override the
    /// system sftp client with a stub resolved by absolute path.
    sftp_bin: Option<PathBuf>,
    /// Test seam: override the scratch dir for the local `VACUUM INTO`
    /// copy (default: the platform temp dir).
    scratch_dir: Option<PathBuf>,
}

impl BoxPusher {
    /// Pusher from the resolved designation: the box's credentials are
    /// the #64-provisioned ssh key + pinned host keys under the
    /// platform config dir, and the registry sync reads
    /// [`TokenRegistry::default_path`].
    ///
    /// # Errors
    /// [`BoxPushError::Ssh`] when the platform provides no config dir,
    /// the designation is incomplete, or node/addr/user fail their
    /// validation charsets.
    pub fn from_config(cfg: &StorageBoxConfig, store: Arc<Store>) -> Result<Self, BoxPushError> {
        let (Some(node), Some(addr), Some(user), Some(dir)) =
            (&cfg.node, &cfg.addr, &cfg.user, &cfg.dir)
        else {
            return Err(SshError::Refused {
                what: "storage box designation",
                reason: "node, addr, user and dir must all be set",
            }
            .into());
        };
        crate::secrets::validate_name(node, "storage_box.node").map_err(SshError::Store)?;
        ssh::validate_addr(addr)?;
        ssh::validate_user(user)?;
        let ssh = HubSsh::open_default()?;
        Ok(Self::new(
            store,
            SshTarget {
                node: node.clone(),
                addr: addr.clone(),
                user: user.clone(),
            },
            dir.clone(),
            cfg.keep,
            cfg.interval_s,
            ssh,
            TokenRegistry::default_path(),
        ))
    }

    /// Pusher at explicit stores — the test seam: tests root the ssh
    /// stores and the registry at temp dirs and override `sftp_bin`.
    pub fn new(
        store: Arc<Store>,
        target: SshTarget,
        dir: String,
        keep: usize,
        interval_s: f64,
        ssh: HubSsh,
        registry_path: Option<PathBuf>,
    ) -> Self {
        Self {
            store,
            target,
            dir,
            keep,
            interval_s,
            ssh,
            registry_path,
            sftp_bin: None,
            scratch_dir: None,
        }
    }

    /// The push loop: one push per interval for the life of the process
    /// (the `hub::Pusher::run` bracket). A failed push retries next
    /// interval — the next `VACUUM INTO` carries fresher state, and the
    /// merge on the box side is idempotent by composite PK anyway.
    pub fn run(self: Arc<Self>) {
        std::thread::spawn(move || {
            loop {
                if let Err(e) = self.push_once() {
                    tracing::warn!(
                        error = %e,
                        "storage box snapshot push failed; retrying next interval"
                    );
                }
                std::thread::sleep(Duration::from_secs_f64(self.interval_s));
            }
        });
    }

    /// One push cycle: consistent local copy → rotation decision → one
    /// sftp call (`-mkdir`, `put`, registry sync, `-rm` of the
    /// overflow). The local copy is scratch — removed either way.
    ///
    /// # Errors
    /// As [`BoxPusher::from_config`], plus store and transport
    /// failures.
    pub fn push_once(&self) -> Result<(), BoxPushError> {
        // 1. Consistent local copy — VACUUM INTO refuses an existing
        //    target, so a stale copy from a failed cycle goes first.
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        let name = format!("snapshot-{}.db", now.as_secs());
        let scratch = self.scratch_dir.clone().unwrap_or_else(std::env::temp_dir);
        let local = scratch.join(format!(
            "hlm-snapshot-{}-{}.db",
            std::process::id(),
            now.subsec_nanos()
        ));
        let _ = fs::remove_file(&local);
        self.store.vacuum_into(&local)?;
        // The copy carries fleet data while it waits to ship: 0600.
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&local, fs::Permissions::from_mode(0o600)).map_err(|source| {
                BoxPushError::Io {
                    path: local.clone(),
                    source,
                }
            })?;
        }
        // 2. Ship it, then drop the scratch copy on every path — a
        //    failed push never leaves fleet data behind in the temp
        //    dir.
        let result = self.push_batch(&local, &name);
        let _ = fs::remove_file(&local);
        result
    }

    /// The box-side half of one cycle: the rotation decision plus the
    /// single sftp call (`-mkdir`, `put`, registry sync, `-rm` of the
    /// overflow). A failed or missing listing reads empty — the
    /// push's own `-mkdir` and `put` carry the verdict; rotation is
    /// best-effort and retries next cycle.
    fn push_batch(&self, local: &Path, name: &str) -> Result<(), BoxPushError> {
        let existing = self.list_snapshots();
        // One sftp call: mkdir, put, registry, rm of the overflow.
        let mut batch = String::new();
        let _ = writeln!(batch, "-mkdir {}", self.dir);
        let _ = writeln!(batch, "put {} {}/{}", local.display(), self.dir, name);
        if let Some(registry) = &self.registry_path
            && registry.is_file()
        {
            // The pinned registry rides the snapshot (spec #57
            // §Hub pairing): the box validates failover pushes
            // against it (#100). 0600 like the store it came
            // from (ADR-0007).
            let _ = writeln!(
                batch,
                "put {} {}/{}",
                registry.display(),
                self.dir,
                hub::REGISTRY_FILE
            );
            let _ = writeln!(batch, "chmod 600 {}/{}", self.dir, hub::REGISTRY_FILE);
        }
        for old in rotation(&existing, name, self.keep) {
            let _ = writeln!(batch, "-rm {}/{}", self.dir, old);
        }
        self.run_sftp(&batch).map(|_| ())
    }

    /// The box's current snapshot names: one `-ls -1` call, filtered to
    /// the snapshot name pattern. A failed listing reads empty (the
    /// push's `put` carries the verdict); files the user placed in the
    /// dir are never touched by rotation.
    fn list_snapshots(&self) -> Vec<String> {
        let Ok(out) = self.run_sftp(&format!("-ls -1 {}\n", self.dir)) else {
            return Vec::new();
        };
        out.lines()
            .map(str::trim)
            .filter(|name| is_snapshot_name(name))
            .map(str::to_owned)
            .collect()
    }

    /// One sftp invocation: the #64 posture (pinned host keys, stored
    /// identity) with the batch on stdin. The box executes no command —
    /// batch lines are protocol verbs only (#93).
    fn run_sftp(&self, batch: &str) -> Result<String, BoxPushError> {
        let identity = self.ssh.node_key_path(&self.target.node)?;
        let known_hosts = self.ssh.known_hosts_path(&self.target.node)?;
        if !identity.is_file() {
            return Err(SshError::NotProvisioned {
                node: self.target.node.clone(),
                what: "node key",
                path: identity,
            }
            .into());
        }
        if !known_hosts.is_file() {
            return Err(SshError::NotProvisioned {
                node: self.target.node.clone(),
                what: "pinned host keys",
                path: known_hosts,
            }
            .into());
        }
        let args = ssh::sftp_args(&self.target, &identity, &known_hosts);
        let program = self.sftp_bin.as_deref().unwrap_or(Path::new("sftp"));
        let mut child = Command::new(program)
            .args(&args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|source| SshError::Process { source })?;
        // The batch rides stdin (#64 rule 1); a broken pipe when sftp
        // refuses early is fine — the exit code carries the verdict.
        if let Some(mut stdin) = child.stdin.take() {
            let _ = stdin.write_all(batch.as_bytes());
        }
        let out = child
            .wait_with_output()
            .map_err(|source| SshError::Process { source })?;
        if out.status.success() {
            Ok(ssh::encode_remote_output(&out.stdout))
        } else {
            Err(SshError::Exit {
                program: "sftp",
                code: out.status.code().unwrap_or(-1),
                stderr: ssh::encode_remote_output(&out.stderr),
            }
            .into())
        }
    }
}

/// The stamp digits of a snapshot name: `snapshot-<unix seconds>.db`.
fn stamp_of(name: &str) -> Option<u64> {
    let rest = name.strip_prefix("snapshot-")?.strip_suffix(".db")?;
    if rest.is_empty() || !rest.chars().all(|c| c.is_ascii_digit()) {
        return None;
    }
    rest.parse().ok()
}

/// The snapshot name pattern: `snapshot-<unix seconds>.db` — rotation
/// only ever removes names matching it.
pub(crate) fn is_snapshot_name(name: &str) -> bool {
    stamp_of(name).is_some()
}

/// The overflow to delete: with the new snapshot included, keep the
/// `keep` newest by stamp — numeric, because digit widths differ across
/// epochs and lexicographic order is not chronological. The
/// just-pushed name is never deleted — a backwards clock can only
/// postpone rotation, never lose the fresh snapshot.
fn rotation(existing: &[String], new: &str, keep: usize) -> Vec<String> {
    let mut names: Vec<(u64, String)> = existing
        .iter()
        .filter(|n| n.as_str() != new)
        .filter_map(|n| stamp_of(n).map(|s| (s, n.clone())))
        .collect();
    let total = names.len() + 1;
    if total <= keep {
        return Vec::new();
    }
    names.sort_unstable_by_key(|&(s, _)| s);
    names.drain(..total - keep).map(|(_, n)| n).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The fake box endpoint: a stub sftp client rooted at `root` —
    /// emulates the batch verbs (put/ls/rm/mkdir/chmod) against a local
    /// dir and refuses any unknown verb, so a push that ever smuggled a
    /// remote command fails the test (the no-remote-command property).
    fn fake_box(root: &Path) -> PathBuf {
        let dir = tempfile::TempDir::new().expect("stub tmpdir");
        // The TempDir must outlive the test: leak it deliberately.
        let script = dir.keep().join("sftp");
        std::fs::write(
            &script,
            format!(
                r#"#!/bin/bash
set -u
root="{root}"
fail=0
while IFS= read -r line; do
    [ -z "$line" ] && continue
    ignore=0
    case "$line" in
        -*) ignore=1; line="${{line#-}}" ;;
    esac
    verb="${{line%% *}}"
    rest="${{line#"$verb"}}"
    rest="${{rest# }}"
    case "$verb" in
        mkdir)
            mkdir "$root/$rest" 2>/dev/null || {{
                [ $ignore -eq 1 ] || {{ echo "stub: mkdir $rest failed" >&2; fail=1; }}
            }}
            ;;
        put)
            src="${{rest%% *}}"
            dst="${{rest#* }}"
            if [ "$src" = "$dst" ]; then
                echo "stub: put needs two arguments" >&2; fail=1; continue
            fi
            mkdir -p "$(dirname "$root/$dst")"
            cp "$src" "$root/$dst" 2>/dev/null || {{
                [ $ignore -eq 1 ] || {{ echo "stub: put $dst failed" >&2; fail=1; }}
            }}
            ;;
        ls)
            # "-1 <dir>": one name per line; the dir is the last word.
            dir="${{rest##* }}"
            if [ -d "$root/$dir" ]; then
                for f in "$root/$dir"/*; do
                    [ -e "$f" ] && basename "$f"
                done
            elif [ $ignore -eq 0 ]; then
                echo "stub: ls $dir: No such file or directory" >&2
                fail=1
            fi
            ;;
        rm)
            rm "$root/$rest" 2>/dev/null || {{
                [ $ignore -eq 1 ] || {{ echo "stub: rm $rest failed" >&2; fail=1; }}
            }}
            ;;
        chmod)
            mode="${{rest%% *}}"
            path="${{rest#* }}"
            chmod "$mode" "$root/$path" 2>/dev/null || {{
                [ $ignore -eq 1 ] || {{ echo "stub: chmod failed" >&2; fail=1; }}
            }}
            ;;
        *)
            echo "stub: refusing unknown verb: $verb" >&2
            exit 2
            ;;
    esac
done
exit $fail
"#,
                root = root.display()
            ),
        )
        .expect("write stub");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755))
                .expect("stub mode");
        }
        script
    }

    /// A rooted world: temp base with the store, the #64 ssh stores for
    /// the box Node (dummy key + known_hosts — the stub ignores them),
    /// a registry file, and the fake box's root.
    struct Fixture {
        base: tempfile::TempDir,
        store: Arc<Store>,
        pusher: BoxPusher,
        box_root: PathBuf,
    }

    fn fixture(keep: usize) -> Fixture {
        let base = tempfile::TempDir::new().expect("tmp base");
        let store = Arc::new(
            Store::open(&base.path().join("data/monitor.db"), "hub", &["basalt"])
                .expect("open store"),
        );
        // Central-store shape (#83): a pushed Node's rows ride the
        // snapshot too.
        store
            .ingest_ticks(
                "gpu-box",
                "basalt",
                &[crate::store::Tick {
                    ts: 100.0,
                    ..crate::store::Tick::default()
                }],
            )
            .expect("ingest");
        let ssh = HubSsh::open(base.path());
        std::fs::create_dir_all(
            ssh.node_key_path("nas")
                .expect("key path")
                .parent()
                .expect("parent"),
        )
        .expect("key dir");
        std::fs::write(ssh.node_key_path("nas").expect("key path"), "dummy key\n")
            .expect("write key");
        std::fs::create_dir_all(
            ssh.known_hosts_path("nas")
                .expect("kh")
                .parent()
                .expect("parent"),
        )
        .expect("kh dir");
        std::fs::write(
            ssh.known_hosts_path("nas").expect("kh"),
            "nas ssh-ed25519 AAAAdummy\n",
        )
        .expect("write known_hosts");
        let registry = base.path().join("secrets/hub/pairing.json");
        std::fs::create_dir_all(registry.parent().expect("parent")).expect("registry dir");
        std::fs::write(&registry, r#"[{"token":"t0","node":"gpu-box"}]"#).expect("write registry");
        let box_root = base.path().join("box");
        std::fs::create_dir_all(&box_root).expect("box root");
        let pusher = BoxPusher::new(
            Arc::clone(&store),
            SshTarget {
                node: "nas".to_owned(),
                addr: "10.0.0.20".to_owned(),
                user: "boxuser".to_owned(),
            },
            "snapshots".to_owned(),
            keep,
            3600.0,
            ssh,
            Some(registry),
        );
        Fixture {
            base,
            store,
            pusher,
            box_root,
        }
    }

    fn rooted(mut f: Fixture) -> Fixture {
        f.pusher.sftp_bin = Some(fake_box(&f.box_root));
        let scratch = f.base.path().join("scratch");
        std::fs::create_dir_all(&scratch).expect("scratch dir");
        f.pusher.scratch_dir = Some(scratch);
        f
    }

    fn seed(f: &Fixture, name: &str) {
        let dir = f.box_root.join("snapshots");
        std::fs::create_dir_all(&dir).expect("snap dir");
        std::fs::write(dir.join(name), b"old snapshot\n").expect("seed");
    }

    #[test]
    fn push_lands_a_consistent_snapshot_on_the_box() {
        let f = rooted(fixture(24));
        f.pusher.push_once().expect("push");
        // One snapshot in the box's dir, a valid standalone SQLite
        // carrying every Node's rows — the VACUUM INTO copy.
        let dir = f.box_root.join("snapshots");
        let snaps: Vec<String> = std::fs::read_dir(&dir)
            .expect("read box dir")
            .map(|e| e.expect("entry").file_name().to_string_lossy().into_owned())
            .filter(|n| is_snapshot_name(n))
            .collect();
        assert_eq!(snaps.len(), 1, "{snaps:?}");
        let conn = rusqlite::Connection::open(dir.join(&snaps[0])).expect("open snapshot");
        let ok: String = conn
            .query_row("PRAGMA integrity_check", [], |r| r.get(0))
            .expect("integrity");
        assert_eq!(ok, "ok");
        let ts: f64 = conn
            .query_row("SELECT ts FROM ticks WHERE node = 'gpu-box'", [], |r| {
                r.get(0)
            })
            .expect("ts");
        assert_eq!(ts, 100.0);
        // The local scratch copy is gone.
        let leftovers: Vec<_> = std::fs::read_dir(f.base.path().join("scratch"))
            .expect("scratch dir")
            .map(|e| e.expect("entry").file_name().to_string_lossy().into_owned())
            .filter(|n| n.starts_with("hlm-snapshot-"))
            .collect();
        assert!(leftovers.is_empty(), "{leftovers:?}");
    }

    #[test]
    fn push_keeps_the_last_n_and_rotates_the_overflow() {
        let f = rooted(fixture(2));
        // Three older snapshots on the box; one push with keep=2 leaves
        // the newest old one plus the fresh snapshot.
        seed(&f, "snapshot-100.db");
        seed(&f, "snapshot-200.db");
        seed(&f, "snapshot-300.db");
        f.pusher.push_once().expect("push");
        let mut names: Vec<String> = std::fs::read_dir(f.box_root.join("snapshots"))
            .expect("read box dir")
            .map(|e| e.expect("entry").file_name().to_string_lossy().into_owned())
            .filter(|n| is_snapshot_name(n))
            .collect();
        // Numeric rotation leaves the newest old snapshot plus the
        // fresh one (lexicographic order would confuse the widths).
        assert_eq!(names.len(), 2, "{names:?}");
        assert!(names.contains(&"snapshot-300.db".to_owned()), "{names:?}");
    }

    #[test]
    fn the_pairing_registry_rides_the_snapshot_at_0600() {
        let f = rooted(fixture(24));
        f.pusher.push_once().expect("push");
        let path = f.box_root.join("snapshots/pairing.json");
        let text = std::fs::read_to_string(&path).expect("registry pushed");
        assert!(text.contains("gpu-box"), "{text}");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&path)
                .expect("metadata")
                .permissions()
                .mode();
            assert_eq!(mode & 0o777, 0o600, "registry must land 0600 (ADR-0007)");
        }
    }

    #[test]
    fn push_refuses_an_unprovisioned_box_before_spawning() {
        let f = fixture(24);
        // No identity file in the store: refuse before any transport.
        std::fs::remove_file(f.pusher.ssh.node_key_path("nas").expect("key path")).expect("rm");
        let err = f.pusher.push_once().expect_err("unprovisioned refuses");
        assert!(
            matches!(err, BoxPushError::Ssh(SshError::NotProvisioned { .. })),
            "{err:?}"
        );
    }

    #[test]
    fn rotation_keeps_the_newest_and_never_deletes_the_fresh_snapshot() {
        let existing: Vec<String> = ["snapshot-100.db", "snapshot-200.db", "snapshot-300.db"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        // keep=2 with the fresh snapshot included: the two oldest go.
        assert_eq!(
            rotation(&existing, "snapshot-999.db", 2),
            vec!["snapshot-100.db".to_string(), "snapshot-200.db".to_string()]
        );
        // A fresh name that sorts oldest is never deleted (backwards
        // clock): rotation only removes the older existing names.
        let deleted = rotation(&existing, "snapshot-50.db", 2);
        assert!(
            !deleted.iter().any(|n| n == "snapshot-50.db"),
            "{deleted:?}"
        );
        // Within the keep bound: nothing goes.
        assert!(rotation(&existing, "snapshot-999.db", 4).is_empty());
    }

    #[test]
    fn prepare_receive_creates_the_directory() {
        let base = tempfile::TempDir::new().expect("tmp");
        let dir = base.path().join("snapshots");
        let resolved = prepare_receive(dir.to_str().expect("utf8")).expect("prepare");
        assert_eq!(resolved, dir);
        assert!(dir.is_dir());
    }
}
