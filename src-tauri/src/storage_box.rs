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

#[derive(Debug, thiserror::Error)]
pub enum BoxPushError {
    #[error(transparent)]
    Store(#[from] crate::store::StoreError),
    #[error(transparent)]
    Ssh(#[from] SshError),
    #[error("io at {path}: {source}")]
    Io {
        path: PathBuf,
        source: std::io::Error,
    },
}

#[derive(Debug, thiserror::Error)]
pub enum BoxReceiveError {
    #[error("storage_box.dir: home directory unknown; use an absolute path")]
    HomeUnknown,
    #[error("io at {path}: {source}")]
    Io {
        path: PathBuf,
        source: std::io::Error,
    },
}

pub fn prepare_receive(dir: &str) -> Result<PathBuf, BoxReceiveError> {
    let path = config::expand_tilde(dir).ok_or(BoxReceiveError::HomeUnknown)?;
    fs::create_dir_all(&path).map_err(|source| BoxReceiveError::Io {
        path: path.clone(),
        source,
    })?;
    Ok(path)
}

const WRITE_BOX_KEY_COMMAND: &str = "umask 077 && mkdir -p .config/home-lab-monitor/secrets/node && cat > .config/home-lab-monitor/secrets/node/box_key";

#[derive(Debug, thiserror::Error)]
pub enum BoxKeyError {
    #[error(transparent)]
    Ssh(#[from] SshError),
    #[error(transparent)]
    Secret(#[from] crate::secrets::SecretError),
}

#[derive(Debug, Clone, PartialEq)]
pub struct BoxKeyReport {
    pub public_key: String,
    pub fingerprint: String,
    pub authorized_keys_line: String,
}

pub fn box_authorized_line(pair: &ssh::NodeKeyPair) -> String {
    format!(
        "command=\"{}\",restrict,no-agent-forwarding,no-port-forwarding {}",
        crate::archive::BOX_TRANSFER_COMMAND,
        pair.public
    )
}

pub fn provision_box_key(
    ssh: &HubSsh,
    node_target: &SshTarget,
    box_target: &SshTarget,
    box_node: &str,
) -> Result<BoxKeyReport, BoxKeyError> {
    crate::secrets::validate_name(box_node, "box node name")?;
    let pair = ssh::generate_box_keypair(box_node)?;
    let line = box_authorized_line(&pair);
    ssh.run(
        node_target,
        WRITE_BOX_KEY_COMMAND,
        pair.private.expose().as_bytes(),
    )?;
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

pub fn archive_dir(cfg: &StorageBoxConfig) -> Option<PathBuf> {
    let raw = cfg.archive_dir.as_deref().unwrap_or("~/archive");
    config::expand_tilde(raw)
}

pub struct BoxPusher {
    store: Arc<Store>,
    target: SshTarget,
    dir: String,
    keep: usize,
    interval_s: f64,
    ssh: HubSsh,
    registry_path: Option<PathBuf>,
    sftp_bin: Option<PathBuf>,
    scratch_dir: Option<PathBuf>,
}

impl BoxPusher {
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

    pub fn push_once(&self) -> Result<(), BoxPushError> {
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
        let result = self.push_batch(&local, &name);
        let _ = fs::remove_file(&local);
        result
    }

    fn push_batch(&self, local: &Path, name: &str) -> Result<(), BoxPushError> {
        let existing = self.list_snapshots();
        let mut batch = String::new();
        let _ = writeln!(batch, "-mkdir {}", self.dir);
        let _ = writeln!(batch, "put {} {}/{}", local.display(), self.dir, name);
        if let Some(registry) = &self.registry_path
            && registry.is_file()
        {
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

fn stamp_of(name: &str) -> Option<u64> {
    let rest = name.strip_prefix("snapshot-")?.strip_suffix(".db")?;
    if rest.is_empty() || !rest.chars().all(|c| c.is_ascii_digit()) {
        return None;
    }
    rest.parse().ok()
}

pub(crate) fn is_snapshot_name(name: &str) -> bool {
    stamp_of(name).is_some()
}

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

    fn fake_box(root: &Path) -> PathBuf {
        let dir = tempfile::TempDir::new().expect("stub tmpdir");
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
        seed(&f, "snapshot-100.db");
        seed(&f, "snapshot-200.db");
        seed(&f, "snapshot-300.db");
        f.pusher.push_once().expect("push");
        let mut names: Vec<String> = std::fs::read_dir(f.box_root.join("snapshots"))
            .expect("read box dir")
            .map(|e| e.expect("entry").file_name().to_string_lossy().into_owned())
            .filter(|n| is_snapshot_name(n))
            .collect();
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
        assert_eq!(
            rotation(&existing, "snapshot-999.db", 2),
            vec!["snapshot-100.db".to_string(), "snapshot-200.db".to_string()]
        );
        let deleted = rotation(&existing, "snapshot-50.db", 2);
        assert!(
            !deleted.iter().any(|n| n == "snapshot-50.db"),
            "{deleted:?}"
        );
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
