//! Archive + pull-back (#102, umbrella spec #57 Family 6, ADR-0007/0008):
//! the Model moves between a Node and its Storage box, riding the box's
//! SSH key — push = archive, pull = pull-back, one credential both ways.
//!
//! The Node-side engine: the automatic loop archives least-recently-used
//! Models (the #98 ledger's order) until the one enabled bound is
//! satisfied; every move is logged and notified. The transfer rides the
//! box key (private half in the Node's 0600 store) over the #64 client
//! posture; the box side is a forced-command endpoint
//! (`home-lab-monitor archive-receive`, ADR-0007's box-key lifecycle)
//! with a closed op allowlist: `receive` (archive push — sha256 verified
//! on arrival), `send` (pull-back — the same credential, ADR-0007), and
//! `cleanup_delete`. The endpoint is the box-key's only inbound surface:
//! the forced-command line wraps the key with `restrict` + no
//! forwarding, and the endpoint refuses every other op.
//!
//! sha256 is the integrity contract in both directions: the pusher
//! hashes before the push, the box verifies on arrival; the puller
//! verifies the streamed bytes against the box's header hash. A local
//! copy is deleted only after the box confirms the verified arrival —
//! archiving is a move, never a speculative delete.
//!
//! Transport follows the #64/#93 precedent: the system `ssh` client as a
//! subprocess (named-dependencies constraint), the envelope on stdin,
//! the verdict on stdout — file bytes ride stdin/stdout after the
//! envelope line, never argv.

use std::collections::HashSet;
use std::fs::{File, OpenOptions};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::Instant;

use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::config::{self, ArchiveBound};
use crate::config_history::NodeVerbs;
use crate::delivery::Delivery;
use crate::dispatcher::HubDispatcher;
use crate::ssh::{self, SshError, SshTarget};
use crate::store::Store;

/// The fixed remote command for one box-key transfer session (#102):
/// with the `command=` forced-command line installed
/// ([`crate::storage_box::box_authorized_line`]) sshd runs the endpoint
/// and ignores this; without it, the binary must be on the box SSH
/// user's PATH (the [`crate::dispatcher::DISPATCHER_COMMAND`] precedent).
pub const BOX_TRANSFER_COMMAND: &str = "home-lab-monitor archive-receive";

/// Maximum envelope line (bytes): op + model name + hashes + size —
/// small; the file bytes ride after it, uncapped by this.
const MAX_ENVELOPE_BYTES: usize = 64 * 1024;

/// Why an archive/pull-back operation failed. Messages carry names,
/// paths, and output-encoded remote output — never key material.
#[derive(Debug, thiserror::Error)]
pub enum ArchiveError {
    /// The ssh store, a validation boundary, or the transport failed.
    #[error(transparent)]
    Ssh(#[from] SshError),
    /// Filesystem failure at a local path.
    #[error("io at {path}: {source}")]
    Io {
        /// Path the OS failed on.
        path: PathBuf,
        /// Underlying OS error.
        source: io::Error,
    },
    /// A trust-boundary validation refused the input.
    #[error("validation: {0}")]
    Validation(String),
    /// sha256 on arrival did not match — the move is refused.
    #[error("integrity: {model}: expected {expected}, arrived {actual}")]
    Integrity {
        /// The model whose bytes failed verification.
        model: String,
        /// The hash the sender/box expected.
        expected: String,
        /// The hash the arriving bytes produced.
        actual: String,
    },
    /// This Node is not set up for the transfer (no box designated, no
    /// box key, no pinned host keys).
    #[error("unconfigured: {0}")]
    Unconfigured(String),
    /// The far side refused the operation.
    #[error("refused: {0}")]
    Refused(String),
    /// The local store failed.
    #[error(transparent)]
    Store(#[from] crate::store::StoreError),
    /// The secrets store failed.
    #[error(transparent)]
    Secret(#[from] crate::secrets::SecretError),
}

impl ArchiveError {
    fn io(path: impl Into<PathBuf>, source: io::Error) -> Self {
        Self::Io {
            path: path.into(),
            source,
        }
    }
}

impl From<crate::dispatcher::NodeError> for ArchiveError {
    /// The trust-boundary errors ([`crate::dispatcher::validate_model_name`],
    /// `resolve_under`) ride the archive's validation/refusal variants.
    fn from(e: crate::dispatcher::NodeError) -> Self {
        match e {
            crate::dispatcher::NodeError::Validation(reason) => Self::Validation(reason),
            other => Self::Refused(other.to_string()),
        }
    }
}

/// The verdict of one transfer: the verified sha256 + byte count.
#[derive(Debug, Clone, PartialEq)]
pub struct TransferReceipt {
    /// The sha256 both sides verified (hex, lowercase).
    pub sha256: String,
    /// The bytes moved.
    pub bytes: u64,
}

/// One completed archive move (logged + notified per move, spec #57).
#[derive(Debug, Clone, PartialEq)]
pub struct ArchiveMove {
    /// The model that moved.
    pub model: String,
    /// Its bytes.
    pub bytes: u64,
    /// The sha256 verified on arrival at the box.
    pub sha256: String,
}

/// One pull-back's report: `pulled: false` when the model was already
/// on the Node's disk (the load composition's no-op path).
#[derive(Debug, Clone, PartialEq)]
pub struct PullBackReport {
    /// True when bytes actually crossed from the box.
    pub pulled: bool,
    /// The bytes pulled.
    pub bytes: u64,
    /// The sha256 verified on arrival at the Node.
    pub sha256: String,
    /// Wall-clock seconds the pull took.
    pub duration_s: f64,
}

/// Disk usage of the filesystem holding `probe` (the df triple).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct DiskUsage {
    /// Total bytes.
    pub total_bytes: u64,
    /// Used bytes.
    pub used_bytes: u64,
    /// Free bytes.
    pub free_bytes: u64,
}

/// The filesystem usage at `probe`: one `df -P -k` invocation — the same
/// call the Dispatcher's df verb makes (#72); the archive bound reads
/// the used side of it.
///
/// # Errors
/// [`ArchiveError::Io`] when df cannot run or its output is unexpected.
pub fn df_usage(probe: &Path) -> Result<DiskUsage, ArchiveError> {
    let out = Command::new("df")
        .args(["-P", "-k"])
        .arg(probe)
        .output()
        .map_err(|source| ArchiveError::io(probe, source))?;
    if !out.status.success() {
        return Err(ArchiveError::Refused(format!(
            "df {}: {}",
            probe.display(),
            ssh::encode_remote_output(&out.stderr).trim()
        )));
    }
    let text = ssh::encode_remote_output(&out.stdout);
    let line = text
        .lines()
        .nth(1)
        .ok_or_else(|| ArchiveError::Refused("df: no output".to_owned()))?;
    let fields: Vec<&str> = line.split_whitespace().collect();
    let kilobytes = |index: usize| -> Result<u64, ArchiveError> {
        fields
            .get(index)
            .and_then(|v| v.parse::<u64>().ok())
            .map(|kb| kb.saturating_mul(1024))
            .ok_or_else(|| ArchiveError::Refused(format!("df: unexpected output: {line}")))
    };
    Ok(DiskUsage {
        total_bytes: kilobytes(1)?,
        used_bytes: kilobytes(2)?,
        free_bytes: kilobytes(3)?,
    })
}

/// Whether the bound is satisfied: the used side of the disk is at or
/// below the one enabled bound — pct compares percent used, GB compares
/// used bytes against `gb * 1e9` (decimal GB, the df convention). A
/// filesystem with no total reads satisfied — archiving never fires on
/// unknown capacity.
pub fn bound_satisfied(usage: &DiskUsage, bound: &ArchiveBound) -> bool {
    match bound {
        ArchiveBound::Pct(pct) => {
            if usage.total_bytes == 0 {
                return true;
            }
            let used_pct = usage.used_bytes as f64 / usage.total_bytes as f64 * 100.0;
            used_pct <= *pct
        }
        ArchiveBound::Gb(gb) => usage.used_bytes <= gb.saturating_mul(1_000_000_000),
    }
}

/// The archive candidates, least-recently-used first (spec #57 §Archive,
/// #98's ledger): the ledger's LRU order filtered to what is on disk;
/// models the ledger does not know ride after it, name-ordered — absence
/// is not "never used" (vLLM/SGLang do not feed the ledger, #98's
/// future-work note), so they never jump the queue.
pub fn lru_candidates(ledger: &[(String, f64)], on_disk: &[(String, u64)]) -> Vec<String> {
    let on_disk_names: HashSet<&str> = on_disk.iter().map(|(name, _)| name.as_str()).collect();
    let mut out: Vec<String> = ledger
        .iter()
        .map(|(model, _)| model.as_str())
        .filter(|model| on_disk_names.contains(model))
        .map(str::to_owned)
        .collect();
    let mut unknown: Vec<&str> = on_disk
        .iter()
        .map(|(name, _)| name.as_str())
        .filter(|name| !ledger.iter().any(|(model, _)| model == name))
        .collect();
    unknown.sort_unstable();
    out.extend(unknown.into_iter().map(str::to_owned));
    out
}

/// The Node→box transfer client: one ssh session per operation over the
/// #64 posture, riding the box key (the Node's 0600 store file as the
/// `-i` identity — key material never crosses memory or argv) + the
/// pinned box host keys. The forced-command endpoint decides the verdict
/// (the response line); the ssh exit code is the fallback when no line
/// arrives.
pub struct BoxTransfer {
    target: SshTarget,
    identity: PathBuf,
    known_hosts: PathBuf,
    /// Test seam (the #93 `sftp_bin` pattern): override the system ssh
    /// client with a stub resolved by absolute path.
    ssh_bin: Option<PathBuf>,
}

impl BoxTransfer {
    /// Transfer at explicit stores — the test seam.
    pub fn new(target: SshTarget, identity: PathBuf, known_hosts: PathBuf) -> Self {
        Self {
            target,
            identity,
            known_hosts,
            ssh_bin: None,
        }
    }

    /// Test seam (the #93 stub pattern): resolve the system ssh client
    /// through a stub script by absolute path.
    pub fn with_ssh_bin(mut self, bin: PathBuf) -> Self {
        self.ssh_bin = Some(bin);
        self
    }

    /// Transfer from the Node's designation ([archive] box fields): the
    /// identity is the box key's 0600 store file, the host keys the
    /// Node-side pin under `<config>/ssh/known_hosts/<box-node>`.
    ///
    /// # Errors
    /// [`ArchiveError::Unconfigured`] when the box key or the pinned
    /// host keys are absent, or the platform provides no config dir.
    pub fn from_config(box_target: &SshTarget) -> Result<Self, ArchiveError> {
        ssh::validate_target(box_target)?;
        let secrets = crate::secrets::NodeSecrets::open_default()?;
        let identity = secrets.box_key_path()?;
        if !identity.is_file() {
            return Err(ArchiveError::Unconfigured(
                "box key not provisioned: run the box-key designation (storage_box::provision_box_key)".to_owned(),
            ));
        }
        let known_hosts = config::config_dir()
            .ok_or_else(|| ArchiveError::Unconfigured("no platform config dir".to_owned()))?
            .join("ssh/known_hosts")
            .join(&box_target.node);
        if !known_hosts.is_file() {
            return Err(ArchiveError::Unconfigured(format!(
                "box host keys not pinned: {}",
                known_hosts.display()
            )));
        }
        Ok(Self::new(box_target.clone(), identity, known_hosts))
    }

    /// Push one model to the box (archive direction): hash the local
    /// file, send the envelope + bytes, and read the box's arrival
    /// verdict (sha256 verified there, spec #57 §Transfer).
    ///
    /// # Errors
    /// As [`BoxTransfer::from_config`], plus transport failure, a local
    /// read failure, or the box's refusal (integrity included).
    pub fn receive_file(&self, model: &str, local: &Path) -> Result<TransferReceipt, ArchiveError> {
        let (sha256, bytes) = sha256_file(local)?;
        let envelope = json!({
            "op": "receive",
            "model": model,
            "sha256": sha256,
            "size_bytes": bytes,
        });
        let mut child = self.spawn()?;
        {
            let mut stdin = child
                .stdin
                .take()
                .ok_or_else(|| ArchiveError::Refused("stdin unavailable".to_owned()))?;
            let mut line = serde_json::to_vec(&envelope)
                .map_err(|e| ArchiveError::Refused(format!("envelope serialization: {e}")))?;
            line.push(b'\n');
            let _ = stdin.write_all(&line);
            let mut file = File::open(local).map_err(|source| ArchiveError::io(local, source))?;
            let _ = io::copy(&mut file, &mut stdin);
        }
        let stdout = self.read_verdict(child)?;
        match stdout.get("ok").and_then(Value::as_bool) {
            Some(true) => Ok(TransferReceipt {
                sha256: stdout
                    .get("sha256")
                    .and_then(Value::as_str)
                    .unwrap_or(&sha256)
                    .to_owned(),
                bytes: stdout.get("bytes").and_then(Value::as_u64).unwrap_or(bytes),
            }),
            _ => Err(ArchiveError::Refused(
                stdout
                    .get("message")
                    .and_then(Value::as_str)
                    .unwrap_or("the box refused the transfer")
                    .to_owned(),
            )),
        }
    }

    /// Pull one model back from the box (pull-back direction, ADR-0007:
    /// the same credential): read the box's header (sha256 + size), then
    /// stream the bytes into `dest`, verifying the sha256 on arrival —
    /// a mismatch removes `dest` and refuses.
    ///
    /// # Errors
    /// As [`BoxTransfer::receive_file`], plus the arrival integrity
    /// failure ([`ArchiveError::Integrity`]).
    pub fn send_to(&self, model: &str, dest: &Path) -> Result<TransferReceipt, ArchiveError> {
        let envelope = json!({ "op": "send", "model": model });
        let mut child = self.spawn()?;
        {
            let mut stdin = child
                .stdin
                .take()
                .ok_or_else(|| ArchiveError::Refused("stdin unavailable".to_owned()))?;
            let mut line = serde_json::to_vec(&envelope)
                .map_err(|e| ArchiveError::Refused(format!("envelope serialization: {e}")))?;
            line.push(b'\n');
            let _ = stdin.write_all(&line);
        }
        let mut stdout = BufReader::new(
            child
                .stdout
                .take()
                .ok_or_else(|| ArchiveError::Refused("stdout unavailable".to_owned()))?,
        );
        let mut header_line = String::new();
        stdout
            .read_line(&mut header_line)
            .map_err(|source| ArchiveError::Refused(format!("header read: {source}")))?;
        let header: Value = serde_json::from_str(header_line.trim()).map_err(|e| {
            ArchiveError::Refused(format!("the box answered a malformed header: {e}"))
        })?;
        if header.get("ok").and_then(Value::as_bool) != Some(true) {
            let _ = child.wait();
            return Err(ArchiveError::Refused(
                header
                    .get("message")
                    .and_then(Value::as_str)
                    .unwrap_or("the box refused the transfer")
                    .to_owned(),
            ));
        }
        let expected = match header.get("sha256").and_then(Value::as_str) {
            Some(sha) => sha.to_owned(),
            None => {
                let _ = child.wait();
                return Err(ArchiveError::Refused(
                    "the send header carries no sha256".to_owned(),
                ));
            }
        };
        let size = match header.get("size_bytes").and_then(Value::as_u64) {
            Some(size) => size,
            None => {
                let _ = child.wait();
                return Err(ArchiveError::Refused(
                    "the send header carries no size_bytes".to_owned(),
                ));
            }
        };
        let mut file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(dest)
            .map_err(|source| ArchiveError::io(dest, source))?;
        let actual = {
            let mut hasher = Sha256::new();
            let mut bytes = 0u64;
            let mut buffer = vec![0u8; 64 * 1024];
            while bytes < size {
                let want = (size - bytes).min(buffer.len() as u64) as usize;
                let read = stdout.read(&mut buffer[..want]).map_err(|source| {
                    let _ = fs_remove_file(dest);
                    ArchiveError::io(dest, source)
                })?;
                if read == 0 {
                    let _ = fs_remove_file(dest);
                    return Err(ArchiveError::Integrity {
                        model: model.to_owned(),
                        expected: expected.clone(),
                        actual: format!("stream ended after {bytes} of {size} bytes"),
                    });
                }
                hasher.update(&buffer[..read]);
                file.write_all(&buffer[..read])
                    .map_err(|source| ArchiveError::io(dest, source))?;
                bytes += read as u64;
            }
            let _ = file.flush();
            hex_sha256(&hasher.finalize())
        };
        drop(file);
        let _ = child.wait();
        if actual != expected {
            let _ = fs_remove_file(dest);
            return Err(ArchiveError::Integrity {
                model: model.to_owned(),
                expected,
                actual,
            });
        }
        Ok(TransferReceipt {
            sha256: actual,
            bytes: size,
        })
    }

    /// Ask the box to delete one archived model (the box-key cleanup
    /// path of the box-full flow; the Hub-driven path is the
    /// `box-cleanup-delete` Dispatcher verb).
    ///
    /// # Errors
    /// As [`BoxTransfer::receive_file`].
    pub fn cleanup_delete(&self, model: &str) -> Result<(), ArchiveError> {
        let envelope = json!({ "op": "cleanup_delete", "model": model });
        let mut child = self.spawn()?;
        {
            let mut stdin = child
                .stdin
                .take()
                .ok_or_else(|| ArchiveError::Refused("stdin unavailable".to_owned()))?;
            let mut line = serde_json::to_vec(&envelope)
                .map_err(|e| ArchiveError::Refused(format!("envelope serialization: {e}")))?;
            line.push(b'\n');
            let _ = stdin.write_all(&line);
        }
        let verdict = self.read_verdict(child)?;
        if verdict.get("ok").and_then(Value::as_bool) == Some(true) {
            Ok(())
        } else {
            Err(ArchiveError::Refused(
                verdict
                    .get("message")
                    .and_then(Value::as_str)
                    .unwrap_or("the box refused the cleanup")
                    .to_owned(),
            ))
        }
    }

    /// One ssh session: the #64 posture with the box-key identity and
    /// the pinned box host keys, the fixed endpoint command (ignored
    /// under the forced-command wrap, the PATH fallback without it).
    fn spawn(&self) -> Result<std::process::Child, ArchiveError> {
        ssh::validate_target(&self.target)?;
        if !self.identity.is_file() {
            return Err(ArchiveError::Unconfigured(format!(
                "box key not found: {}",
                self.identity.display()
            )));
        }
        if !self.known_hosts.is_file() {
            return Err(ArchiveError::Unconfigured(format!(
                "box host keys not pinned: {}",
                self.known_hosts.display()
            )));
        }
        let args = ssh::ssh_args(
            &self.target,
            &self.identity,
            &self.known_hosts,
            Some(BOX_TRANSFER_COMMAND),
        );
        let program = self.ssh_bin.as_deref().unwrap_or(Path::new("ssh"));
        Command::new(program)
            .args(&args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|source| ArchiveError::Ssh(SshError::Process { source }))
    }

    /// Read the one verdict line and reap the session: an empty line
    /// means the session produced nothing — the exit code carries the
    /// verdict. Takes the child by value: this method owns the session.
    fn read_verdict(&self, mut child: std::process::Child) -> Result<Value, ArchiveError> {
        let mut stdout = child
            .stdout
            .take()
            .ok_or_else(|| ArchiveError::Refused("stdout unavailable".to_owned()))?;
        let mut line = String::new();
        BufReader::new(&mut stdout)
            .read_line(&mut line)
            .map_err(|source| ArchiveError::Refused(format!("verdict read: {source}")))?;
        drop(stdout);
        let out = child
            .wait_with_output()
            .map_err(|source| ArchiveError::Ssh(SshError::Process { source }))?;
        if line.trim().is_empty() {
            return Err(if out.status.success() {
                ArchiveError::Refused("the box session ended without a verdict".to_owned())
            } else {
                ArchiveError::Ssh(SshError::Exit {
                    program: "ssh",
                    code: out.status.code().unwrap_or(-1),
                    stderr: ssh::encode_remote_output(&out.stderr),
                })
            });
        }
        serde_json::from_str(line.trim())
            .map_err(|e| ArchiveError::Refused(format!("malformed verdict: {e}: {line}")))
    }
}

fn fs_remove_file(path: &Path) -> io::Result<()> {
    std::fs::remove_file(path)
}

/// The box-side endpoint: read one request envelope from stdin, serve
/// one operation, write the verdict line (and, for `send`, the bytes
/// after the header line) to stdout.
///
/// stdout is the protocol channel — no logging subscriber is installed
/// in this mode (the [`crate::dispatcher::cmd_dispatcher`] precedent).
///
/// # Errors
/// Stdin read failure, an oversized envelope, or a stdout write failure.
pub fn cmd_archive_receive() -> Result<(), Box<dyn std::error::Error>> {
    let mut stdin = io::stdin();
    let envelope_line = match read_line_capped(&mut stdin, MAX_ENVELOPE_BYTES) {
        Ok(line) => line,
        Err(e) => {
            write_line(
                &mut io::stdout(),
                &json!({"ok": false, "message": e.to_string()}),
            )?;
            return Ok(());
        }
    };
    let envelope: Value = match serde_json::from_str(envelope_line.trim()) {
        Ok(value) => value,
        Err(e) => {
            write_line(
                &mut io::stdout(),
                &json!({"ok": false, "message": format!("malformed envelope: {e}")}),
            )?;
            return Ok(());
        }
    };
    let archive_dir = match config::load(&config::Flags::default()) {
        Ok(resolution) => crate::storage_box::archive_dir(&resolution.config.storage_box),
        Err(e) => {
            write_line(
                &mut io::stdout(),
                &json!({"ok": false, "message": format!("config.toml: {e}")}),
            )?;
            return Ok(());
        }
    };
    let Some(dir) = archive_dir else {
        write_line(
            &mut io::stdout(),
            &json!({"ok": false, "message": "archive dir unknown (home dir unavailable)"}),
        )?;
        return Ok(());
    };
    let mut stdout = io::stdout();
    serve_transfer(&envelope, &dir, &mut stdin, &mut stdout)?;
    Ok(())
}

/// Serve one transfer envelope against `archive_dir`: read the payload
/// from `payload` (the bytes after the envelope line), write the verdict
/// to `out`. Protocol-level refusals are verdict lines (`ok: false`) —
/// `Err` carries only a stdout write failure. The op allowlist is closed:
/// anything else is refused (ADR-0007's box-key scope).
pub fn serve_transfer(
    envelope: &Value,
    archive_dir: &Path,
    payload: &mut dyn Read,
    out: &mut dyn Write,
) -> Result<(), ArchiveError> {
    let op = envelope.get("op").and_then(Value::as_str).unwrap_or("");
    let model = envelope.get("model").and_then(Value::as_str).unwrap_or("");
    let result = match op {
        "receive" => serve_receive(envelope, model, archive_dir, payload).map(Some),
        // send writes its own header line (the bytes ride after it).
        "send" => serve_send(model, archive_dir, out).map(|()| None),
        "cleanup_delete" => serve_cleanup_delete(model, archive_dir)
            .map(|()| Some(json!({"ok": true, "deleted": model}))),
        other => Err(ArchiveError::Validation(format!(
            "op {other:?} is not in the box-key allowlist"
        ))),
    };
    match result {
        Ok(Some(verdict)) => write_line(out, &verdict),
        Ok(None) => Ok(()),
        Err(e) => write_line(out, &json!({"ok": false, "message": e.to_string()})),
    }
}

/// `receive`: stream the payload into a temp file under the archive dir,
/// verify the sha256 on arrival (spec #57 §Transfer), and atomically
/// move it into place. A mismatch refuses and leaves nothing behind.
fn serve_receive(
    envelope: &Value,
    model: &str,
    archive_dir: &Path,
    payload: &mut dyn Read,
) -> Result<Value, ArchiveError> {
    crate::dispatcher::validate_model_name(model)?;
    let expected = envelope
        .get("sha256")
        .and_then(Value::as_str)
        .filter(|s| s.len() == 64 && s.chars().all(|c| c.is_ascii_hexdigit()))
        .ok_or_else(|| ArchiveError::Validation("sha256 must be 64 hex characters".to_owned()))?
        .to_owned();
    let size = envelope
        .get("size_bytes")
        .and_then(Value::as_u64)
        .ok_or_else(|| ArchiveError::Validation("size_bytes must be a number".to_owned()))?;
    let dest = crate::dispatcher::resolve_under(archive_dir, model)?;
    if let Some(parent) = dest.parent() {
        std::fs::create_dir_all(parent).map_err(|source| ArchiveError::io(parent, source))?;
    }
    let temp = PathBuf::from(format!("{}.part", dest.display()));
    let outcome = (|| -> Result<(String, u64), ArchiveError> {
        let mut file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&temp)
            .map_err(|source| ArchiveError::io(&temp, source))?;
        let mut hasher = Sha256::new();
        let mut bytes = 0u64;
        let mut buffer = vec![0u8; 64 * 1024];
        while bytes < size {
            let want = (size - bytes).min(buffer.len() as u64) as usize;
            let read = payload
                .read(&mut buffer[..want])
                .map_err(|source| ArchiveError::io(&temp, source))?;
            if read == 0 {
                return Err(ArchiveError::Integrity {
                    model: model.to_owned(),
                    expected: expected.clone(),
                    actual: format!("payload ended after {bytes} of {size} bytes"),
                });
            }
            hasher.update(&buffer[..read]);
            file.write_all(&buffer[..read])
                .map_err(|source| ArchiveError::io(&temp, source))?;
            bytes += read as u64;
        }
        file.flush()
            .map_err(|source| ArchiveError::io(&temp, source))?;
        Ok((hex_sha256(&hasher.finalize()), bytes))
    })();
    let (actual, bytes) = match outcome {
        Ok(pair) => pair,
        Err(e) => {
            let _ = fs_remove_file(&temp);
            return Err(e);
        }
    };
    if actual != expected {
        let _ = fs_remove_file(&temp);
        return Err(ArchiveError::Integrity {
            model: model.to_owned(),
            expected,
            actual,
        });
    }
    std::fs::rename(&temp, &dest).map_err(|source| ArchiveError::io(&dest, source))?;
    Ok(json!({"ok": true, "sha256": expected, "bytes": bytes}))
}

/// `send`: the box streams one archived model — hash pass, header line,
/// stream pass. The client verifies the sha256 on its arrival (ADR-0007:
/// pull-back rides the same credential).
fn serve_send(model: &str, archive_dir: &Path, out: &mut dyn Write) -> Result<(), ArchiveError> {
    crate::dispatcher::validate_model_name(model)?;
    let src = crate::dispatcher::resolve_under(archive_dir, model)?;
    if !src.is_file() {
        return Err(ArchiveError::Refused(format!(
            "model {model:?} is not archived on this box"
        )));
    }
    let (sha256, size) = sha256_file(&src)?;
    write_line(
        out,
        &json!({"ok": true, "sha256": sha256, "size_bytes": size}),
    )?;
    let mut file = File::open(&src).map_err(|source| ArchiveError::io(&src, source))?;
    io::copy(&mut file, out).map_err(|source| ArchiveError::io(&src, source))?;
    out.flush().map_err(|source| ArchiveError::io(&src, source))
}

/// `cleanup_delete`: remove one archived model on the box — the
/// box-key path of the box-full flow (the Hub-driven path is the
/// `box-cleanup-delete` Dispatcher verb; deletion exists on the box
/// only, spec #57).
fn serve_cleanup_delete(model: &str, archive_dir: &Path) -> Result<(), ArchiveError> {
    crate::dispatcher::validate_model_name(model)?;
    let path = crate::dispatcher::resolve_under(archive_dir, model)?;
    std::fs::remove_file(&path).map_err(|source| ArchiveError::io(&path, source))?;
    Ok(())
}

/// Read one `\n`-terminated line, capped: a byte-at-a-time read over the
/// buffered stdin (the envelope is small; the file bytes ride after).
fn read_line_capped(
    reader: &mut impl Read,
    cap: usize,
) -> Result<String, Box<dyn std::error::Error>> {
    let mut out = Vec::with_capacity(cap.min(4096));
    let mut byte = [0u8; 1];
    while out.len() <= cap {
        if reader.read(&mut byte)? == 0 {
            break;
        }
        if byte[0] == b'\n' {
            break;
        }
        out.push(byte[0]);
    }
    if out.len() > cap {
        return Err(format!("envelope exceeds the {cap}-byte cap").into());
    }
    Ok(String::from_utf8_lossy(&out).into_owned())
}

/// Write one JSON line + flush.
fn write_line(out: &mut dyn Write, value: &Value) -> Result<(), ArchiveError> {
    let mut line = serde_json::to_vec(value)
        .map_err(|e| ArchiveError::Refused(format!("verdict serialization: {e}")))?;
    line.push(b'\n');
    out.write_all(&line)
        .and_then(|_| out.flush())
        .map_err(|source| ArchiveError::Io {
            path: PathBuf::from("<stdout>"),
            source,
        })
}

/// The streaming sha256 + byte count of a file.
fn sha256_file(path: &Path) -> Result<(String, u64), ArchiveError> {
    let mut file = File::open(path).map_err(|source| ArchiveError::io(path, source))?;
    let mut hasher = Sha256::new();
    let mut bytes = 0u64;
    let mut buffer = vec![0u8; 64 * 1024];
    loop {
        let read = file
            .read(&mut buffer)
            .map_err(|source| ArchiveError::io(path, source))?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
        bytes += read as u64;
    }
    Ok((hex_sha256(&hasher.finalize()), bytes))
}

/// Lowercase hex of digest bytes — the [`crate::dispatcher::sha256_hex`]
/// convention, without re-hashing (the input IS the digest).
fn hex_sha256(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        out.push(char::from(HEX[usize::from(b >> 4)]));
        out.push(char::from(HEX[usize::from(b & 0x0f)]));
    }
    out
}

/// One automatic archive cycle (#102): while the disk crosses the bound
/// and candidates remain, move the least-recently-used Model to the box
/// (LRU-first, #98's ledger) — every move logged + notified. The loop
/// stops on a transport/integrity failure (the next interval retries)
/// and skips a model name the trust boundary refuses.
///
/// # Errors
/// [`ArchiveError::Store`] on a ledger read failure; the first move's
/// failure when it is not a validation skip.
pub fn archive_until_satisfied(
    store: &Store,
    models_dir: &Path,
    transfer: &BoxTransfer,
    bound: &ArchiveBound,
    notify: Option<&Delivery>,
) -> Result<Vec<ArchiveMove>, ArchiveError> {
    let mut moves = Vec::new();
    loop {
        let usage = df_usage(models_dir)?;
        if bound_satisfied(&usage, bound) {
            break;
        }
        let ledger = store.model_usage()?;
        let on_disk = on_disk_models(models_dir)?;
        let Some(model) = lru_candidates(&ledger, &on_disk).into_iter().next() else {
            break;
        };
        match archive_model(transfer, models_dir, &model) {
            Ok(moved) => {
                tracing::info!(
                    model = %moved.model,
                    bytes = moved.bytes,
                    sha256 = %moved.sha256,
                    "archive: moved model to the storage box"
                );
                if let Some(delivery) = notify {
                    delivery.notify_management(
                        crate::store::now_secs(),
                        json!({
                            "kind": "archive",
                            "model": moved.model,
                            "bytes": moved.bytes,
                            "sha256": moved.sha256,
                        }),
                    );
                }
                moves.push(moved);
            }
            Err(ArchiveError::Validation(reason)) => {
                tracing::warn!(model = %model, reason, "archive: skipped an unarchiveable model name");
            }
            Err(e) => return Err(e),
        }
    }
    Ok(moves)
}

/// The models-dir inventory (names relative to the dir + byte sizes) —
/// the archive candidates' source, the Dispatcher `list` walk
/// ([`crate::dispatcher::collect_models`]).
fn on_disk_models(models_dir: &Path) -> Result<Vec<(String, u64)>, ArchiveError> {
    let mut values = Vec::new();
    crate::dispatcher::collect_models(models_dir, models_dir, &mut values)
        .map_err(|e| ArchiveError::Refused(e.to_string()))?;
    Ok(values
        .iter()
        .filter_map(|v| {
            Some((
                v.get("name")?.as_str()?.to_owned(),
                v.get("size_bytes")?.as_u64()?,
            ))
        })
        .collect())
}

/// One archive move (#102): validate the name, push the model over the
/// box credential (sha256 verified on arrival at the box), and delete
/// the local copy only after the verified arrival — archiving is a move
/// (spec #57 §Archive), never a speculative delete.
///
/// # Errors
/// [`ArchiveError::Validation`] on a refused name, or the transfer's
/// failure modes.
pub fn archive_model(
    transfer: &BoxTransfer,
    models_dir: &Path,
    model: &str,
) -> Result<ArchiveMove, ArchiveError> {
    crate::dispatcher::validate_model_name(model)?;
    let local = crate::dispatcher::resolve_under(models_dir, model)?;
    if !local.is_file() {
        return Err(ArchiveError::Refused(format!(
            "model {model:?} is not on this Node's disk"
        )));
    }
    let receipt = transfer.receive_file(model, &local)?;
    std::fs::remove_file(&local).map_err(|source| ArchiveError::io(&local, source))?;
    Ok(ArchiveMove {
        model: model.to_owned(),
        bytes: receipt.bytes,
        sha256: receipt.sha256,
    })
}

/// One pull-back (#102): a model already on disk is a no-op ok (the
/// load composition's fast path); otherwise the box streams it over the
/// box credential, the sha256 is verified on arrival at the Node, and
/// the file lands atomically in the models dir.
///
/// # Errors
/// [`ArchiveError::Validation`] on a refused name, the transfer's
/// failure modes, or the arrival integrity failure.
pub fn pull_back(
    transfer: &BoxTransfer,
    models_dir: &Path,
    model: &str,
) -> Result<PullBackReport, ArchiveError> {
    crate::dispatcher::validate_model_name(model)?;
    let dest = crate::dispatcher::resolve_under(models_dir, model)?;
    if dest.is_file() {
        return Ok(PullBackReport {
            pulled: false,
            bytes: 0,
            sha256: String::new(),
            duration_s: 0.0,
        });
    }
    if let Some(parent) = dest.parent() {
        std::fs::create_dir_all(parent).map_err(|source| ArchiveError::io(parent, source))?;
    }
    let temp = PathBuf::from(format!("{}.pullback-part", dest.display()));
    let start = Instant::now();
    let receipt = transfer.send_to(model, &temp);
    match receipt {
        Ok(receipt) => {
            std::fs::rename(&temp, &dest).map_err(|source| ArchiveError::io(&dest, source))?;
            Ok(PullBackReport {
                pulled: true,
                bytes: receipt.bytes,
                sha256: receipt.sha256,
                duration_s: start.elapsed().as_secs_f64(),
            })
        }
        Err(e) => {
            let _ = fs_remove_file(&temp);
            Err(e)
        }
    }
}

/// Spawn the automatic archive loop (#102): inert unless `[archive]`
/// designates a box AND the box key + pinned host keys are provisioned
/// on this Node ("only when a Storage box is configured", spec #57).
/// One cycle per `tick_s` — the Node's heartbeat.
pub fn spawn_auto(cfg: &config::Config, store: Arc<Store>, delivery: Option<Arc<Delivery>>) {
    let Some(box_target) = cfg.archive.box_target() else {
        tracing::info!("archive loop inert: no storage box designated ([archive])");
        return;
    };
    let transfer = match BoxTransfer::from_config(&box_target) {
        Ok(transfer) => transfer,
        Err(e) => {
            tracing::warn!(error = %e, "archive loop inert: box transfer unavailable");
            return;
        }
    };
    let models_dir = crate::dispatcher::NodeContext::load().models_dir;
    if models_dir.as_os_str().is_empty() {
        tracing::warn!("archive loop inert: models dir unknown");
        return;
    }
    let bound = cfg.archive.bound.clone();
    let interval_s = cfg.tick_s;
    std::thread::spawn(move || {
        loop {
            match archive_until_satisfied(
                &store,
                &models_dir,
                &transfer,
                &bound,
                delivery.as_deref(),
            ) {
                Ok(moves) if !moves.is_empty() => {
                    tracing::info!(count = moves.len(), "archive cycle moved models to the box")
                }
                Ok(_) => {}
                Err(e) => {
                    tracing::warn!(error = %e, "archive cycle failed; retrying next interval")
                }
            }
            std::thread::sleep(std::time::Duration::from_secs_f64(interval_s));
        }
    });
    tracing::info!(node = %box_target.node, "archive loop armed");
}

/// Hub-side load composition (#102 AC2): loading a Model pull-backs
/// first — the `pull-back` verb is idempotent (a model already on the
/// Node's disk is a no-op ok) — then loads. Progress: the pull-back's
/// report (bytes, sha256, duration) rides the response for the UI
/// (#106 renders it); the one-session protocol carries no mid-stream
/// progress (docs/future-work.md).
pub struct ModelLoads<D: NodeVerbs = HubDispatcher> {
    verbs: D,
}

impl ModelLoads<crate::audit::AuditedVerbs<HubDispatcher>> {
    /// Store rooted at `base` (the platform config dir, like
    /// [`HubDispatcher`]); `audit_store` is the Hub store the audit rows
    /// ride (#82 — every invocation records as [`Surface::HubUi`]).
    pub fn open(base: &Path, audit_store: Arc<Store>) -> Self {
        use crate::audit::{AuditedVerbs, Surface};
        Self {
            verbs: AuditedVerbs::new(HubDispatcher::open(base), audit_store, Surface::HubUi),
        }
    }
}

impl<D: NodeVerbs> ModelLoads<D> {
    /// Composition over an explicit verb seam — the test seam.
    pub fn with_verbs(verbs: D) -> Self {
        Self { verbs }
    }

    /// Pull-back first, then load: the archived model returns to the
    /// Node (sha256-verified) before the Engine loads it.
    ///
    /// # Errors
    /// [`crate::dispatcher::DispError`] from either verb session — a
    /// pull-back refusal stops the load (the model is nowhere to load
    /// from).
    pub fn load(
        &self,
        target: &SshTarget,
        engine: &str,
        model: &str,
    ) -> Result<Value, crate::dispatcher::DispError> {
        use crate::dispatcher::Verb;
        let mut pullback_args = crate::dispatcher::Args::new();
        pullback_args.insert("model".to_owned(), json!(model));
        let pullback = self.verbs.call(target, Verb::PullBack, &pullback_args)?;
        let mut load_args = crate::dispatcher::Args::new();
        load_args.insert("engine".to_owned(), json!(engine));
        load_args.insert("model".to_owned(), json!(model));
        let loaded = self.verbs.call(target, Verb::Load, &load_args)?;
        Ok(json!({"pullback": pullback, "load": loaded}))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dispatcher::{Args, DispError, Verb};
    use std::io::Cursor;
    use std::sync::Mutex;

    // --- stub ssh (the #93 fake_box precedent) --------------------------

    /// The stub ssh client: ignores argv, serves one envelope from stdin
    /// against an embedded box root. It emulates the endpoint's framing
    /// (envelope line in, verdict line + bytes out); the sha256
    /// verification rides [`serve_transfer`]'s own tests.
    fn fake_ssh(dir: &Path, truncate: bool) -> PathBuf {
        let root = dir.join("box");
        std::fs::create_dir_all(&root).expect("box root");
        let send_bytes = if truncate {
            "head -c $((size - 1)) \"$src\""
        } else {
            "cat \"$src\""
        };
        let script = format!(
            r#"#!/bin/bash
set -eu
root="{root}"
IFS= read -r line
op=$(printf '%s' "$line" | sed -n 's/.*"op":"\([^"]*\)".*/\1/p')
model=$(printf '%s' "$line" | sed -n 's/.*"model":"\([^"]*\)".*/\1/p')
case "$op" in
  receive)
    sha=$(printf '%s' "$line" | sed -n 's/.*"sha256":"\([^"]*\)".*/\1/p')
    size=$(printf '%s' "$line" | sed -n 's/.*"size_bytes":\([0-9]*\).*/\1/p')
    dest="$root/$model"
    mkdir -p "$(dirname "$dest")"
    head -c "$size" > "$dest"
    printf '{{"ok":true,"sha256":"%s","bytes":%s}}\n' "$sha" "$size"
    ;;
  send)
    src="$root/$model"
    if [ ! -f "$src" ]; then printf '{{"ok":false,"message":"not archived"}}\n'; exit 0; fi
    sha=$(sha256sum "$src" | cut -d" " -f1)
    size=$(stat -c%s "$src")
    printf '{{"ok":true,"sha256":"%s","size_bytes":%s}}\n' "$sha" "$size"
    {send_bytes}
    ;;
  cleanup_delete)
    if [ ! -f "$root/$model" ]; then printf '{{"ok":false,"message":"not archived"}}\n'; exit 0; fi
    rm -f "$root/$model"
    printf '{{"ok":true,"deleted":"%s"}}\n' "$model"
    ;;
  *) printf '{{"ok":false,"message":"bad op"}}\n' ;;
esac
"#,
            root = root.display(),
        );
        let path = dir.join(if truncate {
            "fake_ssh_trunc"
        } else {
            "fake_ssh"
        });
        std::fs::write(&path, script).expect("write stub");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755))
                .expect("chmod stub");
        }
        // Warm the just-written script: the real exec rides production
        // `BoxTransfer::spawn` — a transient ETXTBSY on the
        // write-then-exec would panic the pull assertions (#57 review).
        crate::testutil::warm_script(&path);
        path
    }

    fn target() -> SshTarget {
        SshTarget {
            node: "box1".to_owned(),
            addr: "127.0.0.1".to_owned(),
            user: "boxuser".to_owned(),
        }
    }

    /// A transfer wired to the stub ssh + stub identity/pin files.
    fn transfer(dir: &Path, truncate: bool) -> BoxTransfer {
        std::fs::write(dir.join("identity"), b"stub identity").expect("identity");
        std::fs::write(dir.join("known_hosts"), b"stub pin").expect("pin");
        BoxTransfer::new(target(), dir.join("identity"), dir.join("known_hosts"))
            .with_ssh_bin(fake_ssh(dir, truncate))
    }

    // --- the box-key endpoint (serve_transfer) --------------------------

    #[test]
    fn receive_verifies_sha256_on_arrival() {
        let dir = tempfile::tempdir().expect("tempdir");
        let archive = dir.path().join("archive");
        let payload = b"model bytes";
        let sha = hex_sha256(&Sha256::digest(payload));
        let env = json!({
            "op": "receive",
            "model": "org/m1",
            "sha256": sha,
            "size_bytes": payload.len() as u64,
        });
        let mut out = Vec::new();
        serve_transfer(
            &env,
            &archive,
            &mut Cursor::new(payload.as_slice()),
            &mut out,
        )
        .expect("serve");
        let verdict: Value = serde_json::from_slice(&out).expect("verdict json");
        assert_eq!(verdict["ok"], json!(true));
        assert_eq!(verdict["sha256"], json!(sha));
        assert_eq!(verdict["bytes"], json!(11));
        assert_eq!(
            std::fs::read(archive.join("org/m1")).expect("landed"),
            payload
        );
        // A corrupted arrival refuses and leaves nothing behind.
        let bad = json!({
            "op": "receive",
            "model": "org/m2",
            "sha256": hex_sha256(&Sha256::digest(b"different")),
            "size_bytes": payload.len() as u64,
        });
        let mut out = Vec::new();
        serve_transfer(
            &bad,
            &archive,
            &mut Cursor::new(payload.as_slice()),
            &mut out,
        )
        .expect("serve");
        let verdict: Value = serde_json::from_slice(&out).expect("verdict json");
        assert_eq!(verdict["ok"], json!(false));
        assert!(!archive.join("org/m2").exists());
        assert!(!archive.join("org/m2.part").exists());
    }

    #[test]
    fn the_op_allowlist_is_closed() {
        let dir = tempfile::tempdir().expect("tempdir");
        let archive = dir.path().join("archive");
        // Unknown op: refused (ADR-0007's box-key scope).
        let env = json!({"op": "shell", "model": "m1"});
        let mut out = Vec::new();
        serve_transfer(&env, &archive, &mut Cursor::new(&b""[..]), &mut out).expect("serve");
        let verdict: Value = serde_json::from_slice(&out).expect("verdict");
        assert_eq!(verdict["ok"], json!(false));
        // Bad model charset: refused at the trust boundary.
        let env = json!({"op": "cleanup_delete", "model": "../escape"});
        let mut out = Vec::new();
        serve_transfer(&env, &archive, &mut Cursor::new(&b""[..]), &mut out).expect("serve");
        let verdict: Value = serde_json::from_slice(&out).expect("verdict");
        assert_eq!(verdict["ok"], json!(false));
    }

    #[test]
    fn send_streams_header_then_bytes() {
        let dir = tempfile::tempdir().expect("tempdir");
        let archive = dir.path().join("archive");
        std::fs::create_dir_all(&archive).expect("mkdir");
        std::fs::write(archive.join("m1"), b"model bytes").expect("write");
        let env = json!({"op": "send", "model": "m1"});
        let mut out = Vec::new();
        serve_transfer(&env, &archive, &mut Cursor::new(&b""[..]), &mut out).expect("serve");
        let text = String::from_utf8(out).expect("utf8");
        let (header, bytes) = text.split_once('\n').expect("header line");
        let header: Value = serde_json::from_str(header).expect("header json");
        assert_eq!(header["ok"], json!(true));
        assert_eq!(
            header["sha256"],
            json!(hex_sha256(&Sha256::digest(b"model bytes")))
        );
        assert_eq!(header["size_bytes"], json!(11));
        assert_eq!(bytes, "model bytes");
        // A missing model refuses.
        let env = json!({"op": "send", "model": "gone"});
        let mut out = Vec::new();
        serve_transfer(&env, &archive, &mut Cursor::new(&b""[..]), &mut out).expect("serve");
        let verdict: Value = serde_json::from_slice(&out).expect("verdict");
        assert_eq!(verdict["ok"], json!(false));
    }

    // --- the Node-side transfer client ----------------------------------

    #[test]
    fn receive_file_rides_the_box_credential() {
        let dir = tempfile::tempdir().expect("tempdir");
        let local = dir.path().join("m1");
        std::fs::write(&local, b"model bytes").expect("write");
        let t = transfer(dir.path(), false);
        let receipt = t.receive_file("m1", &local).expect("receive");
        assert_eq!(
            std::fs::read(dir.path().join("box/m1")).expect("box file"),
            b"model bytes"
        );
        assert_eq!(receipt.sha256, hex_sha256(&Sha256::digest(b"model bytes")));
        assert_eq!(receipt.bytes, 11);
    }

    #[test]
    fn cleanup_delete_removes_on_the_box_only() {
        let dir = tempfile::tempdir().expect("tempdir");
        let t = transfer(dir.path(), false);
        std::fs::write(dir.path().join("box/m1"), b"x").expect("write");
        t.cleanup_delete("m1").expect("cleanup");
        assert!(!dir.path().join("box/m1").exists());
        // The missing row refuses.
        let err = t.cleanup_delete("m1").expect_err("refused");
        assert!(matches!(err, ArchiveError::Refused(_)), "{err}");
    }

    #[test]
    fn transfer_without_key_or_pin_refuses_unconfigured() {
        let dir = tempfile::tempdir().expect("tempdir");
        let t = BoxTransfer::new(
            target(),
            dir.path().join("identity"),
            dir.path().join("known_hosts"),
        );
        let err = t.cleanup_delete("m1").expect_err("unconfigured");
        assert!(matches!(err, ArchiveError::Unconfigured(_)), "{err}");
    }

    // --- the engine ------------------------------------------------------

    #[test]
    fn lru_order_puts_ledger_absent_models_last() {
        let ledger = vec![("m1".to_owned(), 100.0), ("m2".to_owned(), 200.0)];
        let on_disk = vec![
            ("m3".to_owned(), 300u64),
            ("m1".to_owned(), 100u64),
            ("m2".to_owned(), 200u64),
        ];
        assert_eq!(lru_candidates(&ledger, &on_disk), vec!["m1", "m2", "m3"]);
        // Ledger rows for models no longer on disk drop out.
        let ledger = vec![("m2".to_owned(), 1.0), ("gone".to_owned(), 2.0)];
        assert_eq!(lru_candidates(&ledger, &on_disk), vec!["m2", "m1", "m3"]);
    }

    #[test]
    fn bounds_compare_the_used_side() {
        let usage = DiskUsage {
            total_bytes: 1000,
            used_bytes: 850,
            free_bytes: 150,
        };
        assert!(bound_satisfied(&usage, &ArchiveBound::Pct(85.0)));
        assert!(!bound_satisfied(&usage, &ArchiveBound::Pct(84.9)));
        // Unknown capacity never fires the loop.
        let usage = DiskUsage {
            total_bytes: 0,
            used_bytes: 0,
            free_bytes: 0,
        };
        assert!(bound_satisfied(&usage, &ArchiveBound::Pct(85.0)));
        // GB compares used bytes against the decimal-GB threshold.
        let usage = DiskUsage {
            total_bytes: 10,
            used_bytes: 1_000_000_000,
            free_bytes: 0,
        };
        assert!(bound_satisfied(&usage, &ArchiveBound::Gb(1)));
        let usage = DiskUsage {
            total_bytes: 10,
            used_bytes: 1_000_000_001,
            free_bytes: 0,
        };
        assert!(!bound_satisfied(&usage, &ArchiveBound::Gb(1)));
    }

    #[test]
    fn df_usage_reads_the_filesystem_triple() {
        let dir = tempfile::tempdir().expect("tempdir");
        let usage = df_usage(dir.path()).expect("df");
        assert!(usage.total_bytes > 0);
        assert!(usage.used_bytes > 0);
    }

    #[test]
    fn archive_model_moves_only_after_verified_arrival() {
        let dir = tempfile::tempdir().expect("tempdir");
        let models = dir.path().join("models");
        std::fs::create_dir_all(&models).expect("models");
        std::fs::write(models.join("m1"), b"model bytes").expect("write");
        let t = transfer(dir.path(), false);
        let moved = archive_model(&t, &models, "m1").expect("archive");
        assert_eq!(moved.model, "m1");
        assert_eq!(moved.bytes, 11);
        // The local copy is gone only after the box confirmed arrival.
        assert!(!models.join("m1").exists());
        assert_eq!(
            std::fs::read(dir.path().join("box/m1")).expect("box file"),
            b"model bytes"
        );
        // A missing local model refuses; a bad name refuses at the boundary.
        let err = archive_model(&t, &models, "m1").expect_err("refused");
        assert!(matches!(err, ArchiveError::Refused(_)), "{err}");
        let err = archive_model(&t, &models, "../escape").expect_err("validation");
        assert!(matches!(err, ArchiveError::Validation(_)), "{err}");
    }

    #[test]
    fn pull_back_lands_box_bytes_and_refuses_a_truncated_stream() {
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::create_dir_all(dir.path().join("box")).expect("box");
        std::fs::write(dir.path().join("box/m1"), b"model bytes").expect("write");
        std::fs::write(dir.path().join("box/m2"), b"model bytes").expect("write");
        let models = dir.path().join("models");
        std::fs::create_dir_all(&models).expect("models");
        // An on-disk model is a no-op ok — the load composition's fast path.
        std::fs::write(models.join("m3"), b"here").expect("write");
        let t = transfer(dir.path(), false);
        let report = pull_back(&t, &models, "m3").expect("noop");
        assert!(!report.pulled);
        assert_eq!(std::fs::read(models.join("m3")).expect("file"), b"here");
        // The pull-back lands the verified bytes.
        let report = pull_back(&t, &models, "m1").expect("pull");
        assert!(report.pulled);
        assert_eq!(
            std::fs::read(models.join("m1")).expect("file"),
            b"model bytes"
        );
        assert_eq!(report.bytes, 11);
        // A truncated stream refuses: nothing lands, no part left behind.
        let tt = transfer(dir.path(), true);
        let err = pull_back(&tt, &models, "m2").expect_err("truncated");
        assert!(matches!(err, ArchiveError::Integrity { .. }), "{err}");
        assert!(!models.join("m2").exists());
        assert!(!models.join("m2.pullback-part").exists());
    }

    #[test]
    fn the_loop_archives_lru_first_until_the_bound_holds() {
        let dir = tempfile::tempdir().expect("tempdir");
        let models = dir.path().join("models");
        std::fs::create_dir_all(&models).expect("models");
        for name in ["m1", "m2", "m3"] {
            std::fs::write(models.join(name), name.as_bytes()).expect("write");
        }
        let store =
            Store::open(&dir.path().join("monitor.db"), "node1", &["basalt"]).expect("store");
        store
            .record_model_usage(&["m1".to_owned()], 100.0)
            .expect("ledger");
        store
            .record_model_usage(&["m2".to_owned()], 200.0)
            .expect("ledger");
        // A bound the real disk never satisfies: the loop runs to exhaustion.
        let bound = ArchiveBound::Pct(0.0000001);
        let t = transfer(dir.path(), false);
        let moves = archive_until_satisfied(&store, &models, &t, &bound, None).expect("cycle");
        // LRU-first: the ledger knows m1, m2; m3 (ledger-absent) rides last.
        let order: Vec<&str> = moves.iter().map(|m| m.model.as_str()).collect();
        assert_eq!(order, vec!["m1", "m2", "m3"]);
        assert!(std::fs::read_dir(&models).expect("dir").next().is_none());
        for name in ["m1", "m2", "m3"] {
            assert!(dir.path().join("box").join(name).is_file());
        }
    }

    #[test]
    fn every_move_notifies() {
        // The webhook endpoint: a local listener collecting POST bodies.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let received = Arc::new(Mutex::new(Vec::<String>::new()));
        let sink = Arc::clone(&received);
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { continue };
                stream
                    .set_read_timeout(Some(std::time::Duration::from_millis(300)))
                    .ok();
                let mut buf = Vec::new();
                let mut chunk = [0u8; 8192];
                while let Ok(n) = stream.read(&mut chunk) {
                    if n == 0 {
                        break;
                    }
                    buf.extend_from_slice(&chunk[..n]);
                }
                sink.lock()
                    .expect("lock")
                    .push(String::from_utf8_lossy(&buf).into_owned());
                let _ = stream.write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
                );
                let _ = stream.flush();
            }
        });
        let cfg = crate::delivery::DeliveryConfig {
            webhook_url: Some(format!("http://127.0.0.1:{port}")),
            ..Default::default()
        };
        let delivery = Delivery::new(
            cfg,
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
            None,
            5.0,
        );
        let dir = tempfile::tempdir().expect("tempdir");
        let models = dir.path().join("models");
        std::fs::create_dir_all(&models).expect("models");
        std::fs::write(models.join("m1"), b"x").expect("write");
        let store =
            Store::open(&dir.path().join("monitor.db"), "node1", &["basalt"]).expect("store");
        let bound = ArchiveBound::Pct(0.0000001);
        let t = transfer(dir.path(), false);
        let moves =
            archive_until_satisfied(&store, &models, &t, &bound, Some(&delivery)).expect("cycle");
        assert_eq!(moves.len(), 1);
        // One notify per move: the webhook body carries the move.
        let bodies = received.lock().expect("lock");
        assert_eq!(bodies.len(), 1, "bodies: {bodies:?}");
        assert!(bodies[0].contains("\"kind\":\"archive\""), "{}", bodies[0]);
        assert!(bodies[0].contains("\"model\":\"m1\""), "{}", bodies[0]);
    }

    // --- the Hub-side load composition -----------------------------------

    struct FakeNode {
        calls: Arc<Mutex<Vec<(String, Args)>>>,
        refuse_pullback: bool,
    }

    impl NodeVerbs for FakeNode {
        fn call(&self, _target: &SshTarget, verb: Verb, args: &Args) -> Result<Value, DispError> {
            self.calls
                .lock()
                .expect("lock")
                .push((verb.wire().to_owned(), args.clone()));
            if self.refuse_pullback && verb == Verb::PullBack {
                return Err(DispError::VerbRefused {
                    verb: verb.wire().to_owned(),
                    code: "refused".to_owned(),
                    message: "box unreachable".to_owned(),
                });
            }
            Ok(json!({"ok": true}))
        }
    }

    #[test]
    fn load_pulls_back_first_then_loads() {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let loads = ModelLoads::with_verbs(FakeNode {
            calls: Arc::clone(&calls),
            refuse_pullback: false,
        });
        let result = loads.load(&target(), "basalt", "m1").expect("load");
        assert!(result.get("pullback").is_some());
        assert!(result.get("load").is_some());
        let calls = calls.lock().expect("lock");
        assert_eq!(calls[0].0, "pull-back");
        assert_eq!(calls[0].1["model"], json!("m1"));
        assert_eq!(calls[1].0, "load");
        assert_eq!(calls[1].1["engine"], json!("basalt"));
        assert_eq!(calls[1].1["model"], json!("m1"));
    }

    #[test]
    fn a_refused_pullback_stops_the_load() {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let loads = ModelLoads::with_verbs(FakeNode {
            calls: Arc::clone(&calls),
            refuse_pullback: true,
        });
        let err = loads.load(&target(), "basalt", "m1").expect_err("refused");
        assert!(matches!(err, DispError::VerbRefused { .. }), "{err}");
        let calls = calls.lock().expect("lock");
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, "pull-back");
    }
}
