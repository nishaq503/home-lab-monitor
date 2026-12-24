use std::ffi::OsString;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{SystemTime, UNIX_EPOCH};

use sha2::{Digest, Sha256};

use crate::secrets::{HubSecrets, Secret, SecretError};

#[derive(Debug, thiserror::Error)]
pub enum SshError {
    #[error("no platform config dir: ssh stores unavailable")]
    NoConfigDir,
    #[error("node {node:?} is not provisioned: missing {what} at {path}")]
    NotProvisioned {
        node: String,
        what: &'static str,
        path: PathBuf,
    },
    #[error("refusing {what}: {reason}")]
    Refused {
        what: &'static str,
        reason: &'static str,
    },
    #[error(
        "host key fingerprint mismatch for node {node:?}: out-of-band delivery says {delivered}, the network-captured key is {actual}"
    )]
    FingerprintMismatch {
        node: String,
        delivered: String,
        actual: String,
    },
    #[error(
        "node {node:?} answered as root (uid 0): the SSH user must be dedicated and non-root (#38)"
    )]
    RootUser { node: String },
    #[error(transparent)]
    Store(#[from] SecretError),
    #[error("io at {path}: {source}")]
    Io {
        path: PathBuf,
        source: std::io::Error,
    },
    #[error("ssh process failure: {source}")]
    Process { source: std::io::Error },
    #[error("{program} exited with {code}: {stderr}")]
    Exit {
        program: &'static str,
        code: i32,
        stderr: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeKeyPair {
    pub private: Secret,
    pub public: String,
    pub fingerprint: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SshTarget {
    pub node: String,
    pub addr: String,
    pub user: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteOutput {
    pub stdout: String,
    pub stderr: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OneTimeAccess {
    pub user: String,
    pub identity: PathBuf,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProvisionRequest {
    pub node: String,
    pub addr: String,
    pub ssh_user: String,
    pub one_time: Option<OneTimeAccess>,
    pub host_key: String,
    pub fingerprint: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProvisionReport {
    pub public_key: String,
    pub fingerprint: String,
    pub authorized_keys_line: String,
    pub known_hosts: PathBuf,
    pub injected: bool,
}

pub(crate) const INJECT_COMMAND: &str =
    "umask 077 && mkdir -p .ssh && chmod 700 .ssh && cat >> .ssh/authorized_keys";

fn null_device() -> &'static str {
    if cfg!(unix) { "/dev/null" } else { "NUL" }
}

pub(crate) fn b64_encode(data: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(data.len().div_ceil(3) * 4);
    for chunk in data.chunks(3) {
        let n = (u32::from(chunk[0]) << 16)
            | (u32::from(chunk.get(1).copied().unwrap_or(0)) << 8)
            | u32::from(chunk.get(2).copied().unwrap_or(0));
        out.push(char::from(ALPHABET[((n >> 18) & 63) as usize]));
        out.push(char::from(ALPHABET[((n >> 12) & 63) as usize]));
        out.push(if chunk.len() > 1 {
            char::from(ALPHABET[((n >> 6) & 63) as usize])
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            char::from(ALPHABET[(n & 63) as usize])
        } else {
            '='
        });
    }
    out
}

pub(crate) fn b64_decode(input: &str) -> Option<Vec<u8>> {
    let mut out = Vec::with_capacity(input.len().div_ceil(4) * 3);
    let mut acc: u32 = 0;
    let mut bits: u32 = 0;
    for &byte in input.as_bytes() {
        if byte == b'=' {
            break;
        }
        let val: u32 = match byte {
            b'A'..=b'Z' => u32::from(byte - b'A'),
            b'a'..=b'z' => u32::from(byte - b'a') + 26,
            b'0'..=b'9' => u32::from(byte - b'0') + 52,
            b'+' => 62,
            b'/' => 63,
            _ => return None,
        };
        acc = (acc << 6) | val;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push(((acc >> bits) & 0xFF) as u8);
        }
    }
    Some(out)
}

fn parse_public_line(line: &str) -> Result<(&str, &str), SshError> {
    let refused = |reason: &'static str| SshError::Refused {
        what: "public key line",
        reason,
    };
    let mut fields = line.split_whitespace();
    let key_type = fields.next().ok_or_else(|| refused("empty"))?;
    let blob = fields
        .next()
        .ok_or_else(|| refused("missing base64 blob"))?;
    if !key_type
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '-')
    {
        return Err(refused("key type must be [A-Za-z0-9-]"));
    }
    if !blob
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '+' || c == '/' || c == '=')
    {
        return Err(refused("blob must be base64"));
    }
    Ok((key_type, blob))
}

fn fingerprint_from_blob(blob: &str) -> Result<String, SshError> {
    let bytes = b64_decode(blob).ok_or(SshError::Refused {
        what: "public key line",
        reason: "blob is not valid base64",
    })?;
    Ok(format!(
        "SHA256:{}",
        b64_encode(&Sha256::digest(&bytes)).trim_end_matches('=')
    ))
}

pub fn fingerprint_of(public_line: &str) -> Result<String, SshError> {
    let (_key_type, blob) = parse_public_line(public_line)?;
    fingerprint_from_blob(blob)
}

fn normalize_fingerprint(delivered: &str) -> Result<String, SshError> {
    let trimmed = delivered.trim();
    let body = if trimmed.len() > 7 && trimmed.as_bytes()[..7].eq_ignore_ascii_case(b"SHA256:") {
        &trimmed[7..]
    } else {
        trimmed
    };
    let body = body.trim_end_matches('=');
    let valid = body.len() == 43
        && body
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '+' || c == '/');
    if valid {
        Ok(format!("SHA256:{body}"))
    } else {
        Err(SshError::Refused {
            what: "host key fingerprint",
            reason: "expected the SHA256:... value ssh-keygen -lf prints (43 base64 chars)",
        })
    }
}

pub(crate) fn validate_addr(addr: &str) -> Result<(), SshError> {
    let valid = !addr.is_empty()
        && addr.len() <= 253
        && addr
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-' | ':' | '[' | ']'));
    if valid {
        Ok(())
    } else {
        Err(SshError::Refused {
            what: "node address",
            reason: "expected a hostname/IP literal of [A-Za-z0-9._:-] (brackets for IPv6)",
        })
    }
}

pub(crate) fn validate_user(user: &str) -> Result<(), SshError> {
    let valid = !user.is_empty()
        && user.len() <= 32
        && user
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-' || c == '.');
    if valid {
        Ok(())
    } else {
        Err(SshError::Refused {
            what: "ssh user",
            reason: "expected [A-Za-z0-9_.-], at most 32 characters",
        })
    }
}

pub(crate) fn validate_target(target: &SshTarget) -> Result<(), SshError> {
    validate_addr(&target.addr)?;
    validate_user(&target.user)?;
    Ok(())
}

fn ensure_non_root(uid_output: &str, node: &str) -> Result<(), SshError> {
    let uid: u32 = uid_output.trim().parse().map_err(|_| SshError::Refused {
        what: "id -u output",
        reason: "not a numeric uid",
    })?;
    if uid == 0 {
        Err(SshError::RootUser {
            node: node.to_owned(),
        })
    } else {
        Ok(())
    }
}

fn temp_keygen_dir() -> Result<PathBuf, SshError> {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    let dir = std::env::temp_dir().join(format!("hlm-keygen-{}-{nanos}", std::process::id()));
    fs::create_dir_all(&dir).map_err(|source| SshError::Io {
        path: dir.clone(),
        source,
    })?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).map_err(|source| {
            SshError::Io {
                path: dir.clone(),
                source,
            }
        })?;
    }
    Ok(dir)
}

pub fn generate_keypair(node: &str) -> Result<NodeKeyPair, SshError> {
    mint_keypair(node, &format!("hlm-hub@{node}"))
}

pub fn generate_box_keypair(node: &str) -> Result<NodeKeyPair, SshError> {
    mint_keypair(node, &format!("hlm-box@{node}"))
}

fn mint_keypair(node: &str, comment: &str) -> Result<NodeKeyPair, SshError> {
    crate::secrets::validate_name(node, "node name")?;
    let dir = temp_keygen_dir()?;
    let key_path = dir.join("id");
    let result = (|| -> Result<NodeKeyPair, SshError> {
        let out = Command::new("ssh-keygen")
            .arg("-q")
            .arg("-t")
            .arg("ed25519")
            .arg("-N")
            .arg("")
            .arg("-C")
            .arg(comment)
            .arg("-f")
            .arg(&key_path)
            .output()
            .map_err(|source| SshError::Process { source })?;
        if !out.status.success() {
            return Err(SshError::Exit {
                program: "ssh-keygen",
                code: out.status.code().unwrap_or(-1),
                stderr: encode_remote_output(&out.stderr),
            });
        }
        let private = fs::read_to_string(&key_path).map_err(|source| SshError::Io {
            path: key_path.clone(),
            source,
        })?;
        let pub_path = dir.join("id.pub");
        let public = fs::read_to_string(&pub_path).map_err(|source| SshError::Io {
            path: pub_path,
            source,
        })?;
        let public = public.trim().to_owned();
        let fingerprint = fingerprint_of(&public)?;
        Ok(NodeKeyPair {
            private: Secret::new(private),
            public,
            fingerprint,
        })
    })();
    let _ = fs::remove_dir_all(&dir);
    result
}

fn posture_opts(identity: &Path, known_hosts: &Path, no_pty: bool) -> Vec<OsString> {
    let mut args: Vec<OsString> = vec![
        OsString::from("-F"),
        OsString::from(null_device()),
        OsString::from("-o"),
        OsString::from("BatchMode=yes"),
        OsString::from("-o"),
        OsString::from("StrictHostKeyChecking=yes"),
        OsString::from("-o"),
        OsString::from(format!("UserKnownHostsFile={}", known_hosts.display())),
        OsString::from("-o"),
        OsString::from(format!("GlobalKnownHostsFile={}", null_device())),
        OsString::from("-o"),
        OsString::from("IdentitiesOnly=yes"),
        OsString::from("-o"),
        OsString::from("ForwardAgent=no"),
        OsString::from("-o"),
        OsString::from("ClearAllForwardings=yes"),
        OsString::from("-o"),
        OsString::from("ConnectTimeout=10"),
    ];
    if no_pty {
        args.push(OsString::from("-T"));
    }
    args.push(OsString::from("-i"));
    args.push(identity.as_os_str().to_owned());
    args
}

pub fn ssh_args(
    target: &SshTarget,
    identity: &Path,
    known_hosts: &Path,
    command: Option<&str>,
) -> Vec<OsString> {
    let mut args = posture_opts(identity, known_hosts, true);
    args.push(OsString::from(format!("{}@{}", target.user, target.addr)));
    if let Some(command) = command {
        args.push(OsString::from(command));
    }
    args
}

pub fn sftp_args(target: &SshTarget, identity: &Path, known_hosts: &Path) -> Vec<OsString> {
    let mut args = posture_opts(identity, known_hosts, false);
    args.push(OsString::from("-b"));
    args.push(OsString::from("-"));
    args.push(OsString::from(format!("{}@{}", target.user, target.addr)));
    args
}

pub fn encode_remote_output(raw: &[u8]) -> String {
    let decoded = String::from_utf8_lossy(raw);
    let dirty = decoded
        .chars()
        .any(|c| c.is_control() && c != '\t' && c != '\n');
    if !dirty {
        return decoded.into_owned();
    }
    decoded
        .chars()
        .map(|c| {
            if c.is_control() && c != '\t' && c != '\n' {
                '\u{FFFD}'
            } else {
                c
            }
        })
        .collect()
}

#[derive(Debug, Clone)]
pub struct HubSsh {
    base: PathBuf,
}

impl HubSsh {
    pub fn open(base: &Path) -> Self {
        Self {
            base: base.to_path_buf(),
        }
    }

    pub fn open_default() -> Result<Self, SshError> {
        Ok(Self::open(
            &crate::config::config_dir().ok_or(SshError::NoConfigDir)?,
        ))
    }

    pub fn known_hosts_path(&self, node: &str) -> Result<PathBuf, SshError> {
        crate::secrets::validate_name(node, "node name")?;
        Ok(self.base.join("ssh/known_hosts").join(node))
    }

    pub fn node_key_path(&self, node: &str) -> Result<PathBuf, SshError> {
        Ok(HubSecrets::open(&self.base).node_key_path(node)?)
    }

    pub fn pin_host_key(
        &self,
        node: &str,
        addr: &str,
        public_line: &str,
        delivered_fingerprint: &str,
    ) -> Result<PathBuf, SshError> {
        crate::secrets::validate_name(node, "node name")?;
        validate_addr(addr)?;
        let delivered = normalize_fingerprint(delivered_fingerprint)?;
        let (key_type, blob) = parse_public_line(public_line)?;
        let actual = fingerprint_from_blob(blob)?;
        if actual != delivered {
            return Err(SshError::FingerprintMismatch {
                node: node.to_owned(),
                delivered,
                actual,
            });
        }
        let path = self.known_hosts_path(node)?;
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).map_err(|source| SshError::Io {
                path: parent.to_path_buf(),
                source,
            })?;
        }
        fs::write(&path, format!("{addr} {key_type} {blob}\n")).map_err(|source| SshError::Io {
            path: path.clone(),
            source,
        })?;
        tracing::info!(node, path = %path.display(), "ssh: pinned host key");
        Ok(path)
    }

    pub fn run(
        &self,
        target: &SshTarget,
        command: &str,
        stdin_data: &[u8],
    ) -> Result<RemoteOutput, SshError> {
        let identity = self.node_key_path(&target.node)?;
        if !identity.is_file() {
            return Err(SshError::NotProvisioned {
                node: target.node.clone(),
                what: "node key",
                path: identity,
            });
        }
        self.run_as(target, &identity, command, stdin_data)
    }

    pub fn run_as(
        &self,
        target: &SshTarget,
        identity: &Path,
        command: &str,
        stdin_data: &[u8],
    ) -> Result<RemoteOutput, SshError> {
        validate_target(target)?;
        let known_hosts = self.known_hosts_path(&target.node)?;
        if !known_hosts.is_file() {
            return Err(SshError::NotProvisioned {
                node: target.node.clone(),
                what: "pinned host keys",
                path: known_hosts,
            });
        }
        if !identity.is_file() {
            return Err(SshError::Refused {
                what: "ssh identity",
                reason: "key file not found",
            });
        }
        let args = ssh_args(target, identity, &known_hosts, Some(command));
        let mut child = Command::new("ssh")
            .args(&args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|source| SshError::Process { source })?;
        if let Some(mut stdin) = child.stdin.take() {
            let _ = stdin.write_all(stdin_data);
        }
        let out = child
            .wait_with_output()
            .map_err(|source| SshError::Process { source })?;
        if out.status.success() {
            Ok(RemoteOutput {
                stdout: encode_remote_output(&out.stdout),
                stderr: encode_remote_output(&out.stderr),
            })
        } else {
            Err(SshError::Exit {
                program: "ssh",
                code: out.status.code().unwrap_or(-1),
                stderr: encode_remote_output(&out.stderr),
            })
        }
    }

    pub fn verify_node(&self, node: &str, addr: &str, ssh_user: &str) -> Result<(), SshError> {
        let target = SshTarget {
            node: node.to_owned(),
            addr: addr.to_owned(),
            user: ssh_user.to_owned(),
        };
        let out = self.run(&target, "id -u", b"")?;
        ensure_non_root(&out.stdout, node)
    }

    pub fn provision(&self, req: &ProvisionRequest) -> Result<ProvisionReport, SshError> {
        crate::secrets::validate_name(&req.node, "node name")?;
        validate_addr(&req.addr)?;
        validate_user(&req.ssh_user)?;
        if let Some(one_time) = &req.one_time {
            validate_user(&one_time.user)?;
            if one_time.user != req.ssh_user {
                return Err(SshError::Refused {
                    what: "one-time access user",
                    reason: "must be the dedicated SSH user — grant the one-time key on that account itself (docs/node-ssh-setup.md)",
                });
            }
        }
        let pair = generate_keypair(&req.node)?;
        let known_hosts =
            self.pin_host_key(&req.node, &req.addr, &req.host_key, &req.fingerprint)?;
        HubSecrets::open(&self.base).put_node_key(&req.node, &pair.private)?;
        let line = format!("restrict {}", pair.public);
        let mut injected = false;
        if let Some(one_time) = &req.one_time {
            let target = SshTarget {
                node: req.node.clone(),
                addr: req.addr.clone(),
                user: one_time.user.clone(),
            };
            self.run_as(&target, &one_time.identity, INJECT_COMMAND, line.as_bytes())?;
            injected = true;
        }
        if injected {
            let out = self.run(
                &SshTarget {
                    node: req.node.clone(),
                    addr: req.addr.clone(),
                    user: req.ssh_user.clone(),
                },
                "id -u",
                b"",
            )?;
            ensure_non_root(&out.stdout, &req.node)?;
        }
        tracing::info!(node = %req.node, injected, "ssh: provisioned");
        Ok(ProvisionReport {
            public_key: pair.public,
            fingerprint: pair.fingerprint,
            authorized_keys_line: line,
            known_hosts,
            injected,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::secrets::HubSecrets;
    use std::fs;
    use std::path::Path;
    use std::process::Command;

    const PUB_BLOB: &str = "AAAAC3NzaC1lZDI1NTE5AAAAIH+FV9uD8PnFIRDeeTyzEqm4Kdm1Oc1VOsIs0bywgmaD";
    const PUB_LINE: &str = "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIH+FV9uD8PnFIRDeeTyzEqm4Kdm1Oc1VOsIs0bywgmaD hlm-hub@testnode";
    const FP: &str = "SHA256:1bs6xjuirdLHL/b03IfNMKAsojh0CW8i/nXirPVqa6U";
    const WRONG_FP: &str = "SHA256:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

    fn tmp_base() -> tempfile::TempDir {
        tempfile::tempdir().expect("tmp base")
    }

    fn target(node: &str, addr: &str, user: &str) -> SshTarget {
        SshTarget {
            node: node.to_owned(),
            addr: addr.to_owned(),
            user: user.to_owned(),
        }
    }

    #[test]
    fn base64_roundtrips_known_vectors() {
        assert_eq!(b64_encode(b""), "");
        assert_eq!(b64_encode(b"f"), "Zg==");
        assert_eq!(b64_encode(b"fo"), "Zm8=");
        assert_eq!(b64_encode(b"foo"), "Zm9v");
        assert_eq!(b64_encode(b"foob"), "Zm9vYg==");
        assert_eq!(b64_encode(b"hello world"), "aGVsbG8gd29ybGQ=");
        assert_eq!(b64_decode("Zm9v"), Some(b"foo".to_vec()));
        assert_eq!(b64_decode("Zg=="), Some(b"f".to_vec()));
        assert_eq!(b64_decode("Zm8="), Some(b"fo".to_vec()));
        assert_eq!(b64_decode(""), Some(Vec::new()));
        assert_eq!(b64_decode("!!!"), None);
        let decoded = b64_decode("AAAAC3NzaC1lZDI1NTE5").expect("decode prefix");
        let mut expected = vec![0u8, 0, 0, 11];
        expected.extend_from_slice(b"ssh-ed25519");
        assert_eq!(decoded, expected);
    }

    #[test]
    fn fingerprint_matches_keygen_and_independent_math() {
        assert_eq!(fingerprint_of(PUB_LINE).expect("fp"), FP);
        let dir = tempfile::tempdir().expect("tmp");
        let pub_path = dir.path().join("k.pub");
        fs::write(&pub_path, format!("{PUB_LINE}\n")).expect("write pub");
        let out = Command::new("ssh-keygen")
            .args(["-lf", pub_path.to_str().expect("utf8 path")])
            .output()
            .expect("ssh-keygen");
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert!(
            stdout.contains(FP),
            "ssh-keygen disagrees with the computed fingerprint: {stdout}"
        );
    }

    #[test]
    fn fingerprint_of_rejects_malformed_lines() {
        assert!(fingerprint_of("").is_err());
        assert!(fingerprint_of("ssh-ed25519").is_err());
        assert!(fingerprint_of("ssh-ed25519 !!!notb64!!!").is_err());
        assert!(fingerprint_of("no-such-type!! AAAA").is_err());
    }

    #[test]
    fn encode_output_maps_controls_and_replaces_invalid_utf8() {
        assert_eq!(encode_remote_output(b"ok\n\t"), "ok\n\t");
        let encoded = encode_remote_output(b"a\x1b b\x00c\xff\xfe\nd");
        assert_eq!(encoded, "a\u{FFFD} b\u{FFFD}c\u{FFFD}\u{FFFD}\nd");
    }

    #[test]
    fn pin_refuses_fingerprint_mismatch_and_writes_nothing() {
        let base = tmp_base();
        let ssh = HubSsh::open(base.path());
        let err = ssh
            .pin_host_key("node-a", "10.0.0.5", PUB_LINE, WRONG_FP)
            .expect_err("mismatch refuses");
        assert!(matches!(err, SshError::FingerprintMismatch { .. }));
        assert!(!ssh.known_hosts_path("node-a").expect("path").exists());
        ssh.pin_host_key("node-a", "10.0.0.5", PUB_LINE, &FP["SHA256:".len()..])
            .expect("bare fingerprint accepted");
        assert!(ssh.known_hosts_path("node-a").expect("path").exists());
    }

    #[test]
    fn pin_writes_known_hosts_line_and_refuses_bad_components() {
        let base = tmp_base();
        let ssh = HubSsh::open(base.path());
        let path = ssh
            .pin_host_key("node-a", "10.0.0.5", PUB_LINE, FP)
            .expect("pin");
        let content = fs::read_to_string(&path).expect("read");
        assert_eq!(content, format!("10.0.0.5 ssh-ed25519 {PUB_BLOB}\n"));
        for bad in [
            "10.0.0.5; rm -rf /",
            "10.0.0.6\n10.0.0.7 ssh-rsa AAAA",
            "a|b",
            "host/name",
            "",
        ] {
            assert!(
                ssh.pin_host_key("node-b", bad, PUB_LINE, FP).is_err(),
                "addr {bad:?} accepted"
            );
        }
        assert!(
            ssh.pin_host_key("../escape", "10.0.0.5", PUB_LINE, FP)
                .is_err()
        );
        assert!(
            ssh.pin_host_key("node-c", "10.0.0.5", PUB_LINE, "garbage")
                .is_err()
        );
    }

    #[test]
    fn ssh_args_carry_the_full_posture() {
        let tgt = target("node-a", "10.0.0.5", "hlm");
        let args = ssh_args(
            &tgt,
            Path::new("/secrets/hub/nodes/node-a.key"),
            Path::new("/cfg/ssh/known_hosts/node-a"),
            Some("id -u"),
        );
        let joined: Vec<String> = args
            .iter()
            .map(|a| a.to_string_lossy().into_owned())
            .collect();
        let has = |flag: &str| joined.iter().any(|a| a == flag);
        assert!(has("-F"), "no user ssh config: {:?}", joined);
        assert!(has("BatchMode=yes"));
        assert!(has("StrictHostKeyChecking=yes"));
        assert!(has(&format!(
            "UserKnownHostsFile=/cfg/ssh/known_hosts/node-a"
        )));
        assert!(has(&format!("GlobalKnownHostsFile={}", null_device())));
        assert!(has("IdentitiesOnly=yes"));
        assert!(has("ForwardAgent=no"));
        assert!(has("ClearAllForwardings=yes"));
        assert!(has("ConnectTimeout=10"));
        assert!(has("-T"));
        for keyword in [
            "BatchMode=yes",
            "StrictHostKeyChecking=yes",
            "IdentitiesOnly=yes",
            "ForwardAgent=no",
            "ClearAllForwardings=yes",
            "ConnectTimeout=10",
        ] {
            let i = joined.iter().position(|a| a == keyword).expect(keyword);
            assert_eq!(joined[i - 1], "-o", "{keyword} missing its -o");
        }
        for prefix in ["UserKnownHostsFile=", "GlobalKnownHostsFile="] {
            let i = joined
                .iter()
                .position(|a| a.starts_with(prefix))
                .expect(prefix);
            assert_eq!(joined[i - 1], "-o", "{prefix} missing its -o");
        }
        let i = joined.iter().position(|a| a == "-i").expect("-i present");
        assert_eq!(joined[i + 1], "/secrets/hub/nodes/node-a.key");
        assert_eq!(joined[joined.len() - 2], "hlm@10.0.0.5");
        assert_eq!(joined[joined.len() - 1], "id -u");
        assert!(!joined.iter().any(|a| a.contains("BEGIN")));
    }

    #[test]
    fn generate_keypair_roundtrips_and_crosschecks_keygen() {
        let pair = generate_keypair("node-a").expect("keygen");
        assert!(pair.public.starts_with("ssh-ed25519 "));
        assert!(pair.public.ends_with("hlm-hub@node-a"));
        assert!(
            pair.private
                .expose()
                .starts_with("-----BEGIN OPENSSH PRIVATE KEY-----")
        );
        assert_eq!(fingerprint_of(&pair.public).expect("fp"), pair.fingerprint);
        let dir = tempfile::tempdir().expect("tmp");
        let pub_path = dir.path().join("g.pub");
        fs::write(&pub_path, format!("{}\n", pair.public)).expect("write");
        let out = Command::new("ssh-keygen")
            .args(["-lf", pub_path.to_str().expect("utf8")])
            .output()
            .expect("ssh-keygen");
        assert!(
            String::from_utf8_lossy(&out.stdout).contains(&pair.fingerprint),
            "ssh-keygen disagrees on the generated key"
        );
    }

    #[test]
    fn run_as_refuses_missing_identity_before_spawning() {
        let base = tmp_base();
        let ssh = HubSsh::open(base.path());
        ssh.pin_host_key("node-a", "10.0.0.5", PUB_LINE, FP)
            .expect("pin");
        let err = ssh
            .run_as(
                &target("node-a", "10.0.0.5", "hlm"),
                Path::new("/nonexistent/key"),
                "id -u",
                b"",
            )
            .expect_err("missing identity refuses");
        assert!(matches!(err, SshError::Refused { .. }));
    }

    #[test]
    fn run_refuses_unprovisioned_node() {
        let base = tmp_base();
        let ssh = HubSsh::open(base.path());
        let err = ssh
            .run(&target("node-a", "10.0.0.5", "hlm"), "id -u", b"")
            .expect_err("unprovisioned refuses");
        assert!(matches!(err, SshError::NotProvisioned { .. }));
    }

    #[test]
    fn run_to_a_dead_endpoint_exits_loudly() {
        let base = tmp_base();
        let ssh = HubSsh::open(base.path());
        ssh.pin_host_key("node-a", "127.0.0.1", PUB_LINE, FP)
            .expect("pin");
        let pair = generate_keypair("node-a").expect("keygen");
        let key_path = base.path().join("one-time-key");
        fs::write(&key_path, pair.private.expose()).expect("key");
        let err = ssh
            .run_as(
                &target("node-a", "127.0.0.1", "hlm"),
                &key_path,
                "id -u",
                b"",
            )
            .expect_err("ssh fails");
        assert!(matches!(err, SshError::Exit { code: c, .. } if c != 0));
    }

    #[test]
    fn ensure_non_root_guards_the_verify_step() {
        assert!(matches!(
            ensure_non_root("0\n", "node-a").expect_err("root refuses"),
            SshError::RootUser { .. }
        ));
        assert!(ensure_non_root("1000\n", "node-a").is_ok());
        assert!(matches!(
            ensure_non_root("not-a-uid", "node-a").expect_err("garbage refuses"),
            SshError::Refused { .. }
        ));
    }

    #[test]
    fn provision_mints_stores_pins_and_reports_the_line() {
        let base = tmp_base();
        let ssh = HubSsh::open(base.path());
        let req = ProvisionRequest {
            node: "node-a".into(),
            addr: "10.0.0.5".into(),
            ssh_user: "hlm".into(),
            one_time: None,
            host_key: PUB_LINE.into(),
            fingerprint: FP.into(),
        };
        let report = ssh.provision(&req).expect("provision");
        assert_eq!(
            report.authorized_keys_line,
            format!("restrict {}", report.public_key)
        );
        assert!(report.public_key.starts_with("ssh-ed25519 "));
        assert!(!report.injected);
        assert!(report.known_hosts.exists());
        let stored = HubSecrets::open(base.path())
            .node_key("node-a")
            .expect("read")
            .expect("present");
        assert!(
            stored
                .expose()
                .starts_with("-----BEGIN OPENSSH PRIVATE KEY-----")
        );
        let report2 = ssh.provision(&req).expect("re-provision");
        assert_ne!(report2.public_key, report.public_key);
        assert!(
            HubSecrets::open(base.path())
                .node_key("node-a")
                .expect("read2")
                .is_some()
        );
    }

    #[test]
    fn provision_refuses_mismatch_before_storing_any_key() {
        let base = tmp_base();
        let ssh = HubSsh::open(base.path());
        let req = ProvisionRequest {
            node: "node-b".into(),
            addr: "10.0.0.5".into(),
            ssh_user: "hlm".into(),
            one_time: None,
            host_key: PUB_LINE.into(),
            fingerprint: WRONG_FP.into(),
        };
        assert!(matches!(
            ssh.provision(&req).expect_err("mismatch refuses"),
            SshError::FingerprintMismatch { .. }
        ));
        assert!(
            HubSecrets::open(base.path())
                .node_key("node-b")
                .expect("read")
                .is_none()
        );
        assert!(!ssh.known_hosts_path("node-b").expect("path").exists());
    }

    #[test]
    fn provision_one_time_user_must_be_the_dedicated_user() {
        let base = tmp_base();
        let ssh = HubSsh::open(base.path());
        let req = ProvisionRequest {
            node: "node-c".into(),
            addr: "10.0.0.5".into(),
            ssh_user: "hlm".into(),
            one_time: Some(OneTimeAccess {
                user: "root".into(),
                identity: Path::new("/nonexistent/ot-key").to_path_buf(),
            }),
            host_key: PUB_LINE.into(),
            fingerprint: FP.into(),
        };
        assert!(matches!(
            ssh.provision(&req).expect_err("other user refuses"),
            SshError::Refused { .. }
        ));
        assert!(
            HubSecrets::open(base.path())
                .node_key("node-c")
                .expect("read")
                .is_none()
        );
        assert!(!ssh.known_hosts_path("node-c").expect("path").exists());
    }

    #[test]
    fn provision_with_one_time_access_reaches_ssh() {
        let base = tmp_base();
        let ssh = HubSsh::open(base.path());
        let pair = generate_keypair("node-d").expect("keygen");
        let key_path = base.path().join("ot.key");
        fs::write(&key_path, pair.private.expose()).expect("key");
        let req = ProvisionRequest {
            node: "node-d".into(),
            addr: "127.0.0.1".into(),
            ssh_user: "hlm".into(),
            one_time: Some(OneTimeAccess {
                user: "hlm".into(),
                identity: key_path,
            }),
            host_key: PUB_LINE.into(),
            fingerprint: FP.into(),
        };
        assert!(matches!(
            ssh.provision(&req).expect_err("dead endpoint fails"),
            SshError::Exit { .. }
        ));
    }

    #[test]
    fn inject_command_is_a_fixed_template() {
        assert!(!INJECT_COMMAND.contains(['{', '}', '$', '`', '\\', '\'', '"']));
        assert!(INJECT_COMMAND.contains("authorized_keys"));
    }
}
