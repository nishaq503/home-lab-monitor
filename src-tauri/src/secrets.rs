//! Per-machine 0600 secret stores (ADR-0007, ticket #63).
//!
//! Every machine in the fleet stores only the secrets it needs, in
//! uniform `0600` files under `<config dir>/secrets/<role>`:
//!
//! | role | dir | contents |
//! |------|-----|----------|
//! | Hub | `hub/` | one ed25519 private key per **Node** (`nodes/<node>.key`) + the GitHub PAT (`github_pat`) + the pairing registry (`pairing.json`, #91) + the dashboard Basic credential (`basic_auth`, #92) |
//! | Node | `node/` | its **Storage box** key's private half (`box_key`), HF_TOKEN (`hf_token`), per-**Engine** read tokens (`engines/<engine>.token`) |
//! | Box | `box/` | public halves only (`authorized/<name>.pub`) |
//!
//! Full-disk encryption is the at-rest baseline; the `keyring` crate is a
//! later laptop-only upgrade (ADR-0007). On non-Unix platforms file mode
//! is inherited — the store leans on FDE plus home-dir permissions there.
//!
//! # Leak prevention (ticket #63 acceptance criterion 2)
//!
//! Sensitive values ride in [`Secret`]: it implements no `Display` and its
//! `Debug` is redacted, so `format!`, `tracing`, or `{:?}` of anything
//! holding one can never carry the value. [`Secret::expose`] is the only
//! path to plaintext — the single grep-able conversion for auditors. This
//! module never spawns processes, never writes `config.toml`, and never
//! touches the tick database, so HF_TOKEN cannot reach argv, audit rows,
//! or the config-history repo through this API. Consumers hand the value
//! to child processes via env/stdin only (Dispatcher download, #81;
//! ADR-0007: never crosses SSH, never argv, never audit, never the
//! config-history repo).
//!
//! # Revocation and rotation (ADR-0007 playbook)
//!
//! - Hub loss → [`HubSecrets::revoke_node_key`] for every Node (the
//!   checklist is [`HubSecrets::list_nodes`]) + [`HubSecrets::revoke_github_pat`].
//!   The remote half is manual: delete each Node's `authorized_keys` line
//!   for the deleted key, and revoke the PAT on github.com.
//! - Node loss → [`NodeSecrets::revoke_box_key`]. The remote half is
//!   manual: delete the box-key line on the box.
//! - Rotation = manual regenerate + swap: every `put_*` overwrites, so
//!   rotating is "generate a fresh value (ssh-keygen / provider console),
//!   call `put_*` again".

use std::fs;
use std::path::{Path, PathBuf};

use crate::collector::ENGINES;
use crate::config;

/// Store failure: filesystem, missing config dir, or a refused name/value.
/// Messages carry paths and names only — never secret values.
#[derive(Debug, thiserror::Error)]
pub enum SecretError {
    /// Filesystem failure at a store path.
    #[error("secrets io at {path}: {source}")]
    Io {
        /// Path the OS failed on.
        path: PathBuf,
        /// Underlying OS error.
        source: std::io::Error,
    },
    /// The platform provides no config dir, so the store has no location.
    #[error("no platform config dir: secrets store unavailable")]
    NoConfigDir,
    /// A stored file exists but does not parse as its store's format.
    #[error("corrupt secrets file {path}: {reason}")]
    Corrupt {
        /// Path the file lives at.
        path: PathBuf,
        /// Why the file was refused.
        reason: String,
    },
    /// A name is not a safe single path component under the store, or is
    /// not a known Engine id.
    #[error("invalid {what} {name:?}: {reason}")]
    Name {
        /// What the name identifies (e.g. `node name`).
        what: &'static str,
        /// The refused name.
        name: String,
        /// Why it was refused.
        reason: &'static str,
    },
    /// A value was empty — nothing to store.
    #[error("refusing empty {what}")]
    Empty {
        /// What was empty (e.g. `hf_token`).
        what: &'static str,
    },
}

/// An opaque secret value: no `Display`, redacted `Debug`.
///
/// The value cannot ride into logs, error strings, or `format!` output by
/// accident; [`Secret::expose`] is the only path to plaintext.
#[derive(Clone, PartialEq, Eq)]
pub struct Secret(String);

impl Secret {
    /// Wrap a plaintext value for storage or hand-off.
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    /// The plaintext value — the store API's single leak point.
    ///
    /// Never put the result in argv, log lines, audit rows, or the
    /// config-history repo (ADR-0007); hand it to a child process via
    /// env/stdin only (Dispatcher download, #81).
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Debug for Secret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Secret(<redacted>)")
    }
}

/// The fixed HTTP Basic username (#92): the password is the secret;
/// the username is an identifier the browser prompt shows.
const BASIC_AUTH_USER: &str = "admin";

/// The dashboard HTTP Basic credential (#92, spec #57 §Hub UI): the
/// username/password pair every non-loopback bind demands. Both halves
/// ride [`Secret`], so the value can never reach a log line; the file
/// itself is 0600 (ADR-0007).
#[derive(Debug, Clone)]
pub struct BasicCredential {
    user: Secret,
    pass: Secret,
}

impl BasicCredential {
    /// A credential from plaintext halves (generation; tests).
    pub fn new(user: impl Into<String>, pass: impl Into<String>) -> Self {
        Self {
            user: Secret::new(user),
            pass: Secret::new(pass),
        }
    }

    /// The username half.
    pub fn user(&self) -> &Secret {
        &self.user
    }

    /// The password half.
    pub fn pass(&self) -> &Secret {
        &self.pass
    }
}

/// The credential file's shape: plaintext halves (the file is 0600,
/// ADR-0007 — same posture as the pairing registry).
#[derive(serde::Serialize, serde::Deserialize)]
struct BasicAuthFile {
    user: String,
    pass: String,
}

/// Secrets root under the platform config dir ([`config::secrets_dir`]).
fn secrets_base() -> Result<PathBuf, SecretError> {
    config::secrets_dir().ok_or(SecretError::NoConfigDir)
}

/// Write `value` (trimmed) to `path` as a 0600 file, creating parent dirs
/// 0700. `what` names the value in the empty-value error.
pub(crate) fn write_file(path: &Path, what: &'static str, value: &str) -> Result<(), SecretError> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Err(SecretError::Empty { what });
    }
    let io = |source: std::io::Error| SecretError::Io {
        path: path.to_path_buf(),
        source,
    };
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(io)?;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
        if let Some(parent) = path.parent() {
            fs::set_permissions(parent, fs::Permissions::from_mode(0o700)).map_err(io)?;
        }
        let mut file = fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(path)
            .map_err(io)?;
        std::io::Write::write_all(&mut file, trimmed.as_bytes()).map_err(io)?;
        // Fix a pre-existing file's mode too — the store always owns 0600.
        fs::set_permissions(path, fs::Permissions::from_mode(0o600)).map_err(io)?;
    }
    #[cfg(not(unix))]
    fs::write(path, trimmed).map_err(io)?;
    tracing::debug!(path = %path.display(), "secrets: wrote");
    Ok(())
}

/// Read `path`; `None` when absent, trailing whitespace trimmed.
pub(crate) fn read_file(path: &Path) -> Result<Option<String>, SecretError> {
    match fs::read_to_string(path) {
        Ok(value) => Ok(Some(value.trim().to_owned())),
        Err(source) if source.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(source) => Err(SecretError::Io {
            path: path.to_path_buf(),
            source,
        }),
    }
}

/// Delete `path`; `Ok(false)` when it was already absent.
fn delete_file(path: &Path) -> Result<bool, SecretError> {
    match fs::remove_file(path) {
        Ok(()) => {
            tracing::debug!(path = %path.display(), "secrets: removed");
            Ok(true)
        }
        Err(source) if source.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(source) => Err(SecretError::Io {
            path: path.to_path_buf(),
            source,
        }),
    }
}

/// Sorted file names under `dir` carrying `.<suffix>`, absent dir = empty.
fn list_files(dir: &Path, suffix: &str) -> Result<Vec<String>, SecretError> {
    if !dir.is_dir() {
        return Ok(Vec::new());
    }
    let dot_suffix = format!(".{suffix}");
    let mut names: Vec<String> = fs::read_dir(dir)
        .map_err(|source| SecretError::Io {
            path: dir.to_path_buf(),
            source,
        })?
        .filter_map(Result::ok)
        .filter(|entry| entry.file_type().is_ok_and(|kind| kind.is_file()))
        .filter_map(|entry| entry.file_name().into_string().ok())
        .filter_map(|name| name.strip_suffix(&dot_suffix).map(str::to_owned))
        .collect();
    names.sort();
    Ok(names)
}

/// Refuse names that are not a safe single path component under the store.
pub(crate) fn validate_name(name: &str, what: &'static str) -> Result<(), SecretError> {
    let reason = if name.is_empty() {
        Some("empty")
    } else if name == "." || name == ".." {
        Some("not a path component")
    } else if name.contains(['/', '\\', '\0']) {
        Some("must not contain path separators")
    } else if name.chars().any(char::is_control) {
        Some("must not contain control characters")
    } else {
        None
    };
    match reason {
        Some(reason) => Err(SecretError::Name {
            what,
            name: name.to_owned(),
            reason,
        }),
        None => Ok(()),
    }
}

/// Hub-side store: one ed25519 private key per **Node** plus the GitHub
/// PAT — fine-grained, `contents:write` on the config repo only, used via
/// the Contents API over ureq, never over SSH (ADR-0007). Hub loss is a
/// full revocation event: see [`HubSecrets::revoke_node_key`].
#[derive(Debug, Clone)]
pub struct HubSecrets {
    dir: PathBuf,
}

impl HubSecrets {
    /// Store rooted at `base` (the secrets dir; the `hub/` subdir is
    /// appended). Created lazily on first write.
    pub fn open(base: &Path) -> Self {
        Self {
            dir: base.join("hub"),
        }
    }

    /// Store under the platform config dir ([`config::secrets_dir`]).
    ///
    /// # Errors
    /// [`SecretError::NoConfigDir`] when the platform provides none.
    pub fn open_default() -> Result<Self, SecretError> {
        Ok(Self::open(&secrets_base()?))
    }

    /// Path of the stored private key file for `node` — the ssh `-i`
    /// identity ([`crate::ssh`]). The file itself is 0600; only the path
    /// leaves the store.
    ///
    /// # Errors
    /// Invalid node name.
    pub fn node_key_path(&self, node: &str) -> Result<PathBuf, SecretError> {
        validate_name(node, "node name")?;
        Ok(self.dir.join("nodes").join(format!("{node}.key")))
    }

    fn pat_path(&self) -> PathBuf {
        self.dir.join("github_pat")
    }

    /// Store the ed25519 private key (OpenSSH format) for `node`. Overwrites
    /// — key rotation is manual regenerate + put again (ADR-0007).
    ///
    /// # Errors
    /// Invalid node name, empty key, or filesystem failure.
    pub fn put_node_key(&self, node: &str, key: &Secret) -> Result<(), SecretError> {
        let path = self.node_key_path(node)?;
        write_file(&path, "node key", key.expose())
    }

    /// The stored private key for `node`, `None` when absent.
    ///
    /// # Errors
    /// Invalid node name or filesystem failure.
    pub fn node_key(&self, node: &str) -> Result<Option<Secret>, SecretError> {
        Ok(read_file(&self.node_key_path(node)?)?.map(Secret::new))
    }

    /// Node names with a stored private key, sorted — the revocation
    /// checklist: when the Hub is lost, each name's `authorized_keys` line
    /// on that Node must be deleted (ADR-0007).
    ///
    /// # Errors
    /// Filesystem failure.
    pub fn list_nodes(&self) -> Result<Vec<String>, SecretError> {
        list_files(&self.dir.join("nodes"), "key")
    }

    /// Revoke the stored key for `node`: delete it. The remote half of the
    /// ADR-0007 playbook is manual — delete the Node's `authorized_keys`
    /// line for this key.
    ///
    /// # Errors
    /// Invalid node name or filesystem failure.
    pub fn revoke_node_key(&self, node: &str) -> Result<bool, SecretError> {
        delete_file(&self.node_key_path(node)?)
    }

    /// Store the GitHub PAT.
    ///
    /// # Errors
    /// Empty PAT or filesystem failure.
    pub fn put_github_pat(&self, pat: &Secret) -> Result<(), SecretError> {
        write_file(&self.pat_path(), "github_pat", pat.expose())
    }

    /// The stored GitHub PAT, `None` when absent.
    ///
    /// # Errors
    /// Filesystem failure.
    pub fn github_pat(&self) -> Result<Option<Secret>, SecretError> {
        Ok(read_file(&self.pat_path())?.map(Secret::new))
    }

    /// Revoke the stored PAT: delete it. The remote half is manual — revoke
    /// the token on github.com (ADR-0007).
    ///
    /// # Errors
    /// Filesystem failure.
    pub fn revoke_github_pat(&self) -> Result<bool, SecretError> {
        delete_file(&self.pat_path())
    }

    /// Path of the dashboard Basic credential file (#92) — logged, never
    /// its contents.
    pub fn basic_auth_path(&self) -> PathBuf {
        self.dir.join("basic_auth")
    }

    /// The stored dashboard Basic credential, `None` when absent.
    ///
    /// # Errors
    /// Corrupt file or filesystem failure.
    pub fn basic_auth(&self) -> Result<Option<BasicCredential>, SecretError> {
        let path = self.basic_auth_path();
        let Some(text) = read_file(&path)? else {
            return Ok(None);
        };
        let file: BasicAuthFile =
            serde_json::from_str(&text).map_err(|e| SecretError::Corrupt {
                path,
                reason: e.to_string(),
            })?;
        Ok(Some(BasicCredential::new(file.user, file.pass)))
    }

    /// Store the dashboard Basic credential (overwrite — rotation is
    /// manual regenerate + put again, ADR-0007).
    ///
    /// # Errors
    /// Empty halves or filesystem failure.
    pub fn put_basic_auth(&self, cred: &BasicCredential) -> Result<(), SecretError> {
        let file = BasicAuthFile {
            user: cred.user().expose().to_owned(),
            pass: cred.pass().expose().to_owned(),
        };
        let text = serde_json::to_string(&file).map_err(|e| SecretError::Corrupt {
            path: self.basic_auth_path(),
            reason: e.to_string(),
        })?;
        write_file(&self.basic_auth_path(), "basic auth credential", &text)
    }

    /// The dashboard Basic credential: the stored pair, or a freshly
    /// generated one written to the store on first exposed bind (#92).
    /// The generated password draws the pairing mint's entropy
    /// ([`crate::hub::random_token`]).
    ///
    /// # Errors
    /// Corrupt stored file or filesystem failure.
    pub fn basic_auth_or_generate(&self) -> Result<BasicCredential, SecretError> {
        if let Some(cred) = self.basic_auth()? {
            return Ok(cred);
        }
        let cred = BasicCredential::new(BASIC_AUTH_USER, crate::hub::random_token());
        self.put_basic_auth(&cred)?;
        Ok(cred)
    }
}

/// Node-side store: its **Storage box** key's private half, HF_TOKEN, and
/// per-**Engine** read tokens (loopback engine credentials — never held by
/// the Hub; ADR-0007). Node loss is a revocation event: see
/// [`NodeSecrets::revoke_box_key`].
#[derive(Debug, Clone)]
pub struct NodeSecrets {
    dir: PathBuf,
}

impl NodeSecrets {
    /// Store rooted at `base` (the secrets dir; the `node/` subdir is
    /// appended). Created lazily on first write.
    pub fn open(base: &Path) -> Self {
        Self {
            dir: base.join("node"),
        }
    }

    /// Store under the platform config dir ([`config::secrets_dir`]).
    ///
    /// # Errors
    /// [`SecretError::NoConfigDir`] when the platform provides none.
    pub fn open_default() -> Result<Self, SecretError> {
        Ok(Self::open(&secrets_base()?))
    }

    fn engine_token_path(&self, engine: &str) -> Result<PathBuf, SecretError> {
        validate_name(engine, "engine id")?;
        if !ENGINES.contains(&engine) {
            return Err(SecretError::Name {
                what: "engine id",
                name: engine.to_owned(),
                reason: "unknown engine id",
            });
        }
        Ok(self.dir.join("engines").join(format!("{engine}.token")))
    }

    /// Store the box key's private half (OpenSSH format). Overwrites —
    /// rotation is manual regenerate + put again (ADR-0007).
    ///
    /// # Errors
    /// Empty key or filesystem failure.
    pub fn put_box_key(&self, key: &Secret) -> Result<(), SecretError> {
        write_file(&self.dir.join("box_key"), "box key", key.expose())
    }

    /// The stored box-key private half, `None` when absent.
    ///
    /// # Errors
    /// Filesystem failure.
    pub fn box_key(&self) -> Result<Option<Secret>, SecretError> {
        Ok(read_file(&self.dir.join("box_key"))?.map(Secret::new))
    }

    /// Path of the stored box-key private half — the ssh `-i` identity
    /// the archive/pull-back transfer rides (#102). The file itself is
    /// 0600 inside the node secrets store; handing the path to ssh keeps
    /// the key material out of memory and out of argv (ADR-0007).
    ///
    /// # Errors
    /// Filesystem failure.
    pub fn box_key_path(&self) -> Result<PathBuf, SecretError> {
        Ok(self.dir.join("box_key"))
    }

    /// Revoke the stored box-key private half: delete it. The remote half
    /// of the ADR-0007 playbook (Node loss) is manual — delete the
    /// box-key line on the box.
    ///
    /// # Errors
    /// Filesystem failure.
    pub fn revoke_box_key(&self) -> Result<bool, SecretError> {
        delete_file(&self.dir.join("box_key"))
    }

    /// Store HF_TOKEN. Node-local forever: the Dispatcher (#81) reads it at
    /// download time and hands it to the child process via env/stdin only
    /// (ADR-0007: never crosses SSH, never argv, never audit, never the
    /// config-history repo). Rotation = paste the new token again.
    ///
    /// # Errors
    /// Empty token or filesystem failure.
    pub fn put_hf_token(&self, token: &Secret) -> Result<(), SecretError> {
        write_file(&self.dir.join("hf_token"), "hf_token", token.expose())
    }

    /// The stored HF_TOKEN, `None` when absent.
    ///
    /// # Errors
    /// Filesystem failure.
    pub fn hf_token(&self) -> Result<Option<Secret>, SecretError> {
        Ok(read_file(&self.dir.join("hf_token"))?.map(Secret::new))
    }

    /// Store a per-Engine read token (Bearer credential for `--api-key`
    /// engines; uniform across engines, ADR-0007). `engine` must be a
    /// [`crate::collector::ENGINES`] id.
    ///
    /// # Errors
    /// Unknown engine id, empty token, or filesystem failure.
    pub fn put_engine_token(&self, engine: &str, token: &Secret) -> Result<(), SecretError> {
        let path = self.engine_token_path(engine)?;
        write_file(&path, "engine token", token.expose())
    }

    /// The stored read token for `engine`, `None` when absent.
    ///
    /// # Errors
    /// Unknown engine id or filesystem failure.
    pub fn engine_token(&self, engine: &str) -> Result<Option<Secret>, SecretError> {
        Ok(read_file(&self.engine_token_path(engine)?)?.map(Secret::new))
    }

    /// Store the fleet's shared Slack bot token (ADR-0009): one token
    /// across all Nodes, provisioned manually per Node into this 0600
    /// store — never argv, logs, config.toml, or Hub distribution.
    /// Rotation = regenerate the app token, put again (revoke playbook).
    ///
    /// # Errors
    /// Empty token or filesystem failure.
    pub fn put_slack_token(&self, token: &Secret) -> Result<(), SecretError> {
        write_file(&self.dir.join("slack_token"), "slack token", token.expose())
    }

    /// The stored Slack bot token, `None` when absent — the Bridge then
    /// rides [`crate::bridge::LogSink`] and chat stays dark (#73).
    ///
    /// # Errors
    /// Filesystem failure.
    pub fn slack_token(&self) -> Result<Option<Secret>, SecretError> {
        Ok(read_file(&self.dir.join("slack_token"))?.map(Secret::new))
    }

    /// Revoke the stored Slack bot token: delete it. The fleet-wide
    /// playbook (ADR-0009): regenerate the app token, then re-provision
    /// every Node's store.
    ///
    /// # Errors
    /// Filesystem failure.
    pub fn revoke_slack_token(&self) -> Result<bool, SecretError> {
        delete_file(&self.dir.join("slack_token"))
    }
}

/// Box-side store: public halves only (ADR-0007) — no private material
/// ever lands here.
#[derive(Debug, Clone)]
pub struct BoxSecrets {
    dir: PathBuf,
}

impl BoxSecrets {
    /// Store rooted at `base` (the secrets dir; the `box/` subdir is
    /// appended). Created lazily on first write.
    pub fn open(base: &Path) -> Self {
        Self {
            dir: base.join("box"),
        }
    }

    /// Store under the platform config dir ([`config::secrets_dir`]).
    ///
    /// # Errors
    /// [`SecretError::NoConfigDir`] when the platform provides none.
    pub fn open_default() -> Result<Self, SecretError> {
        Ok(Self::open(&secrets_base()?))
    }

    fn authorized_path(&self, name: &str) -> Result<PathBuf, SecretError> {
        validate_name(name, "name")?;
        Ok(self.dir.join("authorized").join(format!("{name}.pub")))
    }

    /// Store a peer's public half (OpenSSH format) under `name`.
    ///
    /// # Errors
    /// Invalid name, empty key, or filesystem failure.
    pub fn put_authorized(&self, name: &str, public_key: &str) -> Result<(), SecretError> {
        let path = self.authorized_path(name)?;
        write_file(&path, "public key", public_key)
    }

    /// The stored public half for `name`, `None` when absent.
    ///
    /// # Errors
    /// Invalid name or filesystem failure.
    pub fn authorized(&self, name: &str) -> Result<Option<String>, SecretError> {
        read_file(&self.authorized_path(name)?)
    }

    /// Names with a stored public half, sorted.
    ///
    /// # Errors
    /// Filesystem failure.
    pub fn list_authorized(&self) -> Result<Vec<String>, SecretError> {
        list_files(&self.dir.join("authorized"), "pub")
    }

    /// Remove a peer's public half — its `authorized_keys` line on the box
    /// goes with it (rotation/revocation, ADR-0007).
    ///
    /// # Errors
    /// Invalid name or filesystem failure.
    pub fn remove_authorized(&self, name: &str) -> Result<bool, SecretError> {
        delete_file(&self.authorized_path(name)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ffi::OsStr;
    use std::sync::{Arc, Mutex};

    const HF: &str = "hf_TOKENVALUE-do-not-leak";
    const PAT: &str = "github_PATVALUE-do-not-leak";
    const KEY: &str =
        "-----BEGIN OPENSSH PRIVATE KEY-----\nblsk\n-----END OPENSSH PRIVATE KEY-----\n";
    const PUB: &str = "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAI node@hub";
    const ENG: &str = "engtok-unique-value";
    const SLACK: &str = "xoxb-SLACKVALUE-do-not-leak";

    fn tmp() -> tempfile::TempDir {
        tempfile::tempdir().expect("tmp")
    }

    #[cfg(unix)]
    fn mode(path: &Path) -> u32 {
        use std::os::unix::fs::PermissionsExt;
        fs::metadata(path).expect("metadata").permissions().mode() & 0o777
    }

    #[test]
    fn node_store_roundtrip_with_0600_files() {
        let dir = tmp();
        let store = NodeSecrets::open(dir.path());
        store.put_hf_token(&Secret::new(HF)).expect("put hf");
        store.put_box_key(&Secret::new(KEY)).expect("put box key");
        store
            .put_engine_token("sglang", &Secret::new(ENG))
            .expect("put engine token");

        assert_eq!(
            store
                .hf_token()
                .expect("read hf")
                .expect("present")
                .expose(),
            HF
        );
        assert_eq!(
            store
                .box_key()
                .expect("read box key")
                .expect("present")
                .expose(),
            KEY.trim()
        );
        assert_eq!(
            store
                .engine_token("sglang")
                .expect("read")
                .expect("present")
                .expose(),
            ENG
        );

        #[cfg(unix)]
        {
            assert_eq!(mode(&dir.path().join("node")), 0o700);
            assert_eq!(mode(&dir.path().join("node/hf_token")), 0o600);
            assert_eq!(mode(&dir.path().join("node/box_key")), 0o600);
            assert_eq!(mode(&dir.path().join("node/engines")), 0o700);
            assert_eq!(mode(&dir.path().join("node/engines/sglang.token")), 0o600);
        }
    }

    #[test]
    fn hub_basic_credential_generates_once_and_roundtrips_0600() {
        let dir = tmp();
        let store = HubSecrets::open(dir.path());
        assert!(store.basic_auth().expect("read absent").is_none());
        let cred = store.basic_auth_or_generate().expect("generate");
        assert_eq!(cred.user().expose(), "admin");
        assert!(!cred.pass().expose().is_empty());
        // Second call loads the stored pair — generation happens once.
        let again = store.basic_auth_or_generate().expect("reload");
        assert_eq!(again.user(), cred.user());
        assert_eq!(again.pass(), cred.pass());
        #[cfg(unix)]
        {
            assert_eq!(mode(&dir.path().join("hub")), 0o700);
            assert_eq!(mode(&dir.path().join("hub/basic_auth")), 0o600);
        }
    }

    #[test]
    fn absent_secrets_read_as_none() {
        let dir = tmp();
        let store = NodeSecrets::open(dir.path());
        assert!(store.hf_token().expect("read").is_none());
        assert!(store.box_key().expect("read").is_none());
        assert!(store.engine_token("vllm").expect("read").is_none());
    }

    #[test]
    fn slack_token_roundtrip_revoke_and_0600() {
        let dir = tmp();
        let store = NodeSecrets::open(dir.path());
        assert!(store.slack_token().expect("read").is_none());
        store
            .put_slack_token(&Secret::new(SLACK))
            .expect("put slack");
        assert_eq!(
            store
                .slack_token()
                .expect("read")
                .expect("present")
                .expose(),
            SLACK
        );
        #[cfg(unix)]
        assert_eq!(mode(&dir.path().join("node/slack_token")), 0o600);
        assert!(store.revoke_slack_token().expect("revoke"));
        assert!(store.slack_token().expect("read").is_none());
    }

    #[test]
    fn hub_store_roundtrip_and_hub_loss_revocation() {
        let dir = tmp();
        let store = HubSecrets::open(dir.path());
        store
            .put_node_key("node-1", &Secret::new(KEY))
            .expect("put key");
        store.put_github_pat(&Secret::new(PAT)).expect("put pat");
        assert_eq!(
            store
                .node_key("node-1")
                .expect("read")
                .expect("present")
                .expose(),
            KEY.trim()
        );
        assert_eq!(
            store.github_pat().expect("read").expect("present").expose(),
            PAT
        );

        #[cfg(unix)]
        assert_eq!(mode(&dir.path().join("hub/github_pat")), 0o600);
        store
            .put_node_key("node-2", &Secret::new(KEY))
            .expect("put key 2");
        assert_eq!(store.list_nodes().expect("list"), ["node-1", "node-2"]);

        // Hub-loss playbook (ADR-0007): local deletes; the remote half
        // (authorized_keys lines + PAT revocation on github.com) is manual.
        assert!(store.revoke_node_key("node-1").expect("revoke"));
        assert!(!store.revoke_node_key("node-1").expect("revoke twice"));
        assert_eq!(store.list_nodes().expect("list"), ["node-2"]);
        assert!(store.revoke_github_pat().expect("revoke pat"));
        assert!(store.github_pat().expect("read").is_none());
    }

    #[test]
    fn node_loss_revokes_box_key() {
        let dir = tmp();
        let store = NodeSecrets::open(dir.path());
        store.put_box_key(&Secret::new(KEY)).expect("put");
        assert!(store.revoke_box_key().expect("revoke"));
        assert!(store.box_key().expect("read").is_none());
    }

    #[test]
    fn rotation_is_regenerate_plus_put_overwrite() {
        let dir = tmp();
        let hub = HubSecrets::open(dir.path());
        hub.put_node_key("n", &Secret::new("key-v1")).expect("v1");
        hub.put_node_key("n", &Secret::new("key-v2"))
            .expect("v2 swap");
        assert_eq!(
            hub.node_key("n").expect("read").expect("present").expose(),
            "key-v2"
        );

        let node = NodeSecrets::open(dir.path());
        node.put_hf_token(&Secret::new("hf-old")).expect("old");
        node.put_hf_token(&Secret::new("hf-new")).expect("new");
        assert_eq!(
            node.hf_token().expect("read").expect("present").expose(),
            "hf-new"
        );
    }

    #[test]
    fn box_store_holds_public_halves_only() {
        let dir = tmp();
        let store = BoxSecrets::open(dir.path());
        store.put_authorized("node-1", PUB).expect("put");
        assert_eq!(
            store.authorized("node-1").expect("read").expect("present"),
            PUB
        );
        assert_eq!(store.list_authorized().expect("list"), ["node-1"]);
        assert!(store.remove_authorized("node-1").expect("remove"));
        assert!(store.authorized("node-1").expect("read").is_none());
    }

    #[test]
    fn unsafe_names_and_unknown_engines_are_refused() {
        let dir = tmp();
        let hub = HubSecrets::open(dir.path());
        assert!(matches!(
            hub.put_node_key("../escape", &Secret::new(KEY)),
            Err(SecretError::Name { .. })
        ));
        assert!(matches!(
            hub.put_node_key("", &Secret::new(KEY)),
            Err(SecretError::Name { .. })
        ));
        assert!(hub.list_nodes().expect("list").is_empty());

        let node = NodeSecrets::open(dir.path());
        assert!(matches!(
            node.put_engine_token("not-an-engine", &Secret::new(ENG)),
            Err(SecretError::Name { .. })
        ));
        // Dotted registry ids are legitimate file names.
        node.put_engine_token("llama.cpp", &Secret::new(ENG))
            .expect("dotted engine id");
    }

    #[test]
    fn empty_secret_values_are_refused() {
        let dir = tmp();
        let node = NodeSecrets::open(dir.path());
        assert!(matches!(
            node.put_hf_token(&Secret::new("   ")),
            Err(SecretError::Empty { .. })
        ));
    }

    #[test]
    fn secret_debug_is_redacted() {
        let token = Secret::new(HF);
        assert_eq!(format!("{token:?}"), "Secret(<redacted>)");
        assert!(!format!("{:?}", vec![token.clone()]).contains(HF));

        let dir = tmp();
        let store = NodeSecrets::open(dir.path());
        store.put_hf_token(&Secret::new(HF)).expect("put");
        assert!(!format!("{store:?}").contains(HF));
    }

    /// Log sink capturing everything the fmt subscriber emits.
    struct BufWriter(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for BufWriter {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().expect("log buf").extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for BufWriter {
        type Writer = BufWriter;
        fn make_writer(&'a self) -> Self::Writer {
            BufWriter(self.0.clone())
        }
    }

    #[test]
    fn secret_values_never_reach_log_output() {
        let dir = tmp();
        // tracing's callsite-interest and max-level caches are process-global
        // while dispatch is thread-local; under parallel test load an event
        // can be dropped before it reaches the subscriber. A fresh Dispatch
        // rebuilds those caches, so retry the capture window until output is
        // actually captured; the leak scan runs on every captured window.
        for _ in 0..3 {
            let buf = Arc::new(Mutex::new(Vec::<u8>::new()));
            let subscriber = tracing_subscriber::fmt()
                .with_max_level(tracing::Level::DEBUG)
                .with_writer(BufWriter(buf.clone()))
                .finish();
            tracing::subscriber::with_default(subscriber, || {
                let hub = HubSecrets::open(dir.path());
                hub.put_node_key("n1", &Secret::new(KEY)).expect("key");
                hub.put_github_pat(&Secret::new(PAT)).expect("pat");
                hub.revoke_github_pat().expect("revoke");
                let node = NodeSecrets::open(dir.path());
                node.put_hf_token(&Secret::new(HF)).expect("hf");
                node.put_engine_token("vllm", &Secret::new(ENG))
                    .expect("eng");
                node.hf_token().expect("read");
                node.revoke_box_key().expect("revoke");
            });
            let logged = String::from_utf8_lossy(&buf.lock().expect("buf")).into_owned();
            if logged.is_empty() {
                continue;
            }
            // The store must have logged *something* (paths only) for the
            // scan below to mean anything.
            assert!(logged.contains("secrets"), "unexpected capture: {logged}");
            for secret in [HF, PAT, KEY.trim(), ENG] {
                assert!(
                    !logged.contains(secret),
                    "log output carried a secret value: {logged}"
                );
            }
            return;
        }
        panic!("tracing captured nothing in 3 attempts");
    }

    #[test]
    fn error_messages_carry_paths_never_values() {
        let dir = tmp();
        let node = NodeSecrets::open(dir.path());
        node.put_hf_token(&Secret::new(HF)).expect("put");
        // Replace the token file with a directory: the read fails with an
        // io error naming the path.
        fs::remove_file(dir.path().join("node/hf_token")).expect("rm");
        fs::create_dir(dir.path().join("node/hf_token")).expect("mkdir");
        let err = node
            .hf_token()
            .expect_err("directory read must fail")
            .to_string();
        assert!(!err.contains(HF), "error carried the token: {err}");

        let hub = HubSecrets::open(dir.path());
        let err = hub
            .put_node_key("a/b", &Secret::new(HF))
            .expect_err("separator must be refused")
            .to_string();
        assert!(!err.contains(HF), "error carried the token: {err}");
    }

    #[test]
    fn token_rides_env_never_argv() {
        // Pins the ADR-0007 hand-off pattern for the Dispatcher (#81): the
        // token reaches a child process via env (or stdin) only. `Secret`
        // implements no Display/Into<OsString>, so argv construction cannot
        // pick the value up by accident — `expose()` is the one explicit
        // conversion, and this test keeps that contract honest.
        let token = Secret::new(HF);
        let mut cmd = std::process::Command::new("true");
        cmd.env("HF_TOKEN", token.expose());
        assert!(
            cmd.get_args()
                .all(|arg| !arg.to_string_lossy().contains(HF))
        );
        assert_eq!(
            cmd.get_envs()
                .find(|(key, _)| *key == "HF_TOKEN")
                .and_then(|(_, value)| value),
            Some(OsStr::new(HF))
        );
    }

    #[test]
    fn writes_stay_under_the_role_dir() {
        // HF_TOKEN's other guaranteed absences (ticket #63): not
        // config.toml (the config-history repo's source of truth), not the
        // tick database. Every byte the store writes lives under its role
        // dir, and the token value only inside its own 0600 file.
        let dir = tmp();
        let node = NodeSecrets::open(dir.path());
        node.put_hf_token(&Secret::new(HF)).expect("put");
        node.put_box_key(&Secret::new(KEY)).expect("key");
        node.put_engine_token("sglang", &Secret::new(ENG))
            .expect("eng");

        fn walk(dir: &Path, out: &mut Vec<PathBuf>) {
            for entry in fs::read_dir(dir).expect("read_dir") {
                let path = entry.expect("entry").path();
                if path.is_dir() {
                    walk(&path, out);
                } else {
                    out.push(path);
                }
            }
        }
        let mut written = Vec::new();
        walk(dir.path(), &mut written);
        assert!(!written.is_empty(), "store wrote nothing");
        for path in &written {
            assert!(
                path.starts_with(dir.path().join("node")),
                "store wrote outside its role dir: {}",
                path.display()
            );
            let content = fs::read_to_string(path).expect("read file");
            assert_eq!(
                content.contains(HF),
                path.file_name() == Some(OsStr::new("hf_token")),
                "token value escaped its file: {}",
                path.display()
            );
        }
    }

    #[test]
    fn open_default_lands_under_the_platform_secrets_dir() {
        if let Some(base) = config::secrets_dir() {
            let store = NodeSecrets::open_default().expect("open under config dir");
            assert_eq!(store.dir, base.join("node"));
        }
    }
}
