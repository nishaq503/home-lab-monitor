//! Runtime configuration: one loader shared by the desktop app and the
//! headless CLI (ADR-0003).
//!
//! `config.toml` in the per-platform config dir is the source of truth;
//! CLI flags override the file, the file overrides defaults. Every key
//! mirrors a CLI flag (kebab-case of the key, with the Python-era parity
//! names `tick_s` → `--tick` and `db_path` → `--db`):
//!
//! | key | flag | default |
//! |-----|------|---------|
//! | `basalt_url` | `--basalt-url` | `http://127.0.0.1:8080` |
//! | `node_name` | `--node-name` | machine hostname |
//! | `tick_s` | `--tick` | `1.0` |
//! | `db_path` | `--db` | per-platform data dir + `monitor.db` |
//! | `port` | `--port` | `8090` |
//! | `host` | `--host` | `127.0.0.1` |
//! | `cors_origin` | `--cors-origin` | unset (opt-in) |
//! | `http_timeout_s` | `--http-timeout` | `3.0` |
//! | `engine` | `--engine` | `basalt` |
//!
//! There is deliberately **no `autostart` key**: the OS autostart plugin's
//! state is the truth (ADR-0003). Bad values degrade — the key falls back
//! to its default and a warning is returned for the entry point to log —
//! instead of bricking startup. A non-loopback `host` is honored but raises
//! a persistent warning signal ([`Resolution::non_loopback_host`]) for the
//! tray tooltip and settings banner.

use std::net::{Ipv4Addr, Ipv6Addr};
use std::path::{Path, PathBuf};

use crate::collector::ENGINES;

/// Default Basalt base URL.
pub const DEFAULT_BASALT_URL: &str = "http://127.0.0.1:8080";
/// Default seconds between Basalt polls.
pub const DEFAULT_TICK_S: f64 = 1.0;
/// Floor for `tick_s`: polling faster than this is never useful.
pub const MIN_TICK_S: f64 = 0.2;
/// Default dashboard port.
pub const DEFAULT_PORT: u16 = 8090;
/// Default dashboard bind address: loopback only, there is no auth.
pub const DEFAULT_HOST: &str = "127.0.0.1";
/// Default per-request HTTP timeout toward Basalt, in seconds.
pub const DEFAULT_HTTP_TIMEOUT_S: f64 = 3.0;
/// Default (and only) engine id in v1.
pub const DEFAULT_ENGINE: &str = "basalt";

/// Resolved runtime configuration: every schema key with a valid value.
#[derive(Debug, Clone, PartialEq)]
pub struct Config {
    /// Basalt base URL, no trailing slash.
    pub basalt_url: String,
    /// Stable identifier of this Node; defaults to the machine hostname.
    pub node_name: String,
    /// Seconds between Basalt polls, clamped to ≥ [`MIN_TICK_S`].
    pub tick_s: f64,
    /// SQLite database path.
    pub db_path: PathBuf,
    /// Dashboard bind port.
    pub port: u16,
    /// Dashboard bind address.
    pub host: String,
    /// Opt-in CORS origin for the six-route API; `None` disables CORS.
    pub cors_origin: Option<String>,
    /// Per-request HTTP timeout toward Basalt, in seconds.
    pub http_timeout_s: f64,
    /// Engine id selecting the collector (v1: `basalt`).
    pub engine: String,
}

/// CLI flags overriding the config file; every field mirrors a [`Config`]
/// key (see the module table for flag names). Typed fields are parsed at
/// the CLI boundary, so only string flags can carry an invalid value.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Flags {
    /// `--basalt-url`
    pub basalt_url: Option<String>,
    /// `--node-name`
    pub node_name: Option<String>,
    /// `--tick`
    pub tick_s: Option<f64>,
    /// `--db`
    pub db_path: Option<String>,
    /// `--port`
    pub port: Option<u16>,
    /// `--host`
    pub host: Option<String>,
    /// `--cors-origin`
    pub cors_origin: Option<String>,
    /// `--http-timeout`
    pub http_timeout_s: Option<f64>,
    /// `--engine`
    pub engine: Option<String>,
}

/// Platform-dependent defaults the caller supplies: the data-dir DB path
/// and the hostname-derived node name. The other defaults are constants.
#[derive(Debug, Clone, PartialEq)]
pub struct Defaults {
    /// Default `db_path`: the per-platform data dir plus `monitor.db`.
    pub db_path: PathBuf,
    /// Default `node_name`: the machine hostname.
    pub node_name: String,
}

/// The resolved configuration plus what the entry point must act on:
/// [`Resolution::warnings`] are logged at startup, and
/// [`Resolution::non_loopback_host`] is the persistent warning signal for
/// the tray tooltip and settings banner.
#[derive(Debug, Clone, PartialEq)]
pub struct Resolution {
    /// The resolved configuration.
    pub config: Config,
    /// One human-readable line per degradation or exposure, for logging.
    pub warnings: Vec<String>,
    /// True when `host` is not loopback: the dashboard has no auth.
    pub non_loopback_host: bool,
}

/// Resolve the configuration: TOML contents (as read from the platform
/// config dir) over [`Flags`] over defaults, collecting a warning for
/// every value that degrades. Pure — no OS, GUI, or file access.
///
/// # Examples
///
/// ```
/// use home_lab_monitor::config::{resolve, Defaults, Flags};
/// let defaults = Defaults {
///     db_path: "/tmp/monitor.db".into(),
///     node_name: "node-1".into(),
/// };
/// let r = resolve(Some("tick_s = 0.05"), &Flags::default(), &defaults);
/// assert_eq!(r.config.tick_s, 0.2); // below the floor: clamped
/// assert!(!r.warnings.is_empty());
/// ```
pub fn resolve(toml: Option<&str>, flags: &Flags, defaults: &Defaults) -> Resolution {
    let mut warnings = Vec::new();
    let file = match toml {
        None => FileConfig::default(),
        Some(text) => match toml::from_str::<FileConfig>(text) {
            Ok(f) => f,
            Err(e) => {
                warnings.push(format!("config.toml ignored ({e}); using defaults"));
                FileConfig::default()
            }
        },
    };
    let engine = str_key(
        flags.engine.as_deref(),
        file.engine.as_deref(),
        DEFAULT_ENGINE,
        "engine",
        &mut warnings,
    );
    let engine = engine.to_lowercase();
    let engine = if ENGINES.contains(&engine.as_str()) {
        engine
    } else {
        warnings.push(format!(
            "engine: unknown \"{engine}\"; using default \"{DEFAULT_ENGINE}\""
        ));
        DEFAULT_ENGINE.to_owned()
    };
    let tick_s = float_key(
        flags.tick_s,
        file.tick_s,
        DEFAULT_TICK_S,
        "tick_s",
        |t| {
            if t.is_finite() {
                None
            } else {
                Some("not a finite number")
            }
        },
        &mut warnings,
    );
    let tick_s = if tick_s < MIN_TICK_S {
        warnings.push(format!(
            "tick_s: {tick_s} below minimum {MIN_TICK_S}; using {MIN_TICK_S}"
        ));
        MIN_TICK_S
    } else {
        tick_s
    };
    let host = str_key(
        flags.host.as_deref(),
        file.host.as_deref(),
        DEFAULT_HOST,
        "host",
        &mut warnings,
    );
    let non_loopback_host = !is_loopback(&host);
    if non_loopback_host {
        warnings.push(format!(
            "host {host} is not loopback; the dashboard has no auth"
        ));
    }
    Resolution {
        config: Config {
            basalt_url: str_key(
                flags.basalt_url.as_deref(),
                file.basalt_url.as_deref(),
                DEFAULT_BASALT_URL,
                "basalt_url",
                &mut warnings,
            )
            .trim_end_matches('/')
            .to_owned(),
            node_name: str_key(
                flags.node_name.as_deref(),
                file.node_name.as_deref(),
                &defaults.node_name,
                "node_name",
                &mut warnings,
            ),
            tick_s,
            db_path: path_key(
                flags.db_path.as_deref(),
                file.db_path.as_deref(),
                &defaults.db_path,
                "db_path",
                &mut warnings,
            ),
            port: flags.port.or(file.port).unwrap_or(DEFAULT_PORT),
            host,
            cors_origin: non_empty_opt(
                flags.cors_origin.as_deref().or(file.cors_origin.as_deref()),
                "cors_origin",
                "(unset)",
                &mut warnings,
            ),
            http_timeout_s: float_key(
                flags.http_timeout_s,
                file.http_timeout_s,
                DEFAULT_HTTP_TIMEOUT_S,
                "http_timeout_s",
                |t| {
                    if t.is_finite() && t > 0.0 {
                        None
                    } else {
                        Some("must be positive and finite")
                    }
                },
                &mut warnings,
            ),
            engine,
        },
        warnings,
        non_loopback_host,
    }
}

/// First non-empty string among the candidates; an empty or whitespace-only
/// value degrades to `None` with a warning. A `None` candidate is silent —
/// a missing key simply falls through to the default.
fn non_empty_opt(
    v: Option<&str>,
    key: &str,
    shown_default: &str,
    warnings: &mut Vec<String>,
) -> Option<String> {
    match v {
        None => None,
        Some(s) if s.trim().is_empty() => {
            warnings.push(format!("{key}: empty value; using default {shown_default}"));
            None
        }
        Some(s) => Some(s.to_owned()),
    }
}

/// String key with flag > file > default.
fn str_key(
    flag: Option<&str>,
    file: Option<&str>,
    default: &str,
    key: &str,
    warnings: &mut Vec<String>,
) -> String {
    match non_empty_opt(flag.or(file), key, default, warnings) {
        Some(v) => v,
        None => default.to_owned(),
    }
}

/// Path key with flag > file > default; a leading `~` expands under the
/// home directory, degrading with a warning when none is known.
fn path_key(
    flag: Option<&str>,
    file: Option<&str>,
    default: &Path,
    key: &str,
    warnings: &mut Vec<String>,
) -> PathBuf {
    let picked = non_empty_opt(flag.or(file), key, &default.to_string_lossy(), warnings);
    if let Some(v) = picked {
        if let Some(expanded) = expand_tilde(&v) {
            return expanded;
        }
        warnings.push(format!(
            "{key}: {v} starts with ~ but the home directory is unknown; using default"
        ));
    }
    default.to_path_buf()
}

/// Expand a leading `~` to the home directory; `None` when the path starts
/// with `~` but no home directory is known.
fn expand_tilde(path: &str) -> Option<PathBuf> {
    if path == "~" {
        std::env::home_dir()
    } else if let Some(rest) = path.strip_prefix("~/") {
        Some(std::env::home_dir()?.join(rest))
    } else {
        Some(PathBuf::from(path))
    }
}

/// f64 key with flag > file > default; a value for which `check` returns a
/// reason degrades to the default with a warning.
fn float_key(
    flag: Option<f64>,
    file: Option<f64>,
    default: f64,
    key: &str,
    check: impl Fn(f64) -> Option<&'static str>,
    warnings: &mut Vec<String>,
) -> f64 {
    match flag.or(file) {
        None => default,
        Some(v) => match check(v) {
            None => v,
            Some(why) => {
                warnings.push(format!("{key}: {v} {why}; using default {default}"));
                default
            }
        },
    }
}

/// Loopback means `localhost` or an IPv4/IPv6 loopback address; anything
/// else — including a host that does not parse — counts as exposed.
fn is_loopback(host: &str) -> bool {
    host.eq_ignore_ascii_case("localhost")
        || host.parse::<Ipv4Addr>().is_ok_and(|ip| ip.is_loopback())
        || host.parse::<Ipv6Addr>().is_ok_and(|ip| ip.is_loopback())
}

/// Name of the config file inside the platform config dir.
const CONFIG_FILE_NAME: &str = "config.toml";
/// Application directory name under the platform config/data bases.
const APP_DIR_NAME: &str = "home-lab-monitor";

/// Per-platform config dir: where `config.toml` lives (ADR-0003).
pub fn config_dir() -> Option<PathBuf> {
    config_base().map(|base| base.join(APP_DIR_NAME))
}

/// Per-platform data dir: where the default `db_path` lives.
pub fn data_dir() -> Option<PathBuf> {
    data_base().map(|base| base.join(APP_DIR_NAME))
}

/// Platform-dependent defaults: the data-dir DB path and the hostname node
/// name. Degrades to a cwd-relative `monitor.db` and `unknown` when the
/// platform provides neither.
pub fn platform_defaults() -> Defaults {
    Defaults {
        db_path: data_dir()
            .map_or_else(|| PathBuf::from("monitor.db"), |dir| dir.join("monitor.db")),
        node_name: hostname::get().map_or_else(
            |_| "unknown".to_owned(),
            |name| name.to_string_lossy().into_owned(),
        ),
    }
}

/// The shared loader both entry points use (desktop app, headless CLI):
/// `config.toml` from the per-platform config dir over
/// [`platform_defaults`], resolved with `flags`.
pub fn load(flags: &Flags) -> Resolution {
    let defaults = platform_defaults();
    if let Some(dir) = config_dir() {
        return load_from(&dir, flags, &defaults);
    }
    let mut resolution = resolve(None, flags, &defaults);
    resolution
        .warnings
        .push("config directory could not be determined; using defaults".to_owned());
    resolution
}

/// Resolve `config.toml` from an explicit config dir — the testable seam
/// behind [`load`]. A missing file is silent defaults; an unreadable file
/// degrades with a warning.
pub fn load_from(config_dir: &Path, flags: &Flags, defaults: &Defaults) -> Resolution {
    let path = config_dir.join(CONFIG_FILE_NAME);
    let mut io_warnings = Vec::new();
    let toml = match std::fs::read_to_string(&path) {
        Ok(text) => Some(text),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => {
            io_warnings.push(format!(
                "{} is unreadable ({e}); using defaults",
                path.display()
            ));
            None
        }
    };
    let resolution = resolve(toml.as_deref(), flags, defaults);
    Resolution {
        config: resolution.config,
        warnings: io_warnings.into_iter().chain(resolution.warnings).collect(),
        non_loopback_host: resolution.non_loopback_host,
    }
}

/// Parse raw argv into [`Flags`]: `--flag value` or `--flag=value` for every
/// key of the module table. Mode flags (`--headless` and friends) belong to
/// the entry point, which strips them before this call. Unknown flags,
/// positional arguments, missing values, and unparseable typed values are
/// hard errors: an explicitly given flag is honored or the run is rejected
/// (argparse semantics — there is no default to degrade to).
///
/// # Errors
///
/// A human-readable message naming the first bad argument.
pub fn parse_flags(args: &[String]) -> Result<Flags, String> {
    let mut flags = Flags::default();
    let mut i = 0;
    while i < args.len() {
        let arg = &args[i];
        let (name, inline) = match arg.split_once('=') {
            Some((n, v)) => (n, Some(v)),
            None => (arg.as_str(), None),
        };
        if !name.starts_with("--") {
            return Err(format!("unexpected argument '{arg}'"));
        }
        let value = if let Some(v) = inline {
            (*v).to_owned()
        } else {
            i += 1;
            args.get(i)
                .cloned()
                .ok_or_else(|| format!("{name} requires a value"))?
        };
        match name {
            "--basalt-url" => flags.basalt_url = Some(value),
            "--node-name" => flags.node_name = Some(value),
            "--tick" => flags.tick_s = Some(parse_float("--tick", &value)?),
            "--db" => flags.db_path = Some(value),
            "--port" => {
                flags.port = Some(
                    value
                        .parse()
                        .map_err(|_| format!("--port: '{value}' is not a valid port"))?,
                );
            }
            "--host" => flags.host = Some(value),
            "--cors-origin" => flags.cors_origin = Some(value),
            "--http-timeout" => {
                flags.http_timeout_s = Some(parse_float("--http-timeout", &value)?);
            }
            "--engine" => flags.engine = Some(value),
            other => return Err(format!("unknown flag '{other}'")),
        }
        i += 1;
    }
    Ok(flags)
}

/// Parse a float-typed flag value; the message names the flag.
fn parse_float(flag: &str, value: &str) -> Result<f64, String> {
    value
        .parse()
        .map_err(|_| format!("{flag}: '{value}' is not a number"))
}

#[cfg(windows)]
fn config_base() -> Option<PathBuf> {
    std::env::var_os("APPDATA").map(PathBuf::from)
}

/// macOS keeps config and data in the same Application Support tree.
#[cfg(target_os = "macos")]
fn config_base() -> Option<PathBuf> {
    std::env::home_dir().map(|home| home.join("Library/Application Support"))
}

#[cfg(all(unix, not(target_os = "macos")))]
fn config_base() -> Option<PathBuf> {
    xdg_dir("XDG_CONFIG_HOME").or_else(|| std::env::home_dir().map(|home| home.join(".config")))
}

#[cfg(windows)]
fn data_base() -> Option<PathBuf> {
    std::env::var_os("LOCALAPPDATA").map(PathBuf::from)
}

#[cfg(target_os = "macos")]
fn data_base() -> Option<PathBuf> {
    std::env::home_dir().map(|home| home.join("Library/Application Support"))
}

#[cfg(all(unix, not(target_os = "macos")))]
fn data_base() -> Option<PathBuf> {
    xdg_dir("XDG_DATA_HOME").or_else(|| std::env::home_dir().map(|home| home.join(".local/share")))
}

/// An XDG base-dir env var when set and non-empty.
#[cfg(all(unix, not(target_os = "macos")))]
fn xdg_dir(var: &str) -> Option<PathBuf> {
    std::env::var_os(var)
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
}

/// The on-disk shape of `config.toml`: every key optional, unknown keys
/// rejected (the schema is closed — there is no `autostart` key).
#[derive(Debug, Default, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct FileConfig {
    basalt_url: Option<String>,
    node_name: Option<String>,
    tick_s: Option<f64>,
    db_path: Option<String>,
    port: Option<u16>,
    host: Option<String>,
    cors_origin: Option<String>,
    http_timeout_s: Option<f64>,
    engine: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn defaults() -> Defaults {
        Defaults {
            db_path: "/var/lib/home-lab-monitor/monitor.db".into(),
            node_name: "test-node".into(),
        }
    }

    #[test]
    fn no_file_no_flags_yields_defaults() {
        let r = resolve(None, &Flags::default(), &defaults());
        assert_eq!(
            r.config,
            Config {
                basalt_url: "http://127.0.0.1:8080".into(),
                node_name: "test-node".into(),
                tick_s: 1.0,
                db_path: "/var/lib/home-lab-monitor/monitor.db".into(),
                port: 8090,
                host: "127.0.0.1".into(),
                cors_origin: None,
                http_timeout_s: 3.0,
                engine: "basalt".into(),
            }
        );
        assert!(r.warnings.is_empty());
        assert!(!r.non_loopback_host);
    }

    #[test]
    fn file_values_override_defaults() {
        let toml = r#"
            basalt_url = "http://basalt.lan:8080"
            node_name = "lab-node"
            tick_s = 2
            db_path = "/srv/monitor.db"
            port = 9000
            host = "127.0.0.2"
            cors_origin = "http://hub.example"
            http_timeout_s = 5.5
            engine = "basalt"
        "#;
        let r = resolve(Some(toml), &Flags::default(), &defaults());
        assert_eq!(r.config.basalt_url, "http://basalt.lan:8080");
        assert_eq!(r.config.node_name, "lab-node");
        assert_eq!(r.config.tick_s, 2.0);
        assert_eq!(r.config.db_path, PathBuf::from("/srv/monitor.db"));
        assert_eq!(r.config.port, 9000);
        assert_eq!(r.config.host, "127.0.0.2");
        assert_eq!(r.config.cors_origin.as_deref(), Some("http://hub.example"));
        assert_eq!(r.config.http_timeout_s, 5.5);
        assert_eq!(r.config.engine, "basalt");
        assert!(r.warnings.is_empty());
    }

    #[test]
    fn partial_file_leaves_missing_keys_at_defaults_silently() {
        let r = resolve(
            Some("basalt_url = \"http://basalt.lan:8080\""),
            &Flags::default(),
            &defaults(),
        );
        assert_eq!(r.config.basalt_url, "http://basalt.lan:8080");
        assert_eq!(r.config.node_name, "test-node");
        assert_eq!(r.config.tick_s, 1.0);
        assert_eq!(r.config.port, 8090);
        assert_eq!(r.config.cors_origin, None);
        assert!(r.warnings.is_empty());
    }

    #[test]
    fn flags_override_file_which_overrides_defaults() {
        let toml = "basalt_url = \"http://file.example\"\ntick_s = 3.0\nport = 9000\nhost = \"127.0.0.3\"\n";
        let flags = Flags {
            basalt_url: Some("http://flag.example".into()),
            tick_s: Some(4.0),
            ..Flags::default()
        };
        let r = resolve(Some(toml), &flags, &defaults());
        assert_eq!(r.config.basalt_url, "http://flag.example");
        assert_eq!(r.config.tick_s, 4.0);
        assert_eq!(r.config.port, 9000);
        assert_eq!(r.config.host, "127.0.0.3");

        let r = resolve(
            None,
            &Flags {
                node_name: Some("flag-node".into()),
                ..Flags::default()
            },
            &defaults(),
        );
        assert_eq!(r.config.node_name, "flag-node");
        assert!(r.warnings.is_empty());
    }

    #[test]
    fn invalid_values_fall_back_to_defaults_with_warnings() {
        let d = defaults();

        // Empty strings on every string key: default + warning, valid keys in
        // the same file survive.
        let toml = "basalt_url = \"\"\nnode_name = \"\"\ndb_path = \"\"\nhost = \"\"\ncors_origin = \"\"\nport = 9000\n";
        let r = resolve(Some(toml), &Flags::default(), &d);
        assert_eq!(r.config.basalt_url, "http://127.0.0.1:8080");
        assert_eq!(r.config.node_name, "test-node");
        assert_eq!(
            r.config.db_path,
            PathBuf::from("/var/lib/home-lab-monitor/monitor.db")
        );
        assert_eq!(r.config.host, "127.0.0.1");
        assert_eq!(r.config.cors_origin, None);
        assert_eq!(r.config.port, 9000);
        for key in ["basalt_url", "node_name", "db_path", "host", "cors_origin"] {
            assert!(
                r.warnings.iter().any(|w| w.contains(key)),
                "no warning for {key}: {:?}",
                r.warnings
            );
        }

        // An invalid flag degrades to the default, not to the file's value.
        let r = resolve(
            Some("host = \"127.0.0.9\""),
            &Flags {
                host: Some(String::new()),
                ..Flags::default()
            },
            &d,
        );
        assert_eq!(r.config.host, "127.0.0.1");
        assert!(r.warnings.iter().any(|w| w.contains("host")));

        // Engine: unknown ids degrade; case is normalized.
        let r = resolve(Some("engine = \"ollama\""), &Flags::default(), &d);
        assert_eq!(r.config.engine, "basalt");
        assert!(r.warnings.iter().any(|w| w.contains("engine")));
        let r = resolve(Some("engine = \"Basalt\""), &Flags::default(), &d);
        assert_eq!(r.config.engine, "basalt");
        assert!(r.warnings.is_empty());

        // Numerics: non-positive or non-finite timeout and tick degrade.
        let r = resolve(Some("http_timeout_s = 0\n"), &Flags::default(), &d);
        assert_eq!(r.config.http_timeout_s, 3.0);
        assert!(r.warnings.iter().any(|w| w.contains("http_timeout_s")));
        let r = resolve(
            None,
            &Flags {
                http_timeout_s: Some(f64::NAN),
                ..Flags::default()
            },
            &d,
        );
        assert_eq!(r.config.http_timeout_s, 3.0);
        assert!(r.warnings.iter().any(|w| w.contains("http_timeout_s")));
        let r = resolve(
            None,
            &Flags {
                tick_s: Some(f64::NAN),
                ..Flags::default()
            },
            &d,
        );
        assert_eq!(r.config.tick_s, 1.0);
        assert!(r.warnings.iter().any(|w| w.contains("tick_s")));
    }

    #[test]
    fn tick_s_clamps_to_the_floor() {
        let d = defaults();
        let r = resolve(Some("tick_s = 0.1"), &Flags::default(), &d);
        assert_eq!(r.config.tick_s, 0.2);
        assert!(r.warnings.iter().any(|w| w.contains("tick_s")));
        let r = resolve(Some("tick_s = -1"), &Flags::default(), &d);
        assert_eq!(r.config.tick_s, 0.2);
        assert!(r.warnings.iter().any(|w| w.contains("tick_s")));
        let r = resolve(Some("tick_s = 5.0"), &Flags::default(), &d);
        assert_eq!(r.config.tick_s, 5.0);
        assert!(r.warnings.is_empty());
        let r = resolve(
            None,
            &Flags {
                tick_s: Some(0.05),
                ..Flags::default()
            },
            &d,
        );
        assert_eq!(r.config.tick_s, 0.2);
        assert!(r.warnings.iter().any(|w| w.contains("tick_s")));
    }

    #[test]
    fn malformed_or_unschemaled_files_fall_back_entirely() {
        let d = defaults();
        // Malformed TOML: the whole file is ignored.
        let r = resolve(Some("this is not [ toml"), &Flags::default(), &d);
        assert_eq!(r.config.basalt_url, "http://127.0.0.1:8080");
        assert_eq!(r.config.tick_s, 1.0);
        assert!(r.warnings.iter().any(|w| w.contains("config.toml")));
        // Unknown keys are rejected — the schema is closed (no autostart key).
        let r = resolve(
            Some("basalt_url = \"http://x.example\"\nautostart = true\n"),
            &Flags::default(),
            &d,
        );
        assert_eq!(r.config.basalt_url, "http://127.0.0.1:8080");
        assert!(r.warnings.iter().any(|w| w.contains("autostart")));
        // Type mismatch: the whole file is ignored, with serde's reason.
        let r = resolve(Some("tick_s = \"fast\"\n"), &Flags::default(), &d);
        assert_eq!(r.config.tick_s, 1.0);
        assert!(r.warnings.iter().any(|w| w.contains("config.toml")));
        // Out-of-range port: same whole-file path.
        let r = resolve(Some("port = 99999\n"), &Flags::default(), &d);
        assert_eq!(r.config.port, 8090);
        assert!(r.warnings.iter().any(|w| w.contains("config.toml")));
    }

    #[test]
    fn non_loopback_host_raises_the_persistent_signal() {
        let d = defaults();
        for host in ["127.0.0.1", "localhost", "LOCALHOST", "::1", "127.5.5.5"] {
            let r = resolve(Some(&format!("host = \"{host}\"")), &Flags::default(), &d);
            assert!(!r.non_loopback_host, "{host} should count as loopback");
            assert!(r.warnings.is_empty());
        }
        for host in ["0.0.0.0", "192.168.1.7", "monitor.lan"] {
            let r = resolve(Some(&format!("host = \"{host}\"")), &Flags::default(), &d);
            assert!(r.non_loopback_host, "{host} should not count as loopback");
            assert!(r.warnings.iter().any(|w| w.contains("host")));
        }
        // Flags raise the signal too.
        let r = resolve(
            None,
            &Flags {
                host: Some("0.0.0.0".into()),
                ..Flags::default()
            },
            &d,
        );
        assert!(r.non_loopback_host);
    }

    #[test]
    fn values_are_normalized() {
        let d = defaults();
        // Trailing slashes on basalt_url are stripped (Python-era parity).
        let r = resolve(
            Some("basalt_url = \"http://basalt.lan:8080/\""),
            &Flags::default(),
            &d,
        );
        assert_eq!(r.config.basalt_url, "http://basalt.lan:8080");
        let r = resolve(
            None,
            &Flags {
                basalt_url: Some("http://flag.example/".into()),
                ..Flags::default()
            },
            &d,
        );
        assert_eq!(r.config.basalt_url, "http://flag.example");
        // A leading ~ in db_path expands under the home directory.
        if let Some(home) = std::env::home_dir() {
            let r = resolve(Some("db_path = \"~/monitor.db\""), &Flags::default(), &d);
            assert_eq!(r.config.db_path, home.join("monitor.db"));
        }
    }

    #[test]
    fn load_from_reads_the_config_file() {
        let dir = tempfile::TempDir::new().expect("tempdir");
        std::fs::write(
            dir.path().join("config.toml"),
            "tick_s = 7.0\nnode_name = \"file-node\"\n",
        )
        .expect("write config");
        let r = load_from(dir.path(), &Flags::default(), &defaults());
        assert_eq!(r.config.tick_s, 7.0);
        assert_eq!(r.config.node_name, "file-node");
        assert!(r.warnings.is_empty());
    }

    #[test]
    fn load_from_missing_file_is_silent_defaults() {
        let dir = tempfile::TempDir::new().expect("tempdir");
        let r = load_from(dir.path(), &Flags::default(), &defaults());
        assert_eq!(r.config.basalt_url, "http://127.0.0.1:8080");
        assert_eq!(r.config.node_name, "test-node");
        assert!(r.warnings.is_empty());
    }

    #[test]
    fn load_from_unreadable_file_warns_and_degrades() {
        let dir = tempfile::TempDir::new().expect("tempdir");
        std::fs::create_dir(dir.path().join("config.toml")).expect("mkdir");
        let r = load_from(dir.path(), &Flags::default(), &defaults());
        assert_eq!(r.config.basalt_url, "http://127.0.0.1:8080");
        assert!(r.warnings.iter().any(|w| w.contains("config.toml")));
    }

    #[test]
    fn platform_paths_and_defaults_resolve() {
        let dir = config_dir().expect("config dir resolvable in the test env");
        assert!(dir.ends_with("home-lab-monitor"));
        let d = platform_defaults();
        assert!(d.db_path.ends_with("monitor.db"));
        assert!(!d.node_name.is_empty());
    }

    fn args(items: &[&str]) -> Vec<String> {
        items.iter().map(|s| (*s).to_owned()).collect()
    }

    #[test]
    fn parse_flags_reads_every_key_in_both_forms() {
        let f = parse_flags(&args(&[
            "--basalt-url",
            "http://basalt.lan:8080",
            "--node-name=lab-node",
            "--tick",
            "0.5",
            "--db",
            "/srv/monitor.db",
            "--port=9000",
            "--host",
            "127.0.0.2",
            "--cors-origin",
            "http://hub.example",
            "--http-timeout",
            "5.5",
            "--engine",
            "basalt",
        ]))
        .expect("parse");
        assert_eq!(f.basalt_url.as_deref(), Some("http://basalt.lan:8080"));
        assert_eq!(f.node_name.as_deref(), Some("lab-node"));
        assert_eq!(f.tick_s, Some(0.5));
        assert_eq!(f.db_path.as_deref(), Some("/srv/monitor.db"));
        assert_eq!(f.port, Some(9000));
        assert_eq!(f.host.as_deref(), Some("127.0.0.2"));
        assert_eq!(f.cors_origin.as_deref(), Some("http://hub.example"));
        assert_eq!(f.http_timeout_s, Some(5.5));
        assert_eq!(f.engine.as_deref(), Some("basalt"));
    }

    #[test]
    fn parse_flags_empty_yields_all_none() {
        assert_eq!(parse_flags(&args(&[])).expect("empty"), Flags::default());
    }

    #[test]
    fn parse_flags_last_occurrence_wins() {
        let f = parse_flags(&args(&["--port", "1", "--port", "2"])).expect("parse");
        assert_eq!(f.port, Some(2));
    }

    #[test]
    fn parse_flags_values_may_contain_equals() {
        // Space form: the value is the next argument, '=' and all.
        let f = parse_flags(&args(&["--db", "a=b.db"])).expect("parse");
        assert_eq!(f.db_path.as_deref(), Some("a=b.db"));
        // Inline form: only the first '=' splits name from value.
        let f = parse_flags(&args(&["--basalt-url=http://x/v1?a=b"])).expect("parse");
        assert_eq!(f.basalt_url.as_deref(), Some("http://x/v1?a=b"));
    }

    #[test]
    fn parse_flags_rejects_malformed_arguments() {
        // Mode flags belong to the entry point, which strips them first.
        assert!(parse_flags(&args(&["--headless"])).is_err());
        assert!(parse_flags(&args(&["--nope", "x"])).is_err());
        assert!(parse_flags(&args(&["positional"])).is_err());
        assert!(parse_flags(&args(&["--port"])).is_err()); // missing value
        assert!(parse_flags(&args(&["--port", "99999"])).is_err()); // out of u16
        assert!(parse_flags(&args(&["--tick", "abc"])).is_err());
        assert!(parse_flags(&args(&["--http-timeout", "nan-x"])).is_err());
    }
}
