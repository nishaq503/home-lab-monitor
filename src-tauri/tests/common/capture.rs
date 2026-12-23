//! Capture runner (port of `tests/parity/capture.py`): drives a monitor
//! process against StubBasalt and records its observable outputs.
//!
//! The monitor is a black box (the parity seam of spec #13): the runner only
//! passes the standard CLI flags, waits until the monitor has really polled
//! Basalt, then records what the running monitor exposes — the six JSON API
//! routes, SQLite rows, and the schema. Run-dependent artifacts (timestamps,
//! file sizes, tick counts) stay raw here; the diff runner normalizes them
//! when comparing bundles.

use std::fs::File;
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use home_lab_monitor::stub::StubServer;

use super::{fixtures_dir, repo_root};

/// The fixture files `meta.json`'s `fixture_sha256` gate covers.
const FIXTURE_FILES: &[&str] = &["metrics.prom", "status.json", "slots.json", "monitor.json"];

/// How to drive the monitor for one capture.
pub struct CaptureOptions {
    /// The monitor to drive, e.g. `[bin, "--headless"]`; the runner appends
    /// `--basalt-url/--db/--port/--tick`.
    pub monitor: Vec<String>,
    /// Tick interval seconds.
    pub tick_s: f64,
    /// Ticks to wait for before capturing.
    pub min_ticks: i64,
    /// Readiness timeout seconds.
    pub timeout_s: f64,
    /// Host for stub and monitor.
    pub host: String,
    /// Isolated `XDG_CONFIG_HOME` for the monitor child, so a system
    /// `config.toml` cannot leak into the run.
    pub config_home: Option<PathBuf>,
}

/// Free TCP port on `host` (bind :0, read, drop — the same race window the
/// Python era had).
fn free_port(host: &str) -> std::io::Result<u16> {
    Ok(TcpListener::bind((host, 0))?.local_addr()?.port())
}

fn write_json(path: &Path, obj: &Value) -> Result<(), Box<dyn std::error::Error>> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    std::fs::write(path, format!("{}\n", serde_json::to_string_pretty(obj)?))?;
    Ok(())
}

fn agent(timeout_s: u64) -> ureq::Agent {
    ureq::Agent::config_builder()
        .timeout_global(Some(Duration::from_secs(timeout_s)))
        .build()
        .into()
}

fn get_json(agent: &ureq::Agent, url: &str) -> Result<Value, Box<dyn std::error::Error>> {
    Ok(serde_json::from_str(
        &agent
            .get(url)
            .header("Accept", "application/json")
            .call()?
            .body_mut()
            .read_to_string()?,
    )?)
}

fn post_json(
    agent: &ureq::Agent,
    url: &str,
    body: &Value,
) -> Result<Value, Box<dyn std::error::Error>> {
    Ok(serde_json::from_str(
        &agent
            .post(url)
            .header("Content-Type", "application/json")
            .header("Accept", "application/json")
            .send(serde_json::to_string(body)?)?
            .body_mut()
            .read_to_string()?,
    )?)
}

fn tick_count(db: &Path) -> i64 {
    rusqlite::Connection::open(db)
        .and_then(|c| c.query_row("SELECT COUNT(*) FROM ticks", [], |r| r.get(0)))
        .unwrap_or(0) // DB or table not created yet
}

fn capture_api(base: &str, out: &Path) -> Result<(), Box<dyn std::error::Error>> {
    let agent = agent(5);
    write_json(
        &out.join("api/snapshot.json"),
        &get_json(&agent, &format!("{base}/api/snapshot"))?,
    )?;
    write_json(
        &out.join("api/history.json"),
        &get_json(&agent, &format!("{base}/api/history?window=3600"))?,
    )?;
    write_json(
        &out.join("api/turns.json"),
        &get_json(&agent, &format!("{base}/api/turns"))?,
    )?;
    write_json(
        &out.join("api/db.json"),
        &get_json(&agent, &format!("{base}/api/db"))?,
    )?;
    write_json(
        &out.join("api/prune_estimate.json"),
        &post_json(
            &agent,
            &format!("{base}/api/prune/estimate"),
            &json!({ "before": 0 }),
        )?,
    )?;
    Ok(())
}

fn capture_db(db: &Path, out: &Path) -> Result<(), Box<dyn std::error::Error>> {
    dump_rows(
        db,
        &out.join("db/ticks.json"),
        "SELECT * FROM ticks ORDER BY ts",
    )?;
    dump_rows(
        db,
        &out.join("db/turns.json"),
        "SELECT * FROM turns ORDER BY id",
    )?;
    dump_schema(db, &out.join("db/schema.json"))
}

/// Dumps query rows as list of column→value dicts, mirroring the
/// `capture.py` shape (the diff re-parses JSON, so layout is irrelevant).
pub fn dump_rows(db: &Path, out: &Path, sql: &str) -> Result<(), Box<dyn std::error::Error>> {
    if let Some(parent) = out.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let conn = rusqlite::Connection::open(db)?;
    let mut stmt = conn.prepare(sql)?;
    let names: Vec<String> = stmt.column_names().map(str::to_owned).collect();
    let mut rows = stmt.query([])?;
    let mut dumped: Vec<serde_json::Map<String, serde_json::Value>> = Vec::new();
    while let Some(row) = rows.next()? {
        let mut map = serde_json::Map::new();
        for (i, name) in names.iter().enumerate() {
            let value: rusqlite::types::Value = row.get(i)?;
            map.insert(name.clone(), json_value(value));
        }
        dumped.push(map);
    }
    std::fs::write(out, serde_json::to_string_pretty(&dumped)? + "\n")?;
    Ok(())
}

/// Dumps schema in `capture.py` shape: per-table column rows plus index SQL
/// from sqlite_master.
pub fn dump_schema(db: &Path, out: &Path) -> Result<(), Box<dyn std::error::Error>> {
    if let Some(parent) = out.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let conn = rusqlite::Connection::open(db)?;
    let mut names: Vec<String> = Vec::new();
    {
        let mut stmt = conn.prepare(
            "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name",
        )?;
        let mut rows = stmt.query([])?;
        while let Some(row) = rows.next()? {
            names.push(row.get(0)?);
        }
    }
    let mut tables = serde_json::Map::new();
    for name in &names {
        let mut cols: Vec<Vec<serde_json::Value>> = Vec::new();
        let mut stmt = conn.prepare(&format!("PRAGMA table_info(\"{name}\")"))?;
        let mut rows = stmt.query([])?;
        while let Some(row) = rows.next()? {
            cols.push(vec![
                serde_json::Value::String(row.get(1)?),
                serde_json::Value::String(row.get(2)?),
                serde_json::Value::from(row.get::<_, i64>(3)?),
                row.get::<_, Option<String>>(4)?
                    .map(serde_json::Value::String)
                    .unwrap_or(serde_json::Value::Null),
                serde_json::Value::from(row.get::<_, i64>(5)?),
            ]);
        }
        tables.insert(name.clone(), serde_json::json!({ "columns": cols }));
    }
    let mut indexes = serde_json::Map::new();
    {
        let mut stmt = conn.prepare(
            "SELECT name, sql FROM sqlite_master WHERE type='index' AND sql IS NOT NULL ORDER BY name",
        )?;
        let mut rows = stmt.query([])?;
        while let Some(row) = rows.next()? {
            let name: String = row.get(0)?;
            if let Some(sql) = row.get::<_, Option<String>>(1)? {
                indexes.insert(name, serde_json::Value::String(sql));
            }
        }
    }
    let doc = serde_json::json!({ "tables": tables, "indexes": indexes });
    std::fs::write(out, serde_json::to_string_pretty(&doc)? + "\n")?;
    Ok(())
}

/// SQLite value → JSON value, matching what `sqlite3.Row` + `json.dumps`
/// produced in the Python era (schema has no blob columns).
fn json_value(v: rusqlite::types::Value) -> serde_json::Value {
    match v {
        rusqlite::types::Value::Null => serde_json::Value::Null,
        rusqlite::types::Value::Integer(i) => serde_json::Value::from(i),
        rusqlite::types::Value::Real(f) => serde_json::Number::from_f64(f)
            .map_or(serde_json::Value::Null, serde_json::Value::Number),
        rusqlite::types::Value::Text(t) => serde_json::Value::String(t),
        rusqlite::types::Value::Blob(b) => {
            serde_json::Value::String(String::from_utf8_lossy(&b).into_owned())
        }
    }
}

fn wait_ready(
    child: &mut Child,
    stderr_log: &Path,
    base: &str,
    db: &Path,
    opts: &CaptureOptions,
) -> Result<(), Box<dyn std::error::Error>> {
    let deadline = Instant::now() + Duration::from_secs_f64(opts.timeout_s);
    let probe = agent(1);
    let mut last_err = "no attempt yet".to_owned();
    while Instant::now() < deadline {
        if let Some(status) = child.try_wait()? {
            let err = std::fs::read_to_string(stderr_log).unwrap_or_default();
            let rc = status
                .code()
                .map(|c| c.to_string())
                .unwrap_or_else(|| "signal".to_owned());
            return Err(format!("monitor exited early (rc={rc}):\n{err}").into());
        }
        match get_json(&probe, &format!("{base}/api/snapshot")) {
            Ok(_) => {
                if tick_count(db) >= opts.min_ticks {
                    return Ok(());
                }
                last_err = "waiting for ticks".to_owned();
            }
            Err(e) => last_err = format!("{e}"),
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    Err(format!(
        "monitor not ready within {}s (last: {last_err})",
        opts.timeout_s
    )
    .into())
}

fn fixture_hashes() -> Result<Value, Box<dyn std::error::Error>> {
    let mut map = serde_json::Map::new();
    for name in FIXTURE_FILES {
        let bytes = std::fs::read(fixtures_dir().join(name))?;
        let digest = Sha256::digest(&bytes);
        map.insert(
            (*name).to_owned(),
            Value::String(digest.iter().map(|b| format!("{b:02x}")).collect()),
        );
    }
    Ok(Value::Object(map))
}

fn now_secs() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or_default()
}

/// Run the monitor against StubBasalt; record its observable outputs under
/// `out_dir`; return the `meta.json` payload.
///
/// # Errors
///
/// Strings when the monitor could not be driven or died mid-capture; I/O
/// failures propagate.
pub fn capture_bundle(
    out_dir: &Path,
    opts: &CaptureOptions,
) -> Result<Value, Box<dyn std::error::Error>> {
    std::fs::create_dir_all(out_dir)?;
    let started_at = now_secs();

    let stub = StubServer::start(&fixtures_dir(), &opts.host)
        .map_err(|e| -> Box<dyn std::error::Error> { e })?;
    let stub_url = stub.url().to_owned();
    let mon_port = free_port(&opts.host)?;
    let base = format!("http://{}:{mon_port}", opts.host);
    let tmp = tempfile::tempdir()?;
    let db_path = tmp.path().join("monitor.db");
    let stderr_log = tmp.path().join("monitor.stderr");

    let Some((bin, rest)) = opts.monitor.split_first() else {
        return Err("capture: monitor command is empty".into());
    };
    let mut cmd = Command::new(bin);
    cmd.args(rest)
        .args([
            "--basalt-url",
            &stub_url,
            "--db",
            db_path.to_str().ok_or("db path is not valid UTF-8")?,
            "--port",
            &mon_port.to_string(),
            "--tick",
            &opts.tick_s.to_string(),
        ])
        .current_dir(repo_root())
        .stdout(File::create(tmp.path().join("monitor.stdout"))?)
        .stderr(File::create(&stderr_log)?);
    if let Some(config_home) = &opts.config_home {
        cmd.env("XDG_CONFIG_HOME", config_home);
    }
    let mut child = cmd.spawn()?;

    let outcome = (|| -> Result<(), Box<dyn std::error::Error>> {
        wait_ready(&mut child, &stderr_log, &base, &db_path, opts)?;
        capture_api(&base, out_dir)?;
        capture_db(&db_path, out_dir)?;
        // prune last: it rewrites the DB (after the row dumps).
        let agent = agent(5);
        write_json(
            &out_dir.join("api/prune.json"),
            &post_json(
                &agent,
                &format!("{base}/api/prune"),
                &json!({ "before": 0 }),
            )?,
        )?;
        Ok(())
    })();

    // Teardown always. SIGKILL, not the Python era's SIGTERM→5 s→SIGKILL:
    // the temp-dir SQLite DB needs no graceful shutdown, and it keeps the
    // libc dependency out. The stub's serve thread outlives the capture;
    // the test process reclaims it at exit.
    let _ = child.kill();
    let _ = child.wait();

    outcome?;
    let meta = json!({
        "monitor_cmd": opts.monitor,
        "tick_s": opts.tick_s,
        "min_ticks": opts.min_ticks,
        "host": opts.host,
        "fixture_sha256": fixture_hashes()?,
        "stub_basalt_url": stub_url,
        "monitor_port": mon_port,
        "platform": std::env::consts::OS,
        "started_at": started_at,
        "finished_at": now_secs(),
    });
    write_json(&out_dir.join("meta.json"), &meta)?;
    Ok(meta)
}
