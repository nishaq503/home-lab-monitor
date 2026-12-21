//! Parity harness integration test (ticket #16, acceptance criterion 5).
//!
//! Harvests one pass from the Python-era stub Basalt through the registered
//! engine collector, persists it via the Rust store, dumps the same `db/`
//! files `tests/parity/capture.py` writes, and diffs them against the
//! committed baseline with `--db-only` (the HTTP-API half arrives with
//! ticket #17).

use std::io::{BufRead, BufReader};
use std::path::Path;
use std::process::{Child, Command, Stdio};

use home_lab_monitor::{collector, store};

/// Guards the stub server: killed and reaped when the test ends, even on
/// panic.
struct StubGuard(Child);

impl Drop for StubGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn harvest_matches_python_baseline() {
    let repo = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("repo root")
        .to_path_buf();

    // 1. Stand up the Python-era stub Basalt; it prints the bound URL first.
    // Direct venv python: `uv run` would wrap it, and killing the wrapper
    // orphans the server, which holds the test's stderr pipe and stalls
    // cargo. Requires `uv sync` first; stub and diff use stdlib only.
    let child = Command::new(repo.join(".venv/bin/python"))
        .args(["-m", "tests.parity", "stub"])
        .current_dir(&repo)
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("spawn stub basalt");
    let mut guard = StubGuard(child);
    let mut url = String::new();
    BufReader::new(guard.0.stdout.take().expect("piped stdout"))
        .read_line(&mut url)
        .expect("stub url line");
    let url = url.trim().to_owned();
    assert!(
        url.starts_with("http://127.0.0.1:"),
        "unexpected stub url: {url}"
    );

    // 2. Harvest one pass from the stub through the runtime registry.
    let engine = collector::create("basalt", &url, 3.0).expect("create collector");
    let harvest = engine.harvest().expect("harvest");
    assert!(!harvest.turns.is_empty(), "stub served no turns");

    // 3. Persist through the Rust store.
    let tmp = tempfile::tempdir().expect("tempdir");
    let db = tmp.path().join("monitor.db");
    let st = store::Store::open(&db, "parity-node").expect("open store");
    st.record_tick(&harvest.tick).expect("record tick");
    st.upsert_turns(&harvest.turns).expect("upsert turns");
    drop(st);

    // 4. Dump the same db/ files capture.py writes.
    let cand = tmp.path().join("candidate");
    let cand_db = cand.join("db");
    std::fs::create_dir_all(&cand_db).expect("candidate db dir");
    dump_rows(
        &db,
        &cand_db.join("ticks.json"),
        "SELECT * FROM ticks ORDER BY ts",
    )
    .expect("ticks dump");
    dump_rows(
        &db,
        &cand_db.join("turns.json"),
        "SELECT * FROM turns ORDER BY id",
    )
    .expect("turns dump");
    dump_schema(&db, &cand_db.join("schema.json")).expect("schema dump");

    // 5. Diff against the committed baseline; --db-only skips the API half.
    let baseline = repo.join("tests/parity/baseline");
    let out = Command::new(repo.join(".venv/bin/python"))
        .args([
            "-m",
            "tests.parity",
            "diff",
            "--db-only",
            baseline.to_str().expect("baseline utf8"),
            cand.to_str().expect("candidate utf8"),
        ])
        .current_dir(&repo)
        .output()
        .expect("run parity diff");
    assert!(
        out.status.success(),
        "parity diff RED:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

/// The API half of parity (ticket #17): drive the Rust `--headless` binary
/// through the Python capture harness against StubBasalt, then diff the full
/// bundle (api/ + db/ + schema) against the committed Python baseline. The
/// harness stands up the stub, spawns the monitor with
/// `--basalt-url/--db/--port/--tick`, waits for readiness, and records the
/// observable outputs; `diff` strips the run-dependent fields (`now`, `ts`,
/// `node`, byte counts) and compares the rest structurally.
///
/// Requires `uv sync` (harness and diff are stdlib-only Python) and the
/// committed baseline. `XDG_CONFIG_HOME` is isolated so a system
/// `config.toml` cannot leak into the run.
#[test]
fn api_matches_python_baseline() {
    let repo = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("repo root")
        .to_path_buf();
    let work = tempfile::tempdir().expect("tempdir");
    let cand = work.path().join("candidate");
    let config_home = work.path().join("config");
    std::fs::create_dir_all(&config_home).expect("config home");

    let bin = env!("CARGO_BIN_EXE_home-lab-monitor");
    let capture = Command::new(repo.join(".venv/bin/python"))
        .args([
            "-m",
            "tests.parity",
            "capture",
            "--out",
            cand.to_str().expect("candidate utf8"),
            "--monitor",
            bin,
        ])
        .current_dir(&repo)
        .env("XDG_CONFIG_HOME", &config_home)
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .status()
        .expect("run parity capture");
    assert!(capture.success(), "parity capture failed");

    let baseline = repo.join("tests/parity/baseline");
    let diff = Command::new(repo.join(".venv/bin/python"))
        .args([
            "-m",
            "tests.parity",
            "diff",
            baseline.to_str().expect("baseline utf8"),
            cand.to_str().expect("candidate utf8"),
        ])
        .current_dir(&repo)
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .status()
        .expect("run parity diff");
    assert!(diff.success(), "parity diff RED (see output above)");
}

/// Dumps query rows as a list of column→value dicts, mirroring the
/// `capture.py` shape (diff re-parses the JSON, so layout is irrelevant).
fn dump_rows(db: &Path, out: &Path, sql: &str) -> Result<(), Box<dyn std::error::Error>> {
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

/// Dumps the schema in `capture.py` shape: per-table column rows plus the
/// index SQL from sqlite_master.
fn dump_schema(db: &Path, out: &Path) -> Result<(), Box<dyn std::error::Error>> {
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
/// produced in the Python era (the schema has no blob columns).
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
