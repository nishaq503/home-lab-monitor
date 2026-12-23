//! Port of `tests/parity/test_diff.py`: two real captures must be green;
//! mutations must be caught; ADR-0002 seam divergences whitelisted.
//!
//! The diff tests drive the real monitor: the debug binary
//! (`CARGO_BIN_EXE_home-lab-monitor`), captured twice into shared bundles
//! (the Python era's `setUpClass`); each mutation test copies bundle `a`
//! into its own directory first — test threads run in parallel, so every
//! mutation gets a unique name.

use std::path::{Path, PathBuf};
use std::sync::LazyLock;

use serde_json::{Value, json};

#[allow(dead_code)] // each test binary uses a subset of the shared harness
mod common;
use common::capture::{CaptureOptions, capture_bundle};
use common::diff::diff_bundles;

/// The diff tests drive the real monitor: tick 0.2, min_ticks 2 (the
/// Python-era `_OPTS`).
fn opts() -> CaptureOptions {
    CaptureOptions {
        monitor: vec![
            env!("CARGO_BIN_EXE_home-lab-monitor").to_owned(),
            "--headless".to_owned(),
        ],
        tick_s: 0.2,
        min_ticks: 2,
        timeout_s: 30.0,
        host: "127.0.0.1".to_owned(),
        config_home: None,
    }
}

/// Two independent real captures (different ts, tick count, file sizes),
/// taken once per test-binary run.
struct Shared {
    tmp: tempfile::TempDir,
    a: PathBuf,
    b: PathBuf,
}

static SHARED: LazyLock<Shared> = LazyLock::new(|| {
    let tmp = tempfile::tempdir().expect("tempdir");
    let a = tmp.path().join("a");
    let b = tmp.path().join("b");
    capture_bundle(&a, &opts()).expect("capture a");
    capture_bundle(&b, &opts()).expect("capture b");
    Shared { tmp, a, b }
});

fn shared() -> &'static Shared {
    &SHARED
}

/// Copy bundle `a` into a uniquely named directory under the shared tempdir
/// (the Python-era `_mutated`).
fn mutated(name: &str) -> PathBuf {
    let p = shared().tmp.path().join(name);
    let _ = std::fs::remove_dir_all(&p);
    copy_tree(&shared().a, &p);
    p
}

fn copy_tree(src: &Path, dst: &Path) {
    std::fs::create_dir_all(dst).expect("copy dst");
    for entry in std::fs::read_dir(src).expect("read src") {
        let entry = entry.expect("dir entry");
        let target = dst.join(entry.file_name());
        if entry.path().is_dir() {
            copy_tree(&entry.path(), &target);
        } else {
            std::fs::copy(&entry.path(), &target).expect("copy file");
        }
    }
}

fn load(path: &Path) -> Value {
    serde_json::from_str(&std::fs::read_to_string(path).expect("read bundle file"))
        .expect("bundle file parses")
}

fn save(path: &Path, obj: &Value) {
    std::fs::write(
        path,
        format!("{}\n", serde_json::to_string_pretty(obj).expect("pretty")),
    )
    .expect("write bundle file");
}

fn strip_node(rows: &mut Value) {
    if let Some(list) = rows.as_array_mut() {
        for row in list.iter_mut() {
            if let Some(map) = row.as_object_mut() {
                map.remove("node");
            }
        }
    }
}

#[test]
fn two_real_captures_are_green() {
    assert!(diff_bundles(&shared().a, &shared().b, false).is_empty());
}

#[test]
fn db_only_diffs_rows_and_schema_without_meta() {
    // Ticket #16: a store-only core run has no monitor — the candidate
    // lacks meta/api.
    let p = mutated("db-only-cand");
    std::fs::remove_dir_all(p.join("api")).expect("rm api");
    std::fs::remove_file(p.join("meta.json")).expect("rm meta.json");
    assert!(diff_bundles(&shared().a, &p, true).is_empty());
    // Full mode still requires the monitor-run metadata.
    assert!(
        diff_bundles(&shared().a, &p, false)
            .iter()
            .any(|d| d.contains("meta"))
    );
    // Row mutations stay caught in db_only mode.
    let mut rows = load(&p.join("db/ticks.json"));
    for row in rows.as_array_mut().expect("ticks rows").iter_mut() {
        row["gpu_used"] = json!(1.0);
    }
    save(&p.join("db/ticks.json"), &rows);
    assert!(
        diff_bundles(&shared().a, &p, true)
            .iter()
            .any(|d| d.contains("gpu_used"))
    );
}

#[test]
fn value_mutation_is_red() {
    let p = mutated("mut-value");
    let mut rows = load(&p.join("db/ticks.json"));
    for row in rows.as_array_mut().expect("ticks rows").iter_mut() {
        row["gpu_used"] = json!(1.0);
    }
    save(&p.join("db/ticks.json"), &rows);
    let diffs = diff_bundles(&shared().a, &p, false);
    assert!(!diffs.is_empty());
    assert!(diffs.iter().any(|d| d.contains("gpu_used")), "{diffs:?}");
}

#[test]
fn seam_divergences_are_whitelisted() {
    // ADR-0002 reserved divergences: node column, composite PKs, node_name
    // API field, meta table; ADR-0005/spec #66: the engine-keyed `ticks`
    // snapshot field; #82: the additive `audit` table and snapshot feed.
    // The Rust candidate carries them all; strip them from a base copy to
    // simulate the older bundle the whitelist was reserved against.
    let p = mutated("mut-seam");
    for file in ["db/ticks.json", "db/turns.json"] {
        let mut doc = load(&p.join(file));
        strip_node(&mut doc);
        save(&p.join(file), &doc);
    }
    let mut api_turns = load(&p.join("api/turns.json"));
    if let Some(turns) = api_turns.get_mut("turns") {
        strip_node(turns);
    }
    save(&p.join("api/turns.json"), &api_turns);

    let mut snap = load(&p.join("api/snapshot.json"));
    if let Some(map) = snap.as_object_mut() {
        map.remove("node_name");
        map.remove("ticks");
        map.remove("audit");
    }
    if let Some(tick) = snap.get_mut("tick") {
        if let Some(map) = tick.as_object_mut() {
            map.remove("node");
        }
    }
    save(&p.join("api/snapshot.json"), &snap);

    let mut schema = load(&p.join("db/schema.json"));
    for table in ["ticks", "turns"] {
        let cols = schema
            .get_mut("tables")
            .and_then(|t| t.get_mut(table))
            .and_then(|t| t.get_mut("columns"))
            .and_then(Value::as_array_mut)
            .expect("table columns");
        cols.retain(|c| {
            c.as_array().and_then(|a| a.first()).and_then(Value::as_str) != Some("node")
        });
    }
    if let Some(tables) = schema.get_mut("tables").and_then(Value::as_object_mut) {
        tables.remove("meta");
        tables.remove("audit");
    }
    save(&p.join("db/schema.json"), &schema);

    assert!(diff_bundles(&p, &shared().a, false).is_empty());
}

#[test]
fn undeclared_schema_change_is_red() {
    let p = mutated("mut-schema");
    let mut schema = load(&p.join("db/schema.json"));
    let cols = schema
        .get_mut("tables")
        .and_then(|t| t.get_mut("ticks"))
        .and_then(|t| t.get_mut("columns"))
        .and_then(Value::as_array_mut)
        .expect("ticks columns");
    let mut found = false;
    for col in cols.iter_mut() {
        if col
            .as_array()
            .and_then(|a| a.first())
            .and_then(Value::as_str)
            == Some("prefill_tok_s")
        {
            // REAL → TEXT
            col.as_array_mut().expect("column row")[1] = json!("TEXT");
            found = true;
            break;
        }
    }
    save(&p.join("db/schema.json"), &schema);
    assert!(found, "prefill_tok_s column not found");
    let diffs = diff_bundles(&shared().a, &p, false);
    assert!(
        diffs.iter().any(|d| d.contains("prefill_tok_s")),
        "{diffs:?}"
    );
}

#[test]
fn undeclared_api_field_is_red() {
    let p = mutated("mut-api");
    let mut snap = load(&p.join("api/snapshot.json"));
    snap.get_mut("monitor")
        .and_then(Value::as_object_mut)
        .expect("monitor object")
        .insert("extra".to_owned(), json!(1));
    save(&p.join("api/snapshot.json"), &snap);
    let diffs = diff_bundles(&shared().a, &p, false);
    assert!(diffs.iter().any(|d| d.contains("extra")), "{diffs:?}");
}

#[test]
fn fixture_mismatch_is_red() {
    let p = mutated("mut-fixture");
    let mut meta = load(&p.join("meta.json"));
    meta.get_mut("fixture_sha256")
        .and_then(Value::as_object_mut)
        .expect("fixture_sha256 object")
        .insert("status.json".to_owned(), json!("0".repeat(64)));
    save(&p.join("meta.json"), &meta);
    let diffs = diff_bundles(&shared().a, &p, false);
    assert!(
        diffs.iter().any(|d| d.to_lowercase().contains("fixture")),
        "{diffs:?}"
    );
}
