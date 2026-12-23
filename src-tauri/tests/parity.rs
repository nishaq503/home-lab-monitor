//! Parity harness integration tests (issue #54 ports the Python-era
//! harness): harvest one pass from stub Basalt through the registered
//! engine collector, persist it via the Rust store, dump the same `db/`
//! files the capture runner writes, and diff against the committed
//! baseline with `--db-only`; and the API half: drive the Rust binary
//! through the Rust capture runner against StubBasalt, then diff the full
//! bundle (api/ + db/ + schema) against the committed baseline — captured
//! from the Rust binary at #66 (engine-keyed contract); Python-era bytes
//! before that.

use home_lab_monitor::{collector, store};

mod common;
use common::baseline_dir;
use common::capture::{CaptureOptions, capture_bundle, dump_rows, dump_schema};
use common::diff::diff_bundles;
use common::fixtures_dir;

#[test]
fn harvest_matches_baseline() {
    // 1. Stand up the Rust stub Basalt; harvest one pass from it through
    //    the runtime registry.
    let stub = home_lab_monitor::stub::StubServer::start(&fixtures_dir(), "127.0.0.1")
        .expect("stub server");
    let engine = collector::create("basalt", stub.url(), 3.0).expect("create collector");
    let harvest = engine.harvest().expect("harvest");
    assert!(!harvest.turns.is_empty(), "stub served no turns");

    // 2. Persist through the Rust store.
    let tmp = tempfile::tempdir().expect("tempdir");
    let db = tmp.path().join("monitor.db");
    let st = store::Store::open(&db, "parity-node", &["basalt"]).expect("open store");
    st.record_tick(engine.name(), &harvest.tick)
        .expect("record tick");
    st.upsert_turns(&harvest.turns).expect("upsert turns");
    drop(st);

    // 3. Dump the same db/ files the capture runner writes.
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

    // 4. Diff against the committed baseline; --db-only skips the API half.
    let diffs = diff_bundles(&baseline_dir(), &cand, true);
    assert!(diffs.is_empty(), "parity diff RED:\n{}", diffs.join("\n"));
}

/// API half of parity: drive the Rust binary through the capture runner
/// against StubBasalt, then diff the full bundle against the committed
/// baseline. Since bare invocation is the desktop shell, the capture
/// passes `--headless`. `XDG_CONFIG_HOME` is isolated so a system
/// `config.toml` cannot leak into the run.
#[test]
fn api_matches_baseline() {
    let work = tempfile::tempdir().expect("tempdir");
    let cand = work.path().join("candidate");
    let config_home = work.path().join("config");
    std::fs::create_dir_all(&config_home).expect("config home");

    capture_bundle(
        &cand,
        &CaptureOptions {
            monitor: vec![
                env!("CARGO_BIN_EXE_home-lab-monitor").to_owned(),
                "--headless".to_owned(),
            ],
            tick_s: 0.5,
            min_ticks: 3,
            timeout_s: 30.0,
            host: "127.0.0.1".to_owned(),
            config_home: Some(config_home),
        },
    )
    .expect("parity capture");

    let diffs = diff_bundles(&baseline_dir(), &cand, false);
    assert!(diffs.is_empty(), "parity diff RED:\n{}", diffs.join("\n"));
}
