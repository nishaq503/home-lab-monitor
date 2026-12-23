//! Port of `tests/test_footprint.py`: the footprint-trend sampler
//! (ticket #23) driven as the binary's `sample`/`measure` subcommands
//! against a fake procfs tree and a throwaway HTTP server; nothing
//! here touches a real process tree.

use std::path::Path;
use std::process::Command;

use serde_json::{Value, json};

const SMAPS_TEMPLATE: &str = "00400000-7f8e12345000 ---p 00000000 00:00 0\n\
     Size:             123456 kB\n\
     Rss:               50000 kB\n\
     Pss:               {pss} kB\n\
     Pss_Dirty:         40000 kB\n\
     Shared_Clean:       5000 kB\n\
     Shared_Dirty:       1000 kB\n\
     Private_Clean:     {private_clean} kB\n\
     Private_Dirty:     {private_dirty} kB\n\
     Anonymous:         45000 kB\n";

fn write_proc(
    root: &Path,
    pid: i64,
    ppid: i64,
    comm: &str,
    pss: i64,
    private_clean: i64,
    private_dirty: i64,
) {
    let proc = root.join(pid.to_string());
    std::fs::create_dir_all(&proc).expect("proc dir");
    std::fs::write(
        proc.join("stat"),
        format!("{pid} ({comm}) S {ppid} 0 0 -1 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0"),
    )
    .expect("stat");
    std::fs::write(
        proc.join("smaps_rollup"),
        SMAPS_TEMPLATE
            .replace("{pss}", &pss.to_string())
            .replace("{private_clean}", &private_clean.to_string())
            .replace("{private_dirty}", &private_dirty.to_string()),
    )
    .expect("smaps_rollup");
}

fn run_bin(args: &[&str]) -> (Option<i32>, String, String) {
    let out = Command::new(env!("CARGO_BIN_EXE_home-lab-monitor"))
        .args(args)
        .output()
        .expect("run binary");
    (
        out.status.code(),
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

/// A throwaway server answering 200 to any GET (the Python era's
/// `_ReadyHandler`); one request is the contract — `wait_ready`'s
/// first probe succeeds, then the thread ends and the port closes.
fn ready_server() -> u16 {
    let server = tiny_http::Server::http("127.0.0.1:0").expect("server");
    let port = match server.server_addr() {
        tiny_http::ListenAddr::IP(addr) => addr.port(),
        tiny_http::ListenAddr::Unix(_) => panic!("unix listen"),
    };
    std::thread::spawn(move || {
        for request in server.incoming_requests().take(1) {
            let _ = request.respond(
                tiny_http::Response::from_data(b"ok".to_vec())
                    .with_header(
                        tiny_http::Header::from_bytes("Content-Length", "2").expect("header"),
                    )
                    .with_status_code(200),
            );
        }
    });
    port
}

#[test]
fn sample_sums_tree_pss_and_private_rss() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let root = tmp.path().to_owned();
    write_proc(&root, 100, 1, "home-lab-monitor", 1000, 2000, 3000);
    write_proc(&root, 101, 100, "WebKitWebProcess", 2000, 0, 0);
    write_proc(&root, 102, 101, "WebKitNetworkProcess", 3000, 0, 0);
    write_proc(&root, 103, 100, "WebKit Web Process", 4000, 0, 0);
    write_proc(&root, 200, 1, "unrelated", 999999, 0, 0);
    let (code, stdout, stderr) = run_bin(&[
        "sample",
        "--pid",
        "100",
        "--root",
        root.to_str().expect("utf8"),
    ]);
    assert_eq!(code, Some(0), "{stderr}");
    let payload: Value = serde_json::from_str(&stdout).expect("json");
    assert_eq!(payload["tree_pss_kib"], json!(10000));
    assert_eq!(payload["private_rss_kib"], json!(5000));
    assert_eq!(payload["pids"], json!([100, 101, 102, 103]));
}

#[test]
fn sample_skips_child_vanished_midwalk() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let root = tmp.path().to_owned();
    write_proc(&root, 100, 1, "home-lab-monitor", 1000, 10, 10);
    write_proc(&root, 101, 100, "WebKitWebProcess", 2000, 0, 0);
    std::fs::remove_file(root.join("101").join("smaps_rollup")).expect("unlink");
    let (code, stdout, stderr) = run_bin(&[
        "sample",
        "--pid",
        "100",
        "--root",
        root.to_str().expect("utf8"),
    ]);
    assert_eq!(code, Some(0), "{stderr}");
    let payload: Value = serde_json::from_str(&stdout).expect("json");
    assert_eq!(payload["tree_pss_kib"], json!(1000));
}

#[test]
fn sample_missing_main_process_fails() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let (code, _, stderr) = run_bin(&[
        "sample",
        "--pid",
        "999",
        "--root",
        tmp.path().to_str().expect("utf8"),
    ]);
    assert_ne!(code, Some(0));
    assert!(stderr.contains("999"), "{stderr}");
}

#[test]
fn measure_waits_idles_and_medians() {
    let port = ready_server();
    let tmp = tempfile::tempdir().expect("tempdir");
    let root = tmp.path().to_owned();
    write_proc(&root, 100, 1, "home-lab-monitor", 1000, 20, 30);
    write_proc(&root, 101, 100, "WebKitWebProcess", 2000, 0, 0);
    let (code, stdout, stderr) = run_bin(&[
        "measure",
        "--pid",
        "100",
        "--root",
        root.to_str().expect("utf8"),
        "--url",
        &format!("http://127.0.0.1:{port}/"),
        "--wait",
        "0",
        "--samples",
        "3",
        "--ready-timeout",
        "10",
    ]);
    assert_eq!(code, Some(0), "{stderr}");
    let payload: Value = serde_json::from_str(&stdout).expect("json");
    assert_eq!(payload["median_tree_pss_kib"], json!(3000));
    assert_eq!(payload["median_private_rss_kib"], json!(50));
    assert_eq!(payload["tree_pss_kib"], json!([3000, 3000, 3000]));
    assert_eq!(payload["private_rss_kib"].as_array().map(Vec::len), Some(3));
    assert_eq!(payload["wait_s"].as_f64(), Some(0.0));
    assert!(payload["ready_s"].as_f64().is_some_and(|v| v >= 0.0));
}

#[test]
fn measure_fails_when_dashboard_never_ready() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let (code, _, stderr) = run_bin(&[
        "measure",
        "--pid",
        "1",
        "--root",
        tmp.path().to_str().expect("utf8"),
        "--url",
        "http://127.0.0.1:9/",
        "--wait",
        "0",
        "--samples",
        "1",
        "--ready-timeout",
        "2",
    ]);
    assert_ne!(code, Some(0));
    assert!(stderr.contains("not ready"), "{stderr}");
}
