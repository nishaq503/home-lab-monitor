//! Port of `tests/parity/test_stub_basalt.py`: the Stub-Basalt fixture
//! server serves recorded Basalt responses byte-for-byte, and the fixtures
//! cover every family the production collector consumes.

use std::io::{BufRead, BufReader};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::LazyLock;

use home_lab_monitor::stub::StubServer;

fn fixtures_dir() -> std::path::PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/parity/fixtures")
}

/// The shared in-process stub (the Python era's `setUpClass`).
static STUB: LazyLock<StubServer> =
    LazyLock::new(|| StubServer::start(&fixtures_dir(), "127.0.0.1").expect("stub server"));

fn stub() -> &'static StubServer {
    &STUB
}

/// The four monitored endpoints (path as requested → fixture file).
const ROUTES: &[(&str, &str)] = &[
    ("/metrics?format=prometheus", "metrics.prom"),
    ("/v1/status", "status.json"),
    ("/slots", "slots.json"),
    ("/api/monitor", "monitor.json"),
];

/// The five label-sliced families the spec names
/// (research: rewrite-backend-estimate.md).
const SLICED: &[(&str, &str, &[&str])] = &[
    (
        "basalt_gpu_memory_part_bytes",
        "part",
        &["experts", "kv", "other"],
    ),
    (
        "basalt_ram_part_bytes",
        "part",
        &["experts", "page_cache", "other"],
    ),
    (
        "basalt_expert_lookups_total",
        "tier",
        &["vram", "ram", "ssd", "peer"],
    ),
    ("basalt_kv_refused_total", "reason", &["admit", "grow"]),
    ("basalt_queue_refused_total", "reason", &["full", "timeout"]),
];

fn metric_lines() -> Vec<String> {
    let text = std::fs::read_to_string(fixtures_dir().join("metrics.prom")).expect("metrics.prom");
    text.lines()
        .filter(|ln| !ln.is_empty() && !ln.starts_with('#'))
        .map(str::to_owned)
        .collect()
}

#[test]
fn serves_the_four_monitored_endpoints_byte_for_byte() {
    let base = stub().url();
    for (path, fixture) in ROUTES {
        let served: Vec<u8> = ureq::get(format!("{base}{path}"))
            .call()
            .expect("GET request")
            .body_mut()
            .read_to_vec()
            .expect("read body");
        assert_eq!(
            served,
            std::fs::read(fixtures_dir().join(fixture)).expect("fixture bytes"),
            "{path}"
        );
    }
}

/// Guards the spawned stub: killed and reaped when the test ends, even on
/// panic.
struct StubGuard(Child);

impl Drop for StubGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn stub_subcommand_prints_url_and_serves() {
    let child = Command::new(env!("CARGO_BIN_EXE_home-lab-monitor"))
        .args([
            "stub",
            "--fixtures",
            fixtures_dir().to_str().expect("fixtures path utf8"),
        ])
        .stdout(Stdio::piped())
        .spawn()
        .expect("spawn stub subcommand");
    let mut guard = StubGuard(child);
    let mut url = String::new();
    BufReader::new(guard.0.stdout.take().expect("piped stdout"))
        .read_line(&mut url)
        .expect("stub url line");
    let url = url.trim().to_owned();
    let url_re = regex::Regex::new(r"^http://127\.0\.0\.1:\d+$").expect("url regex");
    assert!(url_re.is_match(&url), "unexpected stub url: {url}");
    let served: Vec<u8> = ureq::get(format!("{url}/v1/status"))
        .call()
        .expect("GET /v1/status")
        .body_mut()
        .read_to_vec()
        .expect("read body");
    assert_eq!(
        served,
        std::fs::read(fixtures_dir().join("status.json")).expect("status.json bytes")
    );
}

#[test]
fn metrics_fixture_covers_every_consumed_family() {
    let collector_rs =
        std::fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join("src/collector.rs"))
            .expect("collector.rs");
    // Production code only: the unit tests below `#[cfg(test)]` name
    // synthetic families.
    let prod = collector_rs
        .split("#[cfg(test)]")
        .next()
        .expect("split on cfg(test)");
    let family_re = regex::Regex::new(r#""(basalt_[a-z_]+)""#).expect("family regex");
    let consumed: std::collections::BTreeSet<String> = family_re
        .captures_iter(prod)
        .map(|c| c[1].to_owned())
        .collect();
    assert_eq!(
        consumed.len(),
        35,
        "spec #13 pins 35 consumed basalt_* families"
    );
    let served: std::collections::BTreeSet<String> = metric_lines()
        .iter()
        .map(|ln| {
            ln.split_whitespace()
                .next()
                .expect("metric line")
                .split('{')
                .next()
                .expect("family name")
                .to_owned()
        })
        .collect();
    let missing: Vec<&String> = consumed.difference(&served).collect();
    assert!(
        missing.is_empty(),
        "fixture missing consumed families: {missing:?}"
    );
}

#[test]
fn metrics_fixture_covers_every_label_slice() {
    let label_re = regex::Regex::new(r#"(\w+)="([^"]*)""#).expect("label regex");
    let mut seen: std::collections::BTreeMap<(String, String), std::collections::BTreeSet<String>> =
        std::collections::BTreeMap::new();
    for ln in metric_lines() {
        let Some((name, rest)) = ln.split_once('{') else {
            continue;
        };
        if !SLICED.iter().any(|(family, _, _)| *family == name) {
            continue;
        }
        for caps in label_re.captures_iter(rest) {
            seen.entry((name.to_owned(), caps[1].to_owned()))
                .or_default()
                .insert(caps[2].to_owned());
        }
    }
    for &(family, label, values) in SLICED {
        let got = seen
            .get(&(family.to_owned(), label.to_owned()))
            .cloned()
            .unwrap_or_default();
        let missing: Vec<&str> = values
            .iter()
            .copied()
            .filter(|v| !got.contains(*v))
            .collect();
        assert!(
            missing.is_empty(),
            "{family} {{{label}=…}} missing: {missing:?}"
        );
    }
}
