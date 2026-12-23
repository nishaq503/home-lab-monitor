//! Idle-footprint sampler (ticket #23): tree PSS via `smaps_rollup`
//! summed over the process tree, main-process private RSS secondary.
//! Port of `scripts/footprint.py` (issue #54) — the binary grows
//! `sample` and `measure` subcommands that the nightly footprint trend
//! (`.github/workflows/footprint.yml`) and the per-release checklist
//! drive.
//!
//! Method (docs/research/freeze-python-backend.md, the #3/#12 spike
//! convention): read-only against procfs (or a fake root in tests);
//! nothing touches the monitored app's state.

use std::collections::BTreeMap;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use serde_json::{Value, json};

/// Parse `smaps_rollup` `Key:  N kB` lines into a KiB map.
fn parse_rollup(text: &str) -> BTreeMap<String, i64> {
    let mut fields = BTreeMap::new();
    for line in text.lines() {
        let Some((key, rest)) = line.split_once(':') else {
            continue;
        };
        let rest = rest.trim();
        if let Some(num) = rest.strip_suffix(" kB") {
            if let Ok(value) = num.trim().parse::<i64>() {
                fields.insert(key.trim().to_owned(), value);
            }
        }
    }
    fields
}

fn read_rollup(root: &Path, pid: i64) -> std::io::Result<BTreeMap<String, i64>> {
    let path = root.join(pid.to_string()).join("smaps_rollup");
    Ok(parse_rollup(&std::fs::read_to_string(path)?))
}

/// `pid` plus all descendants, via the ppid field of every stat file.
///
/// `comm` may contain spaces and parentheses, so the numeric fields
/// start after the LAST `)`. Processes that exit mid-walk are skipped:
/// the tree is a snapshot, races are noise.
fn process_tree(root: &Path, pid: i64) -> std::io::Result<Vec<i64>> {
    let mut children: BTreeMap<i64, Vec<i64>> = BTreeMap::new();
    for entry in std::fs::read_dir(root)? {
        let entry = entry?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.is_empty() || !name.bytes().all(|b| b.is_ascii_digit()) {
            continue;
        }
        let Ok(child_pid) = name.parse::<i64>() else {
            continue;
        };
        let Ok(stat) = std::fs::read_to_string(entry.path().join("stat")) else {
            continue; // exited mid-walk
        };
        let Some(close) = stat.rfind(')') else {
            continue;
        };
        let Some(fields_str) = stat.get(close + 2..) else {
            continue;
        };
        let fields: Vec<&str> = fields_str.split_whitespace().collect();
        if let Some(ppid) = fields.get(1).and_then(|f| f.parse::<i64>().ok()) {
            children.entry(ppid).or_default().push(child_pid);
        }
    }
    let mut found = Vec::new();
    let mut stack = vec![pid];
    while let Some(current) = stack.pop() {
        found.push(current);
        if let Some(kids) = children.get(&current) {
            stack.extend(kids.iter().copied());
        }
    }
    found.sort_unstable();
    Ok(found)
}

/// One measurement: tree PSS, main-process private RSS, tree pids.
///
/// # Errors
///
/// A vanished main process (or an unreadable procfs root) is a hard
/// error; children that exit between walk and read are skipped.
pub fn sample(root: &Path, pid: i64) -> Result<Value, String> {
    let pids = process_tree(root, pid).map_err(|e| format!("footprint: {e}"))?;
    let main = read_rollup(root, pid).map_err(|e| format!("footprint: pid {pid}: {e}"))?;
    let mut tree_pss = 0;
    for member in &pids {
        if let Ok(fields) = read_rollup(root, *member) {
            tree_pss += fields.get("Pss").copied().unwrap_or(0);
        }
    }
    Ok(json!({
        "pid": pid,
        "tree_pss_kib": tree_pss,
        "private_rss_kib": main.get("Private_Clean").copied().unwrap_or(0)
            + main.get("Private_Dirty").copied().unwrap_or(0),
        "pids": pids,
    }))
}

/// Seconds until `url` answers 200.
///
/// # Errors
///
/// The deadline passed without a 200.
fn wait_ready(url: &str, timeout_s: f64) -> Result<f64, String> {
    let agent: ureq::Agent = ureq::Agent::config_builder()
        .timeout_global(Some(Duration::from_secs(5)))
        .build()
        .into();
    let start = Instant::now();
    let deadline = Duration::from_secs_f64(timeout_s);
    loop {
        if let Ok(response) = agent.get(url).call() {
            if response.status() == 200 {
                return Ok(start.elapsed().as_secs_f64());
            }
        }
        if start.elapsed() >= deadline {
            return Err(format!("dashboard {url} not ready within {timeout_s}s"));
        }
        std::thread::sleep(Duration::from_secs(1));
    }
}

/// Median of `values`, matching `statistics.median`: the middle value
/// for odd counts, the mean of the two middle values for even counts.
fn median(values: &[i64]) -> Value {
    let mut sorted = values.to_vec();
    sorted.sort_unstable();
    let n = sorted.len();
    if n % 2 == 1 {
        json!(sorted[n / 2])
    } else {
        // The even case is a float even when it divides evenly.
        // i64 → f64 goes through the checked conversion: `f64::from`
        // has no i64 impl, and tree PSS in KiB fits i32 with room.
        let mid = |v: i64| f64::from(i32::try_from(v).unwrap_or_default());
        json!((mid(sorted[n / 2 - 1]) + mid(sorted[n / 2])) / 2.0)
    }
}

fn summarize(samples: &[Value]) -> Value {
    let pss: Vec<i64> = samples
        .iter()
        .map(|s| s["tree_pss_kib"].as_i64().unwrap_or(0))
        .collect();
    let rss: Vec<i64> = samples
        .iter()
        .map(|s| s["private_rss_kib"].as_i64().unwrap_or(0))
        .collect();
    json!({
        "median_tree_pss_kib": median(&pss),
        "median_private_rss_kib": median(&rss),
        "tree_pss_kib": pss,
        "private_rss_kib": rss,
        "pids": samples.last().map_or(Value::Null, |s| s["pids"].clone()),
    })
}

/// Wait for the dashboard, idle `wait_s`, then median `samples_n`
/// samples.
///
/// # Errors
///
/// Propagates [`wait_ready`] and [`sample`] failures.
pub fn measure(
    root: &Path,
    pid: i64,
    url: &str,
    wait_s: f64,
    samples_n: usize,
    ready_timeout_s: f64,
) -> Result<Value, String> {
    let ready_s = wait_ready(url, ready_timeout_s)?;
    std::thread::sleep(Duration::from_secs_f64(wait_s));
    let mut samples = Vec::with_capacity(samples_n);
    for _ in 0..samples_n {
        samples.push(sample(root, pid)?);
    }
    let mut out = json!({
        "ready_s": (ready_s * 10.0).round() / 10.0,
        "wait_s": wait_s,
    });
    if let (Value::Object(map), Value::Object(summary)) = (&mut out, summarize(&samples)) {
        map.extend(summary);
    }
    Ok(out)
}

fn parse_args(args: &[String]) -> Result<BTreeMap<String, String>, String> {
    let mut flags = BTreeMap::new();
    let mut i = 0;
    while i < args.len() {
        let flag = args[i].as_str();
        if !flag.starts_with("--") {
            return Err(format!("footprint: unexpected argument {flag}"));
        }
        let value = args
            .get(i + 1)
            .ok_or_else(|| format!("footprint: {flag} needs a value"))?;
        flags.insert(flag.trim_start_matches('-').to_owned(), value.clone());
        i += 2;
    }
    Ok(flags)
}

fn flag_value<'a>(flags: &'a BTreeMap<String, String>, key: &str) -> Result<&'a str, String> {
    flags
        .get(key)
        .map(String::as_str)
        .ok_or_else(|| format!("footprint: --{key} is required"))
}

fn flag_f64(flags: &BTreeMap<String, String>, key: &str, default: f64) -> Result<f64, String> {
    match flags.get(key) {
        Some(v) => v
            .parse()
            .map_err(|_| format!("footprint: --{key} is not a number: {v}")),
        None => Ok(default),
    }
}

fn flag_usize(
    flags: &BTreeMap<String, String>,
    key: &str,
    default: usize,
) -> Result<usize, String> {
    match flags.get(key) {
        Some(v) => v
            .parse()
            .map_err(|_| format!("footprint: --{key} is not a number: {v}")),
        None => Ok(default),
    }
}

/// `sample` / `measure` subcommand entry (the Python-era argparse CLI):
/// parse flags, run the measurement, print the JSON result.
///
/// Measurement failures surface through the entry point's `Result`
/// contract (`Error: <message>` on stderr, exit 1). The `print_stdout`
/// and `exit` lints keep this function off the printing macros, so the
/// JSON goes out via a raw stdout write.
///
/// # Errors
///
/// Missing, unknown, or invalid flags, or a failed measurement.
pub fn cmd_footprint(args: &[String]) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let command = args.first().map(String::as_str).unwrap_or("");
    let rest: &[String] = args.get(1..).unwrap_or(&[]);
    let flags = parse_args(rest)?;
    let pid_str = flag_value(&flags, "pid")?;
    let pid: i64 = pid_str
        .parse()
        .map_err(|_| format!("footprint: --pid is not a number: {pid_str}"))?;
    let root = PathBuf::from(flags.get("root").map_or("/proc", String::as_str));
    let result = match command {
        "sample" => sample(&root, pid)?,
        "measure" => {
            let url = flag_value(&flags, "url")?.to_owned();
            let wait_s = flag_f64(&flags, "wait", 60.0)?;
            let samples_n = flag_usize(&flags, "samples", 3)?;
            let ready_timeout_s = flag_f64(&flags, "ready-timeout", 120.0)?;
            if samples_n < 1 {
                return Err("--samples must be >= 1".into());
            }
            measure(&root, pid, &url, wait_s, samples_n, ready_timeout_s)?
        }
        other => return Err(format!("footprint: unknown subcommand {other}").into()),
    };
    let mut stdout = std::io::stdout();
    stdout.write_all(serde_json::to_string(&result)?.as_bytes())?;
    stdout.write_all(b"\n")?;
    stdout.flush()?;
    Ok(())
}
