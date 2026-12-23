//! Diff runner (port of `tests/parity/diff.py`): compares two capture
//! bundles; empty divergence list = green.
//!
//! Two layers of tolerance, both explicit:
//!
//! 1. Run-dependent artifacts are normalized away — wall-clock timestamps,
//!    file sizes, and tick counts that vary with run duration. Two correct
//!    runs of the same monitor never agree on those, so they carry no
//!    parity signal.
//! 2. The seam divergences reserved by ADR-0002 and the engine dimension
//!    (ADR-0005/spec #59, #66, #74) are whitelisted: the `node`/`engine`
//!    columns on rows, the additive quantile columns, composite PKs, the
//!    additive `node_name` API field, the additive per-engine `engines`
//!    liveness map under `monitor` (run-dependent state; its contract is
//!    unit-tested in `collector.rs`), and the `meta` table. Everything
//!    else is compared exactly.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::path::Path;

use home_lab_monitor::store::QUANTILE_COLUMNS;
use serde_json::Value;

/// Run-dependent fields per bundle file, as paths into the JSON document.
const VOLATILE: &[(&str, &[&[&str]])] = &[
    (
        "api/snapshot.json",
        &[
            &["now"],
            &["monitor", "last_ok_at"],
            &["monitor", "age_s"],
            // spec #74: the additive per-engine liveness map is
            // run-dependent (up/age at capture time) — the frozen keys
            // around it carry the parity signal.
            &["monitor", "engines"],
            &["tick", "ts"],
            &["db", "file_bytes"],
            &["db", "ticks"],
            &["db", "oldest_ts"],
            &["db", "newest_ts"],
        ],
    ),
    (
        "api/db.json",
        &[&["file_bytes"], &["ticks"], &["oldest_ts"], &["newest_ts"]],
    ),
    (
        "api/prune_estimate.json",
        &[&["total_rows"], &["file_bytes"]],
    ),
    ("api/prune.json", &[&["bytes_before"], &["bytes_after"]]),
];

const API_FILES: &[&str] = &[
    "api/snapshot.json",
    "api/history.json",
    "api/turns.json",
    "api/db.json",
    "api/prune_estimate.json",
    "api/prune.json",
];
const ROW_FILES: &[&str] = &["db/ticks.json", "db/turns.json"];

/// Tables whitelisted as additive schema divergences: ADR-0002 `meta`,
/// #82 `audit`, #89 `alerts`, #98 `model_usage` (the committed baseline
/// predates them).
const RESERVED_TABLES: [&str; 4] = ["meta", "audit", "alerts", "model_usage"];

fn load(path: &Path) -> Result<Value, String> {
    let text = std::fs::read_to_string(path).map_err(|e| e.to_string())?;
    serde_json::from_str(&text).map_err(|e| e.to_string())
}

/// Canonical string for dedupe/sort identity. serde_json maps are
/// BTreeMap-backed, so serialization is key-sorted — the Python-era
/// `json.dumps(sort_keys=True)` role; `arbitrary_precision` keeps number
/// spellings stable, matching the Python-era canonical form.
fn canonical(v: &Value) -> String {
    v.to_string()
}

/// Delete `obj[parts]` in place, if present; non-object ancestors are a
/// no-op (the Python era walked `obj.get(key)` the same way).
fn del_path(obj: &mut Value, parts: &[&str]) {
    let Some((key, rest)) = parts.split_first() else {
        return;
    };
    if rest.is_empty() {
        if let Some(map) = obj.as_object_mut() {
            map.remove(*key);
        }
        return;
    }
    if let Some(child) = obj.get_mut(*key) {
        del_path(child, rest);
    }
}

fn strip_obj_key(row: &mut Value, key: &str) {
    if let Some(map) = row.as_object_mut() {
        map.remove(key);
    }
}

fn strip_key(rows: &mut Value, key: &str) {
    if let Some(list) = rows.as_array_mut() {
        for row in list.iter_mut() {
            strip_obj_key(row, key);
        }
    }
}

/// Dedupe by canonical form, then sort by it (both stable; the Python-era
/// `_dedupe_sorted`).
fn dedupe_sorted(rows: &mut Value) {
    let Some(list) = rows.as_array() else {
        return;
    };
    let mut seen = BTreeSet::new();
    let mut uniq: Vec<Value> = Vec::new();
    for row in list {
        if seen.insert(canonical(row)) {
            uniq.push(row.clone());
        }
    }
    uniq.sort_by_key(canonical);
    *rows = Value::Array(uniq);
}

/// Structural equality with Python's numeric coercion: JSON numbers compare
/// by value across int/float spellings (`0` == `0.0`), everything else by
/// type and structure.
fn eq_json(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Number(x), Value::Number(y)) => match (x.as_i64(), y.as_i64()) {
            (Some(p), Some(q)) => p == q,
            _ => matches!((x.as_f64(), y.as_f64()), (Some(p), Some(q)) if p == q),
        },
        (Value::Null, Value::Null) => true,
        (Value::Bool(x), Value::Bool(y)) => x == y,
        (Value::String(x), Value::String(y)) => x == y,
        (Value::Array(xs), Value::Array(ys)) => {
            xs.len() == ys.len() && xs.iter().zip(ys).all(|(x, y)| eq_json(x, y))
        }
        (Value::Object(xo), Value::Object(yo)) => {
            xo.len() == yo.len()
                && xo
                    .iter()
                    .all(|(k, v)| yo.get(k).is_some_and(|w| eq_json(v, w)))
        }
        _ => false,
    }
}

fn deep_diff(a: &Value, b: &Value, path: &str, out: &mut Vec<String>, extra: &BTreeSet<&str>) {
    match (a, b) {
        (Value::Object(ma), Value::Object(mb)) => {
            let mut keys: Vec<&str> = ma.keys().map(String::as_str).collect();
            keys.sort();
            for k in keys {
                match mb.get(k) {
                    None => out.push(format!("{path}.{k}: missing in candidate")),
                    Some(v) => deep_diff(&ma[k], v, &format!("{path}.{k}"), out, extra),
                }
            }
            for k in mb.keys() {
                if !ma.contains_key(k) && !extra.contains(k.as_str()) {
                    out.push(format!("{path}.{k}: unexpected extra key in candidate"));
                }
            }
        }
        (Value::Array(la), Value::Array(lb)) => {
            if la.len() != lb.len() {
                out.push(format!("{path}: length {} != {}", la.len(), lb.len()));
            }
            for (i, (x, y)) in la.iter().zip(lb).enumerate() {
                deep_diff(x, y, &format!("{path}[{i}]"), out, extra);
            }
        }
        _ => {
            if !eq_json(a, b) {
                out.push(format!("{path}: {a} != {b}"));
            }
        }
    }
}

fn diff_api_file(rel: &str, a: &mut Value, b: &mut Value, out: &mut Vec<String>) {
    for (file, paths) in VOLATILE {
        if *file == rel {
            for parts in paths.iter() {
                del_path(a, parts);
                del_path(b, parts);
            }
        }
    }
    let mut extra = BTreeSet::new();
    if rel == "api/snapshot.json" {
        // ADR-0002: additive node_name field; the latest-tick row may carry
        // the node column. ADR-0005/spec #66: the additive engine-keyed
        // `ticks` map — its values' wall-clock `ts` is volatile like `tick`'s.
        extra.insert("node_name");
        extra.insert("ticks");
        // #82: the additive audit feed (recent management events) —
        // run-dependent like the liveness map; no verbs execute during
        // capture, and the feed's contract is unit-tested in server.rs.
        extra.insert("audit");
        // #86/spec #57 §Degradation: the additive `metrics_disabled`
        // monitor hint — null for Engines that report nothing (the
        // parity capture's Basalt stub among them); a metrics-off
        // Engine degrades in its own state, never into a parity diff.
        extra.insert("metrics_disabled");
        // #89: the additive `alerts` payload (thresholds / rules / ongoing
        // / recent) — no rule fires during capture (hold gates need 30-60s
        // and the stub counters are constant), so ongoing/recent are empty.
        extra.insert("alerts");
        // #91: the additive `pairing` payload (the pinned token
        // registry) — capture mints nothing, so it reads empty; its
        // contract is unit-tested in hub.rs/server.rs.
        extra.insert("pairing");
        for doc in [&mut *a, &mut *b] {
            if let Some(map) = doc.get_mut("tick").and_then(Value::as_object_mut) {
                map.remove("node");
                // The nine additive quantile columns (#94) post-date
                // the frozen baseline; the db rows strip them the
                // same way.
                for (col, _) in QUANTILE_COLUMNS.iter() {
                    map.remove(*col);
                }
            }
            if let Some(map) = doc.get_mut("ticks").and_then(Value::as_object_mut) {
                for value in map.values_mut() {
                    strip_obj_key(value, "ts");
                    // Same additive columns as the `tick` object above.
                    for (col, _) in QUANTILE_COLUMNS.iter() {
                        strip_obj_key(value, col);
                    }
                }
            }
        }
    } else if rel == "api/turns.json" {
        if let Some(turns) = a.get_mut("turns") {
            strip_key(turns, "node");
        }
        if let Some(turns) = b.get_mut("turns") {
            strip_key(turns, "node");
        }
    } else if rel == "api/history.json" {
        // bucket boundary `t` is wall-clock derived; the bucket values carry
        // the parity signal. The `events` payload's values are wall-clock
        // phase dependent too — the static stub's constant counters make
        // every post-first delta 0, but whether the window's first Tick
        // shares a bucket with the rest varies per run (null bucket vs
        // zero bucket) — so normalize each counter's value away and keep
        // the key set: the events shape is the parity contract, the sums
        // are unit-tested in store.rs.
        for doc in [&mut *a, &mut *b] {
            if let Some(pts) = doc.get_mut("points") {
                if pts.is_array() {
                    strip_key(pts, "t");
                    if let Some(list) = pts.as_array_mut() {
                        for point in list {
                            if let Some(events) =
                                point.get_mut("events").and_then(Value::as_object_mut)
                            {
                                for value in events.values_mut() {
                                    *value = Value::Null;
                                }
                            }
                        }
                    }
                    dedupe_sorted(pts);
                }
            }
        }
    } else if rel == "api/prune.json" {
        // #89: the additive `deleted_alerts` count — alerts join prune by
        // `opened_at`; none fire during capture (hold gates), so it is 0.
        extra.insert("deleted_alerts");
    }
    deep_diff(a, b, rel, out, &extra);
}

fn strip_rows(rows: &mut Value, keys: &[&str]) {
    for key in keys {
        strip_key(rows, key);
    }
}

fn diff_rows_file(rel: &str, a: &mut Value, b: &mut Value, out: &mut Vec<String>) {
    if rel == "db/ticks.json" {
        // ts is wall-clock; node/engine columns and the additive quantile
        // columns are whitelisted (ADR-0002, ADR-0005/spec #59); identical
        // gauges repeat every tick
        let mut reserved: Vec<&str> = vec!["ts", "node", "engine"];
        reserved.extend(QUANTILE_COLUMNS.iter().map(|(c, _)| *c));
        strip_rows(a, &reserved);
        strip_rows(b, &reserved);
        dedupe_sorted(a);
        dedupe_sorted(b);
    } else {
        strip_rows(a, &["node"]);
        strip_rows(b, &["node"]);
    }
    deep_diff(a, b, rel, out, &BTreeSet::new());
}

/// Schema-diff reserved columns per table: ADR-0002 `node` everywhere;
/// spec #59/ADR-0005 `engine` + additive quantile columns on `ticks`.
fn reserved_columns(table: &str) -> Vec<&'static str> {
    let mut reserved = vec!["node"];
    if table == "ticks" {
        reserved.push("engine");
        reserved.extend(QUANTILE_COLUMNS.iter().map(|(c, _)| *c));
    }
    reserved
}

fn table_cols(v: &Value) -> BTreeMap<String, Vec<Value>> {
    v.get("columns")
        .and_then(Value::as_array)
        .map(|rows| {
            rows.iter()
                .filter_map(|r| {
                    let cols = r.as_array()?;
                    let name = cols.first()?.as_str()?.to_owned();
                    Some((name, cols.clone()))
                })
                .collect()
        })
        .unwrap_or_default()
}

/// PK column names in schema order, excluding the reserved key prefix
/// (ADR-0002 `node`, spec #59 `engine`; composite PKs are whitelisted).
fn pk_list(v: &Value) -> Vec<String> {
    v.get("columns")
        .and_then(Value::as_array)
        .map(|rows| {
            rows.iter()
                .filter_map(|r| {
                    let cols = r.as_array()?;
                    let pk = cols.get(4)?.as_i64()?;
                    if pk != 0 {
                        cols.first()?.as_str().map(str::to_owned)
                    } else {
                        None
                    }
                })
                .filter(|name| name != "node" && name != "engine")
                .collect()
        })
        .unwrap_or_default()
}

fn diff_table(name: &str, ta: &Value, tb: &Value, out: &mut Vec<String>) {
    let ca = table_cols(ta);
    let cb = table_cols(tb);
    for (col, ra) in &ca {
        match cb.get(col) {
            None => out.push(format!(
                "db/schema.json tables.{name}.columns.{col}: missing in candidate"
            )),
            Some(rb) => {
                // type, notnull and default must match exactly (indices 1..4)
                let seg =
                    |r: &Vec<Value>| Value::Array(r.iter().skip(1).take(3).cloned().collect());
                if !eq_json(&seg(ra), &seg(rb)) {
                    out.push(format!(
                        "db/schema.json tables.{name}.columns.{col}: {} != {}",
                        seg(ra),
                        seg(rb)
                    ));
                }
            }
        }
    }
    for col in cb.keys() {
        if !ca.contains_key(col) && !reserved_columns(name).contains(&col.as_str()) {
            // ADR-0002/ADR-0005: node, engine and quantile columns reserved
            out.push(format!(
                "db/schema.json tables.{name}.columns.{col}: undeclared new column"
            ));
        }
    }
    let pka = pk_list(ta);
    let pkb = pk_list(tb);
    if pka != pkb {
        // ADR-0002: composite PKs reserved
        out.push(format!(
            "db/schema.json tables.{name}.pk: {pka:?} != {pkb:?}"
        ));
    }
}
fn diff_schema(a: &Value, b: &Value, out: &mut Vec<String>) {
    let empty = serde_json::Map::new();
    let ta = a.get("tables").and_then(Value::as_object).unwrap_or(&empty);
    let tb = b.get("tables").and_then(Value::as_object).unwrap_or(&empty);
    for name in ta.keys() {
        match tb.get(name) {
            None => out.push(format!(
                "db/schema.json tables.{name}: missing in candidate"
            )),
            Some(tv) => {
                if let Some(tva) = ta.get(name) {
                    diff_table(name, tva, tv, out);
                }
            }
        }
    }
    for name in tb.keys() {
        if !ta.contains_key(name) && !RESERVED_TABLES.contains(&name.as_str()) {
            // ADR-0002: meta table; #82: audit; #89: alerts; #98: the
            // usage ledger.
            out.push(format!(
                "db/schema.json tables.{name}: undeclared new table"
            ));
        }
    }
    let ia = a
        .get("indexes")
        .and_then(Value::as_object)
        .unwrap_or(&empty);
    let ib = b
        .get("indexes")
        .and_then(Value::as_object)
        .unwrap_or(&empty);
    for name in ia.keys() {
        match ib.get(name) {
            None => out.push(format!(
                "db/schema.json indexes.{name}: missing in candidate"
            )),
            Some(sql_b) => {
                if let Some(sql_a) = ia.get(name) {
                    if !eq_json(sql_a, sql_b) {
                        out.push(format!("db/schema.json indexes.{name}: sql differs"));
                    }
                }
            }
        }
    }
    for name in ib.keys() {
        if !ia.contains_key(name) {
            out.push(format!(
                "db/schema.json indexes.{name}: undeclared new index"
            ));
        }
    }
}

/// Compare two capture bundles; returns the list of divergences (empty =
/// green).
///
/// `db_only` compares just the `db/` rows and schema — for cores that write
/// the store but expose no HTTP API yet; the monitor-run metadata (meta.json
/// fixture hashes, api/ files) does not exist, so those checks are skipped.
pub fn diff_bundles(base: &Path, cand: &Path, db_only: bool) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    let rels: Vec<&str>;
    if db_only {
        rels = ROW_FILES.to_vec();
    } else {
        match (load(&base.join("meta.json")), load(&cand.join("meta.json"))) {
            (Ok(fa), Ok(fb)) => {
                if fa.get("fixture_sha256") != fb.get("fixture_sha256") {
                    return vec![
                        "meta.fixture_sha256: bundles were captured against different fixtures; comparison is meaningless"
                            .to_owned(),
                    ];
                }
            }
            (Err(e), _) | (_, Err(e)) => return vec![format!("meta.json: unreadable ({e})")],
        }
        rels = API_FILES
            .iter()
            .copied()
            .chain(ROW_FILES.iter().copied())
            .collect();
    }
    for rel in rels {
        match (load(&base.join(rel)), load(&cand.join(rel))) {
            (Ok(mut a), Ok(mut b)) => {
                if rel.starts_with("api/") {
                    diff_api_file(rel, &mut a, &mut b, &mut out);
                } else {
                    diff_rows_file(rel, &mut a, &mut b, &mut out);
                }
            }
            (Err(e), _) | (_, Err(e)) => out.push(format!("{rel}: unreadable ({e})")),
        }
    }
    match (
        load(&base.join("db/schema.json")),
        load(&cand.join("db/schema.json")),
    ) {
        (Ok(a), Ok(b)) => diff_schema(&a, &b, &mut out),
        (Err(e), _) | (_, Err(e)) => out.push(format!("db/schema.json: unreadable ({e})")),
    }
    out
}
