use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard};

use rusqlite::Connection;
use serde::{Deserialize, Serialize};

const MIGRATION_VERSION: i64 = 2;

const TICK_COLUMNS: [(&str, &str); 52] = [
    ("prefill_tok_s", "REAL"),
    ("decode_tok_s", "REAL"),
    ("slot_tok_s", "REAL"),
    ("kv_used", "INTEGER"),
    ("kv_capacity", "INTEGER"),
    ("kv_peak", "INTEGER"),
    ("max_context", "INTEGER"),
    ("slot_ctx", "INTEGER"),
    ("slot_reused", "INTEGER"),
    ("cache_pct", "REAL"),
    ("gpu_used", "INTEGER"),
    ("gpu_total", "INTEGER"),
    ("gpu_peak", "INTEGER"),
    ("gpu_experts", "INTEGER"),
    ("gpu_kv", "INTEGER"),
    ("gpu_other", "INTEGER"),
    ("gpu_util", "REAL"),
    ("gpu_temp", "REAL"),
    ("gpu_power", "REAL"),
    ("ram_used", "INTEGER"),
    ("ram_total", "INTEGER"),
    ("ram_experts", "INTEGER"),
    ("ram_page_cache", "INTEGER"),
    ("ram_other", "INTEGER"),
    ("look_vram", "INTEGER"),
    ("look_ram", "INTEGER"),
    ("look_ssd", "INTEGER"),
    ("look_peer", "INTEGER"),
    ("expert_hit_pct", "REAL"),
    ("expert_slots", "INTEGER"),
    ("preemptions_total", "INTEGER"),
    ("preempted_now", "INTEGER"),
    ("kv_refused_admit", "INTEGER"),
    ("kv_refused_grow", "INTEGER"),
    ("queue_refused_full", "INTEGER"),
    ("queue_refused_timeout", "INTEGER"),
    ("running", "INTEGER"),
    ("waiting", "INTEGER"),
    ("slots", "INTEGER"),
    ("conv_parked", "INTEGER"),
    ("conv_bytes", "INTEGER"),
    ("conv_restores", "INTEGER"),
    ("conv_evictions", "INTEGER"),
    ("draft_total", "INTEGER"),
    ("draft_accepted", "INTEGER"),
    ("draft_acc_pct", "REAL"),
    ("prompt_tokens_total", "INTEGER"),
    ("generation_tokens_total", "INTEGER"),
    ("model_state", "TEXT"),
    ("uptime_s", "REAL"),
    ("requests_total", "INTEGER"),
    ("in_flight", "INTEGER"),
];

pub const QUANTILE_COLUMNS: [(&str, &str); 9] = [
    ("ttft_p50", "REAL"),
    ("ttft_p90", "REAL"),
    ("ttft_p99", "REAL"),
    ("tpot_p50", "REAL"),
    ("tpot_p90", "REAL"),
    ("tpot_p99", "REAL"),
    ("e2e_p50", "REAL"),
    ("e2e_p90", "REAL"),
    ("e2e_p99", "REAL"),
];

const TURN_COLUMNS: [(&str, &str); 23] = [
    ("id", "TEXT"),
    ("started_at", "REAL"),
    ("finished_at", "REAL"),
    ("state", "TEXT"),
    ("http_status", "INTEGER"),
    ("path", "TEXT"),
    ("stream", "INTEGER"),
    ("error", "TEXT"),
    ("prompt_tokens", "INTEGER"),
    ("cached_tokens", "INTEGER"),
    ("completion_tokens", "INTEGER"),
    ("reasoning_tokens", "INTEGER"),
    ("prompt_n", "INTEGER"),
    ("cache_n", "INTEGER"),
    ("prompt_ms", "REAL"),
    ("prompt_per_second", "REAL"),
    ("predicted_n", "INTEGER"),
    ("predicted_ms", "REAL"),
    ("predicted_per_second", "REAL"),
    ("wallclock_s", "REAL"),
    ("first_token_s", "REAL"),
    ("draft_n", "INTEGER"),
    ("draft_n_accepted", "INTEGER"),
];

const HISTORY_COLUMNS: [&str; 26] = [
    "prefill_tok_s",
    "decode_tok_s",
    "slot_tok_s",
    "kv_used",
    "kv_capacity",
    "slot_ctx",
    "cache_pct",
    "gpu_used",
    "gpu_total",
    "gpu_experts",
    "gpu_kv",
    "gpu_other",
    "gpu_util",
    "gpu_temp",
    "gpu_power",
    "ram_used",
    "ram_total",
    "ram_experts",
    "ram_page_cache",
    "ram_other",
    "expert_hit_pct",
    "expert_slots",
    "conv_bytes",
    "running",
    "waiting",
    "draft_acc_pct",
];

const INDEX_SQL: &str = "CREATE INDEX IF NOT EXISTS idx_turns_started ON turns (started_at);";

const META_SQL: &str =
    "CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);";

const AUDIT_SQL: &str = "CREATE TABLE IF NOT EXISTS audit (\n    ts REAL NOT NULL,\n    surface TEXT NOT NULL,\n    verb TEXT,\n    node TEXT NOT NULL,\n    target TEXT,\n    result TEXT NOT NULL,\n    detail TEXT\n);";

fn add_audit_detail(conn: &Connection) -> Result<(), StoreError> {
    let present: i64 = conn.query_row(
        "SELECT COUNT(*) FROM pragma_table_info('audit') WHERE name = 'detail'",
        [],
        |r| r.get(0),
    )?;
    if present == 0 {
        conn.execute_batch("ALTER TABLE audit ADD COLUMN detail TEXT")?;
    }
    Ok(())
}

const ALERTS_SQL: &str = "CREATE TABLE IF NOT EXISTS alerts (\n    id INTEGER PRIMARY KEY AUTOINCREMENT,\n    node TEXT NOT NULL,\n    engine TEXT NOT NULL,\n    rule TEXT NOT NULL,\n    tier TEXT NOT NULL,\n    value REAL,\n    opened_at REAL NOT NULL,\n    resolved_at REAL\n);";

const MODEL_USAGE_SQL: &str = "CREATE TABLE IF NOT EXISTS model_usage (\n    node TEXT NOT NULL,\n    model TEXT NOT NULL,\n    last_used REAL NOT NULL,\n    PRIMARY KEY (node, model)\n);";

const NODE_KEY: &str = "node_name";

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("sqlite: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
    #[error("store lock poisoned")]
    Poisoned,
    #[error("no engine configured to stamp legacy rows")]
    NoEngines,
}

#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct Tick {
    pub ts: f64,
    pub prefill_tok_s: Option<f64>,
    pub decode_tok_s: Option<f64>,
    pub slot_tok_s: Option<f64>,
    pub kv_used: Option<f64>,
    pub kv_capacity: Option<f64>,
    pub kv_peak: Option<f64>,
    pub max_context: Option<f64>,
    pub slot_ctx: Option<f64>,
    pub slot_reused: Option<f64>,
    pub cache_pct: Option<f64>,
    pub gpu_used: Option<f64>,
    pub gpu_total: Option<f64>,
    pub gpu_peak: Option<f64>,
    pub gpu_experts: Option<f64>,
    pub gpu_kv: Option<f64>,
    pub gpu_other: Option<f64>,
    pub gpu_util: Option<f64>,
    pub gpu_temp: Option<f64>,
    pub gpu_power: Option<f64>,
    pub ram_used: Option<f64>,
    pub ram_total: Option<f64>,
    pub ram_experts: Option<f64>,
    pub ram_page_cache: Option<f64>,
    pub ram_other: Option<f64>,
    pub look_vram: Option<f64>,
    pub look_ram: Option<f64>,
    pub look_ssd: Option<f64>,
    pub look_peer: Option<f64>,
    pub expert_hit_pct: Option<f64>,
    pub expert_slots: Option<f64>,
    pub preemptions_total: Option<f64>,
    pub preempted_now: Option<f64>,
    pub kv_refused_admit: Option<f64>,
    pub kv_refused_grow: Option<f64>,
    pub queue_refused_full: Option<f64>,
    pub queue_refused_timeout: Option<f64>,
    pub running: Option<f64>,
    pub waiting: Option<f64>,
    pub slots: Option<f64>,
    pub conv_parked: Option<f64>,
    pub conv_bytes: Option<f64>,
    pub conv_restores: Option<f64>,
    pub conv_evictions: Option<f64>,
    pub draft_total: Option<f64>,
    pub draft_accepted: Option<f64>,
    pub draft_acc_pct: Option<f64>,
    pub prompt_tokens_total: Option<f64>,
    pub generation_tokens_total: Option<f64>,
    pub model_state: Option<String>,
    pub uptime_s: Option<f64>,
    pub requests_total: Option<f64>,
    pub in_flight: Option<f64>,
    pub ttft_p50: Option<f64>,
    pub ttft_p90: Option<f64>,
    pub ttft_p99: Option<f64>,
    pub tpot_p50: Option<f64>,
    pub tpot_p90: Option<f64>,
    pub tpot_p99: Option<f64>,
    pub e2e_p50: Option<f64>,
    pub e2e_p90: Option<f64>,
    pub e2e_p99: Option<f64>,
}

const EVENT_COUNTERS: [&str; 15] = [
    "preemptions_total",
    "kv_refused_admit",
    "kv_refused_grow",
    "queue_refused_full",
    "queue_refused_timeout",
    "look_vram",
    "look_ram",
    "look_ssd",
    "look_peer",
    "conv_parked",
    "conv_restores",
    "conv_evictions",
    "requests_total",
    "draft_total",
    "draft_accepted",
];

fn counter_value(tick: &Tick, name: &str) -> Option<f64> {
    match name {
        "preemptions_total" => tick.preemptions_total,
        "kv_refused_admit" => tick.kv_refused_admit,
        "kv_refused_grow" => tick.kv_refused_grow,
        "queue_refused_full" => tick.queue_refused_full,
        "queue_refused_timeout" => tick.queue_refused_timeout,
        "look_vram" => tick.look_vram,
        "look_ram" => tick.look_ram,
        "look_ssd" => tick.look_ssd,
        "look_peer" => tick.look_peer,
        "conv_parked" => tick.conv_parked,
        "conv_restores" => tick.conv_restores,
        "conv_evictions" => tick.conv_evictions,
        "requests_total" => tick.requests_total,
        "draft_total" => tick.draft_total,
        "draft_accepted" => tick.draft_accepted,
        _ => None,
    }
}

fn engine_restarted(prev: Option<&Tick>, cur: &Tick) -> bool {
    match (prev.and_then(|p| p.uptime_s), cur.uptime_s) {
        (Some(before), Some(after)) => after < before,
        _ => false,
    }
}

pub fn counter_deltas(prev: Option<&Tick>, cur: &Tick) -> BTreeMap<&'static str, Option<f64>> {
    let restarted = engine_restarted(prev, cur);
    EVENT_COUNTERS
        .iter()
        .map(|&name| {
            let delta = match (prev, restarted) {
                (None, _) | (_, true) => None,
                (_, false) => match (
                    prev.map(|p| counter_value(p, name)),
                    counter_value(cur, name),
                ) {
                    (Some(Some(before)), Some(after)) if after < before => None,
                    (Some(Some(before)), Some(after)) => Some(after - before),
                    _ => None,
                },
            };
            (name, delta)
        })
        .collect()
}

#[derive(Debug, Clone, PartialEq, Default, Serialize)]
pub struct Turn {
    pub id: String,
    pub started_at: Option<f64>,
    pub finished_at: Option<f64>,
    pub state: Option<String>,
    pub http_status: Option<i64>,
    pub path: Option<String>,
    pub stream: Option<i64>,
    pub error: Option<String>,
    pub prompt_tokens: Option<i64>,
    pub cached_tokens: Option<i64>,
    pub completion_tokens: Option<i64>,
    pub reasoning_tokens: Option<i64>,
    pub prompt_n: Option<i64>,
    pub cache_n: Option<i64>,
    pub prompt_ms: Option<f64>,
    pub prompt_per_second: Option<f64>,
    pub predicted_n: Option<i64>,
    pub predicted_ms: Option<f64>,
    pub predicted_per_second: Option<f64>,
    pub wallclock_s: Option<f64>,
    pub first_token_s: Option<f64>,
    pub draft_n: Option<i64>,
    pub draft_n_accepted: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AuditRow {
    pub ts: f64,
    pub surface: String,
    pub verb: Option<String>,
    pub node: String,
    pub target: Option<String>,
    pub result: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct AlertRow {
    pub id: i64,
    pub engine: String,
    pub rule: String,
    pub tier: String,
    pub value: Option<f64>,
    pub opened_at: f64,
    pub resolved_at: Option<f64>,
    pub duration_s: Option<f64>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct History {
    pub window_s: Option<f64>,
    pub bucket_s: f64,
    pub points: Vec<HistoryPoint>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct HistoryPoint {
    pub t: f64,
    pub prefill_tok_s: Option<f64>,
    pub decode_tok_s: Option<f64>,
    pub slot_tok_s: Option<f64>,
    pub kv_used: Option<f64>,
    pub kv_capacity: Option<f64>,
    pub slot_ctx: Option<f64>,
    pub cache_pct: Option<f64>,
    pub gpu_used: Option<f64>,
    pub gpu_total: Option<f64>,
    pub gpu_experts: Option<f64>,
    pub gpu_kv: Option<f64>,
    pub gpu_other: Option<f64>,
    pub gpu_util: Option<f64>,
    pub gpu_temp: Option<f64>,
    pub gpu_power: Option<f64>,
    pub ram_used: Option<f64>,
    pub ram_total: Option<f64>,
    pub ram_experts: Option<f64>,
    pub ram_page_cache: Option<f64>,
    pub ram_other: Option<f64>,
    pub expert_hit_pct: Option<f64>,
    pub expert_slots: Option<f64>,
    pub conv_bytes: Option<f64>,
    pub running: Option<f64>,
    pub waiting: Option<f64>,
    pub draft_acc_pct: Option<f64>,
    pub events: BTreeMap<&'static str, Option<f64>>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct DbInfo {
    pub file_bytes: u64,
    pub ticks: i64,
    pub turns: i64,
    pub oldest_ts: Option<f64>,
    pub newest_ts: Option<f64>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct PruneEstimate {
    pub before: f64,
    pub ticks: i64,
    pub turns: i64,
    pub total_rows: i64,
    pub file_bytes: u64,
    pub est_bytes_reclaimed: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct PruneResult {
    pub deleted_ticks: usize,
    pub deleted_turns: usize,
    pub deleted_alerts: usize,
    pub bytes_before: u64,
    pub bytes_after: u64,
}

#[derive(Debug)]
pub struct Store {
    conn: Mutex<Connection>,
    path: PathBuf,
    node: String,
    engines: Vec<String>,
}

impl Store {
    pub fn open(path: &Path, node_name: &str, engines: &[&str]) -> Result<Self, StoreError> {
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)?;
        }
        let mut conn = Connection::open(path)?;
        conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;")?;
        let version: i64 = conn.query_row("PRAGMA user_version", [], |r| r.get(0))?;
        if version < MIGRATION_VERSION {
            let stamp = engines.first().copied().ok_or(StoreError::NoEngines)?;
            if is_legacy(&conn)? {
                rebuild_legacy(&mut conn, node_name, stamp)?;
            } else if needs_engine_rebuild(&conn)? {
                rebuild_engine(&mut conn, stamp)?;
            } else {
                conn.execute_batch(&fresh_schema())?;
            }
            stamp_node_name(&conn, node_name)?;
            conn.execute_batch(&format!("PRAGMA user_version = {MIGRATION_VERSION}"))?;
        }
        conn.execute_batch(AUDIT_SQL)?;
        add_audit_detail(&conn)?;
        conn.execute_batch(ALERTS_SQL)?;
        conn.execute_batch(MODEL_USAGE_SQL)?;
        let node = if let Some(name) = stored_node_name(&conn)? {
            name
        } else {
            stamp_node_name(&conn, node_name)?;
            node_name.to_owned()
        };
        Ok(Self {
            conn: Mutex::new(conn),
            path: path.to_path_buf(),
            node,
            engines: engines.iter().map(|&e| e.to_owned()).collect(),
        })
    }

    pub fn node_name(&self) -> &str {
        &self.node
    }

    pub fn engines(&self) -> &[String] {
        &self.engines
    }

    pub fn record_tick(&self, engine: &str, tick: &Tick) -> Result<(), StoreError> {
        let conn = self.lock()?;
        conn.execute(
            &tick_upsert_sql(),
            rusqlite::params_from_iter(tick_values(&self.node, &engine, tick)),
        )?;
        Ok(())
    }

    pub fn ingest_ticks(&self, node: &str, engine: &str, ticks: &[Tick]) -> Result<(), StoreError> {
        let conn = self.lock()?;
        let mut stmt = conn.prepare(&tick_upsert_sql())?;
        for tick in ticks {
            stmt.execute(rusqlite::params_from_iter(tick_values(
                &node, &engine, tick,
            )))?;
        }
        Ok(())
    }

    pub fn ticks_after(&self, engine: &str, ts: f64) -> Result<Vec<Tick>, StoreError> {
        let conn = self.lock()?;
        let cols = tick_read_cols();
        let mut stmt = conn.prepare(&format!(
            "SELECT ts, {cols} FROM ticks WHERE node = ? AND engine = ? AND ts > ? ORDER BY ts"
        ))?;
        let rows = stmt.query_map(
            rusqlite::params![self.node.as_str(), engine, ts],
            row_to_tick,
        )?;
        rows.map(|tick| tick.map_err(StoreError::from))
            .collect::<Result<Vec<_>, _>>()
    }

    pub fn export_ticks(&self) -> Result<Vec<(String, String, Tick)>, StoreError> {
        let conn = self.lock()?;
        let cols = tick_read_cols();
        let mut stmt = conn.prepare(&format!(
            "SELECT ts, {cols}, node, engine FROM ticks WHERE node != ? ORDER BY node, engine, ts"
        ))?;
        let tail = TICK_COLUMNS.len() + QUANTILE_COLUMNS.len() + 1;
        let rows = stmt.query_map(rusqlite::params![self.node.as_str()], move |r| {
            let tick = row_to_tick(r)?;
            let node: String = r.get(tail)?;
            let engine: String = r.get(tail + 1)?;
            Ok((node, engine, tick))
        })?;
        rows.map(|row| row.map_err(StoreError::from))
            .collect::<Result<Vec<_>, _>>()
    }

    pub fn latest_tick(&self, engine: &str) -> Result<Option<Tick>, StoreError> {
        let conn = self.lock()?;
        let cols = tick_read_cols();
        let mut stmt = conn.prepare(&format!(
            "SELECT ts, {cols} FROM ticks WHERE node = ? AND engine = ? ORDER BY ts DESC LIMIT 1"
        ))?;
        let mut rows =
            stmt.query_map(rusqlite::params![self.node.as_str(), engine], row_to_tick)?;
        match rows.next() {
            Some(tick) => Ok(Some(tick?)),
            None => Ok(None),
        }
    }

    pub fn fleet_latest(&self) -> Result<Vec<(String, String, Tick)>, StoreError> {
        let conn = self.lock()?;
        let mut stmt = conn.prepare(
            "SELECT node, engine, MAX(ts) FROM ticks GROUP BY node, engine ORDER BY node, engine",
        )?;
        let pairs = stmt
            .query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, f64>(2)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        drop(stmt);
        let cols = tick_read_cols();
        let mut out = Vec::with_capacity(pairs.len());
        for (node, engine, ts) in pairs {
            let mut tick_stmt = conn.prepare(&format!(
                "SELECT ts, {cols} FROM ticks WHERE node = ? AND engine = ? AND ts = ?"
            ))?;
            let tick = tick_stmt.query_row(rusqlite::params![node, engine, ts], row_to_tick)?;
            out.push((node, engine, tick));
        }
        Ok(out)
    }

    pub fn upsert_turns(&self, turns: &[Turn]) -> Result<(), StoreError> {
        let rows: Vec<&Turn> = turns.iter().filter(|t| !t.id.is_empty()).collect();
        if rows.is_empty() {
            return Ok(());
        }
        let conn = self.lock()?;
        let sql = turn_upsert_sql();
        for turn in rows {
            conn.execute(
                &sql,
                rusqlite::params_from_iter(turn_values(&self.node, turn)),
            )?;
        }
        Ok(())
    }

    pub fn turns(&self, limit: i64) -> Result<Vec<Turn>, StoreError> {
        let conn = self.lock()?;
        let cols = TURN_COLUMNS
            .iter()
            .map(|(c, _)| *c)
            .collect::<Vec<_>>()
            .join(", ");
        let mut stmt = conn.prepare(&format!(
            "SELECT {cols} FROM turns WHERE node = ? ORDER BY started_at DESC LIMIT ?"
        ))?;
        let rows = stmt
            .query_map(rusqlite::params![self.node.as_str(), limit], row_to_turn)?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    }

    pub fn record_model_usage(&self, models: &[String], ts: f64) -> Result<(), StoreError> {
        if models.is_empty() {
            return Ok(());
        }
        let conn = self.lock()?;
        for model in models {
            conn.execute(
                "INSERT INTO model_usage (node, model, last_used) VALUES (?1, ?2, ?3) \
                 ON CONFLICT(node, model) DO UPDATE \
                 SET last_used = MAX(last_used, excluded.last_used)",
                rusqlite::params![self.node.as_str(), model, ts],
            )?;
        }
        Ok(())
    }

    pub fn model_usage(&self) -> Result<Vec<(String, f64)>, StoreError> {
        let conn = self.lock()?;
        let mut stmt = conn.prepare(
            "SELECT model, last_used FROM model_usage WHERE node = ? \
             ORDER BY last_used ASC, model ASC",
        )?;
        let rows = stmt
            .query_map(rusqlite::params![self.node.as_str()], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, f64>(1)?))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    }

    pub fn model_usage_for_node(&self, node: &str) -> Result<Vec<(String, f64)>, StoreError> {
        let conn = self.lock()?;
        let mut stmt = conn.prepare(
            "SELECT model, last_used FROM model_usage WHERE node = ? \
             ORDER BY last_used ASC, model ASC",
        )?;
        let rows = stmt
            .query_map(rusqlite::params![node], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, f64>(1)?))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    }

    pub fn set_meta(&self, key: &str, value: &str) -> Result<(), StoreError> {
        let conn = self.lock()?;
        conn.execute(
            "INSERT INTO meta (key, value) VALUES (?1, ?2) \
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            rusqlite::params![key, value],
        )?;
        Ok(())
    }

    pub fn meta_value(&self, key: &str) -> Result<Option<String>, StoreError> {
        let conn = self.lock()?;
        match conn.query_row("SELECT value FROM meta WHERE key = ?1", [key], |r| r.get(0)) {
            Ok(value) => Ok(Some(value)),
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    pub fn record_audit(&self, row: &AuditRow) -> Result<(), StoreError> {
        let conn = self.lock()?;
        conn.execute(
            "INSERT INTO audit (ts, surface, verb, node, target, result, detail) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            rusqlite::params![
                row.ts,
                row.surface,
                row.verb,
                row.node,
                row.target,
                row.result,
                row.detail
            ],
        )?;
        Ok(())
    }

    pub fn audit_events(&self, limit: i64) -> Result<Vec<AuditRow>, StoreError> {
        let conn = self.lock()?;
        let mut stmt = conn.prepare(
            "SELECT ts, surface, verb, node, target, result, detail FROM audit \
             ORDER BY ts DESC, rowid DESC LIMIT ?1",
        )?;
        let rows = stmt
            .query_map(rusqlite::params![limit], |row| {
                Ok(AuditRow {
                    ts: row.get(0)?,
                    surface: row.get(1)?,
                    verb: row.get(2)?,
                    node: row.get(3)?,
                    target: row.get(4)?,
                    result: row.get(5)?,
                    detail: row.get(6)?,
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    }

    pub fn agent_audit_after(&self, since: i64) -> Result<Vec<(i64, AuditRow)>, StoreError> {
        let conn = self.lock()?;
        let mut stmt = conn.prepare(
            "SELECT rowid, ts, surface, verb, node, target, result, detail FROM audit \
             WHERE surface = 'agent' AND rowid > ?1 ORDER BY rowid",
        )?;
        let rows = stmt
            .query_map(rusqlite::params![since], |row| {
                Ok((
                    row.get(0)?,
                    AuditRow {
                        ts: row.get(1)?,
                        surface: row.get(2)?,
                        verb: row.get(3)?,
                        node: row.get(4)?,
                        target: row.get(5)?,
                        result: row.get(6)?,
                        detail: row.get(7)?,
                    },
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    }

    pub fn max_agent_audit_rowid(&self) -> Result<i64, StoreError> {
        let conn = self.lock()?;
        Ok(conn.query_row(
            "SELECT COALESCE(MAX(rowid), 0) FROM audit WHERE surface = 'agent'",
            [],
            |r| r.get(0),
        )?)
    }

    pub fn agent_rows(&self, node: &str, limit: i64) -> Result<Vec<AuditRow>, StoreError> {
        let conn = self.lock()?;
        let mut stmt = conn.prepare(
            "SELECT ts, surface, verb, node, target, result, detail FROM audit \
             WHERE surface = 'agent' AND node = ?1 ORDER BY rowid DESC LIMIT ?2",
        )?;
        let rows = stmt
            .query_map(rusqlite::params![node, limit], |row| {
                Ok(AuditRow {
                    ts: row.get(0)?,
                    surface: row.get(1)?,
                    verb: row.get(2)?,
                    node: row.get(3)?,
                    target: row.get(4)?,
                    result: row.get(5)?,
                    detail: row.get(6)?,
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    }

    pub fn ingest_audit(&self, rows: &[AuditRow]) -> Result<usize, StoreError> {
        let conn = self.lock()?;
        let mut inserted = 0;
        for row in rows {
            inserted += conn.execute(
                "INSERT INTO audit (ts, surface, verb, node, target, result, detail) \
                 SELECT ?1, ?2, ?3, ?4, ?5, ?6, ?7 \
                 WHERE NOT EXISTS ( \
                     SELECT 1 FROM audit \
                     WHERE ts = ?1 AND surface = ?2 \
                       AND IFNULL(verb, '') = IFNULL(?3, '') AND node = ?4 \
                       AND IFNULL(target, '') = IFNULL(?5, '') AND result = ?6 \
                       AND IFNULL(detail, '') = IFNULL(?7, '') \
                 )",
                rusqlite::params![
                    row.ts,
                    row.surface,
                    row.verb,
                    row.node,
                    row.target,
                    row.result,
                    row.detail
                ],
            )?;
        }
        Ok(inserted)
    }

    pub fn export_audit(&self) -> Result<Vec<AuditRow>, StoreError> {
        let conn = self.lock()?;
        let mut stmt = conn.prepare(
            "SELECT ts, surface, verb, node, target, result, detail FROM audit \
             WHERE surface = 'agent' AND node != ? ORDER BY rowid",
        )?;
        let rows = stmt
            .query_map(rusqlite::params![self.node.as_str()], |row| {
                Ok(AuditRow {
                    ts: row.get(0)?,
                    surface: row.get(1)?,
                    verb: row.get(2)?,
                    node: row.get(3)?,
                    target: row.get(4)?,
                    result: row.get(5)?,
                    detail: row.get(6)?,
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    }

    pub fn open_alert(
        &self,
        engine: &str,
        rule: &str,
        tier: &str,
        value: Option<f64>,
        opened_at: f64,
    ) -> Result<i64, StoreError> {
        let conn = self.lock()?;
        conn.execute(
            "INSERT INTO alerts (node, engine, rule, tier, value, opened_at) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            rusqlite::params![self.node.as_str(), engine, rule, tier, value, opened_at],
        )?;
        Ok(conn.last_insert_rowid())
    }

    pub fn resolve_alert(&self, id: i64, resolved_at: f64) -> Result<(), StoreError> {
        let conn = self.lock()?;
        conn.execute(
            "UPDATE alerts SET resolved_at = ?1 WHERE id = ?2 AND resolved_at IS NULL",
            rusqlite::params![resolved_at, id],
        )?;
        Ok(())
    }

    fn map_alert(row: &rusqlite::Row<'_>) -> rusqlite::Result<AlertRow> {
        let opened_at: f64 = row.get(5)?;
        let resolved_at: Option<f64> = row.get(6)?;
        Ok(AlertRow {
            id: row.get(0)?,
            engine: row.get(1)?,
            rule: row.get(2)?,
            tier: row.get(3)?,
            value: row.get(4)?,
            opened_at,
            resolved_at,
            duration_s: resolved_at.map(|resolved| resolved - opened_at),
        })
    }

    pub fn ongoing_alerts(&self) -> Result<Vec<AlertRow>, StoreError> {
        let conn = self.lock()?;
        let mut stmt = conn.prepare(
            "SELECT id, engine, rule, tier, value, opened_at, resolved_at \
             FROM alerts WHERE node = ?1 AND resolved_at IS NULL ORDER BY opened_at",
        )?;
        let rows = stmt
            .query_map(rusqlite::params![self.node.as_str()], Self::map_alert)?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    }

    pub fn recent_alerts(&self, limit: i64) -> Result<Vec<AlertRow>, StoreError> {
        let conn = self.lock()?;
        let mut stmt = conn.prepare(
            "SELECT id, engine, rule, tier, value, opened_at, resolved_at \
             FROM alerts WHERE node = ?1 ORDER BY opened_at DESC LIMIT ?2",
        )?;
        let rows = stmt
            .query_map(
                rusqlite::params![self.node.as_str(), limit],
                Self::map_alert,
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    }

    pub fn history(
        &self,
        engine: &str,
        window_s: Option<f64>,
        max_points: u32,
    ) -> Result<History, StoreError> {
        self.history_for(&self.node, engine, window_s, max_points)
    }

    pub fn history_for(
        &self,
        node: &str,
        engine: &str,
        window_s: Option<f64>,
        max_points: u32,
    ) -> Result<History, StoreError> {
        let now = now_secs();
        let conn = self.lock()?;
        let (lo, n): (Option<f64>, i64) = conn.query_row(
            "SELECT MIN(ts), COUNT(*) FROM ticks WHERE node = ? AND engine = ?",
            rusqlite::params![node, engine],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        if n == 0 {
            return Ok(History {
                window_s,
                bucket_s: 1.0,
                points: Vec::new(),
            });
        }
        let span = match window_s {
            Some(w) if w > 0.0 => w,
            _ => (now - lo.unwrap_or(now)).max(1.0),
        };
        let since = now - span;
        let bucket = (span / f64::from(max_points.max(1))).max(1.0);
        let mut stmt = conn.prepare(&history_sql())?;
        let mut points = stmt
            .query_map(
                rusqlite::params![bucket, bucket, node, engine, since],
                row_to_point,
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let events = event_counts(&conn, node, engine, since, bucket)?;
        for (point, (_, counts)) in points.iter_mut().zip(events) {
            point.events = counts;
        }
        Ok(History {
            window_s: Some(span),
            bucket_s: bucket,
            points,
        })
    }

    pub fn db_info(&self) -> Result<DbInfo, StoreError> {
        let conn = self.lock()?;
        let size = db_bytes(&self.path);
        let (tn, tlo, thi): (i64, Option<f64>, Option<f64>) = conn.query_row(
            "SELECT COUNT(*), MIN(ts), MAX(ts) FROM ticks WHERE node = ?",
            [self.node.as_str()],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )?;
        let (un, ulo, uhi): (i64, Option<f64>, Option<f64>) = conn.query_row(
            "SELECT COUNT(*), MIN(started_at), MAX(started_at) FROM turns WHERE node = ?",
            [self.node.as_str()],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )?;
        Ok(DbInfo {
            file_bytes: size,
            ticks: tn,
            turns: un,
            oldest_ts: [tlo, ulo].into_iter().flatten().reduce(f64::min),
            newest_ts: [thi, uhi].into_iter().flatten().reduce(f64::max),
        })
    }

    pub fn prune_estimate(&self, before: f64) -> Result<PruneEstimate, StoreError> {
        let conn = self.lock()?;
        let ticks_n: i64 =
            conn.query_row("SELECT COUNT(*) FROM ticks WHERE ts < ?", [before], |r| {
                r.get(0)
            })?;
        let turns_n: i64 = conn.query_row(
            "SELECT COUNT(*) FROM turns WHERE started_at < ?",
            [before],
            |r| r.get(0),
        )?;
        let total: i64 = conn.query_row(
            "SELECT (SELECT COUNT(*) FROM ticks) + (SELECT COUNT(*) FROM turns)",
            [],
            |r| r.get(0),
        )?;
        let size = db_bytes(&self.path);
        let est = if total > 0 {
            let scaled = i128::from(size) * i128::from(ticks_n + turns_n);
            i64::try_from(scaled / i128::from(total)).unwrap_or(0)
        } else {
            0
        };
        Ok(PruneEstimate {
            before,
            ticks: ticks_n,
            turns: turns_n,
            total_rows: total,
            file_bytes: size,
            est_bytes_reclaimed: est.max(0),
        })
    }

    pub fn prune(&self, before: f64) -> Result<PruneResult, StoreError> {
        let bytes_before = db_bytes(&self.path);
        let conn = self.lock()?;
        let deleted_ticks = conn.execute("DELETE FROM ticks WHERE ts < ?", [before])?;
        let deleted_turns = conn.execute("DELETE FROM turns WHERE started_at < ?", [before])?;
        let deleted_alerts = conn.execute("DELETE FROM alerts WHERE opened_at < ?", [before])?;
        conn.execute_batch("VACUUM")?;
        Ok(PruneResult {
            deleted_ticks,
            deleted_turns,
            deleted_alerts,
            bytes_before,
            bytes_after: db_bytes(&self.path),
        })
    }

    pub fn vacuum_into(&self, dest: &Path) -> Result<(), StoreError> {
        let conn = self.lock()?;
        let text = dest
            .to_str()
            .ok_or_else(|| StoreError::Sqlite(rusqlite::Error::InvalidPath(dest.to_path_buf())))?;
        conn.execute("VACUUM INTO ?1", rusqlite::params![text])?;
        Ok(())
    }

    fn lock(&self) -> Result<MutexGuard<'_, Connection>, StoreError> {
        self.conn.lock().map_err(|_| StoreError::Poisoned)
    }
}

fn fresh_schema() -> String {
    format!(
        "{}{}{}{}",
        ticks_ddl("ticks"),
        turns_ddl("turns"),
        INDEX_SQL,
        META_SQL
    )
}

fn ticks_ddl(table: &str) -> String {
    let mut sql = format!(
        "CREATE TABLE IF NOT EXISTS {table} (\n    node TEXT NOT NULL,\n    engine TEXT NOT NULL,\n    ts REAL,\n"
    );
    sql.push_str(&column_defs(&TICK_COLUMNS));
    sql.push_str(&column_defs(&QUANTILE_COLUMNS));
    sql.push_str("    PRIMARY KEY (node, engine, ts)\n);");
    sql
}

fn tick_read_cols() -> String {
    TICK_COLUMNS
        .iter()
        .chain(QUANTILE_COLUMNS.iter())
        .map(|(c, _)| *c)
        .collect::<Vec<_>>()
        .join(", ")
}

fn turns_ddl(table: &str) -> String {
    let mut sql = format!("CREATE TABLE IF NOT EXISTS {table} (\n    node TEXT NOT NULL,\n");
    sql.push_str(&column_defs(&TURN_COLUMNS));
    sql.push_str("    PRIMARY KEY (node, id)\n);");
    sql
}

fn column_defs(cols: &[(&str, &str)]) -> String {
    use std::fmt::Write as _;
    let mut out = String::new();
    for (c, t) in cols {
        let _ = writeln!(out, "    {c} {t},");
    }
    out
}

fn tick_upsert_sql() -> String {
    let mut cols = vec!["node", "engine", "ts"];
    cols.extend(
        TICK_COLUMNS
            .iter()
            .chain(QUANTILE_COLUMNS.iter())
            .map(|(c, _)| *c),
    );
    let placeholders = "?,".repeat(cols.len()).trim_end_matches(',').to_owned();
    let updates = TICK_COLUMNS
        .iter()
        .chain(QUANTILE_COLUMNS.iter())
        .map(|(c, _)| format!("{c} = excluded.{c}"))
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "INSERT INTO ticks ({}) VALUES ({}) ON CONFLICT(node, engine, ts) DO UPDATE SET {}",
        cols.join(", "),
        placeholders,
        updates
    )
}

fn tick_values<'a>(
    node: &'a dyn rusqlite::ToSql,
    engine: &'a dyn rusqlite::ToSql,
    tick: &'a Tick,
) -> Vec<&'a dyn rusqlite::ToSql> {
    vec![
        node,
        engine,
        &tick.ts,
        &tick.prefill_tok_s,
        &tick.decode_tok_s,
        &tick.slot_tok_s,
        &tick.kv_used,
        &tick.kv_capacity,
        &tick.kv_peak,
        &tick.max_context,
        &tick.slot_ctx,
        &tick.slot_reused,
        &tick.cache_pct,
        &tick.gpu_used,
        &tick.gpu_total,
        &tick.gpu_peak,
        &tick.gpu_experts,
        &tick.gpu_kv,
        &tick.gpu_other,
        &tick.gpu_util,
        &tick.gpu_temp,
        &tick.gpu_power,
        &tick.ram_used,
        &tick.ram_total,
        &tick.ram_experts,
        &tick.ram_page_cache,
        &tick.ram_other,
        &tick.look_vram,
        &tick.look_ram,
        &tick.look_ssd,
        &tick.look_peer,
        &tick.expert_hit_pct,
        &tick.expert_slots,
        &tick.preemptions_total,
        &tick.preempted_now,
        &tick.kv_refused_admit,
        &tick.kv_refused_grow,
        &tick.queue_refused_full,
        &tick.queue_refused_timeout,
        &tick.running,
        &tick.waiting,
        &tick.slots,
        &tick.conv_parked,
        &tick.conv_bytes,
        &tick.conv_restores,
        &tick.conv_evictions,
        &tick.draft_total,
        &tick.draft_accepted,
        &tick.draft_acc_pct,
        &tick.prompt_tokens_total,
        &tick.generation_tokens_total,
        &tick.model_state,
        &tick.uptime_s,
        &tick.requests_total,
        &tick.in_flight,
        &tick.ttft_p50,
        &tick.ttft_p90,
        &tick.ttft_p99,
        &tick.tpot_p50,
        &tick.tpot_p90,
        &tick.tpot_p99,
        &tick.e2e_p50,
        &tick.e2e_p90,
        &tick.e2e_p99,
    ]
}

fn row_to_tick(row: &rusqlite::Row<'_>) -> rusqlite::Result<Tick> {
    Ok(Tick {
        ts: row.get(0)?,
        prefill_tok_s: row.get(1)?,
        decode_tok_s: row.get(2)?,
        slot_tok_s: row.get(3)?,
        kv_used: row.get(4)?,
        kv_capacity: row.get(5)?,
        kv_peak: row.get(6)?,
        max_context: row.get(7)?,
        slot_ctx: row.get(8)?,
        slot_reused: row.get(9)?,
        cache_pct: row.get(10)?,
        gpu_used: row.get(11)?,
        gpu_total: row.get(12)?,
        gpu_peak: row.get(13)?,
        gpu_experts: row.get(14)?,
        gpu_kv: row.get(15)?,
        gpu_other: row.get(16)?,
        gpu_util: row.get(17)?,
        gpu_temp: row.get(18)?,
        gpu_power: row.get(19)?,
        ram_used: row.get(20)?,
        ram_total: row.get(21)?,
        ram_experts: row.get(22)?,
        ram_page_cache: row.get(23)?,
        ram_other: row.get(24)?,
        look_vram: row.get(25)?,
        look_ram: row.get(26)?,
        look_ssd: row.get(27)?,
        look_peer: row.get(28)?,
        expert_hit_pct: row.get(29)?,
        expert_slots: row.get(30)?,
        preemptions_total: row.get(31)?,
        preempted_now: row.get(32)?,
        kv_refused_admit: row.get(33)?,
        kv_refused_grow: row.get(34)?,
        queue_refused_full: row.get(35)?,
        queue_refused_timeout: row.get(36)?,
        running: row.get(37)?,
        waiting: row.get(38)?,
        slots: row.get(39)?,
        conv_parked: row.get(40)?,
        conv_bytes: row.get(41)?,
        conv_restores: row.get(42)?,
        conv_evictions: row.get(43)?,
        draft_total: row.get(44)?,
        draft_accepted: row.get(45)?,
        draft_acc_pct: row.get(46)?,
        prompt_tokens_total: row.get(47)?,
        generation_tokens_total: row.get(48)?,
        model_state: row.get(49)?,
        uptime_s: row.get(50)?,
        requests_total: row.get(51)?,
        in_flight: row.get(52)?,
        ttft_p50: row.get(53)?,
        ttft_p90: row.get(54)?,
        ttft_p99: row.get(55)?,
        tpot_p50: row.get(56)?,
        tpot_p90: row.get(57)?,
        tpot_p99: row.get(58)?,
        e2e_p50: row.get(59)?,
        e2e_p90: row.get(60)?,
        e2e_p99: row.get(61)?,
    })
}

fn turn_upsert_sql() -> String {
    let mut cols = vec!["node"];
    cols.extend(TURN_COLUMNS.iter().map(|(c, _)| *c));
    let placeholders = "?,".repeat(cols.len()).trim_end_matches(',').to_owned();
    let updates = TURN_COLUMNS
        .iter()
        .map(|(c, _)| format!("{c} = excluded.{c}"))
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "INSERT INTO turns ({}) VALUES ({}) ON CONFLICT(node, id) DO UPDATE SET {}",
        cols.join(", "),
        placeholders,
        updates
    )
}

fn turn_values<'a>(node: &'a dyn rusqlite::ToSql, turn: &'a Turn) -> Vec<&'a dyn rusqlite::ToSql> {
    vec![
        node,
        &turn.id,
        &turn.started_at,
        &turn.finished_at,
        &turn.state,
        &turn.http_status,
        &turn.path,
        &turn.stream,
        &turn.error,
        &turn.prompt_tokens,
        &turn.cached_tokens,
        &turn.completion_tokens,
        &turn.reasoning_tokens,
        &turn.prompt_n,
        &turn.cache_n,
        &turn.prompt_ms,
        &turn.prompt_per_second,
        &turn.predicted_n,
        &turn.predicted_ms,
        &turn.predicted_per_second,
        &turn.wallclock_s,
        &turn.first_token_s,
        &turn.draft_n,
        &turn.draft_n_accepted,
    ]
}

fn row_to_turn(row: &rusqlite::Row<'_>) -> rusqlite::Result<Turn> {
    Ok(Turn {
        id: row.get(0)?,
        started_at: row.get(1)?,
        finished_at: row.get(2)?,
        state: row.get(3)?,
        http_status: row.get(4)?,
        path: row.get(5)?,
        stream: row.get(6)?,
        error: row.get(7)?,
        prompt_tokens: row.get(8)?,
        cached_tokens: row.get(9)?,
        completion_tokens: row.get(10)?,
        reasoning_tokens: row.get(11)?,
        prompt_n: row.get(12)?,
        cache_n: row.get(13)?,
        prompt_ms: row.get(14)?,
        prompt_per_second: row.get(15)?,
        predicted_n: row.get(16)?,
        predicted_ms: row.get(17)?,
        predicted_per_second: row.get(18)?,
        wallclock_s: row.get(19)?,
        first_token_s: row.get(20)?,
        draft_n: row.get(21)?,
        draft_n_accepted: row.get(22)?,
    })
}

fn history_sql() -> String {
    let aggs = HISTORY_COLUMNS
        .iter()
        .map(|c| format!("AVG({c}) AS {c}"))
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "SELECT CAST(ts / ? AS INTEGER) * ? AS t, {aggs} \
         FROM ticks WHERE node = ? AND engine = ? AND ts >= ? GROUP BY t ORDER BY t"
    )
}

fn avg3(row: &rusqlite::Row<'_>, i: usize) -> rusqlite::Result<Option<f64>> {
    row.get::<_, Option<f64>>(i).map(|v| v.map(round3))
}

fn row_to_point(row: &rusqlite::Row<'_>) -> rusqlite::Result<HistoryPoint> {
    Ok(HistoryPoint {
        t: row.get(0)?,
        prefill_tok_s: avg3(row, 1)?,
        decode_tok_s: avg3(row, 2)?,
        slot_tok_s: avg3(row, 3)?,
        kv_used: avg3(row, 4)?,
        kv_capacity: avg3(row, 5)?,
        slot_ctx: avg3(row, 6)?,
        cache_pct: avg3(row, 7)?,
        gpu_used: avg3(row, 8)?,
        gpu_total: avg3(row, 9)?,
        gpu_experts: avg3(row, 10)?,
        gpu_kv: avg3(row, 11)?,
        gpu_other: avg3(row, 12)?,
        gpu_util: avg3(row, 13)?,
        gpu_temp: avg3(row, 14)?,
        gpu_power: avg3(row, 15)?,
        ram_used: avg3(row, 16)?,
        ram_total: avg3(row, 17)?,
        ram_experts: avg3(row, 18)?,
        ram_page_cache: avg3(row, 19)?,
        ram_other: avg3(row, 20)?,
        expert_hit_pct: avg3(row, 21)?,
        expert_slots: avg3(row, 22)?,
        conv_bytes: avg3(row, 23)?,
        running: avg3(row, 24)?,
        waiting: avg3(row, 25)?,
        draft_acc_pct: avg3(row, 26)?,
        events: BTreeMap::new(),
    })
}

fn event_counts(
    conn: &Connection,
    node: &str,
    engine: &str,
    since: f64,
    bucket: f64,
) -> Result<Vec<(f64, BTreeMap<&'static str, Option<f64>>)>, StoreError> {
    #[derive(Clone, Copy, Default)]
    struct Acc {
        sum: f64,
        seen: bool,
    }
    let cols = tick_read_cols();
    let mut stmt = conn.prepare(&format!(
        "SELECT ts, {cols} FROM ticks WHERE node = ? AND engine = ? AND ts >= ? ORDER BY ts"
    ))?;
    let rows = stmt.query_map(rusqlite::params![node, engine, since], row_to_tick)?;
    let finish = |acc: &[Acc; EVENT_COUNTERS.len()], restarts: f64| {
        let mut counts: BTreeMap<&'static str, Option<f64>> = EVENT_COUNTERS
            .iter()
            .enumerate()
            .map(|(i, &name)| {
                (
                    name,
                    if acc[i].seen {
                        Some(round3(acc[i].sum))
                    } else {
                        None
                    },
                )
            })
            .collect();
        counts.insert(
            "engine_restarts",
            if restarts > 0.0 {
                Some(round3(restarts))
            } else {
                None
            },
        );
        counts
    };
    let mut out: Vec<(f64, BTreeMap<&'static str, Option<f64>>)> = Vec::new();
    let mut prev: Option<Tick> = None;
    let mut key: Option<i64> = None;
    let mut acc = [Acc::default(); EVENT_COUNTERS.len()];
    let mut restarts = 0.0;
    for tick in rows {
        let tick = tick?;
        let k = (tick.ts / bucket).trunc() as i64;
        if key != Some(k) {
            if let Some(pk) = key.replace(k) {
                out.push((pk as f64 * bucket, finish(&acc, restarts)));
            }
            acc = [Acc::default(); EVENT_COUNTERS.len()];
            restarts = 0.0;
        }
        let restarted = engine_restarted(prev.as_ref(), &tick);
        let deltas = counter_deltas(prev.as_ref(), &tick);
        prev = Some(tick);
        if restarted {
            restarts += 1.0;
        }
        for (i, &name) in EVENT_COUNTERS.iter().enumerate() {
            if let Some(delta) = deltas[name] {
                acc[i].sum += delta;
                acc[i].seen = true;
            }
        }
    }
    if let Some(pk) = key {
        out.push((pk as f64 * bucket, finish(&acc, restarts)));
    }
    Ok(out)
}

pub(crate) fn now_secs() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or_default(|d| d.as_secs_f64())
}

pub(crate) fn round3(v: f64) -> f64 {
    format!("{v:.3}").parse().unwrap_or(v)
}

fn db_bytes(path: &Path) -> u64 {
    ["", "-wal", "-shm"]
        .iter()
        .map(|suffix| {
            let mut candidate = path.as_os_str().to_os_string();
            candidate.push(suffix);
            std::fs::metadata(&candidate).map_or(0, |m| m.len())
        })
        .sum()
}

fn stamp_node_name(conn: &Connection, node_name: &str) -> Result<(), StoreError> {
    conn.execute(
        &format!("INSERT OR IGNORE INTO meta (key, value) VALUES ('{NODE_KEY}', ?)"),
        [node_name],
    )?;
    Ok(())
}

fn stored_node_name(conn: &Connection) -> Result<Option<String>, StoreError> {
    match conn.query_row(
        &format!("SELECT value FROM meta WHERE key = '{NODE_KEY}'"),
        [],
        |r| r.get(0),
    ) {
        Ok(value) => Ok(Some(value)),
        Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
        Err(e) => Err(e.into()),
    }
}

pub fn stamped_node_name(path: &Path) -> Result<Option<String>, StoreError> {
    if !path.exists() {
        return Ok(None);
    }
    let conn = Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let has_meta: bool = conn.query_row(
        "SELECT count(*) > 0 FROM sqlite_master WHERE type='table' AND name='meta'",
        [],
        |r| r.get(0),
    )?;
    if !has_meta {
        return Ok(None);
    }
    match conn.query_row(
        &format!("SELECT value FROM meta WHERE key = '{NODE_KEY}'"),
        [],
        |r| r.get(0),
    ) {
        Ok(value) => Ok(Some(value)),
        Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
        Err(e) => Err(e.into()),
    }
}

fn is_legacy(conn: &Connection) -> Result<bool, StoreError> {
    let has_ticks: bool = conn.query_row(
        "SELECT COUNT(*) > 0 FROM sqlite_master WHERE type='table' AND name='ticks'",
        [],
        |r| r.get(0),
    )?;
    if !has_ticks {
        return Ok(false);
    }
    let has_node: bool = conn.query_row(
        "SELECT COUNT(*) > 0 FROM pragma_table_info('ticks') WHERE name='node'",
        [],
        |r| r.get(0),
    )?;
    Ok(!has_node)
}

fn needs_engine_rebuild(conn: &Connection) -> Result<bool, StoreError> {
    let has_ticks: bool = conn.query_row(
        "SELECT COUNT(*) > 0 FROM sqlite_master WHERE type='table' AND name='ticks'",
        [],
        |r| r.get(0),
    )?;
    if !has_ticks {
        return Ok(false);
    }
    let has_engine: bool = conn.query_row(
        "SELECT COUNT(*) > 0 FROM pragma_table_info('ticks') WHERE name='engine'",
        [],
        |r| r.get(0),
    )?;
    Ok(!has_engine)
}

fn rebuild_legacy(conn: &mut Connection, node_name: &str, engine: &str) -> Result<(), StoreError> {
    let txn = conn.transaction()?;
    txn.execute_batch(
        "ALTER TABLE ticks RENAME TO ticks_legacy;
         ALTER TABLE turns RENAME TO turns_legacy;
         DROP INDEX IF EXISTS idx_turns_started;",
    )?;
    txn.execute_batch(&fresh_schema())?;
    txn.execute(
        &legacy_copy_sql(
            "ticks",
            &["node", "engine", "ts"],
            &["?", "?", "ts"],
            &TICK_COLUMNS,
        ),
        [node_name, engine],
    )?;
    txn.execute(
        &legacy_copy_sql("turns", &["node"], &["?"], &TURN_COLUMNS),
        [node_name],
    )?;
    txn.execute_batch("DROP TABLE ticks_legacy; DROP TABLE turns_legacy;")?;
    txn.commit()?;
    Ok(())
}

fn rebuild_engine(conn: &mut Connection, engine: &str) -> Result<(), StoreError> {
    let txn = conn.transaction()?;
    txn.execute_batch("ALTER TABLE ticks RENAME TO ticks_legacy;")?;
    txn.execute_batch(&ticks_ddl("ticks"))?;
    txn.execute(
        &legacy_copy_sql(
            "ticks",
            &["node", "engine", "ts"],
            &["node", "?", "ts"],
            &TICK_COLUMNS,
        ),
        [engine],
    )?;
    txn.execute_batch("DROP TABLE ticks_legacy;")?;
    txn.commit()?;
    Ok(())
}

fn legacy_copy_sql(table: &str, head: &[&str], head_sel: &[&str], cols: &[(&str, &str)]) -> String {
    let names = head
        .iter()
        .copied()
        .chain(cols.iter().map(|(c, _)| *c))
        .collect::<Vec<_>>()
        .join(", ");
    let selects = head_sel
        .iter()
        .copied()
        .chain(cols.iter().map(|(c, _)| *c))
        .collect::<Vec<_>>()
        .join(", ");
    format!("INSERT INTO {table} ({names}) SELECT {selects} FROM {table}_legacy")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn baseline_schema() -> serde_json::Value {
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/parity/baseline/db/schema.json"
        );
        serde_json::from_str(&std::fs::read_to_string(path).expect("baseline schema.json"))
            .expect("baseline schema parses")
    }

    type ColInfo = (String, String, i64, Option<String>, i64);

    fn table_info(conn: &rusqlite::Connection, table: &str) -> Vec<ColInfo> {
        conn.prepare(&format!("PRAGMA table_info(\"{table}\")"))
            .expect("table_info pragma")
            .query_map([], |row| {
                Ok((
                    row.get("name")?,
                    row.get("type")?,
                    row.get("notnull")?,
                    row.get("dflt_value")?,
                    row.get("pk")?,
                ))
            })
            .expect("table_info query")
            .map(Result::unwrap)
            .collect()
    }

    #[test]
    fn fresh_store_schema_matches_committed_baseline() {
        let dir = tempfile::TempDir::new().expect("tempdir");
        let path = dir.path().join("monitor.db");
        let _store = Store::open(&path, "test-node", &["basalt"]).expect("open fresh store");
        let base = baseline_schema();
        let conn = rusqlite::Connection::open(&path).expect("reopen");

        for table in ["ticks", "turns", "meta"] {
            let cand = table_info(&conn, table);
            let base_cols = base["tables"][table]["columns"]
                .as_array()
                .expect("baseline columns");
            let want: Vec<ColInfo> = base_cols
                .iter()
                .map(|bc| {
                    (
                        bc[0].as_str().expect("baseline col name").to_owned(),
                        bc[1].as_str().expect("baseline type").to_owned(),
                        bc[2].as_i64().expect("baseline notnull"),
                        bc[3].as_str().map(str::to_owned),
                        bc[4].as_i64().expect("baseline pk"),
                    )
                })
                .collect();
            assert_eq!(cand, want, "{table} columns");
        }

        let cand_idx: Vec<(String, String)> = conn
            .prepare(
                "SELECT name, sql FROM sqlite_master \
                 WHERE type='index' AND sql IS NOT NULL ORDER BY name",
            )
            .expect("index stmt")
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .expect("index query")
            .map(Result::unwrap)
            .collect();
        let base_idx = base["indexes"].as_object().expect("baseline indexes");
        assert_eq!(cand_idx.len(), base_idx.len(), "index count");
        for (name, sql) in &cand_idx {
            let want = base_idx
                .get(name.as_str())
                .unwrap_or_else(|| panic!("undeclared new index {name}"))
                .as_str()
                .expect("index sql");
            assert_eq!(sql, want, "index {name} sql");
        }

        let has_meta: bool = conn
            .query_row(
                "SELECT count(*) FROM sqlite_master WHERE type='table' AND name='meta'",
                [],
                |r| r.get::<_, i64>(0),
            )
            .expect("meta count")
            > 0;
        assert!(has_meta, "meta table is reserved");
        let version: i64 = conn
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .expect("user_version");
        assert_eq!(version, 2);
    }

    #[test]
    fn set_meta_inserts_and_replaces() {
        let dir = tempfile::TempDir::new().expect("tempdir");
        let store =
            Store::open(&dir.path().join("monitor.db"), "test-node", &["basalt"]).expect("open");
        store
            .set_meta("engine_version:basalt", "0.10.0")
            .expect("set");
        store
            .set_meta("engine_version:basalt", "0.11.0")
            .expect("replace");
        let conn = store.lock().expect("lock");
        let value: String = conn
            .query_row(
                "SELECT value FROM meta WHERE key = 'engine_version:basalt'",
                [],
                |r| r.get(0),
            )
            .expect("row");
        assert_eq!(value, "0.11.0");
    }

    #[test]
    fn latest_tick_roundtrips_and_upserts_on_conflict() {
        let dir = tempfile::TempDir::new().expect("tempdir");
        let store =
            Store::open(&dir.path().join("monitor.db"), "test-node", &["basalt"]).expect("open");
        assert!(store.latest_tick("basalt").expect("empty latest").is_none());

        let older = Tick {
            ts: 100.0,
            prefill_tok_s: Some(1.5),
            ..Tick::default()
        };
        let newer = Tick {
            ts: 200.0,
            decode_tok_s: Some(2.5),
            kv_used: Some(0.0),
            model_state: Some("idle".to_owned()),
            ..Tick::default()
        };
        store.record_tick("basalt", &older).expect("record older");
        store.record_tick("basalt", &newer).expect("record newer");
        assert_eq!(
            store.latest_tick("basalt").expect("latest").expect("some"),
            newer
        );

        {
            let conn = store.lock().expect("lock");
            let typeof_kv: String = conn
                .query_row(
                    "SELECT typeof(kv_used) FROM ticks WHERE ts = 200.0",
                    [],
                    |r| r.get(0),
                )
                .expect("typeof");
            assert_eq!(typeof_kv, "integer", "INTEGER affinity on 0.0");
        }

        let replaced = Tick {
            ts: 200.0,
            kv_capacity: Some(262144.0),
            ..Tick::default()
        };
        store
            .record_tick("basalt", &replaced)
            .expect("upsert same ts");
        assert_eq!(
            store.latest_tick("basalt").expect("latest").expect("some"),
            replaced
        );
        let conn = store.lock().expect("lock");
        let count: i64 = conn
            .query_row("SELECT COUNT(*) FROM ticks", [], |r| r.get(0))
            .expect("count");
        assert_eq!(count, 2);
    }

    #[test]
    fn turns_upsert_filters_blank_ids_and_read_back_newest_first() {
        let dir = tempfile::TempDir::new().expect("tempdir");
        let store =
            Store::open(&dir.path().join("monitor.db"), "test-node", &["basalt"]).expect("open");
        assert!(store.turns(10).expect("turns").is_empty());

        let first = Turn {
            id: "req-1".to_owned(),
            started_at: Some(100.0),
            state: Some("done".to_owned()),
            ..Turn::default()
        };
        let second = Turn {
            id: "req-2".to_owned(),
            started_at: Some(200.0),
            http_status: Some(200),
            predicted_n: Some(12),
            ..Turn::default()
        };
        let blank = Turn {
            id: String::new(),
            started_at: Some(300.0),
            ..Turn::default()
        };
        store.upsert_turns(&[first.clone(), blank]).expect("upsert");
        assert_eq!(store.turns(10).expect("turns"), vec![first.clone()]);

        let mut first = first;
        first.state = Some("done-again".to_owned());
        store
            .upsert_turns(&[first.clone(), second.clone()])
            .expect("upsert again");
        let got = store.turns(10).expect("turns");
        assert_eq!(got, vec![second, first]);
        assert_eq!(got[1].state.as_deref(), Some("done-again"));

        assert_eq!(store.turns(1).expect("limited").len(), 1);
    }

    #[test]
    fn history_buckets_averages_and_rounds_to_three_dp() {
        let dir = tempfile::TempDir::new().expect("tempdir");
        let store =
            Store::open(&dir.path().join("monitor.db"), "test-node", &["basalt"]).expect("open");

        let empty = store.history("basalt", None, 600).expect("history");
        assert_eq!(
            empty,
            History {
                window_s: None,
                bucket_s: 1.0,
                points: vec![]
            }
        );

        let base = now_secs().floor();
        for (ts, prefill) in [(base - 3.0, 10.0), (base - 2.5, 20.333), (base - 2.0, 30.0)] {
            store
                .record_tick(
                    "basalt",
                    &Tick {
                        ts,
                        prefill_tok_s: Some(prefill),
                        ..Tick::default()
                    },
                )
                .expect("record tick");
        }

        let hist = store.history("basalt", Some(10.0), 600).expect("history");
        assert_eq!(hist.window_s, Some(10.0));
        assert_eq!(hist.bucket_s, 1.0);
        assert_eq!(hist.points.len(), 2);
        assert_eq!(hist.points[0].t, base - 3.0);
        assert_eq!(hist.points[0].prefill_tok_s, Some(15.166));
        assert_eq!(hist.points[1].t, base - 2.0);
        assert_eq!(hist.points[1].prefill_tok_s, Some(30.0));
        assert_eq!(hist.points[0].decode_tok_s, None);
    }

    #[test]
    fn counter_deltas_null_across_restart_then_no_false_spike() {
        let first = Tick {
            ts: 100.0,
            uptime_s: Some(1000.0),
            preemptions_total: Some(5.0),
            ..Tick::default()
        };
        assert_eq!(counter_deltas(None, &first)["preemptions_total"], None);

        let second = Tick {
            ts: 101.0,
            uptime_s: Some(1001.0),
            preemptions_total: Some(8.0),
            ..Tick::default()
        };
        assert_eq!(
            counter_deltas(Some(&first), &second)["preemptions_total"],
            Some(3.0)
        );

        let restarted = Tick {
            ts: 102.0,
            uptime_s: Some(3.0),
            preemptions_total: Some(0.0),
            ..Tick::default()
        };
        assert_eq!(
            counter_deltas(Some(&second), &restarted)["preemptions_total"],
            None
        );

        let after = Tick {
            ts: 103.0,
            uptime_s: Some(4.0),
            preemptions_total: Some(1.0),
            ..Tick::default()
        };
        assert_eq!(
            counter_deltas(Some(&restarted), &after)["preemptions_total"],
            Some(1.0)
        );
    }

    #[test]
    fn counter_deltas_negative_counter_rebaselines_it_only() {
        let prev = Tick {
            ts: 100.0,
            uptime_s: Some(1000.0),
            preemptions_total: Some(10.0),
            kv_refused_admit: Some(4.0),
            ..Tick::default()
        };
        let cur = Tick {
            ts: 101.0,
            uptime_s: Some(1001.0),
            preemptions_total: Some(12.0),
            kv_refused_admit: Some(1.0),
            ..Tick::default()
        };
        let deltas = counter_deltas(Some(&prev), &cur);
        assert_eq!(deltas["kv_refused_admit"], None);
        assert_eq!(deltas["preemptions_total"], Some(2.0));
    }

    #[test]
    fn every_event_counter_maps_to_a_tick_field() {
        let full = Tick {
            preemptions_total: Some(1.0),
            kv_refused_admit: Some(1.0),
            kv_refused_grow: Some(1.0),
            queue_refused_full: Some(1.0),
            queue_refused_timeout: Some(1.0),
            look_vram: Some(1.0),
            look_ram: Some(1.0),
            look_ssd: Some(1.0),
            look_peer: Some(1.0),
            conv_parked: Some(1.0),
            conv_restores: Some(1.0),
            conv_evictions: Some(1.0),
            requests_total: Some(1.0),
            draft_total: Some(1.0),
            draft_accepted: Some(1.0),
            ..Tick::default()
        };
        for name in EVENT_COUNTERS {
            assert_eq!(counter_value(&full, name), Some(1.0), "{name} is unmapped");
        }
    }

    #[test]
    fn history_events_sum_counter_deltas_per_bucket() {
        let dir = tempfile::TempDir::new().expect("tempdir");
        let store =
            Store::open(&dir.path().join("monitor.db"), "test-node", &["basalt"]).expect("open");

        let base = now_secs().floor();
        for (ts, uptime, pre, kv) in [
            (base - 3.0, 100.0, 5.0, 1.0),
            (base - 2.5, 100.5, 7.0, 3.0),
            (base - 2.0, 90.0, 0.0, 0.0),
            (base - 1.0, 91.0, 1.0, 2.0),
            (base - 0.5, 91.5, 2.0, 2.0),
        ] {
            store
                .record_tick(
                    "basalt",
                    &Tick {
                        ts,
                        uptime_s: Some(uptime),
                        preemptions_total: Some(pre),
                        kv_refused_admit: Some(kv),
                        ..Tick::default()
                    },
                )
                .expect("record tick");
        }

        let hist = store.history("basalt", Some(10.0), 600).expect("history");
        assert_eq!(hist.points.len(), 3);
        assert_eq!(hist.points[0].events["preemptions_total"], Some(2.0));
        assert_eq!(hist.points[0].events["kv_refused_admit"], Some(2.0));
        assert_eq!(hist.points[1].events["preemptions_total"], None);
        assert_eq!(hist.points[2].events["preemptions_total"], Some(2.0));
        assert_eq!(hist.points[2].events["kv_refused_admit"], Some(2.0));
        assert_eq!(hist.points[2].events["queue_refused_full"], None);
        assert_eq!(hist.points[1].events["engine_restarts"], Some(1.0));
        assert_eq!(hist.points[0].events["engine_restarts"], None);
        assert_eq!(hist.points[2].events["engine_restarts"], None);
        assert!(hist.points.iter().all(|p| p.events["look_vram"].is_none()));
    }

    #[test]
    fn db_info_reports_size_and_spans_and_prune_reclaims() {
        let dir = tempfile::TempDir::new().expect("tempdir");
        let path = dir.path().join("monitor.db");
        let store = Store::open(&path, "test-node", &["basalt"]).expect("open");

        let info = store.db_info().expect("db_info");
        assert_eq!(info.ticks, 0);
        assert_eq!(info.turns, 0);
        assert_eq!(info.oldest_ts, None);
        assert_eq!(info.newest_ts, None);
        assert!(info.file_bytes > 0);

        let base = now_secs().floor();
        for ts in [base - 100.0, base - 50.0, base - 10.0] {
            store
                .record_tick(
                    "basalt",
                    &Tick {
                        ts,
                        ..Tick::default()
                    },
                )
                .expect("tick");
        }
        store
            .upsert_turns(&[Turn {
                id: "old".to_owned(),
                started_at: Some(base - 100.0),
                ..Turn::default()
            }])
            .expect("turns");

        let info = store.db_info().expect("db_info");
        assert_eq!(info.ticks, 3);
        assert_eq!(info.turns, 1);
        assert_eq!(info.oldest_ts, Some(base - 100.0));
        assert_eq!(info.newest_ts, Some(base - 10.0));

        let est = store.prune_estimate(base - 60.0).expect("estimate");
        assert_eq!(est.ticks, 1);
        assert_eq!(est.turns, 1);
        assert_eq!(est.total_rows, 4);
        assert_eq!(
            est.est_bytes_reclaimed,
            (est.file_bytes as f64 / 2.0) as i64
        );

        let res = store.prune(base - 60.0).expect("prune");
        assert_eq!(res.deleted_ticks, 1);
        assert_eq!(res.deleted_turns, 1);
        let info = store.db_info().expect("db_info after");
        assert_eq!(info.ticks, 2);
        assert_eq!(info.turns, 0);
        assert_eq!(info.oldest_ts, Some(base - 50.0));
    }

    #[test]
    fn legacy_db_rebuilds_rows_preserved_and_node_stamped_once() {
        let dir = tempfile::TempDir::new().expect("tempdir");
        let path = dir.path().join("monitor.db");

        {
            let conn = rusqlite::Connection::open(&path).expect("legacy conn");
            let tick_cols = TICK_COLUMNS
                .iter()
                .map(|(c, t)| format!("{c} {t}"))
                .collect::<Vec<_>>()
                .join(", ");
            let turn_cols = TURN_COLUMNS[1..]
                .iter()
                .map(|(c, t)| format!("{c} {t}"))
                .collect::<Vec<_>>()
                .join(", ");
            conn.execute_batch(&format!(
                "CREATE TABLE ticks (ts REAL PRIMARY KEY, {tick_cols});
                 CREATE TABLE turns (id TEXT PRIMARY KEY, {turn_cols});
                 CREATE INDEX idx_turns_started ON turns (started_at);
                 INSERT INTO ticks (ts, prefill_tok_s, model_state) VALUES
                     (100.0, 12.5, 'idle'), (200.0, NULL, NULL);
                 INSERT INTO turns (id, started_at, state) VALUES ('req-1', 150.0, 'done');"
            ))
            .expect("legacy schema");
            let version: i64 = conn
                .query_row("PRAGMA user_version", [], |r| r.get(0))
                .expect("version");
            assert_eq!(version, 0);
        }

        let store = Store::open(&path, "legacy-node", &["basalt"]).expect("migrate");
        assert_eq!(store.node_name(), "legacy-node");

        let conn = rusqlite::Connection::open(&path).expect("reopen");
        let rows: Vec<(String, String, f64, Option<f64>)> = conn
            .prepare("SELECT node, engine, ts, prefill_tok_s FROM ticks ORDER BY ts")
            .expect("select")
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))
            .expect("query")
            .map(Result::unwrap)
            .collect();
        assert_eq!(
            rows,
            vec![
                (
                    "legacy-node".to_owned(),
                    "basalt".to_owned(),
                    100.0,
                    Some(12.5)
                ),
                ("legacy-node".to_owned(), "basalt".to_owned(), 200.0, None)
            ]
        );
        let idx_sql: String = conn
            .query_row(
                "SELECT sql FROM sqlite_master WHERE name='idx_turns_started'",
                [],
                |r| r.get(0),
            )
            .expect("index sql");
        assert_eq!(
            idx_sql,
            "CREATE INDEX idx_turns_started ON turns (started_at)"
        );

        let turns = store.turns(10).expect("turns");
        assert_eq!(turns.len(), 1);
        assert_eq!(turns[0].id, "req-1");
        assert_eq!(
            store
                .latest_tick("basalt")
                .expect("latest")
                .expect("some")
                .ts,
            200.0
        );

        let version: i64 = conn
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .expect("version after");
        assert_eq!(version, 2);
        drop(store);
        let again = Store::open(&path, "other-node", &["basalt"]).expect("other reopen");
        assert_eq!(again.node_name(), "legacy-node");
        assert!(again.latest_tick("basalt").expect("latest").is_some());
    }

    #[test]
    fn stamped_node_name_reports_stamp_state_without_creating_or_stamping() {
        let dir = tempfile::tempdir().expect("tmp");
        let db = dir.path().join("monitor.db");
        assert_eq!(stamped_node_name(&db).expect("check"), None);
        assert!(!db.exists());
        let store = Store::open(&db, "lab-node", &["basalt"]).expect("open");
        assert_eq!(store.node_name(), "lab-node");
        assert_eq!(
            stamped_node_name(&db).expect("check"),
            Some("lab-node".to_string())
        );
        drop(store);
        let again = Store::open(&db, "other-node", &["basalt"]).expect("reopen");
        assert_eq!(again.node_name(), "lab-node");
        assert_eq!(
            stamped_node_name(&db).expect("check"),
            Some("lab-node".to_string())
        );
    }

    #[test]
    fn v1_db_engine_rebuild_stamps_configured_engine_preserving_rows() {
        let dir = tempfile::TempDir::new().expect("tempdir");
        let path = dir.path().join("monitor.db");

        {
            let conn = rusqlite::Connection::open(&path).expect("v1 conn");
            let tick_cols = TICK_COLUMNS
                .iter()
                .map(|(c, t)| format!("{c} {t}"))
                .collect::<Vec<_>>()
                .join(", ");
            let turn_cols = TURN_COLUMNS
                .iter()
                .map(|(c, t)| format!("{c} {t}"))
                .collect::<Vec<_>>()
                .join(", ");
            conn.execute_batch(&format!(
                "CREATE TABLE ticks (node TEXT NOT NULL, ts REAL, {tick_cols}, PRIMARY KEY (node, ts));
                 CREATE TABLE turns (node TEXT NOT NULL, {turn_cols}, PRIMARY KEY (node, id));
                 CREATE INDEX idx_turns_started ON turns (started_at);
                 CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
                 INSERT INTO meta (key, value) VALUES ('node_name', 'v1-node');
                 INSERT INTO ticks (node, ts, prefill_tok_s, model_state) VALUES
                     ('v1-node', 100.0, 12.5, 'idle'),
                     ('v1-node', 200.0, NULL, NULL),
                     ('v1-node', 300.0, 7.5, 'busy');
                 INSERT INTO turns (node, id, started_at, state) VALUES
                     ('v1-node', 'req-1', 150.0, 'done'),
                     ('v1-node', 'req-2', 250.0, 'done');
                 PRAGMA user_version = 1;"
            ))
            .expect("v1 schema");
        }

        let store = Store::open(&path, "other-node", &["basalt"]).expect("migrate");

        assert_eq!(store.node_name(), "v1-node");
        let conn = rusqlite::Connection::open(&path).expect("reopen");
        let rows: Vec<(String, String, f64, Option<f64>)> = conn
            .prepare("SELECT node, engine, ts, prefill_tok_s FROM ticks ORDER BY ts")
            .expect("select")
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))
            .expect("query")
            .map(Result::unwrap)
            .collect();
        assert_eq!(
            rows,
            vec![
                ("v1-node".to_owned(), "basalt".to_owned(), 100.0, Some(12.5)),
                ("v1-node".to_owned(), "basalt".to_owned(), 200.0, None),
                ("v1-node".to_owned(), "basalt".to_owned(), 300.0, Some(7.5)),
            ]
        );
        let quantiles_set: i64 = conn
            .query_row(
                &format!(
                    "SELECT COUNT(*) FROM ticks WHERE {}",
                    QUANTILE_COLUMNS
                        .iter()
                        .map(|(c, _)| format!("{c} IS NOT NULL"))
                        .collect::<Vec<_>>()
                        .join(" OR ")
                ),
                [],
                |r| r.get(0),
            )
            .expect("quantile count");
        assert_eq!(quantiles_set, 0);
        assert_eq!(store.turns(10).expect("turns").len(), 2);
        assert_eq!(
            store
                .latest_tick("basalt")
                .expect("latest")
                .expect("some")
                .ts,
            300.0
        );
        let version: i64 = conn
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .expect("version");
        assert_eq!(version, 2);
    }

    #[test]
    fn record_tick_stamps_the_named_engine_per_call() {
        let dir = tempfile::tempdir().expect("tmp");
        let path = dir.path().join("monitor.db");
        let store = Store::open(&path, "test-node", &["sglang", "vllm"]).expect("open");
        assert_eq!(store.engines(), ["sglang".to_owned(), "vllm".to_owned()]);
        store
            .record_tick(
                "sglang",
                &Tick {
                    ts: 100.0,
                    prefill_tok_s: Some(3.5),
                    ..Tick::default()
                },
            )
            .expect("record");
        let conn = store.lock().expect("lock");
        let row: (String, Option<f64>, Option<f64>, Option<f64>) = conn
            .query_row(
                "SELECT engine, ttft_p50, tpot_p90, e2e_p99 FROM ticks WHERE ts = 100.0",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .expect("row");
        assert_eq!(row.0, "sglang");
        assert_eq!((row.1, row.2, row.3), (None, None, None));
        drop(conn);

        store
            .record_tick(
                "vllm",
                &Tick {
                    ts: 100.0,
                    ..Tick::default()
                },
            )
            .expect("record other engine");
        let count: i64 = store
            .lock()
            .expect("lock")
            .query_row("SELECT COUNT(*) FROM ticks", [], |r| r.get(0))
            .expect("count");
        assert_eq!(count, 2);
    }

    #[test]
    fn quantile_columns_round_trip_through_the_tick() {
        let dir = tempfile::tempdir().expect("tmp");
        let store =
            Store::open(&dir.path().join("monitor.db"), "test-node", &["vllm"]).expect("open");
        store
            .record_tick(
                "vllm",
                &Tick {
                    ts: 100.0,
                    ttft_p50: Some(0.025),
                    ttft_p99: Some(0.05),
                    e2e_p99: Some(0.99),
                    ..Tick::default()
                },
            )
            .expect("record");
        let latest = store.latest_tick("vllm").expect("latest").expect("row");
        assert_eq!(
            (latest.ttft_p50, latest.tpot_p90, latest.e2e_p99),
            (Some(0.025), None, Some(0.99))
        );
        let after = store.ticks_after("vllm", 0.0).expect("ticks");
        assert_eq!(after.len(), 1);
        assert_eq!(after[0].ttft_p99, Some(0.05));
        store
            .record_tick(
                "vllm",
                &Tick {
                    ts: 100.0,
                    ..Tick::default()
                },
            )
            .expect("re-record");
        assert_eq!(
            store
                .latest_tick("vllm")
                .expect("latest")
                .expect("row")
                .ttft_p50,
            None
        );
    }

    #[test]
    fn ingest_ticks_merge_a_foreign_node_idempotently() {
        let dir = tempfile::tempdir().expect("tmp");
        let store =
            Store::open(&dir.path().join("monitor.db"), "test-node", &["basalt"]).expect("open");
        let batch = vec![
            Tick {
                ts: 100.0,
                gpu_util: Some(0.5),
                ..Tick::default()
            },
            Tick {
                ts: 101.0,
                gpu_util: Some(0.6),
                ..Tick::default()
            },
        ];
        store
            .ingest_ticks("gpu-box", "basalt", &batch)
            .expect("ingest");
        store
            .ingest_ticks("gpu-box", "basalt", &batch)
            .expect("replay");
        let conn = store.lock().expect("lock");
        let count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM ticks WHERE node = 'gpu-box'",
                [],
                |r| r.get(0),
            )
            .expect("count");
        assert_eq!(count, 2);
        let util: Option<f64> = conn
            .query_row(
                "SELECT gpu_util FROM ticks WHERE node = 'gpu-box' AND ts = 101.0",
                [],
                |r| r.get(0),
            )
            .expect("row");
        assert_eq!(util, Some(0.6));
        drop(conn);
        assert!(store.latest_tick("basalt").expect("latest").is_none());
        assert_eq!(store.db_info().expect("db info").ticks, 0);
    }

    #[test]
    fn export_ticks_returns_the_foreign_rows_and_orders_them() {
        let dir = tempfile::tempdir().expect("tmp");
        let store =
            Store::open(&dir.path().join("monitor.db"), "test-node", &["basalt"]).expect("open");
        store
            .record_tick(
                "basalt",
                &Tick {
                    ts: 10.0,
                    ..Tick::default()
                },
            )
            .expect("record");
        store
            .ingest_ticks(
                "gpu-box",
                "basalt",
                &[
                    Tick {
                        ts: 101.0,
                        ..Tick::default()
                    },
                    Tick {
                        ts: 100.0,
                        ..Tick::default()
                    },
                ],
            )
            .expect("ingest");
        store
            .ingest_ticks(
                "laptop",
                "vllm",
                &[Tick {
                    ts: 50.0,
                    ..Tick::default()
                }],
            )
            .expect("ingest");
        let exported = store.export_ticks().expect("export");
        assert_eq!(
            exported
                .iter()
                .map(|(node, engine, tick)| (node.as_str(), engine.as_str(), tick.ts))
                .collect::<Vec<_>>(),
            [
                ("gpu-box", "basalt", 100.0),
                ("gpu-box", "basalt", 101.0),
                ("laptop", "vllm", 50.0)
            ]
        );
    }

    #[test]
    fn fleet_latest_returns_the_newest_tick_per_node_and_engine() {
        let dir = tempfile::tempdir().expect("tmp");
        let store =
            Store::open(&dir.path().join("monitor.db"), "test-node", &["basalt"]).expect("open");
        store
            .record_tick(
                "basalt",
                &Tick {
                    ts: 10.0,
                    gpu_util: Some(1.0),
                    ..Tick::default()
                },
            )
            .expect("record");
        store
            .ingest_ticks(
                "gpu-box",
                "basalt",
                &[
                    Tick {
                        ts: 20.0,
                        gpu_util: Some(2.0),
                        ..Tick::default()
                    },
                    Tick {
                        ts: 30.0,
                        gpu_util: Some(3.0),
                        ..Tick::default()
                    },
                ],
            )
            .expect("ingest");
        store
            .ingest_ticks(
                "gpu-box",
                "ollama",
                &[Tick {
                    ts: 25.0,
                    gpu_used: Some(4096.0),
                    ..Tick::default()
                }],
            )
            .expect("ingest");
        store
            .ingest_ticks(
                "sparse-box",
                "llamacpp",
                &[Tick {
                    ts: 5.0,
                    ..Tick::default()
                }],
            )
            .expect("ingest");

        let latest = store.fleet_latest().expect("fleet latest");
        let keys: Vec<(&str, &str, f64)> = latest
            .iter()
            .map(|(node, engine, tick)| (node.as_str(), engine.as_str(), tick.ts))
            .collect();
        assert_eq!(
            keys,
            vec![
                ("gpu-box", "basalt", 30.0),
                ("gpu-box", "ollama", 25.0),
                ("sparse-box", "llamacpp", 5.0),
                ("test-node", "basalt", 10.0),
            ]
        );
        let gpu_basalt = latest
            .iter()
            .find(|(n, e, _)| n == "gpu-box" && e == "basalt")
            .expect("gpu-box basalt");
        assert_eq!(gpu_basalt.2.gpu_util, Some(3.0));
    }

    #[test]
    fn history_for_buckets_a_foreign_nodes_rows() {
        let dir = tempfile::tempdir().expect("tmp");
        let store =
            Store::open(&dir.path().join("monitor.db"), "test-node", &["basalt"]).expect("open");
        let now = now_secs();
        store
            .ingest_ticks(
                "gpu-box",
                "basalt",
                &[Tick {
                    ts: now - 10.0,
                    gpu_util: Some(0.25),
                    ..Tick::default()
                }],
            )
            .expect("ingest");
        let hist = store
            .history_for("gpu-box", "basalt", Some(3600.0), 600)
            .expect("history");
        assert_eq!(hist.window_s, Some(3600.0));
        let utils: Vec<Option<f64>> = hist.points.iter().map(|p| p.gpu_util).collect();
        assert_eq!(utils, vec![Some(0.25)]);
        assert!(
            store
                .history("basalt", Some(3600.0), 600)
                .expect("own history")
                .points
                .is_empty()
        );
    }

    #[test]
    fn ticks_after_returns_rows_strictly_newer_than_the_watermark() {
        let dir = tempfile::tempdir().expect("tmp");
        let store =
            Store::open(&dir.path().join("monitor.db"), "test-node", &["basalt"]).expect("open");
        for ts in [100.0, 200.0, 300.0] {
            store
                .record_tick(
                    "basalt",
                    &Tick {
                        ts,
                        ..Tick::default()
                    },
                )
                .expect("record");
        }
        let after = store.ticks_after("basalt", 200.0).expect("ticks_after");
        assert_eq!(after.len(), 1);
        assert_eq!(after[0].ts, 300.0);
        let all = store.ticks_after("basalt", 0.0).expect("ticks_after all");
        assert_eq!(
            all.iter().map(|t| t.ts).collect::<Vec<_>>(),
            [100.0, 200.0, 300.0]
        );
        assert!(
            store
                .ticks_after("vllm", 0.0)
                .expect("other engine")
                .is_empty()
        );
    }

    #[test]
    fn tick_reads_are_engine_keyed() {
        let dir = tempfile::tempdir().expect("tmp");
        let store = Store::open(
            &dir.path().join("monitor.db"),
            "test-node",
            &["basalt", "vllm"],
        )
        .expect("open");

        store
            .record_tick(
                "basalt",
                &Tick {
                    ts: 100.0,
                    ..Tick::default()
                },
            )
            .expect("tick");
        store
            .record_tick(
                "basalt",
                &Tick {
                    ts: 200.0,
                    ..Tick::default()
                },
            )
            .expect("tick");
        store
            .record_tick(
                "vllm",
                &Tick {
                    ts: 300.0,
                    ..Tick::default()
                },
            )
            .expect("tick");
        assert_eq!(
            store
                .latest_tick("basalt")
                .expect("latest")
                .expect("some")
                .ts,
            200.0
        );
        assert_eq!(
            store.latest_tick("vllm").expect("latest").expect("some").ts,
            300.0
        );

        let base = now_secs().floor();
        store
            .record_tick(
                "basalt",
                &Tick {
                    ts: base - 1.0,
                    prefill_tok_s: Some(10.0),
                    ..Tick::default()
                },
            )
            .expect("tick");
        store
            .record_tick(
                "vllm",
                &Tick {
                    ts: base - 1.0,
                    prefill_tok_s: Some(20.0),
                    ..Tick::default()
                },
            )
            .expect("tick");
        let basalt = store.history("basalt", Some(10.0), 600).expect("history");
        let vllm = store.history("vllm", Some(10.0), 600).expect("history");
        assert_eq!(basalt.points[0].prefill_tok_s, Some(10.0));
        assert_eq!(vllm.points[0].prefill_tok_s, Some(20.0));

        assert!(store.latest_tick("nope").expect("latest").is_none());
        assert!(
            store
                .history("nope", Some(10.0), 600)
                .expect("history")
                .points
                .is_empty()
        );
    }

    #[test]
    fn audit_rows_roundtrip_newest_first_with_cap() {
        let dir = tempfile::TempDir::new().expect("tempdir");
        let store =
            Store::open(&dir.path().join("monitor.db"), "test-node", &["basalt"]).expect("open");
        assert!(store.audit_events(10).expect("empty").is_empty());
        for i in 0..3 {
            store
                .record_audit(&AuditRow {
                    detail: None,
                    ts: 100.0 + f64::from(i),
                    surface: "hub-ui".to_owned(),
                    verb: Some("kill".to_owned()),
                    node: "gpu-box".to_owned(),
                    target: Some("llama.cpp".to_owned()),
                    result: "ok".to_owned(),
                })
                .expect("record audit");
        }
        store
            .record_audit(&AuditRow {
                detail: None,
                ts: 50.0,
                surface: "auto".to_owned(),
                verb: Some("df".to_owned()),
                node: "gpu-box".to_owned(),
                target: None,
                result: "refused".to_owned(),
            })
            .expect("record audit");
        let rows = store.audit_events(10).expect("events");
        assert_eq!(rows.len(), 4);
        assert_eq!(
            rows[0],
            AuditRow {
                detail: None,
                ts: 102.0,
                surface: "hub-ui".to_owned(),
                verb: Some("kill".to_owned()),
                node: "gpu-box".to_owned(),
                target: Some("llama.cpp".to_owned()),
                result: "ok".to_owned(),
            }
        );
        assert_eq!(rows[3].ts, 50.0);
        assert_eq!(rows[3].target, None);
        assert_eq!(store.audit_events(2).expect("capped").len(), 2);
    }

    #[test]
    fn audit_rows_survive_prune() {
        let dir = tempfile::TempDir::new().expect("tempdir");
        let store =
            Store::open(&dir.path().join("monitor.db"), "test-node", &["basalt"]).expect("open");
        store
            .record_tick(
                "basalt",
                &Tick {
                    ts: 100.0,
                    ..Tick::default()
                },
            )
            .expect("tick");
        store
            .upsert_turns(&[Turn {
                id: "t1".to_owned(),
                started_at: Some(100.0),
                ..Turn::default()
            }])
            .expect("turns");
        store
            .record_audit(&AuditRow {
                detail: None,
                ts: 100.0,
                surface: "chat".to_owned(),
                verb: Some("load".to_owned()),
                node: "test-node".to_owned(),
                target: Some("m1".to_owned()),
                result: "ok".to_owned(),
            })
            .expect("audit");
        let result = store.prune(1_000.0).expect("prune");
        assert_eq!(result.deleted_ticks, 1);
        assert_eq!(result.deleted_turns, 1);
        let rows = store.audit_events(10).expect("events");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].surface, "chat");
    }

    #[test]
    fn agent_audit_rows_spool_query_dedup_and_export() {
        let dir = tempfile::TempDir::new().expect("tempdir");
        let store =
            Store::open(&dir.path().join("monitor.db"), "hub-node", &["basalt"]).expect("open");
        let agent_row = |verb: &str, node: &str| AuditRow {
            detail: None,
            ts: 1000.0,
            surface: "agent".to_owned(),
            verb: Some(verb.to_owned()),
            node: node.to_owned(),
            target: Some("webapp".to_owned()),
            result: "rejected".to_owned(),
        };
        store
            .record_audit(&agent_row("message", "node-a"))
            .expect("audit");
        store
            .record_audit(&agent_row("message", "hub-node"))
            .expect("audit");
        store
            .record_audit(&AuditRow {
                surface: "hub-ui".to_owned(),
                ..agent_row("load", "hub-node")
            })
            .expect("audit");
        let backlog = store.agent_audit_after(0).expect("backlog");
        assert_eq!(backlog.len(), 2, "only agent rows ride the backlog");
        assert!(backlog[0].0 < backlog[1].0, "row-id order");
        let newest = backlog[1].0;
        assert!(store.agent_audit_after(newest).expect("backlog").is_empty());
        assert_eq!(store.max_agent_audit_rowid().expect("max"), newest);
        let row = agent_row("spawn", "node-b");
        assert_eq!(
            store
                .ingest_audit(&[row.clone(), row.clone()])
                .expect("ingest"),
            1,
            "a replayed row inserts once"
        );
        assert_eq!(
            store
                .ingest_audit(&[agent_row("resume", "node-b")])
                .expect("ingest"),
            1
        );
        let exported = store.export_audit().expect("export");
        assert_eq!(exported.len(), 3, "node-a + node-b ×2");
        assert!(
            exported
                .iter()
                .all(|r| r.node != "hub-node" && r.surface == "agent"),
            "export never carries the store's own Node or a verb row"
        );
    }

    #[test]
    fn agent_event_detail_round_trips_and_dedups_per_event() {
        let dir = tempfile::TempDir::new().expect("tempdir");
        let store =
            Store::open(&dir.path().join("monitor.db"), "hub-node", &["basalt"]).expect("open");
        let event = |detail: &str| AuditRow {
            ts: 1000.0,
            surface: "agent".to_owned(),
            verb: Some("subagent".to_owned()),
            node: "node-a".to_owned(),
            target: Some("webapp".to_owned()),
            detail: Some(detail.to_owned()),
            result: "ok".to_owned(),
        };
        store.record_audit(&event("alpha")).expect("audit");
        assert_eq!(
            store
                .ingest_audit(&[event("alpha"), event("beta"), event("beta")])
                .expect("ingest"),
            1,
            "only the unseen detail replays in"
        );
        let backlog = store.agent_audit_after(0).expect("backlog");
        assert_eq!(backlog.len(), 2, "alpha + the ingested beta");
        assert!(
            backlog.iter().all(|(_, r)| r
                .detail
                .as_deref()
                .is_some_and(|d| d == "alpha" || d == "beta")),
            "detail rides the replay backlog"
        );
        let exported = store.export_audit().expect("export");
        assert_eq!(exported.len(), 2, "alpha + beta, both node-a");
    }

    #[test]
    fn agent_rows_serve_the_drill_down_newest_first_per_node() {
        let dir = tempfile::TempDir::new().expect("tempdir");
        let store =
            Store::open(&dir.path().join("monitor.db"), "hub-node", &["basalt"]).expect("open");
        let row = |verb: &str, node: &str, ts: f64| AuditRow {
            ts,
            surface: "agent".to_owned(),
            verb: Some(verb.to_owned()),
            node: node.to_owned(),
            target: Some("webapp".to_owned()),
            detail: None,
            result: "ok".to_owned(),
        };
        store
            .record_audit(&row("spawn", "node-a", 1.0))
            .expect("audit");
        store
            .record_audit(&row("subagent", "node-a", 2.0))
            .expect("audit");
        store
            .record_audit(&row("spawn", "node-b", 3.0))
            .expect("audit");
        store
            .record_audit(&AuditRow {
                surface: "hub-ui".to_owned(),
                ..row("load", "node-a", 4.0)
            })
            .expect("audit");
        let rows = store.agent_rows("node-a", 10).expect("rows");
        assert_eq!(
            rows.iter().map(|r| r.verb.as_deref()).collect::<Vec<_>>(),
            vec![Some("subagent"), Some("spawn")],
            "newest first, agent rows only"
        );
        assert_eq!(store.agent_rows("node-b", 10).expect("rows").len(), 1);
        assert_eq!(store.agent_rows("node-a", 1).expect("rows").len(), 1);
    }

    #[test]
    fn agent_detail_column_lands_on_pre_108_dbs_on_open() {
        let dir = tempfile::TempDir::new().expect("tempdir");
        let path = dir.path().join("monitor.db");
        {
            let conn = rusqlite::Connection::open(&path).expect("create");
            conn.execute_batch(&format!(
                "{}{}{}{}PRAGMA user_version = 2;",
                ticks_ddl("ticks"),
                turns_ddl("turns"),
                META_SQL,
                "CREATE TABLE audit (ts REAL NOT NULL, surface TEXT NOT NULL, \
                 verb TEXT, node TEXT NOT NULL, target TEXT, result TEXT NOT NULL);"
            ))
            .expect("pre-108 schema");
        }
        let store = Store::open(&path, "test-node", &["basalt"]).expect("open");
        store
            .record_audit(&AuditRow {
                ts: 1.0,
                surface: "agent".to_owned(),
                verb: Some("subagent".to_owned()),
                node: "test-node".to_owned(),
                target: Some("webapp".to_owned()),
                detail: Some("alpha".to_owned()),
                result: "ok".to_owned(),
            })
            .expect("audit");
        let rows = store.agent_rows("test-node", 10).expect("rows");
        assert_eq!(rows[0].detail.as_deref(), Some("alpha"));
    }

    #[test]
    fn audit_table_is_added_to_existing_dbs_on_open() {
        let dir = tempfile::TempDir::new().expect("tempdir");
        let path = dir.path().join("monitor.db");
        {
            let conn = rusqlite::Connection::open(&path).expect("create");
            conn.execute_batch(&format!(
                "{}{}{}PRAGMA user_version = 2;",
                ticks_ddl("ticks"),
                turns_ddl("turns"),
                META_SQL
            ))
            .expect("v2 schema");
        }
        let store = Store::open(&path, "test-node", &["basalt"]).expect("open");
        store
            .record_audit(&AuditRow {
                detail: None,
                ts: 1.0,
                surface: "hub-ui".to_owned(),
                verb: Some("state".to_owned()),
                node: "test-node".to_owned(),
                target: None,
                result: "ok".to_owned(),
            })
            .expect("audit");
        assert_eq!(store.audit_events(1).expect("events").len(), 1);
    }

    #[test]
    fn model_usage_ledger_records_recency_not_frequency() {
        let dir = tempfile::TempDir::new().expect("tempdir");
        let store =
            Store::open(&dir.path().join("monitor.db"), "test-node", &["basalt"]).expect("open");
        assert!(store.model_usage().expect("empty").is_empty());
        store
            .record_model_usage(&["m1".to_owned(), "m1".to_owned(), "m2".to_owned()], 10.0)
            .expect("record");
        store
            .record_model_usage(&["m3".to_owned()], 15.0)
            .expect("record");
        store
            .record_model_usage(&["m1".to_owned()], 20.0)
            .expect("record");
        store
            .record_model_usage(&["m1".to_owned()], 12.0)
            .expect("record");
        assert_eq!(
            store.model_usage().expect("ledger"),
            vec![
                ("m2".to_owned(), 10.0),
                ("m3".to_owned(), 15.0),
                ("m1".to_owned(), 20.0),
            ]
        );
    }

    #[test]
    fn model_usage_rows_survive_prune() {
        let dir = tempfile::TempDir::new().expect("tempdir");
        let store =
            Store::open(&dir.path().join("monitor.db"), "test-node", &["basalt"]).expect("open");
        store
            .record_tick(
                "basalt",
                &Tick {
                    ts: 100.0,
                    ..Tick::default()
                },
            )
            .expect("tick");
        store
            .record_model_usage(&["m1".to_owned()], 100.0)
            .expect("ledger");
        let result = store.prune(1_000.0).expect("prune");
        assert_eq!(result.deleted_ticks, 1);
        assert_eq!(
            store.model_usage().expect("ledger"),
            vec![("m1".to_owned(), 100.0)]
        );
    }

    #[test]
    fn model_usage_table_is_added_to_existing_dbs_on_open() {
        let dir = tempfile::TempDir::new().expect("tempdir");
        let path = dir.path().join("monitor.db");
        {
            let conn = rusqlite::Connection::open(&path).expect("create");
            conn.execute_batch(&format!(
                "{}{}{}PRAGMA user_version = 2;",
                ticks_ddl("ticks"),
                turns_ddl("turns"),
                META_SQL
            ))
            .expect("v2 schema");
        }
        let store = Store::open(&path, "test-node", &["basalt"]).expect("open");
        store
            .record_model_usage(&["m1".to_owned()], 1.0)
            .expect("ledger");
        assert_eq!(
            store.model_usage().expect("ledger"),
            vec![("m1".to_owned(), 1.0)]
        );
    }

    #[test]
    fn vacuum_into_produces_a_valid_standalone_copy() {
        let dir = tempfile::tempdir().expect("tmp");
        let store =
            Store::open(&dir.path().join("monitor.db"), "test-node", &["basalt"]).expect("open");
        store
            .ingest_ticks(
                "gpu-box",
                "basalt",
                &[Tick {
                    ts: 100.0,
                    ..Tick::default()
                }],
            )
            .expect("ingest");
        let dest = dir.path().join("snapshot.db");
        store.vacuum_into(&dest).expect("vacuum into");
        let conn = rusqlite::Connection::open(&dest).expect("reopen copy");
        let ok: String = conn
            .query_row("PRAGMA integrity_check", [], |r| r.get(0))
            .expect("integrity");
        assert_eq!(ok, "ok");
        let ts: f64 = conn
            .query_row("SELECT ts FROM ticks WHERE node = 'gpu-box'", [], |r| {
                r.get(0)
            })
            .expect("ts");
        assert_eq!(ts, 100.0);
        assert!(store.vacuum_into(&dest).is_err());
    }

    #[test]
    fn prune_spans_every_node() {
        let dir = tempfile::tempdir().expect("tmp");
        let store = Store::open(&dir.path().join("monitor.db"), "hub", &["basalt"]).expect("open");
        store
            .ingest_ticks(
                "hub",
                "basalt",
                &[
                    Tick {
                        ts: 100.0,
                        ..Tick::default()
                    },
                    Tick {
                        ts: 900.0,
                        ..Tick::default()
                    },
                ],
            )
            .expect("own node");
        store
            .ingest_ticks(
                "gpu-box",
                "basalt",
                &[
                    Tick {
                        ts: 110.0,
                        ..Tick::default()
                    },
                    Tick {
                        ts: 910.0,
                        ..Tick::default()
                    },
                ],
            )
            .expect("pushed node");
        let res = store.prune(500.0).expect("prune");
        assert_eq!(res.deleted_ticks, 2);
        let conn = store.lock().expect("lock");
        let rows: Vec<(String, i64, f64)> = conn
            .prepare("SELECT node, COUNT(*), MIN(ts) FROM ticks GROUP BY node")
            .expect("prepare")
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
            .expect("query")
            .map(Result::unwrap)
            .collect();
        assert_eq!(
            rows,
            vec![
                ("gpu-box".to_string(), 1, 910.0),
                ("hub".to_string(), 1, 900.0),
            ]
        );
    }
}
