"use strict";
/* local-llm-monitor dashboard. No dependencies: fetch + hand-rolled SVG charts. */

const $ = (id) => document.getElementById(id);

// ------------------------------------------------------------- formatting

const nf = (v, d = 1) => (v == null || isNaN(v) ? "–" : Number(v).toFixed(d));
const gib = (b) => (b == null ? "–" : (b / 2 ** 30).toFixed(2));
const mib = (b) => (b == null ? "–" : (b / 2 ** 20).toFixed(0));
const pct = (v, d = 1) => (v == null || isNaN(v) ? "–" : Number(v).toFixed(d) + "%");
const int = (v) => (v == null || isNaN(v) ? "–" : Number(v).toLocaleString());
const tstr = (ts) => (ts == null ? "–" : new Date(ts * 1000).toLocaleTimeString());
const dur = (s) => {
  if (s == null || isNaN(s)) return "–";
  s = Math.round(s);
  if (s < 60) return s + "s";
  if (s < 3600) return Math.floor(s / 60) + "m " + (s % 60) + "s";
  return Math.floor(s / 3600) + "h " + Math.floor((s % 3600) / 60) + "m";
};

function fmtAxis(v, unit) {
  if (v == null || isNaN(v)) return "–";
  const a = Math.abs(v);
  let s;
  if (a >= 1000) s = Math.round(v).toLocaleString();
  else if (a >= 10) s = v.toFixed(1);
  else s = v.toFixed(2);
  return s + (unit || "");
}
const fmtTime = (t) =>
  new Date(t * 1000).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" });

// ------------------------------------------------------------ SVG charts

const NS = "http://www.w3.org/2000/svg";
const PAL = {
  c1: "#5cc8ff", c2: "#ffc861", c3: "#7de08d", c4: "#ff8fa3",
  c5: "#8fd4ff", c6: "#d4a4ff", ref: "#8a93a3", grid: "#262b36",
};

function svgEl(tag, attrs) {
  const e = document.createElementNS(NS, tag);
  for (const k in attrs) e.setAttribute(k, attrs[k]);
  return e;
}

/**
 * renderChart(container, spec)
 * spec: {
 *   series: [{name, color, points: [[t, v|null], ...], area?: bool}],
 *   stacked?: bool,          // bands share one time grid (history buckets)
 *   yMax?: number, unit?: string,
 *   refs?: [{v: number, label?: string}],
 *   height?: number,
 * }
 */
function renderChart(container, spec) {
  container.innerHTML = "";
  const series = (spec.series || []).filter((s) => s.points && s.points.length);
  if (!series.length) {
    container.innerHTML = '<div class="empty">no data yet</div>';
    return;
  }
  const W = Math.max(320, Math.round(container.clientWidth) || 600), H = spec.height || 150;
  const PL = 52, PR = 10, PT = 8, PB = 18;

  let t0 = Infinity, t1 = -Infinity;
  for (const s of series)
    for (const p of s.points) {
      if (p[0] < t0) t0 = p[0];
      if (p[0] > t1) t1 = p[0];
    }
  if (t1 <= t0) t1 = t0 + 1;

  const vmin = spec.yMin != null ? spec.yMin : 0;
  let vmax = 0;
  if (spec.stacked) {
    const n = Math.max(...series.map((s) => s.points.length));
    for (let i = 0; i < n; i++) {
      let cum = 0;
      for (const s of series) cum += s.points[i] && s.points[i][1] != null ? s.points[i][1] : 0;
      if (cum > vmax) vmax = cum;
    }
  } else {
    for (const s of series)
      for (const p of s.points) if (p[1] != null && p[1] > vmax) vmax = p[1];
    for (const r of spec.refs || []) if (r.v > vmax) vmax = r.v;
  }
  if (spec.yMax != null) vmax = spec.yMax;
  if (vmax <= vmin) vmax = vmin + 1;
  if (spec.yMax == null) vmax *= 1.06;

  const X = (t) => PL + ((t - t0) / (t1 - t0)) * (W - PL - PR);
  const Y = (v) => H - PB - ((v - vmin) / (vmax - vmin)) * (H - PB - PT);

  const svg = svgEl("svg", { class: "chart", viewBox: `0 0 ${W} ${H}` });

  // gridlines + y labels
  for (let i = 0; i <= 2; i++) {
    const v = vmin + ((vmax - vmin) * i) / 2;
    const y = Y(v);
    svg.appendChild(svgEl("line", { x1: PL, x2: W - PR, y1: y, y2: y, stroke: PAL.grid, "stroke-width": 1 }));
    const txt = svgEl("text", { x: PL - 6, y: y + 3.5, "text-anchor": "end" });
    txt.textContent = fmtAxis(v, spec.unit);
    svg.appendChild(txt);
  }
  // x labels
  const xt0 = svgEl("text", { x: PL, y: H - 5 });
  xt0.textContent = fmtTime(t0);
  svg.appendChild(xt0);
  const xt1 = svgEl("text", { x: W - PR, y: H - 5, "text-anchor": "end" });
  xt1.textContent = fmtTime(t1);
  svg.appendChild(xt1);

  const linePath = (pts) => {
    let d = "", pen = false;
    for (const [t, v] of pts) {
      if (v == null) { pen = false; continue; }
      d += (pen ? "L" : "M") + X(t).toFixed(1) + " " + Y(v).toFixed(1);
      pen = true;
    }
    return d;
  };

  if (spec.stacked) {
    const levels = [];
    for (const s of series) {
      let running = 0;
      levels.push(s.points.map(([t, v]) => { running += v == null ? 0 : v; return [t, running]; }));
    }
    for (let j = 0; j < series.length; j++) {
      const top = levels[j];
      const bot = j > 0 ? levels[j - 1] : null;
      let d = "";
      top.forEach(([t, v], i) => { d += (i ? "L" : "M") + X(t).toFixed(1) + " " + Y(v).toFixed(1); });
      if (bot) {
        for (let i = bot.length - 1; i >= 0; i--)
          d += "L" + X(bot[i][0]).toFixed(1) + " " + Y(bot[i][1]).toFixed(1);
      } else {
        d += "L" + X(top[top.length - 1][0]).toFixed(1) + " " + Y(vmin).toFixed(1);
        d += "L" + X(top[0][0]).toFixed(1) + " " + Y(vmin).toFixed(1);
      }
      d += "Z";
      svg.appendChild(svgEl("path", {
        d, fill: series[j].color, "fill-opacity": 0.5,
        stroke: series[j].color, "stroke-width": 0.8, "stroke-opacity": 0.9,
      }));
    }
  } else {
    for (const s of series) {
      if (s.area) {
        // contiguous segments so nulls break the area cleanly
        let seg = [];
        const segs = [];
        for (const p of s.points) {
          if (p[1] == null) { if (seg.length) segs.push(seg); seg = []; }
          else seg.push(p);
        }
        if (seg.length) segs.push(seg);
        for (const sg of segs) {
          if (sg.length < 2) continue;
          let d = "M" + X(sg[0][0]).toFixed(1) + " " + Y(vmin).toFixed(1);
          for (const [t, v] of sg) d += "L" + X(t).toFixed(1) + " " + Y(v).toFixed(1);
          d += "L" + X(sg[sg.length - 1][0]).toFixed(1) + " " + Y(vmin).toFixed(1) + "Z";
          svg.appendChild(svgEl("path", { d, fill: s.color, "fill-opacity": 0.16, stroke: "none" }));
        }
      }
      const d = linePath(s.points);
      if (d)
        svg.appendChild(svgEl("path", {
          d, fill: "none", stroke: s.color, "stroke-width": 1.8, "stroke-linejoin": "round",
        }));
    }
  }

  for (const r of spec.refs || []) {
    svg.appendChild(svgEl("line", {
      x1: PL, x2: W - PR, y1: Y(r.v), y2: Y(r.v),
      stroke: PAL.ref, "stroke-width": 1, "stroke-dasharray": "4 3",
    }));
    if (r.label) {
      const txt = svgEl("text", { x: W - PR - 2, y: Y(r.v) - 3, "text-anchor": "end" });
      txt.textContent = r.label;
      svg.appendChild(txt);
    }
  }

  // legend (HTML) with last-known value per series
  const leg = document.createElement("div");
  leg.className = "legend";
  for (const s of series) {
    let last = null;
    for (const p of s.points) if (p[1] != null) last = p[1];
    const item = document.createElement("span");
    const chip = document.createElement("span");
    chip.className = "chip";
    chip.style.background = s.color;
    item.appendChild(chip);
    item.appendChild(document.createTextNode(s.name + " "));
    const b = document.createElement("b");
    b.textContent = last == null ? "–" : fmtAxis(last, spec.unit);
    item.appendChild(b);
    leg.appendChild(item);
  }
  container.appendChild(leg);
  container.appendChild(svg);
}

// -------------------------------------------------------------- app state

let points = [];      // history buckets from /api/history
let turnsData = [];   // turn records (newest first)
let windowS = 3600;   // chart window: seconds (0 = all)

const col = (name, transform) =>
  points.map((p) => [p.t, p[name] == null ? null : transform ? transform(p[name]) : p[name]]);
const lastVal = (name) => {
  for (let i = points.length - 1; i >= 0; i--) if (points[i][name] != null) return points[i][name];
  return null;
};

// -------------------------------------------------------------- renderers

function renderBadge(snap) {
  const m = snap.monitor || {};
  const b = $("badge");
  if (!m.up) {
    b.className = "badge down";
    b.textContent = "Basalt down" + (m.error ? " — " + m.error : "");
    return;
  }
  const t = snap.tick || {};
  b.className = "badge up";
  const stale = m.age_s != null && m.age_s > 3 ? ` · poll age ${dur(m.age_s)}` : "";
  b.textContent = `${m.model || "?"} · ${t.model_state || "?"} · up ${dur(m.uptime_s)}${stale}`;
}

function renderHeadline(snap) {
  const t = snap.tick || {};
  const ctxPct = t.slot_ctx != null && t.max_context ? (t.slot_ctx / t.max_context) * 100 : null;
  const kvPct = t.kv_used != null && t.kv_capacity ? (t.kv_used / t.kv_capacity) * 100 : null;
  const stats = [
    [t.prefill_tok_s != null ? Math.round(t.prefill_tok_s).toLocaleString() : "–", "prefill tok/s · prompt ingest"],
    [t.decode_tok_s != null ? Math.round(t.decode_tok_s).toLocaleString() : "–", "decode tok/s · generation"],
    [ctxPct != null ? pct(ctxPct, 0) : "–", `conversation ctx · KV ${int(t.kv_used)} cells${kvPct != null ? ` (${pct(kvPct, 0)})` : ""}`],
    [t.gpu_used != null ? `${gib(t.gpu_used)} / ${gib(t.gpu_total)} GiB` : "–", "VRAM"],
    [t.ram_used != null ? `${gib(t.ram_used)} / ${gib(t.ram_total)} GiB` : "–", "system RAM"],
    [t.cache_pct != null ? pct(t.cache_pct) : "–", "prefix cache hit"],
  ];
  $("headline").innerHTML = stats
    .map(([v, l]) => `<div class="stat"><div class="v">${v}</div><div class="l">${l}</div></div>`)
    .join("");
}

function renderHealth(snap) {
  const t = snap.tick || {};
  const rows = [
    ["model state", t.model_state ?? "–"],
    ["running / waiting / slots", `${int(t.running)} / ${int(t.waiting)} / ${int(t.slots)}`],
    ["requests (Basalt activity)", `${int(t.requests_total)} total · ${int(t.in_flight)} in flight`],
    ["KV cells", `${int(t.kv_used)} used / ${int(t.kv_capacity)} ceiling · peak ${int(t.kv_peak)}`],
    ["conversation ctx (slot 0)", `${int(t.slot_ctx)} tok · ${int(t.slot_reused)} reused`],
    ["preemptions", `${int(t.preemptions_total)} total · ${int(t.preempted_now)} now`],
    ["KV-pool refusals", `admit ${int(t.kv_refused_admit)} · grow ${int(t.kv_refused_grow)}`],
    ["queue refusals", `full ${int(t.queue_refused_full)} · timeout ${int(t.queue_refused_timeout)}`],
    ["conversation cache", `${int(t.conv_parked)} parked · ${gib(t.conv_bytes)} GiB · ${int(t.conv_restores)} restores · ${int(t.conv_evictions)} evictions`],
    ["drafts accepted", `${int(t.draft_accepted)} / ${int(t.draft_total)} (${pct(t.draft_acc_pct)})`],
    ["tokens cumulative", `${int(t.prompt_tokens_total)} prompt · ${int(t.generation_tokens_total)} generation`],
    ["expert lookups by tier", `vram ${int(t.look_vram)} · ram ${int(t.look_ram)} · ssd ${int(t.look_ssd)} · peer ${int(t.look_peer)}`],
    ["expert cache hit", `${pct(t.expert_hit_pct)} · ${int(t.expert_slots)} GPU slots held`],
    ["Basalt uptime", dur(t.uptime_s)],
  ];
  $("health").innerHTML = rows
    .map(([k, v]) => `<div class="kv"><span class="k">${k}</span><span class="v2">${v}</span></div>`)
    .join("");
}

const TURN_COLS = [
  ["time", (t) => tstr(t.started_at), true],
  ["state", (t) => `<span class="st ${t.state || ""}">${t.state ?? "?"}</span>`, true],
  ["api", (t) => (t.path || "").replace("/v1/", "") || "–", true],
  ["prompt", (t) => int(t.prompt_tokens)],
  ["new", (t) => int(t.prompt_n)],
  ["cached", (t) => {
    const cached = t.cached_tokens ?? t.cache_n;
    return t.prompt_tokens ? pct((cached / t.prompt_tokens) * 100, 0) : "–";
  }],
  ["prefill t/s", (t) => nf(t.prompt_per_second, 0)],
  ["decode t/s", (t) => nf(t.predicted_per_second, 1)],
  ["gen", (t) => int(t.predicted_n)],
  ["ttft s", (t) => nf(t.first_token_s, 2)],
  ["wall s", (t) => nf(t.wallclock_s, 1)],
  ["draft acc", (t) => (t.draft_n ? pct((t.draft_n_accepted / t.draft_n) * 100, 0) : "–")],
  ["err", (t) =>
    t.error ? `<span class="st error">${String(t.error).slice(0, 60)}</span>`
    : t.http_status >= 400 ? String(t.http_status) : ""],
];

function renderTurns() {
  const head = "<thead><tr>" +
    TURN_COLS.map(([h, , left]) => `<th${left ? ' class="l"' : ""}>${h}</th>`).join("") +
    "</tr></thead>";
  const body = "<tbody>" + turnsData.map((t) =>
    "<tr>" + TURN_COLS.map(([, f, left]) => `<td${left ? ' class="l"' : ""}>${f(t)}</td>`).join("") +
    "</tr>").join("") + "</tbody>";
  $("turn-table").innerHTML = head + body;
}

function renderCharts() {
  const G = 2 ** 30;
  const bytesToGib = (b) => b / G;
  renderChart($("ch-prefill"), {
    unit: " tok/s",
    series: [{ name: "prefill", color: PAL.c1, points: col("prefill_tok_s"), area: true }],
  });
  renderChart($("ch-decode"), {
    unit: " tok/s",
    series: [{ name: "decode", color: PAL.c2, points: col("decode_tok_s"), area: true }],
  });
  renderChart($("ch-vram"), {
    stacked: true, unit: " GiB",
    refs: lastVal("gpu_total") != null ? [{ v: lastVal("gpu_total") / G, label: "total" }] : [],
    series: [
      { name: "experts", color: PAL.c1, points: col("gpu_experts", bytesToGib) },
      { name: "kv", color: PAL.c2, points: col("gpu_kv", bytesToGib) },
      { name: "other", color: PAL.c3, points: col("gpu_other", bytesToGib) },
    ],
  });
  renderChart($("ch-ram"), {
    stacked: true, unit: " GiB",
    refs: lastVal("ram_total") != null ? [{ v: lastVal("ram_total") / G, label: "total" }] : [],
    series: [
      { name: "experts", color: PAL.c1, points: col("ram_experts", bytesToGib) },
      { name: "page cache", color: PAL.c2, points: col("ram_page_cache", bytesToGib) },
      { name: "other", color: PAL.c3, points: col("ram_other", bytesToGib) },
    ],
  });
  renderChart($("ch-ctx"), {
    unit: " tok",
    series: [
      { name: "KV cells held", color: PAL.c1, points: col("kv_used"), area: true },
      { name: "conversation (slot 0)", color: PAL.c4, points: col("slot_ctx") },
    ],
  });
  const cacheVals = [...col("cache_pct"), ...col("expert_hit_pct")].map((p) => p[1]).filter((v) => v != null);
  const cacheFloor = cacheVals.length ? Math.max(0, Math.floor((Math.min(...cacheVals) - 5) / 10) * 10) : 0;
  renderChart($("ch-cache"), {
    yMin: cacheFloor, yMax: 100, unit: "%",
    series: [
      { name: "prefix-cache hit", color: PAL.c3, points: col("cache_pct") },
      { name: "expert hit (vram tier)", color: PAL.c6, points: col("expert_hit_pct") },
    ],
  });
  renderChart($("ch-expert"), {
    series: [{ name: "GPU expert slots", color: PAL.c5, points: col("expert_slots"), area: true }],
  });
  renderChart($("ch-gpu"), {
    series: [
      { name: "temp °C", color: PAL.c4, points: col("gpu_temp") },
      { name: "power W", color: PAL.c2, points: col("gpu_power") },
      { name: "util %", color: PAL.c5, points: col("gpu_util", (v) => v * 100) },
    ],
  });
  renderLatency();
}

function renderLatency() {
  const asc = [...turnsData].sort((a, b) => (a.started_at || 0) - (b.started_at || 0));
  const pt = (key) => asc.map((t) => [t.started_at, t[key]]);
  renderChart($("ch-lat"), {
    unit: " s",
    series: [
      { name: "TTFT", color: PAL.c1, points: pt("first_token_s") },
      { name: "wall clock", color: PAL.c2, points: pt("wallclock_s") },
    ],
  });
}

function renderDb(db) {
  const span = db.oldest_ts && db.newest_ts ? dur(db.newest_ts - db.oldest_ts) : "–";
  $("db-info").innerHTML =
    `db <b>${mib(db.file_bytes)} MiB</b> · ${int(db.ticks)} samples · ${int(db.turns)} turns · spans ${span}`;
}

const WINDOWS = [["5m", 300], ["15m", 900], ["1h", 3600], ["6h", 21600], ["24h", 86400], ["all", 0]];
function renderWindows() {
  $("windows").innerHTML = WINDOWS.map(
    ([label, s]) => `<button data-w="${s}" class="${s === windowS ? "active" : ""}">${label}</button>`
  ).join("");
  $("windows").querySelectorAll("button").forEach((b) => {
    b.onclick = () => { windowS = +b.dataset.w; renderWindows(); loadHistory(); };
  });
}

// ----------------------------------------------------------------- prune

let lastEstimate = null;

$("prune-estimate").onclick = async () => {
  const d = $("prune-date").value;
  const out = $("prune-est-text");
  $("prune-go").hidden = true;
  if (!d) { out.textContent = "pick a date first"; return; }
  try {
    const before = new Date(d + "T00:00:00").getTime() / 1000;
    const e = await jpost("/api/prune/estimate", { before });
    lastEstimate = e;
    out.textContent =
      `≈ ${int(e.ticks)} samples + ${int(e.turns)} turns before ${d}` +
      ` — reclaims ≈ ${mib(e.est_bytes_reclaimed)} MiB of ${mib(e.file_bytes)} MiB` +
      ` (estimate; includes VACUUM)`;
    $("prune-go").hidden = e.ticks + e.turns === 0;
  } catch (err) {
    out.textContent = "estimate failed: " + err.message;
  }
};

$("prune-go").onclick = async () => {
  if (!lastEstimate) return;
  const d = $("prune-date").value;
  const msg =
    `Delete ${int(lastEstimate.ticks)} samples and ${int(lastEstimate.turns)} turns` +
    ` started before ${d}, then VACUUM? This cannot be undone.`;
  if (!confirm(msg)) return;
  try {
    const r = await jpost("/api/prune", { before: lastEstimate.before });
    $("prune-est-text").textContent =
      `pruned ${int(r.deleted_ticks)} samples + ${int(r.deleted_turns)} turns;` +
      ` ${mib(r.bytes_before)} → ${mib(r.bytes_after)} MiB`;
    lastEstimate = null;
    $("prune-go").hidden = true;
    loadDb(); loadHistory(); loadTurns();
  } catch (err) {
    $("prune-est-text").textContent = "prune failed: " + err.message;
  }
};

// --------------------------------------------------------------- fetching

async function jget(u) {
  const r = await fetch(u);
  if (!r.ok) throw new Error("HTTP " + r.status);
  return r.json();
}
async function jpost(u, b) {
  const r = await fetch(u, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(b),
  });
  const j = await r.json();
  if (!r.ok) throw new Error(j.error || "HTTP " + r.status);
  return j;
}

async function loadSnapshot() {
  try {
    const s = await jget("/api/snapshot");
    renderBadge(s); renderHeadline(s); renderHealth(s); renderDb(s.db || {});
  } catch (e) {
    const b = $("badge");
    b.className = "badge down";
    b.textContent = "monitor unreachable: " + e.message;
  }
}
async function loadHistory() {
  try {
    const h = await jget("/api/history?window=" + windowS);
    points = h.points || [];
    renderCharts();
  } catch (e) { /* keep last charts */ }
}
async function loadTurns() {
  try {
    const t = await jget("/api/turns?limit=150");
    turnsData = t.turns || [];
    renderTurns(); renderLatency();
  } catch (e) { /* keep last table */ }
}
async function loadDb() {
  try { renderDb(await jget("/api/db")); } catch (e) { /* ignore */ }
}

// ------------------------------------------------------------------ boot

renderWindows();
loadSnapshot(); loadHistory(); loadTurns();
setInterval(loadSnapshot, 1500);
setInterval(loadHistory, 10000);
setInterval(loadTurns, 5000);
setInterval(loadDb, 15000);

let resizeRaf = 0;
window.addEventListener("resize", () => {
  cancelAnimationFrame(resizeRaf);
  resizeRaf = requestAnimationFrame(renderCharts);
});
