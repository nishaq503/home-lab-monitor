"use strict";
/* home-lab-monitor dashboard. No dependencies: fetch + hand-rolled SVG charts.
 * Layout: console rows (winner of the throwaway layout study) — one scrolling
 * page of collapsible groups, sidebar scroll-spy TOC with breach badges,
 * Uptime-Kuma-style status banner. Grouping follows the convergent split from
 * vLLM/TGI/production-stack boards + Netdata contexts + Cockpit usage-vs-
 * saturation; health counters are dissolved into the groups they belong to.
 * Thresholds: Glances GPU tiers, context/VRAM alerts, vLLM board 25620's
 * TTFT 2 s red line. Cache tiers inverted (low hit ratio = bad). */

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
const fmtTime = (t) => new Date(t * 1000).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" });

/** HTML-escape engine-supplied text before it rides an attribute or element. */
const esc = (s) => String(s).replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;");

// ------------------------------------------------------------ SVG charts

const NS = "http://www.w3.org/2000/svg";
let hatchSeq = 0; // hatched (derived) band pattern ids stay document-unique
const PAL = {
	c1: "#5cc8ff",
	c2: "#ffc861",
	c3: "#7de08d",
	c4: "#ff8fa3",
	c5: "#8fd4ff",
	c6: "#d4a4ff",
	ref: "#8a93a3",
	mark: "#ff9f43",
	grid: "#262b36",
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
 *   yMin?: number, yMax?: number, unit?: string,
 *   refs?: [{v: number, label?: string}],
 *   markers?: [{t: number, label: string}], // vertical event markers (#90)
 *   height?: number,
 * }
 */
function renderChart(container, spec) {
	container.innerHTML = "";
	const series = (spec.series || []).filter((s) => s.points && s.points.length);
	if (!series.length) {
		container.innerHTML = `<div class="empty">${spec.empty || "no data yet"}</div>`;
		return;
	}
	const W = Math.max(320, Math.round(container.clientWidth) || 600),
		H = spec.height || 150;
	const PL = 52,
		PR = 10,
		PT = 8,
		PB = 18;

	let t0 = Infinity,
		t1 = -Infinity;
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
		for (const s of series) for (const p of s.points) if (p[1] != null && p[1] > vmax) vmax = p[1];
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
		let d = "",
			pen = false;
		for (const [t, v] of pts) {
			if (v == null) {
				pen = false;
				continue;
			}
			d += (pen ? "L" : "M") + X(t).toFixed(1) + " " + Y(v).toFixed(1);
			pen = true;
		}
		return d;
	};

	if (spec.stacked) {
		const levels = [];
		for (const s of series) {
			let running = 0;
			levels.push(
				s.points.map(([t, v]) => {
					running += v == null ? 0 : v;
					return [t, running];
				}),
			);
		}
		// Hatch fill flags a derived/unverified band (spec #57 #76: the queue
		// means stay flagged until Engine ask A1 lands).
		let defs = null;
		const hatchIds = new Map();
		const fillOf = (s) => {
			if (!s.hatch) return s.color;
			let id = hatchIds.get(s);
			if (!id) {
				id = `hatch-${++hatchSeq}`;
				hatchIds.set(s, id);
				if (!defs) {
					defs = svgEl("defs", {});
					svg.appendChild(defs);
				}
				const pat = svgEl("pattern", { id, width: 5, height: 5, patternUnits: "userSpaceOnUse", patternTransform: "rotate(-45)" });
				pat.appendChild(svgEl("rect", { width: 5, height: 5, fill: s.color, "fill-opacity": 0.12 }));
				pat.appendChild(svgEl("line", { x1: 0, y1: 0, x2: 0, y2: 5, stroke: s.color, "stroke-width": 2.2, "stroke-opacity": 0.55 }));
				defs.appendChild(pat);
			}
			return `url(#${id})`;
		};
		for (let j = 0; j < series.length; j++) {
			const top = levels[j];
			const bot = j > 0 ? levels[j - 1] : null;
			let d = "";
			top.forEach(([t, v], i) => {
				d += (i ? "L" : "M") + X(t).toFixed(1) + " " + Y(v).toFixed(1);
			});
			if (bot) {
				for (let i = bot.length - 1; i >= 0; i--) d += "L" + X(bot[i][0]).toFixed(1) + " " + Y(bot[i][1]).toFixed(1);
			} else {
				d += "L" + X(top[top.length - 1][0]).toFixed(1) + " " + Y(vmin).toFixed(1);
				d += "L" + X(top[0][0]).toFixed(1) + " " + Y(vmin).toFixed(1);
			}
			d += "Z";
			svg.appendChild(
				svgEl("path", {
					d,
					fill: fillOf(series[j]),
					"fill-opacity": series[j].hatch ? 1 : 0.5,
					stroke: series[j].color,
					"stroke-width": 0.8,
					"stroke-opacity": 0.9,
				}),
			);
		}
	} else {
		for (const s of series) {
			if (s.area) {
				// contiguous segments so nulls break the area cleanly
				let seg = [];
				const segs = [];
				for (const p of s.points) {
					if (p[1] == null) {
						if (seg.length) segs.push(seg);
						seg = [];
					} else seg.push(p);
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
				svg.appendChild(
					svgEl("path", {
						d,
						fill: "none",
						stroke: s.color,
						"stroke-width": 1.8,
						"stroke-linejoin": "round",
					}),
				);
		}
	}

	for (const r of spec.refs || []) {
		svg.appendChild(
			svgEl("line", {
				x1: PL,
				x2: W - PR,
				y1: Y(r.v),
				y2: Y(r.v),
				stroke: PAL.ref,
				"stroke-width": 1,
				"stroke-dasharray": "4 3",
			}),
		);
		if (r.label) {
			const txt = svgEl("text", { x: W - PR - 2, y: Y(r.v) - 3, "text-anchor": "end" });
			txt.textContent = r.label;
			svg.appendChild(txt);
		}
	}

	// Event markers (#90, spec #57 Family 5): a vertical line per marker
	// plus a wide transparent hit band carrying the native <title> hover
	// label — no tooltip machinery.
	for (const m of spec.markers || []) {
		const x = X(m.t);
		svg.appendChild(svgEl("line", { x1: x, x2: x, y1: PT, y2: H - PB, stroke: PAL.mark, "stroke-width": 1 }));
		const hit = svgEl("line", { x1: x, x2: x, y1: PT, y2: H - PB, stroke: "transparent", "stroke-width": 8 });
		const ttl = document.createElementNS(NS, "title");
		ttl.textContent = m.label;
		hit.appendChild(ttl);
		svg.appendChild(hit);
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
		chip.style.background = s.hatch ? `repeating-linear-gradient(-45deg, ${s.color} 0 1.5px, ${s.color}33 1.5px 4px)` : s.color;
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

/** Sparkline-only svg: no axes, no legend. pts: [[t, v|null], ...] */
function sparkline(el, pts, color, h = 34) {
	el.innerHTML = "";
	const vals = pts.map((p) => p[1]).filter((v) => v != null);
	if (vals.length < 2) return;
	const W = Math.max(80, Math.round(el.clientWidth) || 120);
	let vmin = Math.min(...vals),
		vmax = Math.max(...vals);
	if (vmax === vmin) vmax = vmin + 1;
	const X = (i) => (i / (pts.length - 1)) * W;
	const Y = (v) => h - 2 - ((v - vmin) / (vmax - vmin)) * (h - 6);
	let d = "",
		pen = false,
		i = 0;
	for (const [, v] of pts) {
		if (v == null) {
			pen = false;
			i++;
			continue;
		}
		d += (pen ? "L" : "M") + X(i).toFixed(1) + " " + Y(v).toFixed(1);
		pen = true;
		i++;
	}
	const svg = svgEl("svg", { viewBox: `0 0 ${W} ${h}`, preserveAspectRatio: "none" });
	svg.appendChild(svgEl("path", { d, fill: "none", stroke: color, "stroke-width": 1.5 }));
	el.appendChild(svg);
}

/** Histogram renderer (spec #57 Family 1, #77): one HTML bar per log2 token
 * bucket, height = turn count — no SVG time axis to fight. The hover title
 * carries the exact range; the axis carries compact bucket-start labels. */
function renderHistogram(el, spec) {
	el.innerHTML = "";
	const b = spec.buckets || [];
	if (!b.length) {
		el.innerHTML = `<div class="empty">${spec.empty || "no turns in window"}</div>`;
		return;
	}
	const max = Math.max(...b.map((x) => x.n));
	const range = (x) => (x.lo === x.hi ? `${x.lo}` : `${x.lo}–${x.hi}`);
	const turns = (x) => `${x.n} turn${x.n === 1 ? "" : "s"}`;
	el.innerHTML =
		`<div class="hist" role="img" aria-label="${spec.aria || "histogram"}: ` +
		b.map((x) => `${range(x)} tok: ${turns(x)}`).join("; ") +
		`">` +
		b.map((x) => `<i class="hist-bar" style="height:${((x.n / max) * 100).toFixed(1)}%" title="${range(x)} tok · ${turns(x)}"></i>`).join("") +
		`</div>` +
		`<div class="hist-x" aria-hidden="true">` +
		b.map((x) => `<span>${x.lo >= 1024 ? x.lo / 1024 + "k" : x.lo}</span>`).join("") +
		`</div>`;
}

// --------------------------------------------------------- group model

const GROUPS = [
	["serving", "Serving"],
	["throughput", "Throughput"],
	["queue", "Queue & scheduling"],
	["cache", "Cache & KV"],
	["memory", "Memory tiers"],
	["hardware", "Hardware"],
	["turns", "Turns"],
	["events", "Events"],
];

// 3-tier IA (spec #57, Family 1): nav tier headings with groups nested.
// Group keys stay the scroll-spy + URL keys — the restructure adds no keys.
const TIERS = [
	["Core", ["serving", "throughput"]],
	["Operational", ["queue", "cache", "memory", "hardware"]],
	["Diagnostic", ["turns", "events"]],
];

// Bootstrap mirror of the backend's default ladder stops; loadSnapshot()
// overwrites from snap.alerts.thresholds. [warn, bad, crit]; null = no stop.
let THRESH = {
	temp: [70, 80, null],
	vram: [85, 95, null],
	kv: [85, 95, null],
	ttft: [1, 2, null],
	cache: [60, 40, null],
	util: [80, 95, null],
};

/** Value color tier; invert=true means low values are bad. Stops are
 * [warn, bad, crit]; a null stop never fires. null = neutral. */
function tier(v, stops, invert = false) {
	if (v == null || isNaN(v)) return null;
	const [w, b, c] = stops;
	if (invert) {
		if (c != null && v <= c) return "var(--crit)";
		if (b != null && v <= b) return "var(--bad)";
		return w != null && v <= w ? "var(--warn)" : null;
	}
	if (c != null && v >= c) return "var(--crit)";
	if (b != null && v >= b) return "var(--bad)";
	return w != null && v >= w ? "var(--warn)" : null;
}

function percentile(vals, p) {
	if (!vals.length) return null;
	const s = [...vals].sort((a, b) => a - b);
	return s[Math.min(s.length - 1, Math.floor((p / 100) * s.length))];
}

/** Per-bucket event counts from /api/history's reset-safe events payload:
 * the backend SUMs counter deltas per bucket, null where a counter had no
 * computable delta in the bucket (spec #57 Family 2, #47). */
function eventsOf(points, name) {
	return points.map((p) => [p.t, p.events?.[name] ?? null]);
}

const sum2 = (a, b) => a.map(([t, v], i) => [t, v == null || b[i][1] == null ? null : v + b[i][1]]);
const lastOf = (arr) => {
	for (let i = arr.length - 1; i >= 0; i--) if (arr[i][1] != null) return arr[i][1];
	return 0;
};

/** Hover label for one history bucket's event marker (spec #57 Family 5,
 * #90): the bucket's counts for the class, null when it counted none. */
function markerLabel(p, cls) {
	const ev = p.events || {};
	const pos = (v) => (v > 0 ? v : null);
	if (cls === "preemptions") {
		const v = pos(ev.preemptions_total);
		return v == null ? null : `${int(v)} preemption${v === 1 ? "" : "s"}`;
	}
	if (cls === "conversations") {
		const parts = [
			[pos(ev.conv_parked), "parked"],
			[pos(ev.conv_restores), "restored"],
			[pos(ev.conv_evictions), "evicted"],
		]
			.filter(([v]) => v != null)
			.map(([v, w]) => `${int(v)} ${w}`);
		return parts.length ? parts.join(" · ") : null;
	}
	if (cls === "restarts") {
		const v = pos(ev.engine_restarts);
		return v == null ? null : `${int(v)} engine restart${v === 1 ? "" : "s"}`;
	}
	return null;
}

/** Event markers for one chart (spec #57 Family 5, #90): one per bucket
 * where a class counted — the feed's per-bucket SUM already aggregates
 * adjacent same-kind events; cross-kind labels in one bucket merge. */
function ann(c, ...classes) {
	const out = [];
	for (const p of c.points) {
		const parts = [];
		for (const cls of classes) {
			const label = markerLabel(p, cls);
			if (label) parts.push(label);
		}
		if (parts.length) out.push({ t: p.t, label: `${tstr(p.t)} · ${parts.join(" · ")}` });
	}
	return out;
}

const kvPctOf = (t) => (t.kv_used != null && t.kv_capacity ? (t.kv_used / t.kv_capacity) * 100 : null);
const vramPctOf = (t) => (t.gpu_used != null && t.gpu_total ? (t.gpu_used / t.gpu_total) * 100 : null);
const ttftOf = (turns) => turns.map((x) => x.first_token_s).filter((v) => v != null);

/** Stored turns inside the selected chart window (windowS = 0 → all loaded). */
const windowTurns = (turns) => {
	if (!windowS) return turns;
	const cutoff = Date.now() / 1000 - windowS;
	return turns.filter((x) => (x.started_at || 0) >= cutoff);
};

/** Engine scope (spec #57 Family 1, #101): turns are Basalt-only (glossary).
 * With no Basalt Engine configured, turn-derived surfaces are marked, not
 * hidden — #69's marking pattern, completed here. */
const noBasalt = (c) => !!c.snap?.ticks && !("basalt" in c.snap.ticks);

/** Slow-turn test: rides the single-sourced ttft warn stop (null = never slow). */
const isSlowTurn = (t) => THRESH.ttft[0] != null && t.first_token_s != null && t.first_token_s > THRESH.ttft[0];

/** Uptime-Kuma-style heartbeat bar: one beat per turn, colored by outcome;
 * the native title tooltip carries the turn summary (engine strings escaped). */
function beatStrip(turns) {
	return turns
		.map((t) => {
			const cls = t.error || t.http_status >= 400 ? "bad" : isSlowTurn(t) ? "slow" : "ok";
			const err = t.error ? ` · ${esc(String(t.error).slice(0, 80))}` : t.http_status >= 400 ? ` · HTTP ${t.http_status}` : "";
			return `<i class="beat ${cls}" title="${tstr(t.started_at)} · ${esc(t.state ?? "?")} · ttft ${nf(t.first_token_s, 2)} s · wall ${nf(t.wallclock_s, 1)} s · ${int(t.predicted_n)} tok${err}"></i>`;
		})
		.join("");
}

/** Active threshold breaches. group=null = whole-page state (banner). */
function breaches(c) {
	const t = c.snap?.tick || {};
	const out = [];
	if (!c.snap) {
		out.push({ group: null, text: "monitor unreachable", level: "bad" });
		return out;
	}
	if (!c.snap.monitor?.up) {
		out.push({ group: null, text: "Basalt down" + (c.snap.monitor?.error ? " — " + c.snap.monitor.error : ""), level: "bad" });
		return out;
	}
	const p95 = percentile(ttftOf(c.turns), 95);
	const kvPct = kvPctOf(t);
	const vramPct = vramPctOf(t);
	if (t.preempted_now > 0)
		out.push({ group: "queue", text: `preemptions now: ${int(t.preempted_now)}`, level: p95 != null && p95 > THRESH.ttft[1] ? "bad" : "warn" });
	const kvRef = lastOf(sum2(c.events("kv_refused_admit"), c.events("kv_refused_grow")));
	if (kvRef > 0) out.push({ group: "queue", text: `KV refusals +${kvRef} last bucket`, level: "warn" });
	const qRef = lastOf(sum2(c.events("queue_refused_full"), c.events("queue_refused_timeout")));
	if (qRef > 0) out.push({ group: "queue", text: `queue refusals +${qRef} last bucket`, level: "warn" });
	if (kvPct != null && kvPct >= THRESH.kv[1]) out.push({ group: "cache", text: `KV fill ${Math.round(kvPct)}% ≥ ${THRESH.kv[1]}%`, level: "bad" });
	if (t.cache_pct != null && t.cache_pct <= THRESH.cache[1])
		out.push({ group: "cache", text: `prefix cache ${pct(t.cache_pct, 0)} ≤ ${THRESH.cache[1]}%`, level: "warn" });
	if (vramPct != null && vramPct >= THRESH.vram[1]) out.push({ group: "memory", text: `VRAM ${Math.round(vramPct)}% ≥ ${THRESH.vram[1]}%`, level: "bad" });
	if (t.gpu_temp != null && t.gpu_temp >= THRESH.temp[1])
		out.push({ group: "hardware", text: `GPU ${Math.round(t.gpu_temp)} °C ≥ ${THRESH.temp[1]} °C`, level: "bad" });
	const errs = c.turns.slice(0, 20).filter((x) => x.error || x.http_status >= 400).length;
	if (errs) out.push({ group: "turns", text: `${errs} errors in last 20 turns`, level: "warn" });
	return out;
}

/** Banner verdict titles across the 4-tier vocabulary (spec #57 Family 4). */
const BANNER_TITLES = {
	ok: "All operational",
	careful: "Minor service issue",
	warning: "Partially degraded service",
	critical: "Degraded service",
};

/** Kuma four-state banner, minus maintenance — the whole-page verdict
 * extended across the 4-tier vocabulary (#97): the worst of the ongoing
 * rule-engine alerts and the live breach levels (bad ≈ WARNING, warn ≈
 * CAREFUL, ADR-0006); engine-down rides CRITICAL. The strip stays the
 * detail surface — the sub carries breaches only, never the alert list. */
function bannerState(c) {
	const b = breaches(c);
	const down = b.find((x) => x.group === null);
	if (down) return { cls: "critical", title: "Service down", sub: down.text };
	const worst = worstTier(c.snap?.alerts?.ongoing || []);
	const breachTier = b.some((x) => x.level === "bad") ? "warning" : b.length ? "careful" : "ok";
	const verdict = TIER_RANK[worst] > TIER_RANK[breachTier] ? worst : breachTier;
	return { cls: verdict, title: BANNER_TITLES[verdict], sub: b.map((x) => x.text).join(" · ") };
}

/** Persistent alerts strip (ADR-0006): the sole "what is wrong now" surface
 * under the banner — the ongoing count plus the latest ongoing episodes.
 * History lives in the Diagnostic tier's Events row; the banner keeps the
 * whole-page verdict. */
const TIER_RANK = { ok: 0, careful: 1, warning: 2, critical: 3 };

const worstTier = (list) => list.reduce((w, a) => (TIER_RANK[a.tier] > TIER_RANK[w] ? a.tier : w), "ok");

/** Episode duration: the resolved span when resolved, elapsed-since-open
 * while ongoing (snapshot `now`); "–" without a clock. */
const episodeDur = (a, now) => (a.resolved_at != null ? dur(a.duration_s) : now != null ? dur(now - a.opened_at) : "–");

function stripHtml(c) {
	const al = c.snap?.alerts;
	if (!al) return `<span class="s-quiet">alert feed unavailable</span>`;
	const ongoing = al.ongoing || [];
	if (!ongoing.length) return `<span class="s-quiet">no ongoing alerts</span>`;
	// The store returns oldest first; the strip shows the newest.
	const latest = [...ongoing].sort((a, b) => b.opened_at - a.opened_at).slice(0, 3);
	const more = ongoing.length - latest.length;
	return (
		`<span class="s-count ${worstTier(ongoing)}">${ongoing.length} ongoing</span>` +
		latest
			.map(
				(a) =>
					`<span class="s-ev"><b class="${a.tier}">${a.rule}</b><span class="s-meta">${a.engine} · ${tstr(a.opened_at)} · ${episodeDur(a, c.snap.now)}</span></span>`,
			)
			.join("") +
		(more > 0 ? `<span class="s-meta">+${more} more</span>` : "")
	);
}

/** Stat tiles per group: value + tier color + optional meter (0-1) + spark. */
function tilesFor(key, c) {
	const t = c.snap?.tick || {};
	const tt = ttftOf(c.turns);
	const walls = windowTurns(c.turns)
		.map((x) => x.wallclock_s)
		.filter((v) => v != null);
	const kvPct = kvPctOf(t);
	const vramPct = vramPctOf(t);
	const ramPct = t.ram_used != null && t.ram_total ? (t.ram_used / t.ram_total) * 100 : null;
	const tokW = t.decode_tok_s != null && t.gpu_power ? t.decode_tok_s / t.gpu_power : null;
	const last = c.turns[0] || {};
	switch (key) {
		case "serving": {
			// Engine scope (#101): external Engines record no turns — the
			// quantile tiles render from the primary Engine's native histogram
			// columns (#94, cumulative-since-start); a NULL column stays "–"
			// (llama.cpp exposes no histograms, #49).
			if (noBasalt(c)) {
				const col = (k, d) => (t[k] != null ? nf(t[k], d) + " s" : "–");
				const cum = " · cumulative";
				return [
					{ label: "TTFT p50" + cum, value: col("ttft_p50", 2), tierColor: tier(t.ttft_p50, THRESH.ttft) },
					{ label: "TTFT p90" + cum, value: col("ttft_p90", 2), tierColor: tier(t.ttft_p90, THRESH.ttft) },
					{ label: "TTFT p99" + cum, value: col("ttft_p99", 2), tierColor: tier(t.ttft_p99, THRESH.ttft) },
					{ label: "wall p50" + cum, value: col("e2e_p50", 1) },
					{ label: "wall p90" + cum, value: col("e2e_p90", 1) },
					{ label: "wall p99" + cum, value: col("e2e_p99", 1) },
				];
			}
			return [
				{ label: "TTFT p50", value: nf(percentile(tt, 50), 2) + " s", tierColor: tier(percentile(tt, 50), THRESH.ttft) },
				{ label: "TTFT p90", value: nf(percentile(tt, 90), 2) + " s", tierColor: tier(percentile(tt, 90), THRESH.ttft) },
				{ label: "TTFT p99", value: nf(percentile(tt, 99), 2) + " s", tierColor: tier(percentile(tt, 99), THRESH.ttft), spark: tt.slice(-80), color: PAL.c1 },
				{ label: "wall p50", value: nf(percentile(walls, 50), 1) + " s" },
				{ label: "wall p90", value: nf(percentile(walls, 90), 1) + " s" },
				{ label: "wall p99", value: nf(percentile(walls, 99), 1) + " s" },
			];
		}
		case "throughput":
			return [
				{
					label: "prefill tok/s",
					value: t.prefill_tok_s != null ? Math.round(t.prefill_tok_s).toLocaleString() : "–",
					spark: c.col("prefill_tok_s").slice(-120),
					color: PAL.c1,
				},
				{
					label: "decode tok/s",
					value: t.decode_tok_s != null ? Math.round(t.decode_tok_s).toLocaleString() : "–",
					spark: c.col("decode_tok_s").slice(-120),
					color: PAL.c2,
				},
				{ label: "draft accepted", value: pct(t.draft_acc_pct) },
				{ label: "decode tok / W", value: tokW != null ? nf(tokW, 1) : "–" },
			];
		case "queue":
			return [
				{ label: "running", value: int(t.running) },
				{ label: "waiting", value: int(t.waiting), tierColor: t.waiting > 0 ? "var(--warn)" : null },
				{ label: "in flight", value: int(t.in_flight) },
				{ label: "preemptions now", value: int(t.preempted_now), tierColor: t.preempted_now > 0 ? "var(--bad)" : null },
			];
		case "cache":
			return [
				{ label: "prefix cache hit", value: pct(t.cache_pct), tierColor: tier(t.cache_pct, THRESH.cache, true) },
				{ label: "expert hit (vram tier)", value: pct(t.expert_hit_pct), tierColor: tier(t.expert_hit_pct, THRESH.cache, true) },
				{ label: "KV fill", value: kvPct != null ? pct(kvPct, 0) : "–", meter: kvPct != null ? kvPct / 100 : null, tierColor: tier(kvPct, THRESH.kv) },
				{ label: "conversation parked", value: int(t.conv_parked) },
			];
		case "memory":
			return [
				{
					label: "VRAM",
					value: t.gpu_used != null ? `${gib(t.gpu_used)} / ${gib(t.gpu_total)} GiB` : "–",
					meter: vramPct != null ? vramPct / 100 : null,
					tierColor: tier(vramPct, THRESH.vram),
				},
				{ label: "system RAM", value: t.ram_used != null ? `${gib(t.ram_used)} / ${gib(t.ram_total)} GiB` : "–", meter: ramPct != null ? ramPct / 100 : null },
				{ label: "GPU expert slots", value: int(t.expert_slots) },
			];
		case "hardware":
			return [
				{ label: "GPU temp", value: t.gpu_temp != null ? Math.round(t.gpu_temp) + " °C" : "–", tierColor: tier(t.gpu_temp, THRESH.temp) },
				{ label: "power", value: nf(t.gpu_power, 0) + " W" },
				{
					label: "util",
					value: t.gpu_util != null ? pct(t.gpu_util * 100, 0) : "–",
					meter: t.gpu_util ?? null,
					tierColor: tier(t.gpu_util != null ? t.gpu_util * 100 : null, THRESH.util),
				},
			];
		case "turns": {
			const errs = c.turns.filter((x) => x.error || x.http_status >= 400).length;
			const slow = tt.length ? c.turns.filter((x) => x.first_token_s != null && x.first_token_s > THRESH.ttft[0]).length : 0;
			return [
				{ label: "turns loaded", value: int(c.turns.length) },
				{ label: "errors", value: int(errs), tierColor: errs ? "var(--bad)" : null },
				{ label: "slow (ttft > 1 s)", value: int(slow), tierColor: slow ? "var(--warn)" : null },
				{ label: "last turn wall", value: last.wallclock_s != null ? nf(last.wallclock_s, 1) + " s" : "–" },
			];
		}
	}
	return [];
}

function tilesFrom(list, key) {
	return list
		.map((t, i) => {
			const color = t.tierColor || "var(--accent)";
			return (
				`<div class="tile">` +
				`<div class="tv"${t.tierColor ? ` style="color:${color}"` : ""}>${t.value}</div>` +
				`<div class="tl">${t.label}</div>` +
				(t.meter != null ? `<div class="meter"><i style="width:${Math.min(100, Math.max(0, t.meter * 100))}%;background:${color}"></i></div>` : "") +
				(t.spark ? `<svg class="spark" id="sp-${key}-${i}" preserveAspectRatio="none"></svg>` : "") +
				`</div>`
			);
		})
		.join("");
}

function wireSparksFrom(list, key) {
	list.forEach((t, i) => {
		if (t.spark) sparkline($(`sp-${key}-${i}`), t.spark, t.color || PAL.c1);
	});
}

const tilesHtml = (c, key) => tilesFrom(tilesFor(key, c), key);
const wireSparks = (c, key) => wireSparksFrom(tilesFor(key, c), key);

/** Per-bucket means of turn timings in seconds, turn-derived (spec #57
 * Family 1): prefill = prompt_ms, decode = predicted_ms, queue = ttft −
 * prefill. Queue is derived and unverified until Engine ask A1 lands —
 * #76 flags the segment; it does not verify it. Each turn lands in the
 * history bucket holding its started_at; a bucket with no turns is null. */
function phaseMeans(c) {
	const pts = c.points;
	const acc = pts.map(() => ({ q: [], p: [], d: [] }));
	for (const t of windowTurns(c.turns)) {
		const ts = t.started_at || 0;
		let i = -1;
		for (let j = pts.length - 1; j >= 0; j--)
			if (pts[j].t <= ts) {
				i = j;
				break;
			}
		if (i < 0) continue; // turn predates the first history bucket
		const pre = t.prompt_ms != null ? t.prompt_ms / 1000 : null;
		if (pre != null) acc[i].p.push(pre);
		if (t.predicted_ms != null) acc[i].d.push(t.predicted_ms / 1000);
		if (pre != null && t.first_token_s != null) acc[i].q.push(t.first_token_s - pre);
	}
	const mean = (a) => (a.length ? a.reduce((x, y) => x + y, 0) / a.length : null);
	const col = (k) => pts.map((p, i) => [p.t, mean(acc[i][k])]);
	return { queue: col("q"), prefill: col("p"), decode: col("d") };
}

/** Log2 token buckets from stored turns inside the selected window (spec
 * #57 Family 1, #77): bucket 0 is exactly zero; bucket k >= 1 covers
 * [2^(k-1), 2^k - 1]. Buckets with no turns between the first and last
 * non-empty one stay as zero bars; leading all-zero buckets are trimmed.
 * Labels are absolute token values, so buckets stay comparable across
 * windows even when trimming shifts their positions. */
function tokenHistogram(turns, field) {
	const counts = new Map();
	for (const t of windowTurns(turns)) {
		const v = t[field];
		if (v == null) continue;
		const k = v <= 0 ? 0 : 1 + Math.floor(Math.log2(v));
		counts.set(k, (counts.get(k) || 0) + 1);
	}
	if (!counts.size) return [];
	const ks = [...counts.keys()];
	const lo = Math.min(...ks),
		hi = Math.max(...ks);
	const out = [];
	for (let k = lo; k <= hi; k++) {
		const lower = k === 0 ? 0 : 2 ** (k - 1);
		out.push({ lo: lower, hi: k === 0 ? 0 : 2 * lower - 1, n: counts.get(k) || 0 });
	}
	return out;
}

/** Chart specs per group: [{title, spec}] fed to renderSpec (SVG charts or
 * histogram bars). Event markers (#90) ride the Operational tier's tick
 * charts only: restarts on every one, preemptions on the queue pressure
 * chart, conversation events on the cache/KV charts. Serving (per-turn)
 * and throughput (Core tier) charts carry none. */
function chartsFor(key, c) {
	const G = 2 ** 30;
	if (key === "serving") {
		const asc = [...c.turns].sort((a, b) => (a.started_at || 0) - (b.started_at || 0));
		const pt = (k) => asc.map((x) => [x.started_at, x[k]]);
		// Turn timings are Basalt-only: with no Basalt Engine in the snapshot
		// every turn-derived panel is marked, not filled (#69 marking; the
		// full surface list is #101).
		const ext = noBasalt(c);
		const pm = ext ? null : phaseMeans(c);
		return [
			{
				title: "Time-to-first-token per turn (s) · red line = 2 s SLO",
				spec: {
					unit: " s",
					height: 210,
					refs: [{ v: 2, label: "SLO 2 s" }],
					empty: ext ? "Basalt-only — no Basalt Engine configured; turn timings are not recorded" : undefined,
					series: [{ name: "TTFT", color: PAL.c1, points: pt("first_token_s") }],
				},
			},
			{
				title: "Wall clock per turn (s)",
				spec: {
					unit: " s",
					height: 210,
					empty: ext ? "Basalt-only — no Basalt Engine configured; turn timings are not recorded" : undefined,
					series: [{ name: "wall clock", color: PAL.c2, points: pt("wallclock_s") }],
				},
			},
			{
				title: "Phase means per bucket — queue · prefill · decode (s)",
				spec: {
					stacked: true,
					unit: " s",
					height: 200,
					empty: ext ? "Basalt-only — no Basalt Engine configured; turn timings are not recorded" : undefined,
					series: pm
						? [
								{ name: "queue (derived — unverified until A1)", color: PAL.c4, hatch: true, points: pm.queue },
								{ name: "prefill", color: PAL.c1, points: pm.prefill },
								{ name: "decode", color: PAL.c2, points: pm.decode },
							]
						: [],
				},
			},
			{
				title: "Prompt tokens per turn · log2 buckets (tok)",
				spec: {
					hist: true,
					aria: "prompt tokens per turn",
					buckets: ext ? [] : tokenHistogram(c.turns, "prompt_tokens"),
					empty: ext ? "Basalt-only — no Basalt Engine configured; turn token counts are not recorded" : undefined,
				},
			},
			{
				title: "Generation length per turn · log2 buckets (tok)",
				spec: {
					hist: true,
					aria: "generation length per turn",
					buckets: ext ? [] : tokenHistogram(c.turns, "predicted_n"),
					empty: ext ? "Basalt-only — no Basalt Engine configured; turn token counts are not recorded" : undefined,
				},
			},
		];
	}
	if (key === "throughput")
		return [
			{
				title: "Prompt ingest (prefill) tok/s",
				spec: { unit: " tok/s", height: 200, series: [{ name: "prefill", color: PAL.c1, points: c.col("prefill_tok_s"), area: true }] },
			},
			{
				title: "Token generation (decode) tok/s",
				spec: { unit: " tok/s", height: 200, series: [{ name: "decode", color: PAL.c2, points: c.col("decode_tok_s"), area: true }] },
			},
		];
	if (key === "queue")
		return [
			{
				title: "Running / waiting / slots",
				spec: {
					unit: "",
					height: 200,
					markers: ann(c, "restarts"),
					series: [
						{ name: "running", color: PAL.c1, points: c.col("running") },
						{ name: "waiting", color: PAL.c2, points: c.col("waiting") },
						{ name: "slots", color: PAL.c3, points: c.col("slots") },
					],
				},
			},
			{
				title: "Pressure per bucket — preemptions · KV refusals · queue refusals",
				spec: {
					unit: "",
					height: 200,
					markers: ann(c, "preemptions", "restarts"),
					series: [
						{ name: "preemptions", color: PAL.c4, points: c.events("preemptions_total") },
						{ name: "kv refused", color: PAL.c2, points: sum2(c.events("kv_refused_admit"), c.events("kv_refused_grow")) },
						{ name: "queue refused", color: PAL.c6, points: sum2(c.events("queue_refused_full"), c.events("queue_refused_timeout")) },
					],
				},
			},
		];
	if (key === "cache") {
		const cacheVals = [...c.col("cache_pct"), ...c.col("expert_hit_pct")].map((p) => p[1]).filter((v) => v != null);
		const cacheFloor = cacheVals.length ? Math.max(0, Math.floor((Math.min(...cacheVals) - 5) / 10) * 10) : 0;
		return [
			{
				title: "Cache hit ratios — prefix · expert (VRAM tier)",
				spec: {
					// keep the floor ref on-scale when data never dips near it
					yMin: Math.min(cacheFloor, THRESH.cache[1]),
					yMax: 100,
					unit: "%",
					height: 200,
					refs: [{ v: THRESH.cache[1], label: `floor ${THRESH.cache[1]}%` }],
					markers: ann(c, "conversations", "restarts"),
					series: [
						{ name: "prefix-cache hit", color: PAL.c3, points: c.col("cache_pct") },
						{ name: "expert hit (vram tier)", color: PAL.c6, points: c.col("expert_hit_pct") },
					],
				},
			},
			{
				title: "KV cells held + conversation context (tok)",
				spec: {
					unit: " tok",
					height: 200,
					markers: ann(c, "conversations", "restarts"),
					series: [
						{ name: "KV cells held", color: PAL.c1, points: c.col("kv_used"), area: true },
						{ name: "conversation (slot 0)", color: PAL.c4, points: c.col("slot_ctx") },
					],
				},
			},
			{
				title: "Expert lookups per bucket by tier — vram · ram · ssd · peer",
				spec: {
					unit: "",
					height: 200,
					markers: ann(c, "restarts"),
					series: [
						{ name: "vram", color: PAL.c1, points: c.events("look_vram") },
						{ name: "ram", color: PAL.c2, points: c.events("look_ram") },
						{ name: "ssd", color: PAL.c3, points: c.events("look_ssd") },
						{ name: "peer", color: PAL.c6, points: c.events("look_peer") },
					],
				},
			},
		];
	}
	if (key === "memory")
		return [
			{
				title: "VRAM — experts / kv / other (GiB)",
				spec: {
					stacked: true,
					unit: " GiB",
					height: 200,
					markers: ann(c, "restarts"),
					refs: c.points.length && c.points[c.points.length - 1].gpu_total != null ? [{ v: c.points[c.points.length - 1].gpu_total / G, label: "total" }] : [],
					series: [
						{ name: "experts", color: PAL.c1, points: c.gibCol("gpu_experts") },
						{ name: "kv", color: PAL.c2, points: c.gibCol("gpu_kv") },
						{ name: "other", color: PAL.c3, points: c.gibCol("gpu_other") },
					],
				},
			},
			{
				title: "System RAM — experts / page cache / other (GiB)",
				spec: {
					stacked: true,
					unit: " GiB",
					height: 200,
					markers: ann(c, "restarts"),
					refs: c.points.length && c.points[c.points.length - 1].ram_total != null ? [{ v: c.points[c.points.length - 1].ram_total / G, label: "total" }] : [],
					series: [
						{ name: "experts", color: PAL.c1, points: c.gibCol("ram_experts") },
						{ name: "page cache", color: PAL.c2, points: c.gibCol("ram_page_cache") },
						{ name: "other", color: PAL.c3, points: c.gibCol("ram_other") },
					],
				},
			},
			{
				title: "GPU expert slots held",
				spec: {
					height: 160,
					markers: ann(c, "restarts"),
					series: [{ name: "GPU expert slots", color: PAL.c5, points: c.col("expert_slots"), area: true }],
				},
			},
		];
	if (key === "hardware") {
		const vramPctPts = c.points.map((p) => [p.t, p.gpu_used != null && p.gpu_total ? (p.gpu_used / p.gpu_total) * 100 : null]);
		return [
			{
				title: "GPU — temp °C · power W · util %",
				spec: {
					height: 200,
					markers: ann(c, "restarts"),
					refs: [
						{ v: THRESH.temp[1], label: `temp ${THRESH.temp[1]} °C` },
						{ v: THRESH.util[1], label: `util ${THRESH.util[1]}%` },
					],
					series: [
						{ name: "temp °C", color: PAL.c4, points: c.col("gpu_temp") },
						{ name: "power W", color: PAL.c2, points: c.col("gpu_power") },
						{ name: "util %", color: PAL.c5, points: c.points.map((p) => [p.t, p.gpu_util == null ? null : p.gpu_util * 100]) },
					],
				},
			},
			{
				title: "VRAM used % · warn line 95%",
				spec: {
					yMax: 100,
					unit: "%",
					height: 200,
					markers: ann(c, "restarts"),
					refs: [{ v: 95, label: "warn 95%" }],
					series: [{ name: "VRAM %", color: PAL.c1, points: vramPctPts, area: true }],
				},
			},
		];
	}
	return [];
}

// ------------------------------------------------- per-chart visibility

// Per-chart visibility toggles (spec #57 Family 5): the hidden panel ids live
// in localStorage — absent = all visible. Deliberately not URL state (#62).
// shortcut: ids are group+index based; reordering a group's charts orphans
// saved visibility. Switch to title-slug ids if chart order ever changes.
const VIS_KEY = "hlm.chart-vis";

const visHidden = (id) => {
	try {
		return JSON.parse(localStorage.getItem(VIS_KEY) || "[]").includes(id);
	} catch {
		return false;
	}
};

function visSetHidden(id, hidden) {
	let ids = [];
	try {
		ids = JSON.parse(localStorage.getItem(VIS_KEY) || "[]");
	} catch {
		/* corrupt entry: fall back to all-visible */
	}
	localStorage.setItem(VIS_KEY, JSON.stringify(hidden ? [...new Set([...ids, id])] : ids.filter((x) => x !== id)));
}

function chartsHtml(c, key) {
	const specs = chartsFor(key, c);
	if (!specs.length) return "";
	return (
		`<div class="charts">` +
		specs
			.map((s, i) => {
				const id = `ch-${key}-${i}`;
				const hidden = visHidden(id);
				return `<div class="panel${hidden ? " hidden" : ""}"><h3><label><input type="checkbox" data-vis="${id}" data-group="${key}" data-idx="${i}"${hidden ? "" : " checked"} />${s.title}</label></h3><div id="${id}"></div></div>`;
			})
			.join("") +
		`</div>`
	);
}

/** Render one chart spec into its panel: workload histograms (#77) are HTML
 * bars; everything else is the SVG time-series chart. */
function renderSpec(el, spec) {
	if (spec.hist) renderHistogram(el, spec);
	else renderChart(el, spec);
}

function wireCharts(c, key) {
	chartsFor(key, c).forEach((s, i) => {
		const id = `ch-${key}-${i}`;
		if (visHidden(id)) return; // hidden panel: clientWidth is 0; the chart renders on unhide
		renderSpec($(id), s.spec);
	});
}

/** One-time toggle wiring, delegated on #rows (rows re-render on every poll):
 * persist the visibility, hide/show the panel, and re-render the chart when
 * it comes back (it was skipped while hidden). */
function wireVisToggles() {
	$("rows").addEventListener("change", (e) => {
		const box = e.target.closest("input[data-vis]");
		if (!box) return;
		const { vis, group, idx } = box.dataset;
		visSetHidden(vis, !box.checked);
		box.closest(".panel").classList.toggle("hidden", !box.checked);
		if (box.checked) renderSpec($(vis), chartsFor(group, ctx())[idx].spec);
	});
}

const TURN_COLS = [
	["time", (t) => tstr(t.started_at), true],
	["state", (t) => `<span class="st ${t.state || ""}">${t.state ?? "?"}</span>`, true],
	["api", (t) => (t.path || "").replace("/v1/", "") || "–", true],
	["prompt", (t) => int(t.prompt_tokens)],
	["new", (t) => int(t.prompt_n)],
	[
		"cached",
		(t) => {
			const cached = t.cached_tokens ?? t.cache_n;
			return t.prompt_tokens ? pct((cached / t.prompt_tokens) * 100, 0) : "–";
		},
	],
	["prefill t/s", (t) => nf(t.prompt_per_second, 0)],
	["decode t/s", (t) => nf(t.predicted_per_second, 1)],
	["gen", (t) => int(t.predicted_n)],
	["ttft s", (t) => nf(t.first_token_s, 2)],
	["wall s", (t) => nf(t.wallclock_s, 1)],
	["draft acc", (t) => (t.draft_n ? pct((t.draft_n_accepted / t.draft_n) * 100, 0) : "–")],
	["err", (t) => (t.error ? `<span class="st error">${String(t.error).slice(0, 60)}</span>` : t.http_status >= 400 ? String(t.http_status) : "")],
];

const turnRowHtml = (t) =>
	`<tr data-id="${t.id}" tabindex="0">` + TURN_COLS.map(([, f, left]) => `<td${left ? ' class="l"' : ""}>${f(t)}</td>`).join("") + `</tr>`;

/** Turns table, flat or conversation-grouped. Grouping (glossary
 * Conversation; spec #57 #78, Engine ask A2) clusters turns by the client
 * session id — newest conversation first, turns newest first inside, turns
 * without a session id flat after the groups. INERT until A2 lands:
 * /api/turns carries no session id yet, so the table renders flat and
 * turnsBlock shows the blocked note; when session ids arrive the grouping
 * activates with no frontend change. Backend completion path:
 * docs/future-work.md "Conversation grouping". */
function turnsTableHtml(rows, grouped) {
	const head = "<thead><tr>" + TURN_COLS.map(([h, , left]) => `<th${left ? ' class="l"' : ""}>${h}</th>`).join("") + "</tr></thead>";
	let body;
	if (!grouped) {
		body = rows.map(turnRowHtml).join("");
	} else {
		// Map insertion order = order of newest turn per conversation.
		const groups = new Map();
		const flat = [];
		for (const t of rows) {
			if (t.session_id) {
				const g = groups.get(t.session_id);
				if (g) g.push(t);
				else groups.set(t.session_id, [t]);
			} else flat.push(t);
		}
		body =
			[...groups]
				.map(
					([id, g]) =>
						`<tr class="conv-grp"><td colspan="${TURN_COLS.length}">conversation <code>${id}</code> · ${g.length} turn${g.length === 1 ? "" : "s"}</td></tr>` +
						g.map(turnRowHtml).join(""),
				)
				.join("") + flat.map(turnRowHtml).join("");
	}
	return head + "<tbody>" + body + "</tbody>";
}

/** Heartbeat strip + state filter pills + turns table. Turns are Basalt-only
 * (glossary); when no Basalt Engine is configured the surface is marked, not
 * hidden (#69's marking pattern; #101 completed the engine-scope surfaces).
 * Conversation grouping is inert until Engine ask A2 lands (turnsTableHtml);
 * until then flat turn order ships with the blocked note (spec #57 #78). */
function turnsBlock(c, filter) {
	if (noBasalt(c)) return `<div class="empty">Basalt-only — no Basalt Engine configured; external Engines record no turns</div>`;
	const keep = {
		all: () => true,
		completed: (t) => t.state === "completed",
		error: (t) => t.error || t.http_status >= 400,
		slow: isSlowTurn,
	}[filter];
	const rows = c.turns.filter(keep);
	// Grouping state reads the loaded turns, not the filtered rows: A2's
	// arrival flips the note off even if the current filter hides every
	// session-bearing turn.
	const grouped = c.turns.some((t) => t.session_id);
	const note = grouped
		? ""
		: `<div class="empty">blocked on Engine — ask A2: per-turn client session id + OpenAI response id are not emitted in /api/monitor yet — flat turn order</div>`;
	return (
		`<div class="beats">${beatStrip(c.turns)}</div>` +
		`<div class="pills" id="turn-pills">${FILTERS.map((k) => `<button class="pill ${k === filter ? "active" : ""}" data-f="${k}">${k}</button>`).join(
			"",
		)}</div>` +
		note +
		`<div class="tablewrap"><table id="turn-table">${turnsTableHtml(rows, grouped)}</table></div>`
	);
}

/** Events-history section (ADR-0006, Diagnostic tier): alert episodes in
 * Glances semantics — ongoing/resolved state, target, tier, start, duration —
 * newest first from the snapshot `alerts.recent` feed (capped at 50).
 * History only: the strip under the banner is the now surface. */
const EVENT_COLS = [
	[
		"state",
		(a) => {
			const st = a.resolved_at != null ? "resolved" : "ongoing";
			return `<span class="st ${st}">${st}</span>`;
		},
		true,
	],
	["target", (a) => a.engine, true],
	["rule", (a) => a.rule, true],
	["tier", (a) => `<span class="st ${a.tier}">${a.tier.toUpperCase()}</span>`, true],
	["start", (a) => tstr(a.opened_at), true],
	["duration", (a, now) => episodeDur(a, now)],
];

const alertRowHtml = (a, now) => "<tr>" + EVENT_COLS.map(([, f, left]) => `<td${left ? ' class="l"' : ""}>${f(a, now)}</td>`).join("") + "</tr>";

function eventsBlock(c) {
	const al = c.snap?.alerts;
	if (!al) return `<div class="empty">alert feed unavailable</div>`;
	const rows = al.recent || [];
	if (!rows.length) return `<div class="empty">no alert episodes recorded</div>`;
	const head = "<thead><tr>" + EVENT_COLS.map(([h, , left]) => `<th${left ? ' class="l"' : ""}>${h}</th>`).join("") + "</tr></thead>";
	return (
		`<div class="tablewrap"><table id="events-table">${head}<tbody>${rows.map((a) => alertRowHtml(a, c.snap.now)).join("")}</tbody></table></div>` +
		`<div class="s-meta">newest ${rows.length} episode${rows.length === 1 ? "" : "s"}</div>`
	);
}

/** Turn waterfall geometry: prefill + decode as % of the bar total (wall
 * clock, or their sum when wall is missing). No queue phase — queue wait is
 * not in the ring records (#32 flagged it unverified). null → no timing. */
function waterfall(t) {
	const pre = t.prompt_ms != null ? t.prompt_ms / 1000 : 0;
	const dec = t.predicted_ms != null ? t.predicted_ms / 1000 : 0;
	const total = Math.max(t.wallclock_s ?? 0, pre + dec);
	if (total <= 0) return null;
	return {
		total,
		prefill: (pre / total) * 100,
		decode: (dec / total) * 100,
		ttft: t.first_token_s != null ? Math.min(100, (t.first_token_s / total) * 100) : null,
	};
}

/** More-info dialog content for one turn (Home Assistant pattern): header,
 * waterfall, tokens, timing, errors. */
function turnDialogHtml(t) {
	const wf = waterfall(t);
	const grid = (pairs) => `<div class="td-grid">` + pairs.map(([k, v]) => `<div class="td-kv"><span>${k}</span><b>${v}</b></div>`).join("") + `</div>`;
	const chip = (bg, label, v, line) =>
		`<span><span class="chip" style="background:${bg}${line ? ";width:2px;border-radius:0" : ""}"></span>${label} <b>${v}</b></span>`;
	const unit = (v, d, u) => (v != null ? nf(v, d) + " " + u : "–");
	const ms = (v) => unit(v, 0, "ms");
	const err = t.error || (t.http_status >= 400 ? `HTTP ${t.http_status}` : "");
	return (
		`<div class="td-card">` +
		`<div class="td-head">` +
		`<span class="st ${t.state || ""}">${t.state ?? "?"}</span>` +
		`<b class="td-id">${t.id}</b>` +
		`<span class="td-sub">${(t.path || "").replace("/v1/", "") || "–"} · ${tstr(t.started_at)}</span>` +
		`<button class="td-close" aria-label="close"><svg viewBox="0 0 16 16" width="13" height="13" aria-hidden="true"><path d="M4 4l8 8M12 4l-8 8" stroke="currentColor" stroke-width="1.6" stroke-linecap="round" fill="none"/></svg></button>` +
		`</div>` +
		`<h3>waterfall</h3>` +
		(wf
			? `<div class="wf">` +
				`<div class="wf-bar">` +
				(wf.prefill > 0 ? `<i class="wf-prefill" style="width:${wf.prefill}%"></i>` : "") +
				(wf.decode > 0 ? `<i class="wf-decode" style="width:${wf.decode}%"></i>` : "") +
				`</div>` +
				(wf.ttft != null ? `<i class="wf-ttft" style="left:${wf.ttft}%"></i>` : "") +
				`<div class="wf-scale"><span>0 s</span><span>${t.wallclock_s != null ? `wall ${nf(t.wallclock_s, 1)} s` : nf(wf.total, 1) + " s"}</span></div>` +
				`<div class="legend">` +
				chip("var(--accent)", "prefill", ms(t.prompt_ms)) +
				chip("var(--warn)", "decode", ms(t.predicted_ms)) +
				(wf.ttft != null ? chip("var(--fg)", "TTFT", nf(t.first_token_s, 2) + " s", true) : "") +
				`</div>` +
				`</div>`
			: `<div class="empty">no timing recorded</div>`) +
		`<h3>tokens</h3>` +
		grid([
			["prompt", int(t.prompt_tokens)],
			["cached", int(t.cached_tokens ?? t.cache_n)],
			["completion", int(t.completion_tokens)],
			["reasoning", int(t.reasoning_tokens)],
			["generated", int(t.predicted_n)],
			["draft acc", t.draft_n ? `${int(t.draft_n_accepted)} / ${int(t.draft_n)}` : "–"],
		]) +
		`<h3>timing</h3>` +
		grid([
			["prefill", ms(t.prompt_ms)],
			["decode", ms(t.predicted_ms)],
			["TTFT", unit(t.first_token_s, 2, "s")],
			["wall", unit(t.wallclock_s, 1, "s")],
			["prefill rate", unit(t.prompt_per_second, 0, "tok/s")],
			["decode rate", unit(t.predicted_per_second, 1, "tok/s")],
		]) +
		`<h3>errors</h3>` +
		(err ? `<div class="td-err">${err}</div>` : `<div class="td-none">none</div>`) +
		`</div>`
	);
}

/** One-time dialog wiring: a turn row's click / Enter / Space opens the
 * more-info dialog; the close button, backdrop click and Esc close it.
 * Delegated on #rows — rows re-render on every poll. */
function wireTurnDialog() {
	const dlg = $("turn-dialog");
	const open = (id) => {
		const t = turnsData.find((x) => x.id === id);
		if (!t) return;
		dlg.innerHTML = turnDialogHtml(t);
		dlg.showModal();
		dlg.querySelector(".td-close").onclick = () => dlg.close();
	};
	const rowOf = (e) => e.target.closest("#turn-table tbody tr[data-id]");
	$("rows").addEventListener("click", (e) => {
		const tr = rowOf(e);
		if (tr) open(tr.dataset.id);
	});
	$("rows").addEventListener("keydown", (e) => {
		if (e.key !== "Enter" && e.key !== " ") return;
		const tr = rowOf(e);
		if (!tr) return;
		e.preventDefault();
		open(tr.dataset.id);
	});
	dlg.addEventListener("click", (e) => {
		if (e.target === dlg) dlg.close();
	});
}

/** Queue-time quartet placeholder: Engine ask A1 (per-turn queue wait) has no data yet. */
function queueTimeBlocked() {
	return `<div class="panel"><h3>Queue-time percentiles (p50 / p90 / p99)</h3><div class="empty">blocked on Engine — ask A1: per-turn queue wait (s) is not in the ring records yet</div></div>`;
}

// -------------------------------------------------------------- app state

let snap = null;
let points = []; // history buckets from /api/history
let turnsData = []; // turn records (newest first)
const FILTERS = ["all", "completed", "error", "slow"]; // turns state filter pills
let windowS = 3600; // chart window: seconds (0 = all)
let filter = "all"; // turns state filter
let section = null; // URL section: group key scrolled to on load and popstate
let spy = "serving"; // scroll-spy active group
let kiosk = false; // ?kiosk=1 / k key: hide page chrome, expand all groups
let kioskSnap = null; // pre-kiosk collapse state, spent by the render that exits kiosk

const ctx = () => ({
	snap,
	points,
	turns: turnsData,
	col: (name) => points.map((p) => [p.t, p[name] ?? null]),
	gibCol: (name) => points.map((p) => [p.t, p[name] == null ? null : p[name] / 2 ** 30]),
	events: (name) => eventsOf(points, name),
});

// -------------------------------------------------------------- url state

/** Read ?w / ?section / ?filter / ?kiosk into state; missing or unknown values fall back to defaults. */
function readUrl() {
	const q = new URLSearchParams(location.search);
	const w = parseInt(q.get("w"), 10);
	windowS = Number.isNaN(w) || w < 0 ? 3600 : w;
	filter = FILTERS.includes(q.get("filter")) ? q.get("filter") : "all";
	section = GROUPS.some(([k]) => k === q.get("section")) ? q.get("section") : null;
	kiosk = q.get("kiosk") === "1";
	kioskSnap = null; // URL-driven kiosk transitions carry no pre-kiosk snapshot
	applyKiosk();
}

/** Mirror state into the query string. replaceState: view-state churn never spams history. */
function writeUrl() {
	const q = new URLSearchParams(location.search);
	if (windowS === 3600) q.delete("w");
	else q.set("w", windowS);
	if (section) q.set("section", section);
	else q.delete("section");
	if (filter === "all") q.delete("filter");
	else q.set("filter", filter);
	if (kiosk) q.set("kiosk", 1);
	else q.delete("kiosk");
	const s = q.toString();
	history.replaceState(null, "", location.pathname + (s ? "?" + s : ""));
}

/** Jump to the URL's section group; no-op when unset. */
function scrollToSection() {
	if (section) document.getElementById("row-" + section)?.scrollIntoView({ block: "start" });
}

// -------------------------------------------------------------------- kiosk

/** Minimal kiosk (spec #57 Family 5): ?kiosk=1 or the k key hides the page
 * chrome (sidebar + topbar) and expands every group; Esc exits. The banner
 * stays, and so will the alerts strip when #96 lands it under the banner —
 * kiosk hides page chrome, never content. */
function applyKiosk() {
	document.body.classList.toggle("kiosk", kiosk);
}

/** Collapse state of every group, read from the live DOM. */
function openState() {
	const open = {};
	for (const el of $("rows").querySelectorAll("details")) open[el.id] = el.open;
	return open;
}

function setKiosk(on) {
	if (on === kiosk) return;
	if (on) kioskSnap = openState(); // remember what Esc must restore
	kiosk = on;
	applyKiosk();
	writeUrl();
	renderRows(); // kiosk forces groups open; the exiting render spends kioskSnap
	if (!on) kioskSnap = null;
}

/** k toggles kiosk, Esc exits. Inert while typing, with modifiers held, or
 * when the more-info dialog is open (its Esc closes the dialog, not kiosk). */
function wireKioskKeys() {
	window.addEventListener("keydown", (e) => {
		if (e.metaKey || e.ctrlKey || e.altKey) return;
		const t = e.target;
		if (t instanceof HTMLInputElement || t instanceof HTMLTextAreaElement || t.isContentEditable) return;
		if ($("turn-dialog").open) return;
		if (e.key === "k" || e.key === "K") setKiosk(!kiosk);
		else if (e.key === "Escape" && kiosk) setKiosk(false);
	});
}

// -------------------------------------------------------------- renderers

function renderStatus() {
	const dot = $("dot");
	const txt = $("status-text");
	if (!snap) {
		dot.className = "dot";
		txt.textContent = "monitor unreachable";
		return;
	}
	const m = snap.monitor || {};
	const t = snap.tick || {};
	if (!m.up) {
		dot.className = "dot";
		txt.textContent = "Basalt down" + (m.error ? " — " + m.error : "");
		return;
	}
	dot.className = "dot up";
	const stale = m.age_s != null && m.age_s > 3 ? ` · poll age ${dur(m.age_s)}` : "";
	txt.textContent = `${m.model || "?"} · ${t.model_state || "?"} · up ${dur(m.uptime_s)}${stale}`;
}

function renderBanner() {
	const b = bannerState(ctx());
	$("banner").className = "banner " + b.cls;
	$("banner").innerHTML = `<span class="b-title">${b.title}</span><span class="b-sub">${b.sub}</span>`;
}

function renderStrip() {
	const ongoing = snap?.alerts?.ongoing || [];
	const el = $("strip");
	el.className = ongoing.length ? "strip " + worstTier(ongoing) : "strip";
	el.innerHTML = stripHtml(ctx());
}

function renderNav() {
	const counts = {};
	const worst = {};
	for (const br of breaches(ctx())) {
		if (!br.group) continue;
		counts[br.group] = (counts[br.group] || 0) + 1;
		worst[br.group] = br.level === "bad" ? "bad" : worst[br.group] || "warn";
	}
	const label = Object.fromEntries(GROUPS);
	const btn = (k) =>
		`<button data-k="${k}" class="${k === spy ? "active" : ""}">${label[k]}${counts[k] ? `<span class="rowbadge${worst[k] === "warn" ? " warn" : ""}">${counts[k]}</span>` : ""}</button>`;
	$("nav").innerHTML = TIERS.map(
		([tier, keys]) => `<div class="tier${keys.includes(spy) ? " active" : ""}"><div class="tier-head">${tier}</div>${keys.map(btn).join("")}</div>`,
	).join("");
	$("nav")
		.querySelectorAll("button")
		.forEach((b) => {
			b.onclick = () => {
				section = b.dataset.k;
				writeUrl();
				document.getElementById("row-" + b.dataset.k)?.scrollIntoView({ behavior: "smooth", block: "start" });
			};
		});
}

function wirePills() {
	$("turn-pills")
		?.querySelectorAll("button")
		.forEach((b) => {
			b.onclick = () => {
				filter = b.dataset.f;
				writeUrl();
				renderRows();
			};
		});
}

const io = new IntersectionObserver(
	(entries) => {
		for (const e of entries) {
			if (e.isIntersecting) {
				spy = e.target.id.slice(4);
				renderNav();
			}
		}
	},
	{ rootMargin: "-15% 0px -70% 0px" },
);

function renderRows() {
	const c = ctx();
	const all = breaches(c);
	// keep user collapse state across polls; kioskSnap (taken when kiosk
	// engaged) drives the one render that exits kiosk, then is spent.
	const open = kioskSnap ?? openState();
	const rows = GROUPS.map(([k, label]) => {
		const br = all.filter((b) => b.group === k);
		const badge = br.length ? `<span class="rowbadge${br.some((b) => b.level === "bad") ? "" : " warn"}">${br.length}</span>` : "";
		const body =
			k === "turns"
				? turnsBlock(c, filter)
				: k === "events"
					? eventsBlock(c)
					: `<div class="tiles">${tilesHtml(c, k)}</div>` + (k === "queue" ? queueTimeBlocked() : "") + chartsHtml(c, k);
		const isOpen = kiosk || open["row-" + k] !== false;
		return `<details class="row" id="row-${k}"${isOpen ? " open" : ""}><summary>${label}${badge}</summary><div class="rowbody">${body}</div></details>`;
	});
	$("rows").innerHTML = rows.join("");
	for (const [k] of GROUPS) {
		if (k !== "turns" && k !== "events") {
			wireCharts(c, k);
			wireSparks(c, k);
		}
	}
	wirePills();
	for (const el of $("rows").querySelectorAll("details")) io.observe(el);
}

function render() {
	renderStatus();
	renderBanner();
	renderStrip();
	renderRows();
	renderNav();
}

function renderDb(db) {
	const span = db.oldest_ts && db.newest_ts ? dur(db.newest_ts - db.oldest_ts) : "–";
	$("db-info").innerHTML = `db <b>${mib(db.file_bytes)} MiB</b> · ${int(db.ticks)} ticks · ${int(db.turns)} turns · spans ${span}`;
}

const WINDOWS = [
	["5m", 300],
	["15m", 900],
	["1h", 3600],
	["6h", 21600],
	["24h", 86400],
	["all", 0],
];
function renderWindows() {
	$("windows").innerHTML = WINDOWS.map(([label, s]) => `<button data-w="${s}" class="${s === windowS ? "active" : ""}">${label}</button>`).join("");
	$("windows")
		.querySelectorAll("button")
		.forEach((b) => {
			b.onclick = () => {
				windowS = +b.dataset.w;
				writeUrl();
				renderWindows();
				loadHistory();
			};
		});
}

// ----------------------------------------------------------------- prune

let lastEstimate = null;

$("prune-estimate").onclick = async () => {
	const d = $("prune-date").value;
	const out = $("prune-est-text");
	$("prune-go").hidden = true;
	if (!d) {
		out.textContent = "pick a date first";
		return;
	}
	try {
		const before = new Date(d + "T00:00:00").getTime() / 1000;
		const e = await jpost("/api/prune/estimate", { before });
		lastEstimate = e;
		out.textContent =
			`≈ ${int(e.ticks)} ticks + ${int(e.turns)} turns before ${d}` +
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
	const msg = `Delete ${int(lastEstimate.ticks)} ticks and ${int(lastEstimate.turns)} turns` + ` started before ${d}, then VACUUM? This cannot be undone.`;
	if (!confirm(msg)) return;
	try {
		const r = await jpost("/api/prune", { before: lastEstimate.before });
		$("prune-est-text").textContent =
			`pruned ${int(r.deleted_ticks)} ticks + ${int(r.deleted_turns)} turns;` + ` ${mib(r.bytes_before)} → ${mib(r.bytes_after)} MiB`;
		lastEstimate = null;
		$("prune-go").hidden = true;
		loadDb();
		loadHistory();
		loadTurns();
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
		snap = await jget("/api/snapshot");
		if (snap.alerts?.thresholds) THRESH = snap.alerts.thresholds;
		renderDb(snap.db || {});
	} catch (e) {
		snap = null;
	}
	render();
}
async function loadHistory() {
	try {
		const h = await jget("/api/history?window=" + windowS);
		points = h.points || [];
		render();
	} catch (e) {
		/* keep last charts */
	}
}
async function loadTurns() {
	try {
		const t = await jget("/api/turns?limit=150");
		turnsData = t.turns || [];
		render();
	} catch (e) {
		/* keep last table */
	}
}
async function loadDb() {
	try {
		renderDb(await jget("/api/db"));
	} catch (e) {
		/* ignore */
	}
}

// ------------------------------------------------------------------ boot

readUrl();
renderWindows();
wireTurnDialog();
wireVisToggles();
wireKioskKeys();
loadSnapshot().then(() => requestAnimationFrame(scrollToSection));
loadHistory();
loadTurns();
setInterval(loadSnapshot, 1500);
setInterval(loadHistory, 10000);
setInterval(loadTurns, 5000);
setInterval(loadDb, 15000);

// Back/forward: the entry's URL is the view — re-read it and re-render.
window.addEventListener("popstate", () => {
	readUrl();
	renderWindows();
	render();
	loadHistory();
	requestAnimationFrame(scrollToSection);
});

let resizeRaf = 0;
window.addEventListener("resize", () => {
	cancelAnimationFrame(resizeRaf);
	resizeRaf = requestAnimationFrame(renderRows);
});
