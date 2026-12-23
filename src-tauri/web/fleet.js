"use strict";
/* Hub fleet surface (#99, spec #57 §Hub): Beszel-style systems table —
 * one row per Node, status dot, sortable columns — plus a per-Node
 * drill-down rendered from the Hub's consolidated store. A NEW surface,
 * not bound by ADR-0001's dashboard freeze; Node dashboards stay
 * frozen/local. No dependencies; tokens and table/tile primitives come
 * from style.css.
 *
 * Reporting tiers (ADR-0005): baseline health (GPU/RAM/VRAM, temps,
 * power) for every Node — the gauges ride the Tick's columns, NULL
 * where a Node's Engines do not expose them. LLM-serving stats only
 * where Engine ticks exist (the drill-down is per Node+Engine, so a
 * Node without an Engine never reaches them). The agent panel (#108)
 * walks Node → repo → orchestrator → subagent from the ingested
 * `surface=agent` rows — metadata only; stale while the Node is not
 * reporting (events spool on the Node and replay on reconnect).
 *
 * CPU and disk columns: the tick schema carries no Node-side hardware
 * collector yet (spec #57 "Not Engine asks" — DCGM/nvidia-smi is
 * Node-side), so both read "–" until such a collector lands. */

const $ = (id) => document.getElementById(id);

// ------------------------------------------------------------- formatting
// Same conventions as the frozen dashboard (app.js).

const nf = (v, d = 1) => (v == null || isNaN(v) ? "–" : Number(v).toFixed(d));
const gib = (b) => (b == null ? "–" : (b / 2 ** 30).toFixed(2));
const pct = (v, d = 1) => (v == null || isNaN(v) ? "–" : Number(v).toFixed(d) + "%");
const int = (v) => (v == null || isNaN(v) ? "–" : Number(v).toLocaleString());
const esc = (s) => String(s).replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;");

function dur(s) {
	if (s == null || isNaN(s)) return "–";
	s = Math.round(s);
	if (s < 60) return s + "s";
	if (s < 3600) return Math.floor(s / 60) + "m " + (s % 60) + "s";
	return Math.floor(s / 3600) + "h " + Math.floor((s % 3600) / 60) + "m";
}

const ago = (ts, now) => {
	if (ts == null) return "–";
	const d = Math.max(0, now - ts);
	if (d < 60) return Math.round(d) + "s ago";
	if (d < 3600) return Math.floor(d / 60) + "m ago";
	return Math.floor(d / 3600) + "h " + Math.floor((d % 3600) / 60) + "m ago";
};

// ------------------------------------------------------------------ state

let fleet = null; // /api/fleet payload
let hist = null; // /api/history payload of the drilled-into Node
let agents = null; // /api/agents payload of the drilled-into Node (#108)
let stale = false; // last fetch failed; last data still on screen
let sort = { key: "node", dir: 1 };
const view = { node: null, engine: null, w: 3600 };

const WINDOWS = [
	[300, "5m"],
	[3600, "1h"],
	[21600, "6h"],
	[86400, "24h"],
];

// Hardware gauges describe the Node, not one Engine: the first Engine
// (sorted) reporting a gauge provides it. NULL stays NULL — never fabricated.
function baseline(n) {
	const first = (field) => {
		for (const e of n.engines) {
			const t = n.ticks[e];
			if (t && t[field] != null) return t[field];
		}
		return null;
	};
	return {
		gpu_util: first("gpu_util"),
		gpu_temp: first("gpu_temp"),
		gpu_power: first("gpu_power"),
		gpu_used: first("gpu_used"),
		gpu_total: first("gpu_total"),
		ram_used: first("ram_used"),
		ram_total: first("ram_total"),
	};
}

const dashCell = (why) => `<td title="${esc(why)}">–</td>`;

function engineChips(engines, selected) {
	return engines
		.map(
			(e) =>
				`<button class="echip on${selected === e ? " sel" : ""}" data-engine="${esc(e)}"${selected === e ? ' aria-pressed="true"' : ""}>${esc(e)}</button>`,
		)
		.join(" ");
}

// Column contract: `sort` returns null for no-data (nulls invert with
// the sort direction). CPU/disk have no Node-side collector yet — see
// the header note.
const COLS = [
	{
		key: "node",
		label: "Node",
		cls: "l",
		sort: (n) => n.node,
		cell: (n, now) =>
			`<td class="l"><span class="fleet-nodecell">` +
			`<span class="dot${n.online ? " up" : ""}" title="${n.online ? "online" : "offline"}"></span>` +
			`<span class="sr-only">${n.online ? "online" : "offline"}</span>` +
			`<button class="fleet-nodebtn" data-open="${esc(n.node)}">${esc(n.node)}</button>` +
			(n.hub ? `<span class="fleet-hubchip" title="this instance is the Hub">hub</span>` : "") +
			`</span></td>`,
	},
	{
		key: "engines",
		label: "Engines",
		cls: "l",
		sort: (n) => n.engines.join(","),
		cell: (n) =>
			`<td class="l">${
				n.engines.length ? n.engines.map((e) => `<span class="echip">${esc(e)}</span>`).join(" ") : `<span title="no Engine reports on this Node">–</span>`
			}</td>`,
	},
	{
		key: "cpu",
		label: "CPU",
		sort: () => null,
		cell: () => dashCell("no Node-side CPU collector yet (spec #57)"),
	},
	{
		key: "mem",
		label: "Mem",
		sort: (n) => baseline(n).ram_used,
		cell: (n) => {
			const b = baseline(n);
			return `<td title="system RAM">${b.ram_used != null ? `${gib(b.ram_used)} / ${gib(b.ram_total)} GiB` : "–"}</td>`;
		},
	},
	{
		key: "disk",
		label: "Disk",
		sort: () => null,
		cell: () => dashCell("no Node-side disk collector yet (spec #57)"),
	},
	{
		key: "gpu",
		label: "GPU",
		sort: (n) => baseline(n).gpu_util,
		cell: (n) => {
			const u = baseline(n).gpu_util;
			return `<td title="GPU utilization">${u != null ? pct(u * 100, 0) : "–"}</td>`;
		},
	},
	{
		key: "vram",
		label: "VRAM",
		sort: (n) => baseline(n).gpu_used,
		cell: (n) => {
			const b = baseline(n);
			return `<td title="GPU memory">${b.gpu_used != null ? `${gib(b.gpu_used)} / ${gib(b.gpu_total)} GiB` : "–"}</td>`;
		},
	},
	{
		key: "temp",
		label: "Temp",
		sort: (n) => baseline(n).gpu_temp,
		cell: (n) => {
			const t = baseline(n).gpu_temp;
			return `<td title="GPU temperature">${t != null ? Math.round(t) + " °C" : "–"}</td>`;
		},
	},
	{
		key: "power",
		label: "Power",
		sort: (n) => baseline(n).gpu_power,
		cell: (n) => {
			const p = baseline(n).gpu_power;
			return `<td title="GPU power">${p != null ? nf(p, 0) + " W" : "–"}</td>`;
		},
	},
	{
		key: "seen",
		label: "Seen",
		sort: (n) => n.last_ts,
		cell: (n, now) => `<td title="newest tick">${ago(n.last_ts, now)}</td>`,
	},
];

// ------------------------------------------------------------- URL state

function readUrl() {
	const p = new URLSearchParams(location.search);
	view.node = p.get("node");
	view.engine = p.get("engine");
	const w = parseInt(p.get("w") || "", 10);
	view.w = Number.isFinite(w) && w > 0 ? w : 3600;
}

function writeUrl() {
	const p = new URLSearchParams();
	if (view.node) p.set("node", view.node);
	if (view.engine) p.set("engine", view.engine);
	if (view.w !== 3600) p.set("w", String(view.w));
	const q = p.toString();
	history.replaceState(null, "", location.pathname + (q ? "?" + q : ""));
}

// The drilled-into Node, with `view.engine` settled to one of its
// Engines; null when the Node left the fleet (membership follows
// presence — an away Hub's row disappears).
function currentNode() {
	if (!fleet || !view.node) return null;
	const n = fleet.nodes.find((x) => x.node === view.node);
	if (!n) {
		view.node = null;
		view.engine = null;
		return null;
	}
	if (!n.engines.includes(view.engine)) view.engine = n.engines[0] || null;
	return n;
}

// --------------------------------------------------------------- loading

async function jget(u) {
	const r = await fetch(u);
	if (!r.ok) throw new Error("HTTP " + r.status);
	return r.json();
}

async function loadFleet() {
	try {
		fleet = await jget("/api/fleet");
		stale = false;
	} catch {
		stale = true; // keep the last table on screen
	}
	render();
}

async function loadHistory() {
	const n = currentNode();
	if (!n || !view.engine) {
		hist = null;
		return;
	}
	try {
		hist = await jget(`/api/history?node=${view.node}&engine=${view.engine}&window=${view.w}`);
	} catch {
		/* keep last charts */
	}
	render();
}

async function loadAgents() {
	const n = currentNode();
	if (!n) {
		agents = null;
		return;
	}
	try {
		agents = await jget(`/api/agents?node=${view.node}`);
	} catch {
		/* keep last panel */
	}
	render();
}

// --------------------------------------------------------------- rendering

function render() {
	const now = fleet ? fleet.now : Date.now() / 1000;
	const online = fleet ? fleet.nodes.filter((n) => n.online).length : 0;
	$("fleet-sub").innerHTML = fleet
		? `${fleet.nodes.length} node${fleet.nodes.length === 1 ? "" : "s"} · ${online} online` +
			(stale ? ` · <span class="stale">connection lost — showing last data</span>` : "")
		: "connecting…";
	const n = currentNode();
	$("fleet-main").innerHTML = n ? drillHtml(n, now) : tableHtml(now);
}

function tableHtml(now) {
	if (!fleet) return `<p class="fleet-empty">connecting…</p>`;
	if (!fleet.nodes.length) {
		return (
			`<p class="fleet-empty">No Nodes have reported yet.<br />` +
			`Pair a Node: mint a per-Node ingest token (the Hub's settings), paste it into the ` +
			`Node's <code>hub_token</code> config — the Node then pushes its ticks to this Hub.</p>`
		);
	}
	const head = COLS.map((c) => {
		const active = sort.key === c.key;
		const arrow = active ? (sort.dir === 1 ? " ↑" : " ↓") : "";
		return (
			`<th class="${c.cls || ""}" aria-sort="${active ? (sort.dir === 1 ? "ascending" : "descending") : "none"}">` +
			`<button data-sort="${c.key}">${esc(c.label)}<span class="arrow">${arrow}</span></button></th>`
		);
	}).join("");
	const rows = sortedNodes()
		.map((n) => `<tr data-open="${esc(n.node)}">` + COLS.map((c) => c.cell(n, now)).join("") + `</tr>`)
		.join("");
	return `<div class="fleet-tablewrap"><table class="fleet-table"><thead><tr>${head}</tr></thead>` + `<tbody>${rows}</tbody></table></div>`;
}

function sortedNodes() {
	const col = COLS.find((c) => c.key === sort.key) || COLS[0];
	return [...fleet.nodes].sort((a, b) => {
		const va = col.sort(a);
		const vb = col.sort(b);
		if (va == null && vb == null) return 0;
		// Nulls invert with the direction (sheets convention): last when
		// ascending, first when descending — toggling always reorders.
		if (va == null) return sort.dir === 1 ? 1 : -1;
		if (vb == null) return sort.dir === 1 ? -1 : 1;
		const cmp = typeof va === "string" ? va.localeCompare(vb) : va - vb;
		return cmp * sort.dir;
	});
}

function drillHtml(n, now) {
	const t = view.engine ? n.ticks[view.engine] : null;
	const b = baseline(n);
	const tiles = [
		["GPU util", b.gpu_util != null ? pct(b.gpu_util * 100, 0) : "–"],
		["GPU temp", b.gpu_temp != null ? Math.round(b.gpu_temp) + " °C" : "–"],
		["Power", b.gpu_power != null ? nf(b.gpu_power, 0) + " W" : "–"],
		["VRAM", b.gpu_used != null ? `${gib(b.gpu_used)} / ${gib(b.gpu_total)} GiB` : "–"],
		["RAM", b.ram_used != null ? `${gib(b.ram_used)} / ${gib(b.ram_total)} GiB` : "–"],
	];
	const pills = WINDOWS.map(([w, label]) => `<button class="wpill${view.w === w ? " active" : ""}" data-w="${w}">${label}</button>`).join("");
	return (
		`<button class="fleet-back">← fleet</button>` +
		`<div class="fleet-nodehead">` +
		`<span class="dot${n.online ? " up" : ""}" title="${n.online ? "online" : "offline"}"></span>` +
		`<span class="sr-only">${n.online ? "online" : "offline"}</span>` +
		`<h2>${esc(n.node)}</h2>` +
		(n.hub ? `<span class="fleet-hubchip" title="this instance is the Hub">hub</span>` : "") +
		`<span class="fleet-seen">seen ${ago(n.last_ts, now)}</span>` +
		`<span class="fleet-toolbar">${pills}</span>` +
		`</div>` +
		`<div class="fleet-toolbar" style="margin:0 0 10px"><span class="fleet-seen">engines:</span> ${engineChips(n.engines, view.engine)}</div>` +
		`<div class="tiles">${tiles
			.map(([label, value]) => `<div class="tile"><div class="tv">${value}</div><div class="tl">${esc(label)}</div></div>`)
			.join("")}</div>` +
		servingHtml(t) +
		agentPanelHtml(n, now) +
		`<div class="fleet-section">trend · ${esc(view.engine || "no Engine")} · ${view.w}s</div>` +
		`<div class="fleet-charts">${chartsHtml()}</div>`
	);
}

// LLM-serving stats: only fields the Engine's latest Tick actually
// reports (NULL stays hidden — external Engines expose a subset).
function servingHtml(t) {
	if (!t) return "";
	const rows = [
		["state", t.model_state],
		["uptime", t.uptime_s != null ? dur(t.uptime_s) : null],
		["decode tok/s", t.decode_tok_s != null ? nf(t.decode_tok_s, 1) : null],
		["prefill tok/s", t.prefill_tok_s != null ? nf(t.prefill_tok_s, 1) : null],
		["slot tok/s", t.slot_tok_s != null ? nf(t.slot_tok_s, 1) : null],
		["running / waiting", t.running != null || t.waiting != null ? `${int(t.running)} / ${int(t.waiting)}` : null],
		["KV", t.kv_used != null && t.kv_capacity ? `${int(t.kv_used)} / ${int(t.kv_capacity)} tok (${pct((t.kv_used / t.kv_capacity) * 100, 0)})` : null],
		["cache hit", t.cache_pct != null ? pct(t.cache_pct) : null],
		["TTFT p50", t.ttft_p50 != null ? nf(t.ttft_p50, 3) + " s" : null],
		["e2e p50", t.e2e_p50 != null ? nf(t.e2e_p50, 3) + " s" : null],
	].filter(([, v]) => v != null && v !== "");
	if (!rows.length) return "";
	return (
		`<div class="fleet-section">serving · ${esc(view.engine || "")}</div>` +
		`<dl class="fleet-serving">${rows.map(([k, v]) => `<div><dt>${esc(k)}</dt><dd>${esc(v)}</dd></div>`).join("")}</dl>`
	);
}

// Agent panel (#108, spec #57 Family 7 fleet data path): the
// drill-down walks Node → repo → orchestrator → subagent from the
// ingested `surface=agent` rows. Metadata only — rows never carry
// message or command text. While the Node is not reporting (Hub
// asleep or Node offline) the panel is stale: the events spool on
// the Node and replay on reconnect — chat control never depends on
// the Hub, and the panel catches up at wake.
function agentPanelHtml(n, now) {
	const rows = agents && agents.node === n.node ? agents.rows : null;
	let html = `<div class="fleet-section">agents</div>`;
	if (!n.online) {
		html +=
			`<div class="fleet-stale" role="status">stale — Node not reporting · ` +
			(rows && rows.length ? `latest agent event ${esc(ago(rows[0].ts, now))}` : "no agent events yet") +
			` · events spool on the Node and replay on reconnect</div>`;
	}
	if (rows == null) {
		return html + `<div class="agent-empty">connecting…</div>`;
	}
	if (!rows.length) {
		return html + `<div class="agent-empty">no agent events yet — a Node reports agent events once its Bridge runs an agent session</div>`;
	}
	// Bucket by repo: lifecycle and event rows name the repo as their
	// target; channel-scoped rows (#fleet rejects, digest commands)
	// ride the recent list, not the hierarchy.
	const repos = new Map();
	for (const r of rows) {
		const repo = repoOf(r.target);
		if (repo == null) continue;
		let e = repos.get(repo);
		if (!e) {
			e = { state: null, last: null, blocked: 0, blockedLast: null, subs: new Map() };
			repos.set(repo, e);
		}
		if (e.last == null) e.last = r.ts; // rows arrive newest first
		if (r.verb === "stale-blocked") {
			e.blocked += 1;
			if (e.blockedLast == null) e.blockedLast = r.ts;
		} else if (e.state == null) {
			// The newest lifecycle verb settles the orchestrator's state.
			if (r.verb === "spawn" || r.verb === "resume" || r.verb === "spin-up") e.state = "running";
			else if (r.verb === "spin-down") e.state = "spun down";
		}
		if (r.verb === "subagent") {
			const name = r.detail || "(unnamed)";
			if (!e.subs.has(name)) e.subs.set(name, r.ts);
		}
	}
	const tree = [...repos.entries()]
		.sort((a, b) => a[0].localeCompare(b[0]))
		.map(([repo, e]) => {
			const subs = [...e.subs.entries()].sort((a, b) => b[1] - a[1]);
			return (
				`<div class="agent-repo">` +
				`<div class="agent-row"><span class="agent-name">${esc(repo)}</span>` +
				`<span class="fleet-seen agent-last">last event ${esc(ago(e.last, now))}</span></div>` +
				`<div class="agent-row agent-orch"><span class="agent-name">orchestrator</span>` +
				(e.state ? `<span class="echip${e.state === "running" ? " agent-ok" : ""}">${esc(e.state)}</span>` : `<span class="echip">state unknown</span>`) +
				(e.blocked
					? `<span class="agent-stalechip" title="deferred questions dropped to the digest with a fleet mark (#104)">stale-blocked ×${e.blocked} · ${esc(ago(e.blockedLast, now))}</span>`
					: "") +
				`</div>` +
				subs
					.map(
						([name, ts]) =>
							`<div class="agent-row agent-sub"><span class="agent-name">${esc(name)}</span><span class="fleet-seen agent-last">${esc(ago(ts, now))}</span></div>`,
					)
					.join("") +
				`</div>`
			);
		})
		.join("");
	const recent = rows
		.slice(0, 20)
		.map(
			(r) =>
				`<div class="agent-event"><span class="ae-ts">${esc(ago(r.ts, now))}</span>` +
				`<span class="ae-verb">${esc(r.verb || "—")}</span>` +
				`<span class="ae-where">${esc([r.target, r.detail].filter(Boolean).join(" · ") || n.node)}</span>` +
				`<span class="ae-result${r.result === "rejected" ? " bad" : ""}">${esc(r.result)}</span></div>`,
		)
		.join("");
	return html + `<div class="agent-panel">${tree}</div>` + `<div class="fleet-section">recent agent events</div>` + `<div class="agent-events">${recent}</div>`;
}

// The repo a row's target names: lifecycle rows name the repo
// directly; rejects name the `#repo-<name>` channel; other channels
// (#fleet, #alerts, #logs) sit outside the hierarchy.
function repoOf(target) {
	if (target == null) return null;
	if (target.startsWith("#repo-")) return target.slice(6);
	if (target.startsWith("#")) return null;
	return target;
}

// --------------------------------------------------------------- charts

const CHARTS = [
	["GPU util", (p) => (p.gpu_util == null ? null : p.gpu_util * 100), (v) => pct(v, 0)],
	["GPU temp", (p) => p.gpu_temp, (v) => Math.round(v) + " °C"],
	["RAM used", (p) => p.ram_used, (v) => gib(v) + " GiB"],
	["VRAM used", (p) => p.gpu_used, (v) => gib(v) + " GiB"],
];

function chartsHtml() {
	const points = (hist && hist.points) || [];
	if (!points.length) return `<div class="fc-empty">no data in this window</div>`;
	return CHARTS.map(([title, pick, fmt]) =>
		chart(
			title,
			fmt,
			points.map((p) => [p.t, pick(p)]),
		),
	).join("");
}

function chart(title, fmt, pts) {
	const vals = pts.map((p) => p[1]).filter((v) => v != null);
	if (!vals.length) {
		return `<div class="fleet-chart"><div class="fc-title">${esc(title)}</div>` + `<div class="fc-empty">no data</div></div>`;
	}
	const W = 280;
	const H = 56;
	const t0 = pts[0][0];
	const t1 = pts[pts.length - 1][0];
	const vmin = Math.min(...vals);
	const vmax = Math.max(...vals);
	const span = vmax - vmin || 1;
	const X = (t) => (t1 === t0 ? W / 2 : ((t - t0) / (t1 - t0)) * (W - 4) + 2);
	const Y = (v) => H - 4 - ((v - vmin) / span) * (H - 8);
	// One polyline segment per run of non-null values: an outage's gap
	// stays a gap, never a fabricated straight line across it.
	let d = "";
	let run = [];
	for (const [t, v] of pts) {
		if (v == null) {
			if (run.length > 1) d += segment(run);
			run = [];
			continue;
		}
		run.push([X(t), Y(v)]);
	}
	if (run.length > 1) d += segment(run);
	const last = vals[vals.length - 1];
	return (
		`<div class="fleet-chart"><div class="fc-title"><span>${esc(title)}</span><b>${fmt(last)}</b></div>` +
		`<svg viewBox="0 0 ${W} ${H}" preserveAspectRatio="none" role="img" aria-label="${esc(title)} trend">` +
		`<path d="${d}" fill="none" stroke="var(--accent)" stroke-width="1.5"/></svg></div>`
	);
}

const segment = (run) => "M" + run.map(([x, y]) => `${x.toFixed(1)},${y.toFixed(1)}`).join("L");

// ---------------------------------------------------------------- wiring

$("fleet-main").addEventListener("click", (e) => {
	const sortBtn = e.target.closest("button[data-sort]");
	if (sortBtn) {
		const key = sortBtn.dataset.sort;
		sort = sort.key === key ? { key, dir: -sort.dir } : { key, dir: 1 };
		render();
		return;
	}
	if (e.target.closest(".fleet-back")) {
		view.node = null;
		view.engine = null;
		hist = null;
		agents = null;
		writeUrl();
		render();
		loadHistory();
		return;
	}
	const pill = e.target.closest(".wpill");
	if (pill) {
		view.w = Number(pill.dataset.w);
		hist = null;
		writeUrl();
		render();
		loadHistory();
		return;
	}
	// Only the drill-down's selectable chips carry `.on`; the table's
	// chips are informational spans.
	const chip = e.target.closest(".echip.on[data-engine]");
	if (chip) {
		view.engine = chip.dataset.engine;
		hist = null;
		writeUrl();
		render();
		loadHistory();
		return;
	}
	const row = e.target.closest("[data-open]");
	if (row) openNode(row.dataset.open);
});

function openNode(name) {
	view.node = name;
	view.engine = null; // currentNode() settles it to the Node's first Engine
	hist = null;
	agents = null;
	writeUrl();
	render();
	loadHistory();
	loadAgents();
}

// ------------------------------------------------------------------ boot

readUrl();
render();
loadFleet();
loadHistory();
loadAgents();
setInterval(loadFleet, 5000);
setInterval(loadHistory, 10000);
setInterval(loadAgents, 10000);

window.addEventListener("popstate", () => {
	readUrl();
	hist = null;
	agents = null;
	render();
	loadHistory();
	loadAgents();
});
