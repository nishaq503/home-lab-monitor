// Hub management surface (#106, spec #57 Family 6 §Management UI) —
// Variant A console table: sidebar Node list, dense grouped table per
// Node (engine rows expand into model rows), modals for config /
// history / download / params, recent-management-events panel from the
// audit feed. A NEW surface — not bound by ADR-0001. Confirmations gate
// kill/restart and box-cleanup-delete only; Hub UI dialog, no chat
// mirror (ADR-0008: management is Hub-UI-only).
//
// Conventions follow fleet.js (#99): tab indent, `esc()` on every
// interpolated value, `jget`/`jpost` over fetch, delegated clicks, URL
// state, interval refresh keeping the last good data on screen.

"use strict";

const $ = (id) => document.getElementById(id);

const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[c]);

// ---------------------------------------------------------------- state

let fleet = null; // /api/fleet: the Node list for the sidebar
let events = null; // /api/manage/events: {events, box_node}
let drill = null; // /api/manage?node=: the selected Node's drill-down
let drillError = null; // honest refusal when the Node has no target
let stale = false;
const view = { node: null };
// Engine rows the user expanded — kept across re-renders so the 10 s
// refresh never collapses what is open.
const openEngines = new Set();
// The config modal's edit session: which file, and the hash it was read
// at (the drift check compares against it).
let cfgSession = { node: null, engine: null, hash: null, path: null };
// The params modal's jump target.
let paramsTarget = { node: null, engine: null, model: null };
// The confirm dialog's pending action — set only by gated verbs.
let confirmAction = null;

// ------------------------------------------------------------ formatting

function fmtSize(bytes) {
	if (bytes == null) return "–";
	if (bytes >= 1e9) return (bytes / 1e9).toFixed(1) + " GB";
	if (bytes >= 1e6) return (bytes / 1e6).toFixed(0) + " MB";
	return bytes + " B";
}

function fmtAgo(ts) {
	if (ts == null) return "–";
	const s = Date.now() / 1000 - ts;
	if (s < 90) return "just now";
	if (s < 5400) return Math.round(s / 60) + " min ago";
	if (s < 172800) return Math.round(s / 3600) + " h ago";
	return Math.round(s / 86400) + " d ago";
}

function fmtTs(ts) {
	if (ts == null) return "–";
	return new Date(ts * 1000).toLocaleString();
}

function chip(state, title) {
	const cls = state === "running" || state === "loaded" ? "up" : state === "stopped" ? "down" : "";
	return `<span class="chip ${cls}"${title ? ` title="${esc(title)}"` : ""}>${esc(state || "unknown")}</span>`;
}

// ------------------------------------------------------------- transport

async function jget(u) {
	const r = await fetch(u);
	const body = await r.json().catch(() => null);
	if (!r.ok) throw new Error((body && body.error) || "HTTP " + r.status);
	return body;
}

async function jpost(u, payload) {
	const r = await fetch(u, {
		method: "POST",
		headers: { "content-type": "application/json" },
		body: JSON.stringify(payload),
	});
	const body = await r.json().catch(() => null);
	if (!r.ok) throw new Error((body && body.error) || "HTTP " + r.status);
	return body;
}

let toastTimer = null;
function toast(msg, isErr) {
	const el = $("toast");
	el.textContent = msg;
	el.classList.toggle("err", !!isErr);
	el.classList.remove("hidden");
	clearTimeout(toastTimer);
	toastTimer = setTimeout(() => el.classList.add("hidden"), 5000);
}

// ---------------------------------------------------------------- loading

async function loadFleet() {
	try {
		fleet = await jget("/api/fleet");
		stale = false;
	} catch {
		stale = true; // keep the last sidebar on screen
	}
	if (!view.node) {
		view.node = firstNode();
		// The auto-selected Node still needs its drill-down: the boot
		// loadDrill saw no selection and bailed.
		if (view.node) await loadDrill();
		else render();
		return;
	}
	render();
}

async function loadEvents() {
	try {
		events = await jget("/api/manage/events");
	} catch {
		/* keep the last feed */
	}
	render();
}

async function loadDrill() {
	if (!view.node) {
		drill = null;
		render();
		return;
	}
	try {
		drill = await jget(`/api/manage?node=${encodeURIComponent(view.node)}`);
		drillError = null;
	} catch (e) {
		drill = null;
		drillError = e.message;
	}
	render();
}

// Sidebar membership: the fleet's Nodes plus the designated box when it
// does not push ticks of its own (the box's Node name rides the events
// feed). The box is where cleanup-delete lives.
function sidebarNodes() {
	const nodes = fleet ? fleet.nodes.map((n) => ({ node: n.node, online: n.online, box: false })) : [];
	const box = events && events.box_node;
	if (box && !nodes.some((n) => n.node === box)) nodes.push({ node: box, online: null, box: true });
	return nodes;
}

function firstNode() {
	const nodes = sidebarNodes();
	return nodes.length ? nodes[0].node : null;
}

function isBox() {
	return !!(events && events.box_node && view.node === events.box_node);
}

// ------------------------------------------------------------- rendering

function render() {
	renderSidebar();
	renderNodeView();
}

function renderSidebar() {
	const nodes = sidebarNodes();
	$("node-nav").innerHTML = nodes
		.map(
			(n) =>
				`<button data-act="node" data-node="${esc(n.node)}" class="${n.node === view.node ? "active" : ""}">` +
				`<span class="dot ${n.online === false ? "mut" : "up"}"></span> ${esc(n.node)}` +
				`<span class="role">${n.box ? "box" : n.online ? "online" : "offline"}</span></button>`,
		)
		.join("");
	const engines = fleet ? fleet.nodes.reduce((acc, n) => acc + (n.engines ? n.engines.length : 0), 0) : 0;
	$("side-foot").textContent = fleet
		? `${nodes.length} node${nodes.length === 1 ? "" : "s"} · ${engines} engines` + (stale ? " · connection lost" : "")
		: "connecting…";
}

function renderNodeView() {
	const title = $("node-title");
	const dl = $("btn-download");
	if (!view.node) {
		title.textContent = "—";
		dl.classList.add("hidden");
		$("node-view").innerHTML = fleet
			? `<p class="mg-empty">No Nodes have reported yet.<br />Pair a Node: mint a per-Node ingest token (the Hub's settings), paste it into the Node's <code>hub_token</code> config.</p>`
			: `<p class="mg-empty">connecting…</p>`;
		return;
	}
	title.textContent = view.node;
	dl.classList.toggle("hidden", isBox());
	$("node-view").innerHTML = isBox() ? boxView() : nodeView();
}

function boxView() {
	return (
		`<div class="mg-banner"><span class="b-title">Storage box</span>` +
		`<span class="b-sub">holds archived Models + Hub snapshots. Cleanup-delete runs on the box only, ` +
		`with a confirmation; the box-full prompt (archived Models LRU-first + snapshots beyond keep-last-N) ` +
		`lands with the box cleanup flow.</span></div>` +
		eventsPanel()
	);
}

function nodeView() {
	if (drillError) {
		return (
			`<p class="mg-empty">No management answer for this Node — the Hub has no SSH target for it ` +
			`yet (hub-assisted provisioning, #31, has not landed).<br /><span class="muted">${esc(drillError)}</span></p>` +
			eventsPanel()
		);
	}
	if (!drill) return `<p class="mg-empty">loading…</p>` + eventsPanel();
	const engines = drill.engines || [];
	const rows = engines.length ? engines.map((e) => engineRow(e)).join("") : `<div class="mg-banner"><span class="b-sub">no engines on this Node</span></div>`;
	const dirHint = drill.models_dir
		? `<div class="hint">models directory: <span class="mono">${esc(drill.models_dir)}</span> — shared by every dynamic Engine</div>`
		: "";
	const cfgErr = drill.config_error
		? `<div class="mg-banner"><span class="b-title" style="color:var(--warn)">config</span><span class="b-sub">${esc(drill.config_error)}</span></div>`
		: "";
	return cfgErr + rows + dirHint + eventsPanel();
}

function engineRow(e) {
	const open = openEngines.has(e.id) ? " open" : "";
	const staticHint = e.mode === "restart-static" ? `<span class="hint">model swap = restart sequence</span>` : "";
	const state = e.reachable === false ? "stopped" : e.state;
	const stateTitle = e.error || e.status || null;
	return (
		`<details class="mg-row"${open} data-engine="${esc(e.id)}">` +
		`<summary><span class="ename">${esc(e.id)}</span> ${chip(state, stateTitle)}` +
		`<span class="emeta">${esc(e.mode || "dynamic")} · ${e.port ? ":" + esc(e.port) : esc(e.url || "")} · up ${e.uptime_s != null ? Math.round(e.uptime_s) + " s" : "–"}</span>` +
		`<span class="spacer"></span></summary>` +
		`<div class="rowbody">` +
		`<div class="engbar">` +
		`<button data-act="config" data-engine="${esc(e.id)}">config…</button>` +
		`<button data-act="history" data-engine="${esc(e.id)}">history…</button>` +
		staticHint +
		`<span class="spacer"></span>` +
		`<button data-act="restart" data-engine="${esc(e.id)}" data-confirm="restart">restart</button>` +
		`<button class="danger" data-act="kill" data-engine="${esc(e.id)}" data-confirm="kill">kill</button>` +
		`</div>` +
		modelsTable(e) +
		`</div></details>`
	);
}

function modelsTable(e) {
	const models = drill.models || [];
	const rows = models.length ? models.map((m) => modelRow(e, m)).join("") : `<tr><td colspan="5" class="muted">no models in the directory</td></tr>`;
	return (
		`<table class="mg-models"><thead><tr><th>Model</th><th>size</th><th>state</th><th>last used</th><th></th></tr></thead>` + `<tbody>${rows}</tbody></table>`
	);
}

function modelRow(e, m) {
	// Row actions: load/unload ride the row's Engine; archive and
	// pull-back are Node-scoped. The params button rides EVERY model
	// row (spec #57 Family 6). kill/restart are Engine-level (engbar);
	// box-cleanup-delete lives on the box node only.
	const state = m.state;
	let main;
	if (state === "loaded") main = `<button data-act="unload" data-engine="${esc(e.id)}" data-model="${esc(m.name)}">unload</button>`;
	else if (state === "archived")
		main = `<button data-act="pull-back" data-model="${esc(m.name)}" title="pull back from the box, then load">pull-back + load</button>`;
	else main = `<button data-act="load" data-engine="${esc(e.id)}" data-model="${esc(m.name)}">load</button>`;
	const arch =
		state === "loaded" || state === "stopped"
			? `<button class="ghost" data-act="archive" data-model="${esc(m.name)}" title="archive to the box (sha256 verified)">archive</button>`
			: "";
	const params = `<button class="ghost" data-act="params" data-engine="${esc(e.id)}" data-model="${esc(m.name)}" title="per-model params — applies on load">params…</button>`;
	return (
		`<tr data-model="${esc(m.name)}">` +
		`<td>${esc(m.name)}</td>` +
		`<td class="mono">${fmtSize(m.size_bytes)}</td>` +
		`<td>${chip(state)}</td>` +
		`<td class="muted">${fmtAgo(m.last_used)}</td>` +
		`<td><div class="rowbtns">${main}${arch}${params}</div></td>` +
		`</tr>`
	);
}

function eventsPanel() {
	const evs = events ? events.events : [];
	const rows = evs.length
		? evs
				.map(
					(ev) =>
						`<div class="ev-row"><b>${esc(ev.verb || "?")}</b> · ${esc(ev.node || "")}` +
						`${ev.target ? " · " + esc(ev.target) : ""}` +
						`<span class="meta">${esc(fmtTs(ev.ts))} · ${esc(ev.surface || "")}</span>` +
						`<span class="${ev.result === "ok" ? "res-ok" : "res-bad"}">${esc(ev.result || "")}</span></div>`,
				)
				.join("")
		: `<div class="ev-row muted">no management events yet</div>`;
	return (
		`<details class="mg-events"${events ? " open" : ""}><summary>recent management events <span class="muted">(${evs.length})</span></summary>` +
		`<div class="ev-list">${rows}</div></details>`
	);
}

// --------------------------------------------------------------- actions

async function doAction(verb, args) {
	try {
		const result = await jpost("/api/manage/action", { node: view.node, verb, ...args });
		toast(`${verb} → ${view.node}: ${summarize(result)}`);
	} catch (e) {
		toast(`${verb} refused: ${e.message}`, true);
	}
	await Promise.all([loadDrill(), loadEvents()]);
}

function summarize(result) {
	if (result == null) return "done";
	if (typeof result === "string") return result;
	const keys = Object.keys(result);
	return keys.length ? keys.map((k) => `${k}=${JSON.stringify(result[k])}`).join(" ") : "done";
}

// The one confirmation gate: kill / restart / box-cleanup-delete only
// (spec #57 §Plane & security). Hub UI dialog — no chat mirror.
function confirmGate(kind, title, body, okLabel, run) {
	confirmAction = run;
	$("confirm-title").textContent = title;
	$("confirm-body").textContent = body;
	$("confirm-ok").textContent = okLabel;
	$("dlg-confirm").showModal();
}

// ------------------------------------------------------------- config modal

async function openCfg(node, engine) {
	cfgSession = { node, engine, hash: null, path: null };
	$("cfg-title").textContent = `config — ${engine} @ ${node}`;
	$("cfg-path").textContent = "";
	$("cfg-note").textContent = "";
	$("cfg-note").className = "hint";
	$("cfg-content").value = "";
	$("dlg-cfg").showModal();
	try {
		const read = await jget(`/api/manage/config?node=${encodeURIComponent(node)}&engine=${encodeURIComponent(engine)}`);
		cfgSession.hash = read.hash;
		cfgSession.path = read.path;
		$("cfg-path").textContent = read.path;
		$("cfg-content").value = read.content;
		$("cfg-note").textContent = `drift hash ${read.hash.slice(0, 12)}… — apply is refused when the file moved since this read`;
	} catch (e) {
		$("cfg-note").textContent = e.message;
		$("cfg-note").className = "hint err";
	}
}

async function applyCfg() {
	const content = $("cfg-content").value;
	try {
		const result = await jpost("/api/manage/config", {
			node: cfgSession.node,
			engine: cfgSession.engine,
			content,
			expected_hash: cfgSession.hash,
		});
		toast(`config applied — ${result.commit ? "commit " + String(result.commit).slice(0, 8) : "written"}; applies on restart`);
		$("dlg-cfg").close("cancel");
		await Promise.all([loadDrill(), loadEvents()]);
	} catch (e) {
		$("cfg-note").textContent = e.message;
		$("cfg-note").className = "hint err";
	}
}

// ----------------------------------------------------------- history modal

async function openHist(node, engine) {
	$("hist-title").textContent = `config history — ${engine ? engine + " @ " : ""}${node}`;
	$("hist-note").textContent = "";
	$("hist-note").className = "hint";
	$("hist-list").innerHTML = `<p class="mg-empty">loading…</p>`;
	$("dlg-hist").showModal();
	try {
		const q = engine ? `&engine=${encodeURIComponent(engine)}` : "";
		const data = await jget(`/api/manage/config/history?node=${encodeURIComponent(node)}${q}`);
		const commits = data.commits || [];
		$("hist-list").innerHTML = commits.length
			? commits
					.map(
						(c) =>
							`<div class="hist-item"><span class="msg">${esc(c.message || "")}</span>` +
							`<span class="meta">${esc(c.engine)} · ${esc(c.date || "")} · <span class="mono">${esc(String(c.sha).slice(0, 8))}</span></span>` +
							`<button data-act="rollback" data-node="${esc(c.node)}" data-sha="${esc(c.sha)}">rollback</button></div>`,
					)
					.join("")
			: `<p class="mg-empty">no commits yet — every config change is one commit.</p>`;
	} catch (e) {
		$("hist-note").textContent = e.message;
		$("hist-note").className = "hint err";
	}
}

// The history modal's rollback buttons ride their own listener: the
// modal is a sibling of #node-view, outside its delegation.
$("dlg-hist").addEventListener("click", (e) => {
	const btn = e.target.closest("button[data-act='rollback']");
	if (btn) rollback(btn.dataset.node, btn.dataset.sha);
});

async function rollback(node, sha) {
	try {
		const report = await jpost("/api/manage/config/rollback", { node, commit_sha: sha });
		toast(`rolled back to ${String(sha).slice(0, 8)} — ` + (report.restarted ? "engine restarted" : report.restart_note || "write landed; restart pending"));
		$("dlg-hist").close("cancel");
		await loadEvents();
	} catch (e) {
		$("hist-note").textContent = e.message;
		$("hist-note").className = "hint err";
	}
}

// ------------------------------------------------------------ download modal

function openDl(node) {
	$("dl-title").textContent = `download model — ${node}`;
	$("dl-error").textContent = "";
	$("dl-model").value = "";
	$("dl-size").value = "";
	const engines = (drill && drill.engines) || [];
	const sel = $("dl-engine");
	sel.innerHTML = engines.map((e) => `<option value="${esc(e.id)}">${esc(e.id)}</option>`).join("");
	syncDlEngineField();
	$("dlg-dl").showModal();
}

function syncDlEngineField() {
	$("dl-engine-field").classList.toggle("hidden", $("dl-source").value !== "llamacpp");
}

async function startDownload() {
	const source = $("dl-source").value;
	const model = $("dl-model").value.trim();
	const gb = parseFloat($("dl-size").value);
	const payload = { node: view.node, source, model };
	if (source === "llamacpp") payload.engine = $("dl-engine").value;
	if (Number.isFinite(gb) && gb > 0) payload.size_bytes = Math.round(gb * 1e9);
	try {
		const result = await jpost("/api/manage/download", payload);
		toast(`download launched — ${summarize(result)}`);
		$("dlg-dl").close("cancel");
		await loadEvents();
	} catch (e) {
		$("dl-error").textContent = e.message;
	}
}

// -------------------------------------------------------------- params modal

function openParams(node, engine, model) {
	paramsTarget = { node, engine, model };
	$("params-title").textContent = `model params — ${model}`;
	$("params-note").textContent =
		"Per-model params live in the engine's config file layer and apply on load. " + "This wave reads them through the engine config — edit there.";
	$("params-content").value = "—";
	$("dlg-params").showModal();
}

// ------------------------------------------------------------------- wiring

$("node-nav").addEventListener("click", (e) => {
	const btn = e.target.closest("button[data-node]");
	if (!btn) return;
	view.node = btn.dataset.node;
	drill = null;
	drillError = null;
	const url = new URL(location.href);
	url.searchParams.set("node", view.node);
	history.replaceState(null, "", url);
	render();
	loadDrill();
});

$("node-view").addEventListener(
	"toggle",
	(e) => {
		const row = e.target.closest("details.mg-row");
		if (!row) return;
		if (row.open) openEngines.add(row.dataset.engine);
		else openEngines.delete(row.dataset.engine);
	},
	true,
);

$("node-view").addEventListener("click", (e) => {
	const btn = e.target.closest("button[data-act]");
	if (!btn) return;
	const act = btn.dataset.act;
	const engine = btn.dataset.engine;
	const model = btn.dataset.model;
	switch (act) {
		case "config":
			openCfg(view.node, engine);
			break;
		case "history":
			openHist(view.node, engine);
			break;
		case "restart":
			confirmGate(
				"restart",
				`Restart ${engine} on ${view.node}?`,
				"In-flight requests are dropped. Config changes apply on restart. Audited as a management event.",
				"Restart",
				() => doAction("restart", { engine }),
			);
			break;
		case "kill":
			confirmGate(
				"kill",
				`Kill ${engine} on ${view.node}?`,
				"The engine process dies; loaded Models drop to stopped. Audited as a management event.",
				"Kill",
				() => doAction("kill", { engine }),
			);
			break;
		case "load":
			doAction("load", { engine, model });
			break;
		case "unload":
			doAction("unload", { engine, model });
			break;
		case "archive":
			doAction("archive", { models: [model] });
			break;
		case "pull-back":
			doAction("pull-back", { model });
			break;
		case "params":
			openParams(view.node, engine, model);
			break;
	}
});

$("btn-download").addEventListener("click", () => openDl(view.node));
$("dl-source").addEventListener("change", syncDlEngineField);
$("dl-start").addEventListener("click", startDownload);
$("cfg-apply").addEventListener("click", applyCfg);
$("cfg-history").addEventListener("click", () => {
	$("dlg-cfg").close("cancel");
	openHist(cfgSession.node, cfgSession.engine);
});
$("params-config").addEventListener("click", () => {
	$("dlg-params").close("cancel");
	openCfg(paramsTarget.node, paramsTarget.engine);
});

// The confirm dialog resolves through its form values: "ok" runs the
// pending gated action, anything else drops it.
$("dlg-confirm").addEventListener("close", () => {
	const run = confirmAction;
	confirmAction = null;
	if ($("dlg-confirm").returnValue === "ok" && run) run();
});

// ------------------------------------------------------------------- boot

const urlNode = new URLSearchParams(location.search).get("node");
if (urlNode) view.node = urlNode;
render();
loadFleet();
loadEvents();
loadDrill();
setInterval(loadFleet, 5000);
setInterval(loadDrill, 10000);
setInterval(loadEvents, 15000);

window.addEventListener("popstate", () => {
	view.node = new URLSearchParams(location.search).get("node") || firstNode();
	drill = null;
	drillError = null;
	render();
	loadDrill();
});
