// home-lab-monitor shell UI glue (ticket #19): Tauri IPC invoke and a
// status-line setter shared by the wizard and settings pages.
"use strict";

const invoke = (cmd, args) => window.__TAURI__.core.invoke(cmd, args);

function setStatus(el, text, kind) {
	el.textContent = text;
	el.className = "hint" + (kind ? " " + kind : "");
}

// Engine list rows shared by the wizard and settings pages (ticket #67):
// the id vocabulary comes from the backend registry (engineIds) — the
// pages never hardcode engine ids.
function engineRow(engine, engineIds) {
	const row = document.createElement("div");
	row.className = "engine";

	const idRow = document.createElement("div");
	idRow.className = "row";
	const select = document.createElement("select");
	select.className = "engine-id";
	select.setAttribute("aria-label", "Engine");
	for (const id of engineIds) {
		const opt = document.createElement("option");
		opt.value = id;
		opt.textContent = id;
		select.append(opt);
	}
	select.value = engine.id;
	const remove = document.createElement("button");
	remove.type = "button";
	remove.className = "ghost";
	remove.textContent = "Remove";
	remove.addEventListener("click", () => row.remove());
	idRow.append(select, remove);

	const urlRow = document.createElement("div");
	urlRow.className = "row";
	const url = document.createElement("input");
	url.type = "text";
	url.className = "engine-url";
	url.spellcheck = false;
	url.placeholder = "http://host:port";
	url.value = engine.url;
	url.setAttribute("aria-label", "Engine URL");
	const test = document.createElement("button");
	test.type = "button";
	test.className = "engine-test";
	test.textContent = "Test";
	urlRow.append(url, test);

	row.append(idRow, urlRow);
	return row;
}

function renderEngines(listEl, engines, engineIds) {
	listEl.replaceChildren();
	for (const engine of engines) {
		listEl.append(engineRow(engine, engineIds));
	}
}

function collectEngines(listEl) {
	return [...listEl.querySelectorAll(".engine")].map((row) => ({
		id: row.querySelector(".engine-id").value,
		url: row.querySelector(".engine-url").value,
	}));
}

// "Add engine" wiring: a new row preselects the first unused registry id.
function wireAddEngine(buttonEl, listEl, engineIds) {
	buttonEl.addEventListener("click", () => {
		const used = [...listEl.querySelectorAll(".engine-id")].map((s) => s.value);
		const id = engineIds.find((candidate) => !used.includes(candidate)) ?? engineIds[0];
		listEl.append(engineRow({ id, url: "" }, engineIds));
	});
}

// Per-row "Test" wiring (ticket #19's connection test, per Engine):
// one shared status line for the whole list.
function wireEngineTests(listEl, statusEl) {
	listEl.addEventListener("click", async (ev) => {
		const btn = ev.target.closest(".engine-test");
		if (!btn) return;
		const row = btn.closest(".engine");
		setStatus(statusEl, "Testing…");
		try {
			await invoke("wizard_test", {
				engineId: row.querySelector(".engine-id").value,
				url: row.querySelector(".engine-url").value,
			});
			setStatus(statusEl, "Connected.", "ok");
		} catch (e) {
			setStatus(statusEl, String(e), "bad");
		}
	});
}
