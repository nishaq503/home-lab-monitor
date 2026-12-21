// home-lab-monitor shell UI glue (ticket #19): Tauri IPC invoke and a
// status-line setter shared by the wizard and settings pages.
"use strict";

const invoke = (cmd, args) => window.__TAURI__.core.invoke(cmd, args);

function setStatus(el, text, kind) {
	el.textContent = text;
	el.className = "hint" + (kind ? " " + kind : "");
}
