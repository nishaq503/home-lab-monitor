"""Polls Basalt's HTTP surface once per tick and persists what it sees.

Sources (all plain HTTP, no CORS involvement — this runs server-side):
- ``/metrics?format=prometheus`` — gauges and counters (speeds, VRAM/RAM and
  their parts, KV/context, prefix-cache totals, expert tiers, drafts, health).
- ``/v1/status`` — load state, uptime, concurrency, activity.
- ``/slots`` — per-slot live rows (conversation size, state, tok/s). Optional.
- ``/api/monitor`` — Basalt's ring of its latest 100 requests, one per turn.
"""

from __future__ import annotations

import json
import re
import threading
import time
import urllib.request
from typing import Any

from .config import Config
from .store import Store

_PROM_LINE = re.compile(r'^([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{([^}]*)\})?\s+("[^"]*"|\'[^\']*\'|[^\s]+)\s*$')
_PROM_LABEL = re.compile(r'(\w+)="([^"]*)"')


def fetch_json(url: str, timeout: float) -> Any:
    req = urllib.request.Request(url, headers={"Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8", "replace"))


def parse_prometheus(text: str) -> dict[str, list[tuple[dict[str, str], float]]]:
    """Parse Prometheus text exposition into name → [(labels, value)]."""
    series: dict[str, list[tuple[dict[str, str], float]]] = {}
    for line in text.splitlines():
        if not line or line.startswith("#"):
            continue
        m = _PROM_LINE.match(line)
        if not m:
            continue
        try:
            value = float(m.group(3))
        except ValueError:
            continue
        labels = dict(_PROM_LABEL.findall(m.group(2) or ""))
        series.setdefault(m.group(1), []).append((labels, value))
    return series


class _Metrics:
    """Accessor helpers over parsed Prometheus families."""

    def __init__(self, series: dict[str, list[tuple[dict[str, str], float]]]):
        self._s = series

    def total(self, name: str) -> float | None:
        """Sum over label sets (single-GPU, single-model: just the value)."""
        rows = self._s.get(name)
        return sum(v for _, v in rows) if rows else None

    def by_label(self, name: str, label: str) -> dict[str, float]:
        rows = self._s.get(name)
        return {labels.get(label, ""): v for labels, v in rows} if rows else {}


def _derive_state(status: dict[str, Any], slot: dict[str, Any] | None) -> str:
    if status.get("loading") or not status.get("loaded"):
        return "loading" if status.get("loading") else "unloaded"
    if status.get("asleep"):
        return "asleep"
    if slot and slot.get("state") in ("prefill", "decoding", "reading", "generating"):
        return slot["state"]
    if (status.get("concurrency") or {}).get("running", 0) > 0:
        return "busy"
    return "idle"


def _pct(part: float | None, whole: float | None) -> float | None:
    if part is None or not whole:
        return None
    return round(part / whole * 100.0, 3)


class Collector(threading.Thread):
    def __init__(self, cfg: Config, store: Store):
        super().__init__(daemon=True, name="collector")
        self.cfg = cfg
        self.store = store
        self._stop = threading.Event()
        self.basalt_up = False
        self.last_ok_at: float | None = None
        self.last_error: str | None = None
        self.status: dict[str, Any] = {}

    def stop(self) -> None:
        self._stop.set()

    def run(self) -> None:
        while not self._stop.is_set():
            t0 = time.time()
            try:
                self.poll_once()
            except Exception as e:  # Basalt down, slow, or mid-restart
                self.basalt_up = False
                self.last_error = f"{type(e).__name__}: {e}"
            else:
                self.basalt_up = True
                self.last_ok_at = time.time()
                self.last_error = None
            elapsed = time.time() - t0
            self._stop.wait(max(0.05, self.cfg.tick_s - elapsed))

    def snapshot(self) -> dict[str, Any]:
        st = self.status
        return {
            "up": self.basalt_up,
            "last_ok_at": self.last_ok_at,
            "age_s": (time.time() - self.last_ok_at) if self.last_ok_at else None,
            "error": self.last_error,
            "model": st.get("model"),
            "engine": st.get("engine"),
            "loaded": st.get("loaded"),
            "loading": st.get("loading"),
            "asleep": st.get("asleep"),
            "uptime_s": st.get("uptime_s"),
            "concurrency": st.get("concurrency"),
            "activity": st.get("activity"),
            "context": st.get("context"),
        }

    # ------------------------------------------------------------------ poll

    def poll_once(self) -> None:
        base = self.cfg.basalt_url
        to = self.cfg.http_timeout_s

        with urllib.request.urlopen(
            urllib.request.Request(
                f"{base}/metrics?format=prometheus",
                headers={"Accept": "text/plain"},
            ),
            timeout=to,
        ) as resp:
            metrics = _Metrics(parse_prometheus(resp.read().decode("utf-8", "replace")))

        status = fetch_json(f"{base}/v1/status", to)
        if not isinstance(status, dict):
            raise ValueError("unexpected /v1/status payload")
        self.status = status

        slots: list[dict[str, Any]] = []
        try:
            got = fetch_json(f"{base}/slots", to)
            if isinstance(got, list):
                slots = [s for s in got if isinstance(s, dict)]
        except Exception:
            pass  # slots are a bonus; never fail the tick over them

        tick = self._build_tick(metrics, status, slots[0] if slots else None)
        self.store.record_tick(tick)

        try:
            mon = fetch_json(f"{base}/api/monitor", to)
            requests = mon.get("requests", []) if isinstance(mon, dict) else []
            self.store.upsert_turns([self._turn_row(r) for r in requests if isinstance(r, dict)])
        except Exception:
            pass  # turn harvest is best-effort too

    def _build_tick(
        self,
        m: _Metrics,
        status: dict[str, Any],
        slot: dict[str, Any] | None,
    ) -> dict[str, Any]:
        tick: dict[str, Any] = {"ts": time.time()}

        # live speeds
        tick["prefill_tok_s"] = m.total("basalt_prefill_tokens_per_second")
        tick["decode_tok_s"] = m.total("basalt_decode_tokens_per_second")
        if slot:
            tick["slot_tok_s"] = slot.get("tok_s")
            tick["slot_ctx"] = slot.get("ctx_used")
            tick["slot_reused"] = slot.get("reused")

        # context / KV
        tick["kv_used"] = m.total("basalt_kv_cache_used_tokens")
        tick["kv_capacity"] = m.total("basalt_kv_cache_capacity_tokens")
        tick["kv_peak"] = m.total("basalt_kv_cache_used_tokens_peak")
        tick["max_context"] = m.total("basalt_max_context_tokens")
        hit = m.total("basalt_prefix_cache_hit_tokens_total")
        query = m.total("basalt_prefix_cache_query_tokens_total")
        tick["cache_pct"] = _pct(hit, query)

        # VRAM
        tick["gpu_used"] = m.total("basalt_gpu_memory_used_bytes")
        tick["gpu_total"] = m.total("basalt_gpu_memory_total_bytes")
        tick["gpu_peak"] = m.total("basalt_gpu_memory_used_bytes_peak")
        gpu_parts = m.by_label("basalt_gpu_memory_part_bytes", "part")
        tick["gpu_experts"] = gpu_parts.get("experts")
        tick["gpu_kv"] = gpu_parts.get("kv")
        tick["gpu_other"] = gpu_parts.get("other")
        tick["gpu_util"] = m.total("basalt_gpu_utilization_ratio")
        tick["gpu_temp"] = m.total("basalt_gpu_temperature_celsius")
        tick["gpu_power"] = m.total("basalt_gpu_power_watts")

        # system RAM
        tick["ram_used"] = m.total("basalt_ram_used_bytes")
        tick["ram_total"] = m.total("basalt_ram_total_bytes")
        ram_parts = m.by_label("basalt_ram_part_bytes", "part")
        tick["ram_experts"] = ram_parts.get("experts")
        tick["ram_page_cache"] = ram_parts.get("page_cache")
        tick["ram_other"] = ram_parts.get("other")

        # expert tiers
        looks = m.by_label("basalt_expert_lookups_total", "tier")
        tick["look_vram"] = looks.get("vram")
        tick["look_ram"] = looks.get("ram")
        tick["look_ssd"] = looks.get("ssd")
        tick["look_peer"] = looks.get("peer")
        look_total = sum(v for v in looks.values() if v) or None
        tick["expert_hit_pct"] = _pct(looks.get("vram"), look_total)
        tick["expert_slots"] = m.total("basalt_gpu_expert_slots")

        # health
        tick["preemptions_total"] = m.total("basalt_preemptions_total")
        tick["preempted_now"] = m.total("basalt_requests_preempted")
        kv_ref = m.by_label("basalt_kv_refused_total", "reason")
        tick["kv_refused_admit"] = kv_ref.get("admit")
        tick["kv_refused_grow"] = kv_ref.get("grow")
        q_ref = m.by_label("basalt_queue_refused_total", "reason")
        tick["queue_refused_full"] = q_ref.get("full")
        tick["queue_refused_timeout"] = q_ref.get("timeout")
        tick["running"] = m.total("basalt_requests_running")
        tick["waiting"] = m.total("basalt_requests_waiting")
        tick["slots"] = m.total("basalt_request_slots")
        tick["conv_parked"] = m.total("basalt_conversation_cache_parked")
        tick["conv_bytes"] = m.total("basalt_conversation_cache_bytes")
        tick["conv_restores"] = m.total("basalt_conversation_cache_restores_total")
        tick["conv_evictions"] = m.total("basalt_conversation_cache_evictions_total")

        # drafting + token totals
        tick["draft_total"] = m.total("basalt_draft_tokens_total")
        tick["draft_accepted"] = m.total("basalt_draft_tokens_accepted_total")
        tick["draft_acc_pct"] = _pct(tick["draft_accepted"], tick["draft_total"])
        tick["prompt_tokens_total"] = m.total("basalt_prompt_tokens_total")
        tick["generation_tokens_total"] = m.total("basalt_generation_tokens_total")

        # state
        tick["model_state"] = _derive_state(status, slot)
        tick["uptime_s"] = status.get("uptime_s")
        act = status.get("activity") or {}
        tick["requests_total"] = act.get("requests")
        tick["in_flight"] = act.get("in_flight")
        return tick

    @staticmethod
    def _turn_row(r: dict[str, Any]) -> dict[str, Any]:
        usage = r.get("usage") or {}
        pd = usage.get("prompt_tokens_details") or {}
        cd = usage.get("completion_tokens_details") or {}
        t = r.get("timings") or {}
        return {
            "id": r.get("id"),
            "started_at": r.get("started_at"),
            "finished_at": r.get("finished_at"),
            "state": r.get("state"),
            "http_status": r.get("http_status"),
            "path": r.get("path"),
            "stream": 1 if r.get("stream") else 0,
            "error": r.get("error"),
            "prompt_tokens": usage.get("prompt_tokens"),
            "cached_tokens": pd.get("cached_tokens"),
            "completion_tokens": usage.get("completion_tokens"),
            "reasoning_tokens": cd.get("reasoning_tokens"),
            "prompt_n": t.get("prompt_n"),
            "cache_n": t.get("cache_n"),
            "prompt_ms": t.get("prompt_ms"),
            "prompt_per_second": t.get("prompt_per_second"),
            "predicted_n": t.get("predicted_n"),
            "predicted_ms": t.get("predicted_ms"),
            "predicted_per_second": t.get("predicted_per_second"),
            "wallclock_s": r.get("wallclock_s"),
            "first_token_s": r.get("first_token_s"),
            "draft_n": t.get("draft_n"),
            "draft_n_accepted": t.get("draft_n_accepted"),
        }
