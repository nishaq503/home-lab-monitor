"""Entry point: ``python -m local_llm_monitor`` (via ./run.sh)."""

from __future__ import annotations

import signal
import threading

from .collector import Collector
from .config import parse_args
from .server import make_server
from .store import Store


def main(argv: list[str] | None = None) -> None:
    cfg = parse_args(argv)
    store = Store(cfg.db_path)
    collector = Collector(cfg, store)
    collector.start()
    httpd = make_server(cfg, store, collector)

    print(f"local-llm-monitor: dashboard at http://{cfg.host}:{cfg.port}", flush=True)
    print(
        f"local-llm-monitor: Basalt {cfg.basalt_url} · tick {cfg.tick_s:g}s · db {cfg.db_path}",
        flush=True,
    )

    def _sigterm(*_: object) -> None:
        threading.Thread(target=httpd.shutdown, daemon=True).start()

    signal.signal(signal.SIGTERM, _sigterm)
    try:
        httpd.serve_forever(poll_interval=0.5)
    except KeyboardInterrupt:
        pass
    finally:
        collector.stop()
        httpd.server_close()
        print("local-llm-monitor: stopped", flush=True)


if __name__ == "__main__":
    main()
