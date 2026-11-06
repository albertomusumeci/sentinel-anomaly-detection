"""Zero-dependency live dashboard: stdlib HTTP server over the JSONL logs.

Reads data/events.jsonl (sampled stream) and data/alerts.jsonl written by
the consumer, and serves a canvas chart that polls /data.json every 2s.
"""

from __future__ import annotations

import json
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

DATA_DIR = Path(__file__).resolve().parent.parent / "data"
TAIL_EVENTS = 120
TAIL_ALERTS = 50

PAGE = """<!doctype html>
<html lang="en"><head><meta charset="utf-8"><title>Sentinel dashboard</title>
<style>body{font-family:ui-monospace,monospace;background:#f5f1e8;color:#111;margin:24px}
canvas{border:2px solid #111;background:#fff;width:100%;height:280px}
.alerts{color:#b00020}</style></head>
<body><h1>Sentinel live anomalies</h1>
<p id="counts">loading…</p>
<canvas id="chart" width="1000" height="280"></canvas>
<h2>Latest alerts</h2><ul id="alerts" class="alerts"></ul>
<script>
async function poll(){
  const r = await fetch('/data.json'); const d = await r.json();
  document.getElementById('counts').textContent =
    'events sampled: ' + d.events.length + ' | total alerts: ' + d.alert_count;
  const c = document.getElementById('chart'), x = c.getContext('2d');
  x.clearRect(0,0,c.width,c.height);
  const bySensor = {};
  for (const e of d.events) { (bySensor[e.sensor_id] ||= []).push(e.value); }
  const colors = ['#173f9e','#007a3d','#b00020','#6a3df0','#e07b00','#00808a'];
  let ci = 0;
  for (const [sensor, vals] of Object.entries(bySensor)) {
    x.strokeStyle = colors[ci++ % colors.length]; x.beginPath();
    vals.forEach((v,i) => { const px = i/(vals.length-1||1)*c.width; const py = c.height - (v%30)/30*c.height; i?x.lineTo(px,py):x.moveTo(px,py); });
    x.stroke();
  }
  document.getElementById('alerts').innerHTML =
    d.alerts.map(a => '<li>'+a.sensor_id+' '+a.kind+' z='+a.zscore+'</li>').join('') || '<li>none</li>';
}
setInterval(poll, 2000); poll();
</script></body></html>"""


def _tail(path: Path, limit: int) -> list[dict]:
    if not path.exists():
        return []
    lines = path.read_text(encoding="utf-8").splitlines()[-limit:]
    out = []
    for line in lines:
        line = line.strip()
        if line:
            try:
                out.append(json.loads(line))
            except json.JSONDecodeError:
                continue
    return out


def data_payload(data_dir: Path = DATA_DIR) -> dict:
    alerts = _tail(data_dir / "alerts.jsonl", 10_000)
    return {
        "events": _tail(data_dir / "events.jsonl", TAIL_EVENTS),
        "alerts": alerts[-TAIL_ALERTS:],
        "alert_count": len(alerts),
    }


class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt: str, *args: object) -> None:  # keep console clean
        pass

    def do_GET(self) -> None:
        if self.path == "/data.json":
            body = json.dumps(data_payload()).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
        else:
            body = PAGE.encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


def main() -> None:
    port = int(os.environ.get("PORT", "8501"))
    server = ThreadingHTTPServer(("127.0.0.1", port), Handler)
    print(f"dashboard on http://127.0.0.1:{port}")
    server.serve_forever()


if __name__ == "__main__":
    main()
