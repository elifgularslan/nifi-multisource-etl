#!/usr/bin/env python3
"""
SWE 307 Big Data Project 5 - Web Dashboard & ETL API Server
Runs directly on Python 3.9+ with zero external web framework dependencies.
Usage:
    python web/app.py
Then open: http://127.0.0.1:8050
"""
import json
import mimetypes
import os
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlparse

ROOT_DIR = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT_DIR))

from converters.etl_engine import ETLEngine  # noqa: E402

STATIC_DIR = Path(__file__).resolve().parent / "static"
IMAGES_DIR = ROOT_DIR / "data" / "images"
NIFI_FLOW_PATH = ROOT_DIR / "nifi" / "swe307_etl_flow.json"

ENGINE = ETLEngine()


class DashboardHandler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        sys.stdout.write(f"[WebServer] {self.address_string()} - {format % args}\n")

    def _send_json(self, payload, status=200):
        body = json.dumps(payload, default=str).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _send_file(self, path: Path):
        if not path.exists() or not path.is_file():
            self.send_error(404, "File not found")
            return
        ctype, _ = mimetypes.guess_type(str(path))
        data = path.read_bytes()
        self.send_response(200)
        self.send_header("Content-Type", ctype or "application/octet-stream")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        parsed = urlparse(self.path)
        path = parsed.path

        if path == "/api/overview":
            self._send_json(ENGINE.get_dashboard_overview())
            return

        if path == "/api/nifi-flow":
            if NIFI_FLOW_PATH.exists():
                self._send_json(json.loads(NIFI_FLOW_PATH.read_text(encoding="utf-8")))
            else:
                self._send_json({"error": "NiFi flow definition missing"}, status=404)
            return

        if path == "/api/health":
            self._send_json({"status": "healthy", "service": "swe307-etl-dashboard"})
            return

        if path.startswith("/images/"):
            fname = Path(path).name
            self._send_file(IMAGES_DIR / fname)
            return

        if path == "/" or path == "/index.html":
            self._send_file(STATIC_DIR / "index.html")
            return

        rel = path.lstrip("/")
        candidate = (STATIC_DIR / rel).resolve()
        if str(candidate).startswith(str(STATIC_DIR.resolve())) and candidate.exists():
            self._send_file(candidate)
            return

        self.send_error(404, "Not Found")

    def do_POST(self):
        parsed = urlparse(self.path)
        length = int(self.headers.get("Content-Length", "0"))
        raw = self.rfile.read(length) if length > 0 else b"{}"
        try:
            body = json.loads(raw.decode("utf-8"))
        except Exception:
            body = {}

        if parsed.path == "/api/run-etl":
            mode = body.get("mode", "simulation")
            if mode not in ("simulation", "live"):
                mode = "simulation"
            result = ENGINE.run_pipeline(mode=mode)
            self._send_json({"run": result, "overview": ENGINE.get_dashboard_overview()})
            return

        if parsed.path == "/api/hiveql":
            sql = body.get("sql", "")
            result = ENGINE.execute_hiveql(sql)
            status = 400 if "error" in result else 200
            self._send_json(result, status=status)
            return

        self.send_error(404, "Not Found")


def main():
    host = os.getenv("WEB_HOST", "127.0.0.1")
    port = int(os.getenv("WEB_PORT", "8050"))
    server = ThreadingHTTPServer((host, port), DashboardHandler)
    print(f"==================================================================")
    print(f" SWE 307 Big Data Project 5 - ETL Control Center & Dashboard")
    print(f" Running at: http://{host}:{port}")
    print(f"==================================================================")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nShutting down server...")
        server.server_close()


if __name__ == "__main__":
    main()
