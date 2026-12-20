#!/usr/bin/env python3
"""Start the native dashboard locally and capture screenshots of all 5 UI views."""
import os
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SHOT_DIR = ROOT / "docs" / "screenshots"
SHOT_DIR.mkdir(parents=True, exist_ok=True)

CHROME_CANDIDATES = [
    r"C:\Program Files\Google\Chrome\Application\chrome.exe",
    r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe",
    r"C:\Program Files\Microsoft\Edge\Application\msedge.exe",
]

VIEWS = [
    ("overview", "01_overview_topology.png", "1440,1080"),
    ("pipeline", "02_etl_converters_nifi.png", "1440,920"),
    ("hdfs", "03_hdfs_explorer.png", "1440,860"),
    ("hiveql", "04_hiveql_analytics.png", "1440,920"),
    ("data", "05_employees_expenses.png", "1440,980"),
]


def find_browser():
    for c in CHROME_CANDIDATES:
        if os.path.exists(c):
            return c
    raise RuntimeError("No Chrome/Edge executable found.")


def main():
    browser = find_browser()
    print(f"Using headless browser: {browser}")
    srv = subprocess.Popen(
        [sys.executable, str(ROOT / "web" / "app.py")],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    time.sleep(1.8)
    try:
        for view, filename, size in VIEWS:
            out = SHOT_DIR / filename
            url = f"http://127.0.0.1:8050/?view={view}"
            cmd = [
                browser,
                "--headless=new",
                "--disable-gpu",
                "--no-sandbox",
                f"--window-size={size}",
                "--virtual-time-budget=3500",
                f"--screenshot={out}",
                url,
            ]
            res = subprocess.run(cmd, capture_output=True, text=True, timeout=25)
            if out.exists() and out.stat().st_size > 1000:
                print(f"Captured {out.name} ({out.stat().st_size:,} bytes)")
            else:
                print(f"FAILED {out.name}: rc={res.returncode} err={res.stderr[:200]}")
    finally:
        srv.terminate()
        srv.wait(timeout=4)


if __name__ == "__main__":
    main()
