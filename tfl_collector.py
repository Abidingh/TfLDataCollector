"""
TfL Underground collector: polls arrival predictions and line status
for the victoria line and appends raw snapshots to daily gzipped JSONL files.

Each line of output is one snapshot:
    {"polled_at": "<UTC ISO time>", "kind": "arrivals"|"status", "line": "...", "data": <raw TfL JSON>}
"""

import argparse
import gzip
import json
import logging
import os
import time
from datetime import datetime, timezone
from pathlib import Path

import requests

BASE = "https://api.tfl.gov.uk"
ENDPOINTS = {
    "arrivals": "/Line/{line}/Arrivals",
    "status": "/Line/{line}/Status",
}

log = logging.getLogger("tfl_collector")


def fetch(session, path, app_key, retries=3):
    """GET a TfL endpoint, retrying on network errors and non-200 responses."""
    params = {"app_key": app_key} if app_key else {}

    for attempt in range(1, retries + 1):
        try:
            r = session.get(BASE + path, params=params, timeout=15)
            
            if r.status_code == 200:
                return r.json()
            log.warning("HTTP %s on %s (attempt %d)", r.status_code, path, attempt)
        
        except requests.RequestException as e:
            log.warning("Request failed on %s (attempt %d): %s", path, attempt, e)
        time.sleep(2 * attempt)  # backoff
    
    return None


def append_snapshot(out_dir, kind, line, data, polled_at):
    """Append one snapshot to data/<kind>/<line>/<YYYY-MM-DD>.jsonl.gz."""
    day = polled_at[:10]
    folder = Path(out_dir) / kind / line
    folder.mkdir(parents=True, exist_ok=True)
    record = {"polled_at": polled_at, "kind": kind, "line": line, "data": data}
    
    with gzip.open(folder / f"{day}.jsonl.gz", "at", encoding="utf-8") as f:
        f.write(json.dumps(record) + "\n")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--lines", nargs="+", default=["victoria"])
    parser.add_argument("--interval", type=int, default=15,
                        help="seconds between arrivals polls")
    parser.add_argument("--status-interval", type=int, default=60,
                        help="seconds between line-status polls")
    parser.add_argument("--out", default="data")
    args = parser.parse_args()

    # Log to stderr; under systemd this goes to the journal (journalctl -u tfl).
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(levelname)s %(message)s")
    app_key = os.environ.get("TFL_APP_KEY")
    
    if not app_key:
        log.warning("TFL_APP_KEY not set: requests will be heavily rate-limited")

    intervals = {"arrivals": args.interval, "status": args.status_interval}
    start = time.monotonic()
    next_due = {kind: start for kind in ENDPOINTS}  # poll everything immediately
    session = requests.Session()

    while True:
        now = time.monotonic()
        for kind, template in ENDPOINTS.items():
            if now < next_due[kind]:
                continue
            # Schedule from the planned time, not the finish time
            next_due[kind] = max(next_due[kind] + intervals[kind], now)
            polled_at = datetime.now(timezone.utc).isoformat()
            
            for line in args.lines:
                data = fetch(session, template.format(line=line), app_key)
                
                if data is None:
                    # Record the gap explicitly so missing data is visible later
                    data = {"error": "fetch_failed"}
                append_snapshot(args.out, kind, line, data, polled_at)
            
            log.info("Polled %s at %s", kind, polled_at)
        
        time.sleep(max(0.5, min(next_due.values()) - time.monotonic()))


if __name__ == "__main__":
    main()
