"""Per archival execution: chunk cycle time, calls made, and how the backfill ended.

    uv run python scripts/measure/archival_nights.py            # last 10 days, via gcloud
    uv run python scripts/measure/archival_nights.py 14         # last 14 days
    uv run python scripts/measure/archival_nights.py logs.json  # a saved `gcloud logging read --format=json`

Works with JSON logs (jsonPayload) and with console-rendered logs (textPayload, key=value).
"""

import json
import re
import statistics
import subprocess
import sys
from collections import defaultdict
from datetime import datetime
from itertools import pairwise
from pathlib import Path
from typing import Any

PROJECT = "airledger-1134b9"
EVENTS = ("ingest finished", "backfill finished", "retryable status", "transport error")
CHUNK_OBJECT = re.compile(r"-s\d+-\d{8}\.ndjson\.gz")  # backfill chunks; re-check has no suffix
PAIR = re.compile(r"(\w+)=('[^']*'|\"[^\"]*\"|\S+)")
EXECUTION = "run.googleapis.com/execution_name"


def read_logs(arg: str) -> list[dict[str, Any]]:
    if Path(arg).is_file():
        return json.loads(Path(arg).read_text(encoding="utf-8") or "[]")
    query = (
        'resource.type="cloud_run_job" AND resource.labels.job_name="airledger-archival" AND ('
        + " OR ".join(f'"{event}"' for event in EVENTS)
        + ")"
    )
    out = subprocess.run(
        ["gcloud", "logging", "read", query, "--project", PROJECT, f"--freshness={arg}d",
         "--order=asc", "--format=json", "--limit=50000"],
        check=True, capture_output=True, text=True,
    ).stdout  # fmt: skip
    return json.loads(out or "[]")


def payload(entry: dict[str, Any]) -> dict[str, Any]:
    if isinstance(entry.get("jsonPayload"), dict):
        return entry["jsonPayload"]
    text = str(entry.get("textPayload", ""))
    return {key: value.strip("'\"") for key, value in PAIR.findall(text)} | {"_text": text}


def has(entry: dict[str, Any], needle: str) -> bool:
    return needle in json.dumps(entry, ensure_ascii=False)


def at(entry: dict[str, Any]) -> datetime:
    return datetime.fromisoformat(entry["timestamp"][:19])  # second precision is enough


def report(entries: list[dict[str, Any]]) -> None:
    runs: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for entry in entries:
        key = entry.get("labels", {}).get(EXECUTION) or entry["timestamp"][:10]
        runs[key].append(entry)
    print(f"{'execution':<28} {'start UTC':<17} chunks  cycle s (med/min/max)  calls  "
          "done skip fail remain stopped_by")  # fmt: skip
    for name, run in sorted(runs.items(), key=lambda item: item[1][0]["timestamp"]):
        ingests = [e for e in run if has(e, "ingest finished")]
        chunks = [at(e) for e in ingests if CHUNK_OBJECT.search(json.dumps(e))]
        cycles = [(b - a).total_seconds() for a, b in pairwise(chunks, chunks[1:], strict=False)]
        retries = sum(has(e, "retryable status") or has(e, "transport error") for e in run)
        calls = sum(int(payload(e).get("pages", 0)) for e in ingests) + retries
        end = next((payload(e) for e in run if has(e, "backfill finished")), {})
        cyc = (
            f"{statistics.median(cycles):5.1f} / {min(cycles):5.1f} / {max(cycles):5.1f}"
            if cycles else "    -"
        )  # fmt: skip
        cols = [str(end.get(k, "-")) for k in ("done", "skipped", "failed", "remaining")]
        print(f"{name[-28:]:<28} {run[0]['timestamp'][:16]:<17} {len(chunks):>6}  {cyc:<22} "
              f"{calls:>5}  {cols[0]:>4} {cols[1]:>4} {cols[2]:>4} {cols[3]:>6} "
              f"{end.get('stopped_by', '-')}")  # fmt: skip


if __name__ == "__main__":
    report(read_logs(sys.argv[1] if len(sys.argv) > 1 else "10"))
