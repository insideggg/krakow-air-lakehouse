"""Summarize saved probe runs into the facts design.md sections 4 and 5 need.

Reads the envelopes written by scripts/probe.py; never calls the API.

Usage:
    uv run python scripts/probe_summary.py data/probe/<part1-run> [data/probe/<part2-run> ...]
"""

import gzip
import json
import math
import re
import sys
from collections import Counter
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

WARSAW = ZoneInfo("Europe/Warsaw")
TS_FORMAT = re.compile(r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$")
VALUE = "Wartość"


def load(dirs: list[str]) -> dict[str, dict]:
    """name -> envelope. Later folders win if a name repeats."""
    envs = {}
    for d in dirs:
        for f in sorted(Path(d).glob("*.json")):
            envs[f.stem] = json.loads(f.read_text(encoding="utf-8"))
    return envs


def body(env: dict | None) -> dict:
    try:
        return json.loads(env["body"]) if env else {}
    except (json.JSONDecodeError, TypeError):
        return {}


def records(env: dict | None) -> list[dict]:
    """The record list is the only list-valued top-level key; its name differs per endpoint."""
    lists = [v for v in body(env).values() if isinstance(v, list)]
    return lists[0] if lists else []


def top_level_duplicates(env: dict) -> list[str]:
    """A normal parse keeps only the last of repeated keys; keep the pairs to see the repeats."""
    keys = [
        k for k, _ in json.loads(env["body"], object_pairs_hook=lambda pairs: pairs)
    ]
    return [k for k, n in Counter(keys).items() if n > 1]


def local(ts_utc: str) -> str:
    return datetime.fromisoformat(ts_utc).astimezone(WARSAW).strftime("%Y-%m-%d %H:%M")


def section4(e: dict[str, dict]) -> int:
    print("## Section 4 · Source facts\n")
    stations = records(e.get("stations_findAll"))
    krakow = [s for s in stations if s.get("Nazwa miasta") == "Kraków"]
    listed = [s for k, v in e.items() if k.startswith("sensors_") for s in records(v)]
    current = {
        k[8:]: v for k, v in e.items() if k.startswith("current_") and k[8:].isdigit()
    }
    hourly = {sid: v for sid, v in current.items() if v["status"] == 200 and records(v)}
    manual = {sid: v for sid, v in current.items() if v["status"] != 200}
    codes = Counter(body(v).get("error_code") for v in manual.values())
    pairs = Counter((s["Identyfikator stacji"], s["Wskaźnik - kod"]) for s in listed)
    print(f"- Stations: {len(stations)} nationwide, {len(krakow)} in Kraków")
    print(
        f"- Sensors listed: {len(listed)}; hourly (HTTP 200 with rows): {len(hourly)}; "
        f"other: {len(manual)} {dict(codes)}"
    )
    print(
        f"- Station x pollutant pairs with >1 sensor: {sum(n > 1 for n in pairs.values())} "
        f"{sorted(k for k, n in pairs.items() if n > 1)}"
    )

    rows = [r for v in hourly.values() for r in records(v)]
    sizes = sorted({len(records(v)) for v in hourly.values()})
    any_env = next(iter(hourly.values()))
    recs = records(any_env)
    print(
        f"- Window: {sizes} rows per sensor; oldest {recs[-1]['Data']}, newest {recs[0]['Data']}, "
        f"fetched {local(any_env['fetched_at'])} Warsaw time"
    )
    print(
        f"- Sort: {'descending' if recs[0]['Data'] > recs[-1]['Data'] else 'ascending'} by Data"
    )
    print(f"- Row keys: {sorted(Counter(tuple(sorted(r)) for r in rows))}")
    print(
        f"- Timestamps matching YYYY-MM-DD HH:MM:SS: {sum(bool(TS_FORMAT.match(r['Data'])) for r in rows)}"
        f" / {len(rows)}"
    )
    newest = recs[0]["Data"]
    nulls = [r for r in rows if r[VALUE] is None]
    print(
        f"- Missing values: {len(nulls)} of {len(rows)} rows have {VALUE}=null "
        f"({sum(r['Data'] == newest for r in nulls)} on the newest hour {newest})"
    )
    print(f"- Duplicate top-level keys in raw body: {top_level_duplicates(any_env)}")
    default = e.get("current_default_size")
    if default:
        print(
            f"- Paging: default size -> {len(records(default))} rows, totalPages "
            f"{body(default).get('totalPages')}; size=500 -> totalPages {body(any_env).get('totalPages')}"
        )

    lags = {k: v for k, v in e.items() if k.startswith("lag_")}
    for k, v in sorted(lags.items()):
        rs = records(v)
        first_value = next((r["Data"] for r in rs if r[VALUE] is not None), None)
        print(
            f"- Lag {k}: fetched {local(v['fetched_at'])}, newest row {rs[0]['Data'] if rs else None}, "
            f"newest value {first_value}"
        )
    if not lags:
        print("- Lag: not run yet (probe.py lag at :05, :25, :45)")

    arch = e.get("archival_day3")
    if arch:
        ar = records(arch)
        sid = re.search(r"getDataBySensor/(\d+)", arch["url"]).group(1)
        cur = {r["Data"]: r[VALUE] for r in records(e.get(f"current_{sid}"))}
        overlap = [r for r in ar if r["Data"] in cur]
        print(
            f"- Archival (sensor {sid}): {len(ar)} rows, {ar[0]['Data']} -> {ar[-1]['Data']}, "
            f"fetched {local(arch['fetched_at'])}, took {arch['elapsed_s']} s, keys {sorted(ar[0])}"
        )
        print(
            f"- Archival vs current, same sensor: {len(overlap)} overlapping hours, "
            f"{sum(cur[r['Data']] == r[VALUE] for r in overlap)} identical strings and values"
        )
    else:
        print("- Archival: not run yet (probe.py part2)")
    dst = records(e.get("archival_dst_2026_10_25"))
    if dst:
        print(f"- DST night 2026-10-25 (archival): {[r['Data'][11:16] for r in dst]}")
    for i in (1, 2, 3):
        rl = e.get(f"ratelimit_{i}")
        if rl:
            print(
                f"- Rate-limit call {i}: HTTP {rl['status']}, Retry-After={rl['headers'].get('retry-after')}"
            )
    meta = records(e.get("meta_sensors"))
    if meta:
        closed = [m for m in meta if m.get("Data zamknięcia")]
        print(
            f"- Metadata sensors: {len(meta)} rows, {len(closed)} closed; "
            f"date sample {meta[0].get('Data uruchomienia')!r}; keys {sorted(meta[0])}"
        )
    return len(hourly)


def section5(e: dict[str, dict], s: int) -> None:
    print("\n## Section 5 · Sizing\n")
    pages_year = body(e.get("archival_sensor_1year")).get("totalPages")
    pages_year_src = "measured" if pages_year else "estimated"
    pages_year = pages_year or math.ceil(8760 / 500)
    hourly = [
        v
        for k, v in e.items()
        if k.startswith("current_")
        and k[8:].isdigit()
        and v["status"] == 200
        and records(v)
    ]
    run_ndjson = "".join(
        json.dumps(v, ensure_ascii=False) + "\n" for v in hourly
    ).encode()
    run_gz = len(gzip.compress(run_ndjson))
    print(f"- S = {s} hourly sensors")
    print(
        f"- Distinct readings: {s} x 24 = {s * 24:,} a day; x 365 = {s * 24 * 365:,} a year"
    )
    print(
        f"- Landed rows: {s} x 24 x ~60 snapshots = {s * 24 * 60:,} a day; "
        f"{s * 24 * 60 * 365 / 1e6:.1f} M a year (each hour stays visible 48-72 h)"
    )
    print(f"- Requests per hourly run: {s} sensors x 1 page = {s}")
    print(
        f"- One-year backfill: {s} x {pages_year} pages ({pages_year_src}) / 2 per minute = "
        f"{s * pages_year / 2:.0f} min = {s * pages_year / 120:.1f} h"
    )
    print(
        f"- Raw storage: one current run = {len(run_ndjson) / 1024:.0f} KB NDJSON, "
        f"{run_gz / 1024:.0f} KB gzipped; x 24 x 365 = {run_gz * 24 * 365 / 1024**2:.0f} MB a year"
    )


if __name__ == "__main__":
    envelopes = load(sys.argv[1:])
    section5(envelopes, section4(envelopes))
