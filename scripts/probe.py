"""Reproducible GIOS API probe. Saves every raw response with its envelope.

Usage:
    uv run python scripts/probe.py part1      # Q1-Q3, about 6 minutes (metadata limit)
    uv run python scripts/probe.py part2      # Q4, Q7-Q10, about 6 minutes
    uv run python scripts/probe.py lag        # Q6, run it at :05, :25 and :45
"""

import json
import sys
import time
from datetime import UTC, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import httpx

BASE = "https://api.gios.gov.pl/pjp-api/v1/rest"
OUT = Path("data/probe")
SLOW_GAP_S = 31  # service limited to 2 req/min
CITY = "Kraków"


class Gios:
    """Thin client: one place for timeouts, pacing and raw saving."""

    def __init__(self) -> None:
        self.http = httpx.Client(
            timeout=60,
            headers={"User-Agent": "air-ledger-probe/0.1"},
            transport=httpx.HTTPTransport(retries=3),  # retries connect errors, incl. DNS failures
        )
        self._last_slow = 0.0
        self.run_dir = OUT / datetime.now(UTC).strftime("%Y-%m-%dT%H%M%SZ")
        self.run_dir.mkdir(parents=True, exist_ok=True)

    def get(self, name: str, path: str, *, slow: bool, **params) -> httpx.Response:
        if slow:  # pace 2-per-minute services
            wait = self._last_slow + SLOW_GAP_S - time.monotonic()
            if wait > 0:
                time.sleep(wait)
            self._last_slow = time.monotonic()
        started = time.monotonic()
        envelope = {
            "name": name,
            "url": str(httpx.URL(BASE + path, params=params)),
            "fetched_at": datetime.now(UTC).isoformat(),
        }
        try:
            r = self.http.get(BASE + path, params=params, timeout=180)
        except httpx.RequestError as exc:  # timeout, DNS, reset: record it, don't crash
            r = None
            envelope |= {
                "status": None,
                "error": repr(exc),
                "headers": {},
                "body": None,
            }
        else:
            envelope |= {
                "status": r.status_code,
                "headers": dict(r.headers),
                "body": r.text,
            }
        envelope["elapsed_s"] = round(time.monotonic() - started, 3)
        out = self.run_dir / f"{name}.json"
        out.write_text(json.dumps(envelope, ensure_ascii=False, indent=1), encoding="utf-8")
        size = f"{len(r.content):>8} B" if r is not None else f"FAILED {envelope['error'][:40]}"
        print(f"{envelope['fetched_at'][11:19]}     {envelope['status']}     {size}   {name}")
        return r


def rows(r: httpx.Response) -> list[dict]:
    """The record list is the only list-valued top-level key. Its name differs per endpoint"""
    if r is None:
        return []
    body = r.json()
    lists = [v for v in body.values() if isinstance(v, list)]
    return lists[0] if lists else []


def part1(g: Gios) -> None:
    stations = rows(g.get("stations_findAll", "/station/findAll", slow=True, size=500))
    mine = [s for s in stations if s["Nazwa miasta"] == CITY]
    print(f"Q1 stations nationwide={len(stations)}  {CITY}={len(mine)}")
    sensors = []
    for s in mine:
        sid = s["Identyfikator stacji"]
        sensors += rows(g.get(f"sensors_{sid}", f"/station/sensors/{sid}", slow=True, size=500))
    print(f"Q1 sensors={len(sensors)}")
    # Q2/Q3: which sensors actually return hourly data, and how many pages
    hourly = []
    for s in sensors:
        sid = s["Identyfikator stanowiska"]
        r = g.get(f"current_{sid}", f"/data/getData/{sid}", slow=False, size=500)
        ok = r.status_code == 200 and rows(r)
        print(
            f"   sensor {sid:>6} {s['Wskaźnik - kod']:<12} status={r.status_code} rows={len(rows(r)) if ok else 0}"
        )
        if ok:
            hourly.append(sid)
    g.get("current_default_size", f"/data/getData/{hourly[0]}", slow=False)  # Q3: default page size
    print(f"STATION_IDS = {[s['Identyfikator stacji'] for s in mine]}")
    print(f"SENSOR_IDS = {hourly}")
    print(f"STATION_CODES = {','.join(s['Kod stacji'] for s in mine)}")


def part2(g: Gios, sensor_id: int, station_codes: str) -> None:
    g.get(
        "archival_day3",
        f"/archivalData/getDataBySensor/{sensor_id}",
        slow=True,
        dayNumber=3,
        size=500,
    )
    g.get(
        "archival_dst_2026_10_25",
        f"/archivalData/getDataBySensor/{sensor_id}",
        slow=True,
        dateFrom="2026-10-24 20:00",
        dateTo="2026-10-25 06:00",
        size=500,
    )
    g.get(
        "archival_allstations_1day",
        "/archivalData/getDataForAllStations",
        slow=True,
        dateFrom="2026-11-10 00:00",
        dateTo="2026-11-10 23:00",
        size=500,
    )
    g.get(
        "archival_sensor_1year",
        f"/archivalData/getDataBySensor/{sensor_id}",
        slow=True,
        dateFrom="2025-11-14 00:00",
        dateTo="2026-11-13 23:00",
        size=500,
    )
    g.get(
        "meta_sensors",
        "/metadata/sensors",
        slow=True,
        size=500,
        **{"filter[kod-stacji]": station_codes},
    )
    g.get(
        "meta_stations",
        "/metadata/stations",
        slow=True,
        size=500,
        **{"filter[kod-stacji]": station_codes},
    )
    # Q9: three calls inside one minute, on purpose, once. Without the loop
    g._last_slow = 0
    for i in range(3):
        g.get(
            f"ratelimit_{i + 1}",
            f"/archivalData/getDataBySensor/{sensor_id}",
            slow=False,
            dayNumber=i + 1,
            size=500,
        )


def lag(g: Gios, sensor_ids: list[int]) -> None:
    now_local = datetime.now(ZoneInfo("Europe/Warsaw")).strftime("%H:%M")
    for sid in sensor_ids:
        rs = rows(g.get(f"lag_{sid}", f"/data/getData/{sid}", slow=False, size=500))
        newest = rs[0]["Data"] if rs else None
        newest_value = next((r["Data"] for r in rs if r["Wartość"] is not None), None)
        print(
            f"Q6 local={now_local} sensor={sid} newest_row={newest} newest_non_null={newest_value}"
        )


if __name__ == "__main__":
    g = Gios()
    step = sys.argv[1]
    if step == "part1":
        part1(g)
    elif step == "part2":
        part2(g, sensor_id=int(sys.argv[2]), station_codes=sys.argv[3])
    elif step == "lag":
        lag(g, [int(x) for x in sys.argv[2].split(",")])
