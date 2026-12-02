"""Discover all sensors from all stations located in Malopolska region.

Usage:
    uv run python scripts/discover_sensors.py scan_all_sensors_in_region
"""

from pathlib import Path

from scripts.probe import Gios, rows

OUT = Path("data/probe_malopolske")
REGION = "MAŁOPOLSKIE"


def scan_all_sensors_in_region(g: Gios) -> None:
    response = g.get("stations_findAll", "/station/findAll", slow=True, size=500)
    print(
        "findAll totalPages:", response.json().get("totalPages") if response is not None else None
    )
    stations = rows(response)
    mine = [s for s in stations if s["Województwo"] == REGION]
    if not mine:
        raise SystemExit(
            f"no stations for {REGION}; values seen: {sorted({s['Województwo'] for s in stations})}"
        )
    print(f"Q1 stations nationwide={len(stations)}  {REGION}={len(mine)}")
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
        data = rows(r) if (r is not None and r.status_code == 200) else []
        ok = bool(data) and data[0]["Kod stanowiska"].endswith("-1g")
        print(
            f"   sensor {sid:>6} {s['Wskaźnik - kod']:<12} status={r.status_code if r is not None else 'ERR'} rows={len(data) if ok else 0}"
        )
        if ok:
            hourly.append(sid)
    if hourly:
        g.get(
            "current_default_size", f"/data/getData/{hourly[0]}", slow=False
        )  # Q3: default page size
    print(f"STATION_IDS = {[s['Identyfikator stacji'] for s in mine]}")
    print(f"SENSOR_IDS = {hourly}")
    print(f"STATION_CODES = {','.join(s['Kod stacji'] for s in mine)}")


if __name__ == "__main__":
    g = Gios()
    scan_all_sensors_in_region(g)
