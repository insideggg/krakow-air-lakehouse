"""A fake GIOŚ API: deterministic answers for any window, two planted faults, an off switch.

Used three ways:
- pytest: `handler(...)` plugs into httpx.MockTransport.
- Airflow on a laptop or in CI: `python -m tests.fake_gios --port 8999`, then point
  AIRLEDGER_GIOS_BASE_URL at it. No real API calls, no rate limit to respect.
- The drill rehearsal: `touch <down-file>` makes every call fail with 503, `rm` restores it.

Values are a pure function of (sensor, hour), so the same window always returns the same
body: what lets a re-run be compared with the original byte for byte.
"""

import argparse
import json
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit
from zoneinfo import ZoneInfo

import httpx

FIXTURES = Path(__file__).parent / "fixtures"
WARSAW = ZoneInfo("Europe/Warsaw")
ARCHIVAL_CLOCK = timedelta(hours=1)  # archival labels: fixed UTC+01:00, end of the hour
LABEL = "%Y-%m-%d %H:%M"
CURRENT_HOURS = 66  # the current window: about 2.75 days, as probed

# Two faults on purpose, quarantine must catch them. Hour labels are archival (+1:00)
FAULTS = {(2, 13): 9999.0, (2, 14): -3.0}  # (sensor_id, label hour) -> value

STATIONS = {1: "MpKrakAlKras", 2: "MpKrakBujaka", 3: "MpKrakKamien"}


def sensor_code(sensor_id: int) -> str:
    return f"{STATIONS.get(sensor_id, f'MpKrakSim{sensor_id:02d}')}-PM10-1g"


def value_at(sensor_id: int, label_utc_plus_1: datetime) -> float:
    """Deterministic, plausible PM10: 10 to 69, different per sensor and hour"""
    fault = FAULTS.get((sensor_id, label_utc_plus_1.hour))
    if fault is not None:
        return fault
    hours = int(label_utc_plus_1.replace(tzinfo=UTC).timestamp() // 3600)
    return float(10 + (sensor_id * 31 + hours * 7) % 60)


def _row(sensor_id: int, label: datetime, value: float) -> dict[str, object]:
    return {
        "Kod stanowiska": sensor_code(sensor_id),
        "Data": label.strftime("%Y-%m-%d %H:%M:%S"),
        "Wartość": value,
    }


def archival(sensor_id: int, date_from: str, date_to: str) -> dict[str, object]:
    # Naive on purpose, as the real API: archival labels carry no offset, fixed UTC+01:00
    start = datetime.strptime(date_from, LABEL)  # noqa: DTZ007
    end = datetime.strptime(date_to, LABEL)  # noqa: DTZ007
    station = f"Kraków, {STATIONS.get(sensor_id, 'symulacja')}"
    rows, label = [], start
    while label <= end:  # both bounds inclusive
        row = _row(sensor_id, label, value_at(sensor_id, label))
        rows.append({"Nazwa stacji": station, **row})  # also name the station
        label += timedelta(hours=1)
    return {"Lista archiwalnych wyników pomiarów": rows, "totalPages": 1}


def current(sensor_id: int, now: datetime) -> dict[str, object]:
    """The last CURRENT_HOURS whole hours, labeled in Warsaw wall time like the real thing"""
    newest = now.replace(minute=0, second=0, microsecond=0)
    rows = []
    for back in range(CURRENT_HOURS):
        end_utc = newest - timedelta(hours=back)
        wall = end_utc.astimezone(WARSAW).replace(tzinfo=None)
        archival_label = (end_utc + ARCHIVAL_CLOCK).replace(tzinfo=None)
        rows.append(_row(sensor_id, wall, value_at(sensor_id, archival_label)))
    return {"Lista danych pomiarowych": rows, "totalPages": 1}


def metadata(kind: str) -> str:
    return (FIXTURES / f"metadata_{kind}_synthetic.json").read_text(encoding="utf-8")


def respond(path: str, query: dict[str, str], now: datetime) -> tuple[int, str]:
    """(Status, body) for one request path; 404 for anything the fake does not know"""
    parts = path.rstrip("/").split("/")
    if "/archivalData/getDataBySensor/" in path:
        return 200, json.dumps(archival(int(parts[-1]), query["dateFrom"], query["dateTo"]))
    if "/data/getData/" in path:
        return 200, json.dumps(current(int(parts[-1]), now))
    if path.endswith("/metadata/stations"):
        return 200, metadata("stations")
    if path.endswith("/metadata/sensors"):
        return 200, metadata("sensors")
    return 404, json.dumps({"error": f"fake GIOS does not serve {path}"})


def handler(
    now: Callable[[], datetime], calls: list[str] | None = None
) -> Callable[[httpx.Request], httpx.Response]:
    """An httpx.MockTransport handler. `calls` (if given) records every URL asked for"""

    def handle(request: httpx.Request) -> httpx.Response:
        if calls is not None:
            calls.append(str(request.url))
        query = {k: v[0] for k, v in parse_qs(request.url.query.decode()).items()}
        status, body = respond(request.url.path, query, now())
        return httpx.Response(status, text=body)

    return handle


def serve(port: int, down_file: Path) -> None:
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            if down_file.exists():
                status, body = 503, json.dumps({"error": "fake GIOS is down (drill)"})
            else:
                url = urlsplit(self.path)
                query = {k: v[0] for k, v in parse_qs(url.query).items()}
                status, body = respond(url.path, query, datetime.now(UTC))
            payload = body.encode()
            self.send_response(status)
            self.send_header("Content-type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

    ThreadingHTTPServer(("0.0.0.0", port), Handler).serve_forever()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=8999)
    parser.add_argument("--down-file", type=Path, default=Path("data/gios_down"))
    args = parser.parse_args()
    serve(args.port, args.down_file)
