"""Throwaway raw collector (Phase 0). Phase 1 replaces it. Saves responses untouched."""

import gzip
import json
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import httpx

BASE = "https://api.gios.gov.pl/pjp-api/v1/rest"
STATION_IDS: list[int] = [400, 401, 402, 10123, 10139, 10447, 11303, 16896, 20367]
STATION_CODES = "MpKrakAlKras,MpKrakBujaka,MpKrakBulwar,MpKrakZloRog,MpKrakOsPias,MpKrakWadow,MpKrakSwoszo,MpKrakKamien,MpKrakPollan"  # comma separated
SENSOR_IDS: list[int] = [
    2745,
    2746,
    2747,
    2748,
    2750,
    2752,
    16500,
    2765,
    2766,
    2767,
    2768,
    2770,
    2774,
    2779,
    2787,
    2788,
    2789,
    2792,
    2794,
    2797,
    16786,
    16784,
    17309,
    20320,
    27841,
    27842,
    27843,
    27844,
    31625,
]
OUT = (
    Path(__file__).resolve().parents[1] / "data" / "landing" / "gios"
)  # absolute: works from any cwd
PAGE_SIZE = 500
SLOW_GAP_S = 31  # metadata endpoints: 2 req/min


def fetch(client: httpx.Client, url: str, params: dict | None = None) -> list[dict]:
    """One envelope per page. A failed request is evidence too, so it is recorded, not raised"""
    envelopes, page = [], 0
    while True:
        fetched_at = datetime.now(timezone.utc).isoformat()
        try:
            r = client.get(
                url, params={**(params or {}), "page": page, "size": PAGE_SIZE}
            )
        except httpx.HTTPError as exc:
            envelopes.append(
                {
                    "url": url,
                    "fetched_at": fetched_at,
                    "status": None,
                    "error": repr(exc),
                }
            )
            return envelopes
        envelopes.append(
            {
                "url": str(r.request.url),
                "fetched_at": fetched_at,
                "status": r.status_code,
                "body": r.text,
            }
        )
        if r.status_code != 200:
            return envelopes
        total_pages = r.json().get("totalPages") or 0  # never follow links.next
        if page + 1 >= total_pages:
            return envelopes
        page += 1


def write(kind: str, envelopes: list[dict]) -> Path:
    now = datetime.now(timezone.utc)
    path = OUT / kind / f"fetch_date={now:%Y-%m-%d}" / f"{now:%H%M%S}.ndjson.gz"
    path.parent.mkdir(parents=True, exist_ok=True)
    with gzip.open(path, "wt", encoding="utf-8") as f:
        for e in envelopes:
            f.write(json.dumps(e, ensure_ascii=False) + "\n")
    return path


def main() -> None:
    run_id, started = uuid.uuid4().hex[:8], time.monotonic()
    headers = {"User-Agent": "air-ledger-collector/0.1"}
    with httpx.Client(
        timeout=30,
        follow_redirects=False,
        headers=headers,
        transport=httpx.HTTPTransport(retries=3),
    ) as client:
        current = []
        for sensor_id in SENSOR_IDS:
            current += fetch(client, f"{BASE}/data/getData/{sensor_id}")
        files = [write("current", current)]

        meta_dir = (
            OUT / "metadata" / f"fetch_date={datetime.now(timezone.utc):%Y-%m-%d}"
        )
        if not meta_dir.exists():  # metadata one a day: about 11 slow calls, 6 mins
            meta = fetch(client, f"{BASE}/station/findAll")
            time.sleep(SLOW_GAP_S)
            meta += fetch(
                client,
                f"{BASE}/metadata/sensors",
                {"filter[kod-stacji]": STATION_CODES},
            )
            for station_id in STATION_IDS:
                time.sleep(SLOW_GAP_S)
                meta += fetch(client, f"{BASE}/station/sensors/{station_id}")
            files.append(write("metadata", meta))

    log = {
        "run_id": run_id,
        "finished_at": datetime.now(timezone.utc).isoformat(),
        "seconds": round(time.monotonic() - started, 1),
        "current_envelopes": len(current),
        "non_200": sum(e["status"] != 200 for e in current),
        "files": [str(p.relative_to(OUT)) for p in files],
    }
    with (OUT / "_runs.ndjson").open(
        "a", encoding="utf-8"
    ) as f:  # one JSON line per run
        f.write(json.dumps(log) + "\n")
    print(json.dumps(log))


if __name__ == "__main__":
    main()
