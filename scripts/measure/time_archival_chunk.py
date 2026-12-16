"""Time single archival calls for one 20-day chunk, built exactly as the backfill builds it.

    uv run python scripts/measure/time_archival_chunk.py      # 3 sensors
    uv run python scripts/measure/time_archival_chunk.py 5    # 5 sensors

Keeps 30 s between calls. Do not run it between 02:10 and 03:30 UTC: together with the
archival job it would exceed 2 calls a minute.
"""

import statistics
import sys
import time
from datetime import UTC, datetime, timedelta

import httpx

from airledger.archival import Chunk
from airledger.cli import USER_AGENT
from airledger.config import Settings

LIST_KEY = "Lista archiwalnych wyników pomiarów"


def main() -> None:
    settings = Settings()
    if not settings.sensor_ids:
        raise SystemExit("AIRLEDGER_SENSOR_IDS is empty")
    n = int(sys.argv[1]) if len(sys.argv) > 1 else 3
    last = datetime.now(UTC).date() - timedelta(days=5)
    first = last - timedelta(days=settings.backfill_chunk_days - 1)
    seconds: list[float] = []
    with httpx.Client(
        base_url=settings.gios_base_url,
        timeout=settings.archival_timeout_s,
        headers={"User-Agent": USER_AGENT},
    ) as http:
        for i, sensor_id in enumerate(settings.sensor_ids[:n]):
            if i:
                time.sleep(settings.archival_min_interval_s)
            request = Chunk(sensor_id, first, last).request
            params = {**request.params, "page": 0, "size": settings.page_size}
            t0 = time.perf_counter()
            response = http.get(request.path, params=params)
            seconds.append(time.perf_counter() - t0)
            body = response.json() if response.status_code == 200 else {}
            rows = len(body.get(LIST_KEY) or [])
            print(
                f"sensor {sensor_id}: HTTP {response.status_code} {seconds[-1]:6.1f} s "
                f"{rows} rows, totalPages={body.get('totalPages')}"
            )
    print(f"median {statistics.median(seconds):.1f} s over {len(seconds)} calls")


if __name__ == "__main__":
    main()
