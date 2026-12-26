"""Show what a bronze object holds, parsed by the same contract the loader uses.

    uv run python scripts/peek_bronze.py              # newest object under AIRLEDGER_BRONZE_ROOT
    uv run python scripts/peek_bronze.py FILE.ndjson.gz

A development tool, not part of the pipeline. It reads one local file and changes nothing.
"""

import sys
from collections import Counter
from pathlib import Path

from airledger.bronze import LocalBronzeStore
from airledger.config import Settings
from airledger.contracts import ContractViolation, parse_page
from airledger.envelope import Envelope
from airledger.landing import parse_envelope

SAMPLE_ROWS = 3


def newest_object(root: Path) -> Path:
    # Measurement object only: checkpoint markers live under _checkpoints/.
    found = [
        p for p in (root / "gios").rglob("*.ndjson.gz") if "/gios/metadata" not in p.as_posix()
    ]
    objects = sorted(found, key=lambda p: p.stat().st_mtime)
    if not objects:
        raise SystemExit(f"no bronze objects under {root}")
    return objects[-1]


def main() -> None:
    path = Path(sys.argv[1]) if len(sys.argv) > 1 else newest_object(Path(Settings().bronze_root))
    store = LocalBronzeStore(path.parent)
    envelopes = [Envelope.from_json(line) for line in store.read(path.name)]
    run_id = envelopes[0].run_id if envelopes else "-"
    print(f"{path}\n{len(envelopes)} envelopes, run {run_id}\n")

    columns = f"{'sensor':>7} {'status':>6} {'rows':>5} {'nulls':>5}"
    hours_cols = f"{'oldest hour':16}  {'newest hour':16}"
    header = f"{columns}  {hours_cols}  contract"
    print(header)
    print("-" * len(header))

    first_good: Envelope | None = None
    unknown: Counter[str] = Counter()
    for env in envelopes:
        prefix = f"{env.sensor_id:>7} {env.status:>6}"
        if env.status != 200:
            print(f"{prefix} no data: {env.body[:60]}")
            continue
        try:
            page = parse_page(env.body, env.source_endpoint)
        except ContractViolation as exc:
            reason = " ".join(str(exc).split())[:120]
            print(f"{prefix} BROKEN CONTRACT: {reason}")
            continue
        unknown.update(page.unknown_reading_fields())
        hours = [r.measured_at_local for r in page.readings]
        nulls = sum(r.value is None for r in page.readings)
        oldest = f"{min(hours):%Y-%m-%d %H:%M}" if hours else "-"
        newest = f"{max(hours):%Y-%m-%d %H:%M}" if hours else "-"
        print(f"{prefix} {len(hours):>5} {nulls:>5} {oldest:16} {newest:16} ok")
        first_good = first_good or env

    if unknown:
        print(f"\nfields outside the contract: {dict(unknown)}")
    if first_good is None:
        return
    rows = parse_envelope(
        first_good, bronze_uri=store.uri(path.name), fetch_date=first_good.fetched_at.date()
    )
    print(f"\nfirst {SAMPLE_ROWS} landing rows of sensor {first_good.sensor_id}, as loaded:")
    hidden = {"bronze_uri", "run_id"}
    for row in rows[:SAMPLE_ROWS]:
        print(" ", {k: v for k, v in row.as_json().items() if k not in hidden})


if __name__ == "__main__":
    main()
