"""Import the Phase 0 collector's files into bronze, once.

The collector wrote one record per HTTP response with `url`, `fetched_at`, `status` and
`body`, but no sensor_id (it is in the URL) and no run_id (still they are stored in _runs.njson logs).
Those files hold the oldest first-publication snapshots we have, which the correction rate needs. This module
rewrites them as v2 envelopes under `gios/current/`, so the loader and dbt treat them
like any other fetch.

Each legacy file becomes one bronze object with a key derived from the file's name, and
bronze is create-only. Importing twice therefore writes nothing the second time - preserve idempotency.
"""

import gzip
import json
import re
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import structlog

from airledger.bronze import BronzeStore
from airledger.envelope import Envelope

log = structlog.stdlib.get_logger(__name__)

_SENSOR_IN_URL = re.compile(r"/data/getData/(\d+)")
_FETCH_DATE_DIR = re.compile(r"fetch_date=(\d{4}-\d{2}-\d{2})")
REQUIRED_KEYS = frozenset({"url", "fetched_at", "status", "body"})


class LegacyFormatError(ValueError):
    """A legacy record does not have the shape this importer was written for."""


@dataclass(frozen=True, slots=True)
class ImportResult:
    files_seen: int
    files_written: int
    files_already_imported: int
    envelopes: int


def _read_records(path: Path) -> Iterator[dict[str, object]]:
    """NDJSON (gzipped or not), or one .json file holding a record or a list of records"""
    raw = path.read_bytes()
    text = (gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw).decode(
        "utf-8"
    )  # check the signature
    if path.suffix == ".json":
        loaded = json.loads(text)
        yield from loaded if isinstance(loaded, list) else [loaded]
        return
    yield from (json.loads(line) for line in text.splitlines() if line.strip())


def legacy_files(root: Path) -> list[Path]:
    """Response files only. `_run.ndjson` is the collector's run log, not responses"""
    found = [*root.rglob("*.ndjson"), *root.rglob("*.ndjson.gz"), *root.rglob("*.json")]
    return sorted(p for p in found if p.is_file() and not p.name.startswith("_"))


def to_envelopes(path: Path) -> list[Envelope]:
    """Pure apart from the read: one legacy in, v2 envelopes out. Raises on any doubt"""
    match = _FETCH_DATE_DIR.search(path.as_posix())
    if match is None:
        raise LegacyFormatError(f"{path}: not under a fetch_date=YYYY-MM-DD folder")
    run_id = f"legacy-{match.group(1)}-{path.name.split('.')[0]}"
    envelopes = []
    for number, record in enumerate(_read_records(path), start=1):
        if missing := REQUIRED_KEYS - record.keys():
            raise LegacyFormatError(f"{path}:{number}: missing {sorted(missing)}")
        url = str(record["url"])
        sensor = _SENSOR_IN_URL.search(url)
        if sensor is None:
            continue  # metadata responses: Phase 2 snapshots metadata itself
        fetched_at = datetime.fromisoformat(str(record["fetched_at"]))
        if fetched_at.tzinfo is None:
            raise LegacyFormatError(f"{path}:{number}: fetched_at has no offset")
        fetched_at = fetched_at.astimezone(UTC)  # bronze dates are UTC dates
        page = int(parse_qs(urlsplit(url).query).get("page", ["0"])[0])
        body = record["body"] if isinstance(record["body"], str) else json.dumps(record["body"])
        envelopes.append(
            Envelope(
                run_id=run_id,
                source_endpoint="current",
                sensor_id=int(sensor.group(1)),
                url=url,
                page=page,
                fetched_at=fetched_at,
                status=int(str(record["status"])),
                body=body,
            )
        )
    return envelopes


def import_legacy(*, root: Path, store: BronzeStore, dry_run: bool = False) -> ImportResult:
    files = legacy_files(root)
    written = existing = total = 0
    for path in files:
        envelopes = to_envelopes(path)
        if not envelopes:
            continue
        total += len(envelopes)
        # fetch_date comes from the first fetch, as for every bronze object
        fetch_date = envelopes[0].fetched_at.date()
        key = f"gios/current/fetch_date={fetch_date:%Y-%m-%d}/{envelopes[0].run_id}.ndjson.gz"
        if dry_run:
            log.info("would import", file=str(path), key=key, envelopes=len(envelopes))
            continue
        try:
            store.write(key, (envelope.to_json() for envelope in envelopes))
            written += 1
        except FileExistsError:
            existing += 1
    log.info(
        "legacy import finished",
        files_seen=len(files),
        files_written=written,
        files_already_imported=existing,
        envelopes=total,
        dry_run=dry_run,
    )
    return ImportResult(len(files), written, existing, total)
