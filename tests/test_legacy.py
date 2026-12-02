import gzip
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from airledger.bronze import LocalBronzeStore
from airledger.envelope import Envelope
from airledger.legacy import LegacyFormatError, import_legacy, to_envelopes


def write_legacy(root: Path, *, fetch_date: str = "2026-11-15", name: str = "163503") -> Path:
    """A collector file as the Phase 0 script wrote it: no sensor_id, no run_id"""
    folder = root / "gios" / "current" / f"fetch_date={fetch_date}"
    folder.mkdir(parents=True, exist_ok=True)
    records = [
        {
            "url": "https://api.gios.gov.pl/pjp-api/v1/rest/data/getData/2750?page=0&size=500",
            "fetched_at": "2026-11-15T17:35:03+01:00",
            "status": 200,
            "body": '{"Lista danych pomiarowych": []}',
        },
        {
            "url": "https://api.gios.gov.pl/pjp-api/v1/rest/metadata/sensors",
            "fetched_at": "2026-11-15T17:35:09+01:00",
            "status": 200,
            "body": "{}",
        },
    ]
    path = folder / f"{name}.ndjson.gz"
    path.write_bytes(gzip.compress("\n".join(json.dumps(r) for r in records).encode()))
    (folder / "_runs.ndjson").write_text('{"run": "log"}\n')
    return path


def test_a_legacy_file_becomes_v2_envelopes(tmp_path: Path) -> None:
    [envelope] = to_envelopes(write_legacy(tmp_path))  # the metadata record is skipped
    assert envelope.sensor_id == 2750  # recovery from the url
    assert envelope.run_id == "legacy-2026-11-15-163503"
    assert envelope.fetched_at == datetime(2026, 11, 15, 16, 35, 3, tzinfo=UTC)  # stored as UTC
    assert envelope.fetched_at.utcoffset() == timedelta(0)
    assert envelope.schema_version == 2


def test_import_is_idempotent_and_skips_the_run_log(tmp_path: Path) -> None:
    write_legacy(tmp_path / "legacy")
    store = LocalBronzeStore(tmp_path / "bronze")
    first = import_legacy(root=tmp_path / "legacy", store=store)
    second = import_legacy(root=tmp_path / "legacy", store=store)
    assert (first.files_seen, first.files_already_imported) == (1, 0)
    assert (second.files_written, second.files_already_imported) == (0, 1)
    [key] = store.list_keys("gios/current/")
    assert key == "gios/current/fetch_date=2026-11-15/legacy-2026-11-15-163503.ndjson.gz"
    assert Envelope.from_json(next(store.read(key))).sensor_id == 2750


def test_dry_run_writes_nothing(tmp_path: Path) -> None:
    write_legacy(tmp_path / "legacy")
    store = LocalBronzeStore(tmp_path / "bronze")
    import_legacy(root=tmp_path / "legacy", store=store, dry_run=True)
    assert store.list_keys("") == []


def test_an_unexpected_shape_fails_loudly(tmp_path: Path) -> None:
    path = write_legacy(tmp_path)
    path.write_bytes(gzip.compress(b'{"url": "data/getData/1", "status": 200}'))
    with pytest.raises(LegacyFormatError, match="missing"):
        to_envelopes(path)
