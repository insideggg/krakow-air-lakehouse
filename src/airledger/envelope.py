"""The bronze record: one HTTP response plus the facts the body does not carry."""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass
from datetime import datetime

# v2: sensor_id may be null (metadata responses belong to no sensor)
SCHEMA_VERSION = 2


@dataclass(frozen=True, slots=True)
class Envelope:
    run_id: str
    source_endpoint: str  # "current", "archival" or "metadata"
    sensor_id: int | None
    url: str
    page: int
    fetched_at: datetime  # timezone-aware UTC
    status: int  # HTTP status, 0 means no response arrived
    body: str  # the response text, untouched
    schema_version: int = SCHEMA_VERSION

    def to_json(self) -> str:
        record = asdict(self)
        record["fetched_at"] = self.fetched_at.isoformat()
        return json.dumps(record, ensure_ascii=False)

    @classmethod
    def from_json(cls, line: str) -> Envelope:
        record = json.loads(line)
        record["fetched_at"] = datetime.fromisoformat(record["fetched_at"])
        return cls(**record)
