"""Alerts: a row for every problem a human must see, written at most once.

Two severities, and the difference is the point (B08, "page vs ticket"):

- page:   a SYMPTOM users feel. Landing is older than the 2 h SLO, or a whole day has no
          data. Someone acts now.
- ticket: a CAUSE, or imperfect data. A task or job failed (its retries already ran; the
          next run usually heals it), a sensor sent 15 of 24 hours, a value was quarantined.
          Someone looks this week; nothing is woken up.

Paging on symptoms keeps a 3-hour outage at one page (freshness), instead of one per
failed hourly task: the B08 rule against alert fatigue.

An alert is identified by its key: source/check/subject/window. Raising the same alert
again (a retry, a re-run of the same day, a second callback) writes nothing new: the
bronze object is create-only and the row append is at-most-once by its bronze_uri, the
same two guarantees every raw table already has.
"""

import contextlib
import hashlib
import json
from dataclasses import dataclass
from typing import Literal

import structlog

from airledger.bronze import BronzeStore
from airledger.clock import Clock
from airledger.records import AlertRow, Provenance
from airledger.warehouse.base import ALERTS, LandingSink

log = structlog.stdlib.get_logger(__name__)

ALERTS_PREFIX = "_alerts"
Severity = Literal["page", "ticket"]


@dataclass(frozen=True, slots=True)
class Alert:
    severity: Severity
    source: str  # who notified: "airflow", "cloud_run", "quality"
    check_name: str  # what failed: "task_failed", "completeness_below_rule", ...
    subject: str  # what it is about: task_id, sensor_code
    window: str  # which run or day: an Airflow run_id, "2026-12-14"
    message: str | None = None

    @property
    def key(self) -> str:
        return f"{self.source}/{self.check_name}/{self.subject}/{self.window}"

    @property
    def object_key(self) -> str:
        # Hashed: subjects and run ids contain ":" "+" and spaces, which object names hate
        digest = hashlib.sha256(self.key.encode()).hexdigest()[:32]
        return f"{ALERTS_PREFIX}/{digest}.json"


def raise_alert(alert: Alert, *, store: BronzeStore, sink: LandingSink, clock: Clock) -> bool:
    """Record `alert`. True if this call recorded it, False if it was already recorded.

    Order: bronze object, then the row. A crash between the two leaves an object without a
    row; the next raise of the same alert finds the object (FileExistsError) and appends
    the row, which the at-most-once append turns into exactly one row
    """
    raise_at = clock()
    payload = {
        "key": alert.key,
        "severity": alert.severity,
        "source": alert.source,
        "check_name": alert.check_name,
        "subject": alert.subject,
        "window": alert.window,
        "message": alert.message,
        "raised_at": raise_at.isoformat(),
    }
    with contextlib.suppress(FileExistsError):
        store.write(alert.object_key, [json.dumps(payload, ensure_ascii=False)])
    uri = store.uri(alert.object_key)
    row = AlertRow(
        alert_key=alert.key,
        severity=alert.severity,
        source=alert.source,
        check_name=alert.check_name,
        subject=alert.subject,
        message=alert.message,
        provenance=Provenance(raise_at, raise_at.date(), alert.window, uri),
    )
    sink.ensure_table(ALERTS)
    recorded = sink.append_rows(ALERTS, uri, [row]) == 1
    log.warning(
        "alert raised" if recorded else "alert already recorded",
        severity=alert.severity,
        key=alert.key,
    )
    return recorded
