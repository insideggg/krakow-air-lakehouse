# Phase 1: walking skeleton
1. TypeError: Object of type datetime is not JSON serializable - for tests/test_pipeline.py
   - Cause: `LandingRow.as_json()` in `src/airledger/records.py` returns `measured_at_local` as a Python datetime. JSON has no date type, so **json.dumps refuses it**.
   - Fix: convert it with `.isoformat(sep=" ")` e.g:
   ```    def as_json(self) -> dict[str, Any]:
        return {
            "sensor_id": self.sensor_id,
            "sensor_code": self.sensor_code,
            "measured_at_local": self.measured_at_local.isoformat(sep=" "),  # "2026-11-15 14:00:00"
            "value": self.value,
            "source_endpoint": self.source_endpoint,
            "fetched_at": self.fetched_at.isoformat(),  # "2026-11-16T10:05:00+00:00"
            "fetch_date": self.fetch_date.isoformat(),  # "2026-11-16"
            "run_id": self.run_id,
            "bronze_uri": self.bronze_uri,
        } ```

2. SKIPPED (dbt is not installed) in `tests/test_pipeline.py`
   - Cause: dbt is installed, but the test checks for it with `shutil.which("dbt")`, which only searches `PATH`. `uv run pytest` puts `.venv/bin` on `PATH`; PyCharm’s test runner uses `.venv/bin/python` but doesn’t.
   - Fix: look for dbt next to the Python that is running. A virtual environment always keeps its commands beside its interpreter.
   ```def dbt_executable() -> str:
    """The dbt installed alongside this Python, else whatever PATH finds.

    A virtual environment keeps its commands next to its interpreter
    (.venv/bin/dbt beside .venv/bin/python). Looking there first finds dbt even
    when the environment was never activated: an IDE test runner, or a cron line
    that calls .venv/bin/airledger directly.
    """
    beside_python = Path(sys.executable).with_name("dbt")
    if beside_python.is_file():
        return str(beside_python)
    on_path = shutil.which("dbt")
    if on_path is None:
        raise FileNotFoundError("dbt is not installed: run `uv sync --all-extras`")
    return on_path```
3. dbt test failed
   - Cause: [not null] instead of [not_null] in `transform/model/sources.yml`
   - Fix: correct typo

# Phase 2: Ingest Extended
1. Shifting backfill chunk boundaries prevent archival jobs from ever completing - for cli.py (_run_archival) and config.py
   - Cause: _run_archival computes start and end dynamically using today (today - timedelta(days=1)), causing chunk edges aligned to end to shift forward by one day on every subsequent run. Because the backfill plan is not persisted and relies strictly on matching marker_key values stored in the checkpoint store (store.list_keys(CHECKPOINT_PREFIX)), changing the date boundaries invalidates all previously saved markers on the next day. As a result, cross-day resumes restart from the newest chunks and never finish fetching older history. 
   - Fix: Replace dynamic backfill_days with explicit, fixed backfill_start and backfill_end dates in configuration and enforce their presence at runtime, e.g.:

```
# config.py
backfill_start: date | None = None  # set both: the plan must be identical on every run
backfill_end: date | None = None    # the day live collection began (collector: 2026-11-15)
```
```
# cli.py (_run_archival)
if settings.backfill_start is None or settings.backfill_end is None:
    raise SystemExit("set AIRLEDGER_BACKFILL_START and AIRLEDGER_BACKFILL_END")
chunks = plan_chunks(
    sensor_ids,
    start=settings.backfill_start,
    end=settings.backfill_end,
    chunk_days=settings.backfill_chunk_days,
)
```
```
# deploy/pipeline.env.yaml
AIRLEDGER_BACKFILL_START: "2025-11-29"
AIRLEDGER_BACKFILL_END: "2026-11-15"
```
```
# tests/test_archival.py
def test_the_plan_is_the_same_on_every_run() -> None:
    a = plan_chunks([1, 2], start=date(2026, 1, 1), end=date(2026, 11, 15), chunk_days=20)
    b = plan_chunks([1, 2], start=date(2026, 1, 1), end=date(2026, 11, 15), chunk_days=20)
    assert [c.marker_key for c in a] == [c.marker_key for c in b]
```
