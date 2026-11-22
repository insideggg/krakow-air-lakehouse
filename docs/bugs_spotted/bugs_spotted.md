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
