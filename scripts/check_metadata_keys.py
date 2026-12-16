"""Compare the metadata contract with a real response, before trusting either.

    uv run python scripts/check_metadata_keys.py data/probe/<run>/meta_stations.json \
        data/probe/<run>/meta_sensors.json

Each file may be a probe envelope ({"url", "status", "body", ...}) or a raw body. For each
it prints the list key, the keys of the first record, which contract aliases are missing
from the response, which response keys the contract ignores, and whether every record
validates. Fix the aliases in src/airledger/contracts.py until both say "OK".
"""

import json
import sys
from pathlib import Path

from pydantic import BaseModel

from airledger.contracts import (
    ContractViolation,
    SensorMeta,
    StationMeta,
    metadata_records,
    parse_sensor_metadata,
    parse_station_metadata,
)


def body_of(path: Path) -> str:
    text = path.read_text(encoding="utf-8")
    loaded = json.loads(text)
    if isinstance(loaded, dict) and isinstance(loaded.get("body"), str):
        return str(loaded["body"])  # a probe envelope
    return text


def check(path: Path) -> bool:
    body = body_of(path)
    payload = json.loads(body)
    list_keys = [k for k, v in payload.items() if isinstance(v, list)]
    records = metadata_records(body)
    keys = set(records[0]) if records else set()
    model: type[BaseModel] = SensorMeta if "Wskaźnik - kod" in keys else StationMeta
    aliases = {f.alias for f in model.model_fields.values() if f.alias}
    print(f"\n{path.name}: list key {list_keys}, {len(records)} records, model {model.__name__}")
    print(f"  first record keys: {sorted(keys)}")
    print(f"  contract aliases missing in the response: {sorted(aliases - keys) or 'none'}")
    print(f"  response keys the contract ignores:       {sorted(keys - aliases) or 'none'}")
    try:
        parse = parse_station_metadata if model is StationMeta else parse_sensor_metadata
        parse(body)
    except ContractViolation as exc:
        print(f"  VALIDATION FAILED: {str(exc)[:400]}")
        return False
    print("  OK: every record validates")
    return not (aliases - keys)


if __name__ == "__main__":
    results = [check(Path(arg)) for arg in sys.argv[1:]]
    sys.exit(0 if results and all(results) else 1)
