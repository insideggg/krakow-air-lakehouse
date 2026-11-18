"""Cut a 5-row fixture from a saved probe envelope, keeping the API's own keys and wrapper."""

import json
import sys
from pathlib import Path

src, dst = Path(sys.argv[1]), Path(sys.argv[2])
body = json.loads(json.loads(src.read_text(encoding="utf-8"))["body"])
for key, value in body.items():
    if isinstance(value, list):
        body[key] = value[:5]
dst.parent.mkdir(parents=True, exist_ok=True)
dst.write_text(json.dumps(body, ensure_ascii=False, indent=1) + "\n", encoding="utf-8")
print(f"wrote to {dst}")
