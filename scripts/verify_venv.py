"""Compare every installed file with the hash its wheel recorded. Read-only."""

import base64
import hashlib
import importlib.metadata as md

bad = []
for dist in md.distributions():
    for f in dist.files or []:
        if f.hash is None or f.hash.mode != "sha256":
            continue
        path = f.locate()
        if not path.exists():
            bad.append((dist.metadata["Name"], str(f), "missing"))
            continue
        digest = base64.urlsafe_b64encode(hashlib.sha256(path.read_bytes()).digest())
        if digest.rstrip(b"=").decode() != f.hash.value:
            bad.append((dist.metadata["Name"], str(f), "modified"))
for name, file, state in bad:
    print(f"{state:9} {name:20} {file}")
print(f"{len(bad)} installed files differ from their wheel")
