"""Bronze storage: append-only, gzip NDJSON, one object per run.

Two adapters share one small interface. Tests and local runs use the folder
adapter; the hosted job uses Cloud Storage. Neither can overwrite an object.
---
3 Protection Layers:
- Local adapter -> "xb" mode -> FileExistsError (cannot overwrite)
- GSC adapter -> if_generation_match=0 -> refuse to overwrite if the live-file with the target name already exists
- IAM -> pipeline has `objectCreator` & `objectViewer` perms, no delete. Overwrite demands both: `objectCreator` & delete
"""

import gzip
import re
from collections.abc import Iterable, Iterator
from datetime import date
from pathlib import Path
from typing import TYPE_CHECKING, Protocol
from urllib.parse import unquote

if TYPE_CHECKING:
    from google.cloud.storage import Bucket


def bronze_prefix(source_endpoint: str, fetch_date: date) -> str:
    return f"gios/{source_endpoint}/fetch_date={fetch_date:%Y-%m-%d}/"


_FETCH_DATE = re.compile(r"fetch_date=(\d{4}-\d{2}-\d{2})/")


def fetch_date_of(uri_or_key: str) -> date:
    """The fetch_date partition an object lives in, from its key or URI"""
    match = _FETCH_DATE.search(unquote(uri_or_key))  # file:// URIs encode "=" as %3D
    if match is None:
        raise ValueError(f"no fetch_date= in {uri_or_key!r}")
    return date.fromisoformat(match.group(1))


class BronzeStore(Protocol):
    def write(self, key: str, lines: Iterable[str]) -> str:
        """Write one new object and return its URI. Must fail if the key exists"""
        ...

    def list_keys(self, prefix: str) -> list[str]: ...

    def read(self, key: str) -> Iterator[str]: ...

    def uri(self, key: str) -> str: ...


def _encode(lines: Iterable[str]) -> bytes:
    return gzip.compress("".join(f"{line}\n" for line in lines).encode("utf-8"))


def _decode(payload: bytes) -> Iterator[str]:
    yield from gzip.decompress(payload).decode("utf-8").splitlines()


class LocalBronzeStore:
    def __init__(self, root: Path) -> None:
        self._root = root

    def write(self, key: str, lines: Iterable[str]) -> str:
        path = self._root / key
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("xb") as handle:  # "x": fail if the file exists
            handle.write(_encode(lines))
        return self.uri(key)

    def list_keys(self, prefix: str) -> list[str]:
        base = self._root / prefix
        if not base.exists():
            return []
        return sorted(
            p.relative_to(self._root).as_posix() for p in base.rglob("*.ndjson.gz") if p.is_file()
        )

    def read(self, key: str) -> Iterator[str]:
        return _decode((self._root / key).read_bytes())

    def uri(self, key: str) -> str:
        return (self._root / key).resolve().as_uri()


class GcsBronzeStore:
    def __init__(self, bucket: "Bucket", prefix: str = "") -> None:
        self._bucket = bucket
        self._prefix = prefix.strip("/")

    def _name(self, key: str) -> str:
        return f"{self._prefix}/{key}" if self._prefix else key

    def write(self, key: str, lines: Iterable[str]) -> str:
        blob = self._bucket.blob(self._name(key))

        from google.api_core.exceptions import PreconditionFailed

        try:
            # if_generation_match=0: create only if no live object has this name
            blob.upload_from_string(
                _encode(lines), content_type="application/gzip", if_generation_match=0
            )
        except PreconditionFailed as exc:
            raise FileExistsError(f"Bronze object already exists: {self.uri(key)}") from exc
        return self.uri(key)

    def list_keys(self, prefix: str) -> list[str]:
        strip = len(self._prefix) + 1 if self._prefix else 0
        blobs = self._bucket.list_blobs(prefix=self._name(prefix))
        return sorted(blob.name[strip:] for blob in blobs if blob.name.endswith(".ndjson.gz"))

    def read(self, key: str) -> Iterator[str]:
        return _decode(self._bucket.blob(self._name(key)).download_as_bytes())

    def uri(self, key: str) -> str:
        return f"gs://{self._bucket.name}/{self._name(key)}"


def build_bronze_store(root: str) -> BronzeStore:
    """gs://bucket/prefix selects Cloud Storage; anything else is a local folder."""
    if root.startswith("gs://"):
        from google.cloud import storage

        bucket_name, _, prefix = root.removeprefix("gs://").partition("/")
        return GcsBronzeStore(storage.Client().bucket(bucket_name), prefix)
    return LocalBronzeStore(Path(root))
