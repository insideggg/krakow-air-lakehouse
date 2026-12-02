"""HTTP access to the GIOS API: paging, retries, with backoff, nothing else"""

import json
import time
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from datetime import datetime

import httpx
import structlog

from airledger.clock import Clock, utc_now
from airledger.ratelimit import MinIntervalLimiter

log = structlog.stdlib.get_logger(__name__)

# We will retry if the status code represents server says "not now"
RETRYABLE_STATUS = frozenset({429, 500, 502, 503, 504})


class GiosUnavailable(Exception):
    """No response arrived after every retry."""


@dataclass(frozen=True, slots=True)
class Page:
    url: str
    page: int
    status: int
    body: str
    fetched_at: datetime


class GiosClient:
    def __init__(
        self,
        http: httpx.Client,
        *,
        page_size: int = 500,
        max_attempts: int = 4,
        backoffs_s: float = 1.0,
        sleep: Callable[[float], None] = time.sleep,
        clock: Clock = utc_now,
        limiter: MinIntervalLimiter | None = None,
    ) -> None:
        self._http = http
        self._page_size = page_size
        self._max_attempts = max_attempts
        self._backoffs_s = backoffs_s
        self._sleep = sleep
        self._clock = clock
        self._limiter = limiter

    def fetch_pages(
        self, path: str, params: Mapping[str, str | int] | None = None
    ) -> Iterator[Page]:
        """Yield every page of one resource. A non-200 page is yielded, then paging stops"""
        number = 0
        while True:
            response = self._get(path, number, params or {})
            yield Page(
                url=str(response.request.url),
                page=number,
                status=response.status_code,
                body=response.text,
                fetched_at=self._clock(),
            )
            if response.status_code != 200 or number + 1 >= _total_pages(response.text):
                return
            number += 1

    def _get(self, path: str, page: int, extra: Mapping[str, str | int]) -> httpx.Response:
        params = {**extra, "page": page, "size": self._page_size}
        for attempt in range(1, self._max_attempts + 1):
            if self._limiter is not None:
                self._limiter.acquire()  # every attempt counts, retries included
            try:
                response = self._http.get(path, params=params)
            except httpx.TransportError as exc:
                if attempt == self._max_attempts:
                    raise GiosUnavailable(f"{path}: {exc}") from exc
                log.warning("transport error, retrying", path=path, attempt=attempt)
            else:
                if response.status_code not in RETRYABLE_STATUS or attempt == self._max_attempts:
                    return response
                log.warning(
                    "retryable status", path=path, status=response.status_code, attempt=attempt
                )
            # exponential retry sleep time
            self._sleep(self._backoffs_s * 2 ** (attempt - 1))  # 1s, 2s, 4s
        raise AssertionError("unreachable")  # pragma: no cover


def _total_pages(body: str) -> int:
    try:
        return int(json.loads(body).get("totalPages", 1))
    except (ValueError, AttributeError, TypeError):
        return 1
