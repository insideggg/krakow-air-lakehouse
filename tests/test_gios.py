import json
from collections.abc import Callable

import httpx
import pytest

from airledger.gios import GiosClient, GiosUnavailable
from tests.conftest import Handler, page_with


def test_follows_pages_until_total_pages(
    make_client: Callable[[Handler], GiosClient], current_body: str
) -> None:
    seen: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request.url.params["page"])
        return httpx.Response(200, text=page_with(current_body, totalPages=3))

    pages = list(make_client(handler).fetch_pages("/data/getData/401"))
    assert seen == ["0", "1", "2"]
    assert [p.page for p in pages] == [0, 1, 2]


def test_ignores_links_next_and_trusts_total_pages(
    make_client: Callable[[Handler], GiosClient], current_body: str
) -> None:
    """Real GIOS behaviour: a one-page response still carries a links.next to page 1.
    A client that followed links.next would request a page that does not exist."""
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(200, text=current_body)

    pages = list(make_client(handler).fetch_pages("/data/getData/2750"))
    assert "page=1" in json.loads(current_body)["links"]["next"]  # the trap is in the fixture
    assert calls == 1
    assert len(pages) == 1


def test_retries_a_retryable_status_then_succeeds(
    make_client: Callable[[Handler], GiosClient], current_body: str
) -> None:
    statuses = iter([503, 429, 200])

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(next(statuses), text=current_body)

    pages = list(make_client(handler).fetch_pages("/data/getData/401"))
    assert [p.status for p in pages] == [200]


def test_does_not_retry_a_client_error(make_client: Callable[[Handler], GiosClient]) -> None:
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(404, text="not found")

    pages = list(make_client(handler).fetch_pages("/data/getData/999"))
    assert calls == 1  # a 404 will not fix itself; retrying only adds load
    assert pages[0].status == 404


def test_gives_up_after_max_attempts(make_client: Callable[[Handler], GiosClient]) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("boom", request=request)

    with pytest.raises(GiosUnavailable):
        list(make_client(handler).fetch_pages("/data/getData/401"))
