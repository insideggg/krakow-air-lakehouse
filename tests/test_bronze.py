import pytest

from airledger.bronze import LocalBronzeStore


def test_round_trip(store: LocalBronzeStore) -> None:
    key = "gios/current/fetch_date=2026-11-16/run-a.ndjson.gz"
    store.write(key, ['{"a": 1}', '{"b": "Wartość"}'])
    assert list(store.read(key)) == ['{"a": 1}', '{"b": "Wartość"}']
    assert store.list_keys("gios/current/fetch_date=2026-11-16/") == [key]


def test_bronze_is_immutable(store: LocalBronzeStore) -> None:
    key = "gios/current/fetch_date=2026-11-16/run-a.ndjson.gz"
    store.write(key, ["first"])
    with pytest.raises(FileExistsError):
        store.write(key, ["second"])
    assert list(store.read(key)) == ["first"]


def test_listing_an_empty_day_is_not_an_error(store: LocalBronzeStore) -> None:
    assert store.list_keys("gios/current/fetch_date=1999-01-01/") == []
