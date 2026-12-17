import datetime
import typing

import pytest  # type: ignore
from dateutil.tz import tzutc  # type: ignore

from redshift_connector.utils.credentials_cache import MAX_ENTRIES, CredentialsCache, has_expired


def _entry(minutes_from_now: int) -> typing.Dict[str, typing.Any]:
    return {
        "DbUser": "awsuser",
        "DbPassword": "secret",
        "Expiration": datetime.datetime.now(tz=tzutc()) + datetime.timedelta(minutes=minutes_from_now),
    }


def test_stores_and_returns_an_entry() -> None:
    cache: CredentialsCache = CredentialsCache()
    cache["key"] = _entry(15)

    assert cache.get("key") is not None
    assert "key" in cache


def test_get_returns_the_default_for_a_missing_key() -> None:
    assert CredentialsCache().get("absent", "fallback") == "fallback"


@pytest.mark.parametrize("offset_minutes, expected", [(-5, True), (15, False)])
def test_has_expired_reads_a_zone_less_expiration_rather_than_raising(
    offset_minutes: int, expected: bool
) -> None:
    """The predicate both the store and the read path use tolerates a missing timezone.

    IamHelper reads entries back through this rather than comparing the expiration itself, so
    an entry this cache was willing to store cannot raise TypeError when it is read.
    """
    naive: datetime.datetime = (
        datetime.datetime.now(tz=tzutc()) + datetime.timedelta(minutes=offset_minutes)
    ).replace(tzinfo=None)

    assert has_expired({"DbUser": "awsuser", "Expiration": naive}) is expected


def test_has_expired_is_false_when_no_expiration_is_carried() -> None:
    assert has_expired({"DbUser": "awsuser"}) is False


def test_the_documented_bound_is_the_one_in_force() -> None:
    """Spelled out, so the number the docstring and commit message state is the one that holds.

    Every other assertion here compares the bound with itself, so changing it would keep them
    all green.
    """
    assert MAX_ENTRIES == 256


def test_is_bounded() -> None:
    cache: CredentialsCache = CredentialsCache()

    for i in range(MAX_ENTRIES + 50):
        cache["key-{}".format(i)] = _entry(15)

    assert len(cache) == MAX_ENTRIES


def test_evicts_the_least_recently_used_entry() -> None:
    cache: CredentialsCache = CredentialsCache(max_entries=2)
    cache["first"] = _entry(15)
    cache["second"] = _entry(15)

    # Reading "first" makes "second" the least recently used.
    cache.get("first")
    cache["third"] = _entry(15)

    assert "first" in cache
    assert "third" in cache
    assert "second" not in cache


def test_discards_expired_entries_when_storing() -> None:
    cache: CredentialsCache = CredentialsCache()
    cache["stale"] = _entry(-5)
    cache["live"] = _entry(15)

    # Storing any key sweeps the expired entry, so it does not hold a slot until evicted.
    cache["another"] = _entry(15)

    assert "stale" not in cache
    assert "live" in cache
    assert "another" in cache


def test_keeps_an_entry_with_no_expiration() -> None:
    cache: CredentialsCache = CredentialsCache()
    cache["no-expiration"] = {"DbUser": "awsuser"}
    cache["other"] = _entry(15)

    assert "no-expiration" in cache


@pytest.mark.parametrize("offset_minutes, still_held", [(-5, False), (15, True)])
def test_reads_a_zone_less_expiration_as_utc(offset_minutes: int, still_held: bool) -> None:
    """A naive expiration is read as UTC rather than compared as it stands.

    Comparing a naive datetime against an aware one raises TypeError, and that comparison runs
    while another entry is being stored. Without this, the raise would propagate out of the
    store and fail a connection that had already resolved its credentials - and would keep
    doing so, because the entry whose expiration cannot be read is also never discarded.
    """
    cache: CredentialsCache = CredentialsCache()
    # Built from UTC and then stripped of its zone, so the value means the same thing wherever
    # this runs. datetime.now() would be local time, which the cache reads as UTC, and the case
    # that is meant to be live or expired would flip with the build host's zone.
    naive: datetime.datetime = (
        datetime.datetime.now(tz=tzutc()) + datetime.timedelta(minutes=offset_minutes)
    ).replace(tzinfo=None)
    cache["zone-less"] = {"DbUser": "awsuser", "Expiration": naive}

    cache["other"] = _entry(15)

    assert ("zone-less" in cache) is still_held
    assert cache.get("other") is not None


def test_an_entry_being_replaced_is_not_swept() -> None:
    cache: CredentialsCache = CredentialsCache()
    cache["key"] = _entry(-5)
    cache["key"] = _entry(15)

    assert cache.get("key") is not None
    assert len(cache) == 1


def test_clear_and_popitem_still_work() -> None:
    # The integration tests drive the cache through the plain dict interface.
    cache: CredentialsCache = CredentialsCache()
    cache["key"] = _entry(15)

    assert len(cache) == 1
    cache.popitem()
    assert len(cache) == 0

    cache["key"] = _entry(15)
    cache.clear()
    assert len(cache) == 0
