import datetime
import threading
import typing
from collections import OrderedDict

from dateutil.tz import tzutc

#: Maximum number of entries held. Entries are small, and a least-recently-used order keeps
#: a working set of this size available to an application serving many distinct end users
#: while the cache stays bounded.
MAX_ENTRIES: int = 256


def has_expired(value: typing.Any) -> bool:
    """
    Whether a cached credential's expiration has passed.

    Used by this cache when storing and by IamHelper when reading an entry back, so that both
    judge an expiration the same way.

    :param value: the cached value, a ``GetClusterCredentials`` style response
    :type value: typing.Any
    :return: True if the value carries an expiration that has passed, else False
    :rtype: bool
    """
    expiration: typing.Any = value.get("Expiration") if isinstance(value, dict) else None

    if not isinstance(expiration, datetime.datetime):
        return False

    if expiration.tzinfo is None:
        # A naive value is read as UTC. This runs while an entry is being stored, and a naive
        # against aware comparison raises TypeError, which would fail a connection that has
        # already resolved its credentials.
        expiration = expiration.replace(tzinfo=tzutc())

    return expiration < datetime.datetime.now(tz=tzutc())


class CredentialsCache(OrderedDict):
    """
    Bounded, least-recently-used store for the temporary credentials a connection resolves.

    This cache is a class attribute and so lives for as long as the module is loaded, shared
    by every connection in the process. An entry is held per distinct set of
    credential-determining parameters, so an application connecting on behalf of many end
    users produces many entries; without a bound none of them is ever released. Entries are
    evicted least-recently-used once the bound is reached, and entries that have expired are
    discarded as new ones are stored rather than waiting to be evicted.

    Reads and writes use the ``dict`` interface as before. The whole protocol is not preserved:
    the lock lives on the instance, so a deep copy or a pickle of this cache fails, and ``|``
    routes the other mapping into ``max_entries`` rather than merging. Nothing in the driver
    does any of those, and ``copy``, ``clear``, ``popitem`` and ``update`` behave normally.
    """

    def __init__(
        self,
        max_entries: int = MAX_ENTRIES,
        is_expired: typing.Callable[[typing.Any], bool] = has_expired,
    ) -> None:
        super().__init__()
        self._max_entries: int = max_entries
        self._is_expired: typing.Callable[[typing.Any], bool] = is_expired
        # A read reorders the queue and a write may purge and evict, so neither is a single
        # dict operation; connections share this instance.
        self._lock: threading.RLock = threading.RLock()

    def get(self, key: typing.Any, default: typing.Any = None) -> typing.Any:
        with self._lock:
            if key not in self:
                return default

            self.move_to_end(key)

            return self[key]

    def __setitem__(self, key: typing.Any, value: typing.Any) -> None:
        with self._lock:
            self._purge_expired(key)

            super().__setitem__(key, value)
            self.move_to_end(key)

            while len(self) > self._max_entries:
                super().popitem(last=False)

    def _purge_expired(self, kept_key: typing.Any) -> None:
        """
        Drop every expired entry other than the given key, which is about to be replaced.

        :param kept_key: the key being stored
        :type kept_key: typing.Any
        """
        expired: typing.List[typing.Any] = [key for key in self if key != kept_key and self._is_expired(self[key])]

        for key in expired:
            del self[key]
