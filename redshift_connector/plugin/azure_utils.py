"""Shared utilities for Azure credential providers."""
import typing

from redshift_connector.error import InterfaceError


def validate_idp_partition(idp_partition: typing.Optional[str]) -> typing.Optional[str]:
    """Validate idp_partition parameter and return normalized value."""
    if idp_partition is not None:
        if not isinstance(idp_partition, str):
            raise InterfaceError("idp_partition must be a string")
        # Validate against allowed values
        valid_partitions = ["", "commercial", "us-gov", "cn"]
        normalized = idp_partition.strip().lower()
        if normalized not in valid_partitions:
            raise InterfaceError(
                f"idp_partition must be one of: {', '.join(repr(p) if p else 'empty string' for p in valid_partitions)}"
            )
    return idp_partition


#: Marks a partition that does not resolve to a host. A host name never contains ':', so a
#: value built with this prefix cannot be mistaken for one - in particular not for
#: MICROSOFT_COMMERCIAL_HOST, which an unresolvable partition would otherwise be able to name
#: verbatim and so key as if it had selected the commercial host.
UNRESOLVED_PARTITION_PREFIX: str = "unresolved-idp-partition:"


def requested_microsoft_idp_host(idp_partition: typing.Optional[str]) -> str:
    """Returns the Microsoft IdP host ``idp_partition`` selects, for use in a cache key.

    ``idp_partition`` is normalized before it is used to choose a host: it is trimmed and
    lowercased, and ``None`` or empty selects the commercial host. Keying on the raw value would
    therefore give unset, ``""``, ``commercial`` and ``COMMERCIAL`` four entries that all issue
    the same request.

    A value that does not resolve to a host is reported under
    :data:`UNRESOLVED_PARTITION_PREFIX` rather than allowed to raise, so that building a key
    never fails; the connection is rejected later, where the value is used. The callers all
    validate ``idp_partition`` when they accept it, so this is not reachable today.
    """
    from redshift_connector.plugin.plugin_utils import get_microsoft_idp_host

    try:
        return get_microsoft_idp_host(idp_partition)
    except InterfaceError:
        return "{}{}".format(UNRESOLVED_PARTITION_PREFIX, idp_partition)
