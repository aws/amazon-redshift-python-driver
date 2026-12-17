"""
Builds the credential cache keys used by the authentication plugins.

A cache key must identify the full set of connection parameters that determine which
credentials a connection receives. Two requirements follow from that:

- The encoding must be unambiguous. Joining values together lets the boundary between two
  adjacent fields move, so ``"ab" + "c"`` and ``"a" + "bc"`` produce the same key, and a
  separator does not help when a value may itself contain the separator. Each component is
  therefore length-prefixed, and the length rather than the content delimits the field.

- Key components may include secrets such as passwords, client secrets and assertions. The
  encoding is hashed so those values are not retained as dictionary keys, and so the key stays
  a fixed size no matter how large the components are.
"""

import hashlib
import typing

if typing.TYPE_CHECKING:
    from hashlib import _Hash

#: Marks an absent component, which must not encode the same as an empty one.
_NULL_MARKER: bytes = b"\x00"

#: Marks a present scalar component, so that no value can encode as an absent one.
_VALUE_MARKER: bytes = b"\x01"

#: Marks a nested sequence, so that a sequence cannot encode as one of its own elements.
_SEQUENCE_MARKER: bytes = b"\x02"

#: Width, in bytes, of the length written ahead of every component. Fixed width so the length
#: itself cannot be confused with the bytes that follow it.
_LENGTH_WIDTH: int = 8

_DIGEST_NAME: str = "sha256"


def encode_cache_key(components: typing.Iterable[typing.Any]) -> str:
    """
    Encodes the given components into a cache key.

    :param components: the values that determine which credentials a connection receives.
        ``None`` entries are permitted and encode distinctly from empty strings. A ``list`` or
        ``tuple`` entry is encoded as a sequence, distinctly from any scalar.
    :type components: typing.Iterable[typing.Any]
    :return: a fixed-length hexadecimal key
    :rtype: str
    :raises TypeError: if passed a single string or bytes rather than a collection of components
    """
    digest: "_Hash" = hashlib.new(_DIGEST_NAME)
    _update(digest, _as_component_list(components))
    return digest.hexdigest()


def _as_component_list(components: typing.Iterable[typing.Any]) -> typing.List[typing.Any]:
    """
    Materializes a component sequence, rejecting the shapes that would encode misleadingly.

    :param components: the components to encode
    :type components: typing.Iterable[typing.Any]
    :return: the components as a list
    :rtype: typing.List[typing.Any]
    :raises TypeError: if passed a single string or bytes rather than a collection, or a
        collection whose iteration order is not stable
    """
    # A str is iterable, so passing one directly would silently encode it one character per
    # component - encode_cache_key("ab") would key the same as encode_cache_key(("a", "b")). Rejecting it means a
    # caller who means to key a single value has to say encode_cache_key((value,)).
    if isinstance(components, (str, bytes, bytearray)):
        raise TypeError("expected a collection of components, not a single {}".format(type(components).__name__))

    # Rejected here as well as per component, because the component list itself is a caller's to
    # choose: get_cache_key_components is meant to be overridden. Iterating a mapping yields its
    # keys, so a mapping would encode with its values dropped and two configurations differing
    # only in a value would key alike; a set's order varies with PYTHONHASHSEED, so the same
    # components would key differently in two processes.
    if isinstance(components, (set, frozenset, dict)):
        raise TypeError(
            "cache key components must be ordered; {} does not have a stable iteration "
            "order".format(type(components).__name__)
        )

    return list(components)


def encode_provider_key(
    provider: typing.Any,
    components: typing.Iterable[typing.Any],
    plugin_specific_key: typing.Any = "",
) -> str:
    """
    Encodes a provider's credential cache key from the three parts every plugin's key is made
    of: the provider class, the parameters that determine which credentials it resolves, and its
    plugin-specific contribution.

    The class participates so that two plugins configured with the same parameters do not share
    an entry. What the base classes share is this encoding, not the component list: each keeps
    its own, so a component added to one of them has to be added to the others in their own
    right.

    :param provider: the provider the key is being built for
    :type provider: typing.Any
    :param components: the credential-determining components, which may contain ``None`` entries
    :type components: typing.Iterable[typing.Any]
    :param plugin_specific_key: the provider's plugin-specific contribution to the key
    :type plugin_specific_key: typing.Any
    :return: a fixed-length hexadecimal key
    :rtype: str
    :raises TypeError: if ``components`` is a single string or bytes rather than a collection
    """
    provider_class: type = type(provider)
    qualified_name: str = "{}.{}".format(provider_class.__module__, provider_class.__qualname__)

    # Checked here as well as in encode_cache_key(), because get_cache_key_components() is meant to be
    # overridden: a subclass that returns a string instead of a list of components would
    # otherwise have it encoded one character at a time.
    return encode_cache_key((qualified_name, _as_component_list(components), plugin_specific_key))


def _update(digest: "_Hash", component: typing.Any, position: str = "") -> None:
    """
    Folds a single component into the digest.

    :param digest: the digest to update
    :type digest: _Hash
    :param component: the component to encode
    :type component: typing.Any
    :param position: where the component sits in the component list, used to name it if it is
        rejected. It is not encoded, so it has no bearing on the key.
    :type position: str
    """
    if component is None:
        digest.update(_NULL_MARKER)
        return

    if isinstance(component, (list, tuple)):
        digest.update(_SEQUENCE_MARKER)
        digest.update(len(component).to_bytes(_LENGTH_WIDTH, "big"))

        for index, element in enumerate(component):
            _update(digest, element, "{}[{}]".format(position, index))

        return

    # A set or dict would otherwise fall through to str() below, whose output depends on
    # iteration order and so, for strings, on PYTHONHASHSEED - the same components would key
    # differently in two processes. Rejected rather than sorted, because sorting a mixed-type
    # collection is not always possible; a caller with an unordered collection has to decide on
    # an order itself.
    if isinstance(component, (set, frozenset, dict)):
        raise TypeError(
            "cache key component {} must be ordered; {} does not have a stable iteration "
            "order".format(position or "<root>", type(component).__name__)
        )

    # The type participates alongside the value, because str() is not injective across types:
    # without it 900 and "900", or True and "True", would encode identically.
    component_type: type = type(component)
    type_name: bytes = "{}.{}".format(component_type.__module__, component_type.__qualname__).encode(
        "utf-8", "surrogatepass"
    )

    # Lone surrogates are encoded rather than rejected or replaced. A strict encode would raise
    # on them and a replacing one would map two different values onto the same bytes, which
    # would defeat the point of the length prefix.
    encoded: bytes = str(component).encode("utf-8", "surrogatepass")

    digest.update(_VALUE_MARKER)
    digest.update(len(type_name).to_bytes(_LENGTH_WIDTH, "big"))
    digest.update(type_name)
    digest.update(len(encoded).to_bytes(_LENGTH_WIDTH, "big"))
    digest.update(encoded)
