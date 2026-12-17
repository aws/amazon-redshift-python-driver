import typing

import pytest  # type: ignore

from redshift_connector.utils.cache_key_encoder import encode_cache_key, encode_provider_key


class Alpha:
    pass


class Beta:
    pass


def test_encode_is_stable_for_identical_input() -> None:
    assert encode_cache_key(("a", "b", None, 1)) == encode_cache_key(("a", "b", None, 1))


def test_encode_returns_a_fixed_length_hex_digest() -> None:
    for components in ((), ("a",), ("a" * 10000, "b" * 10000)):
        key: str = encode_cache_key(components)
        assert len(key) == 64
        int(key, 16)


@pytest.mark.parametrize(
    "left, right",
    [
        # The boundary between two adjacent fields cannot move, so no value can absorb its
        # neighbour.
        (("ab", "c"), ("a", "bc")),
        (("", "abc"), ("abc", "")),
        (("a;b", "c"), ("a", "b;c")),
        (("a", "b", "c"), ("abc",)),
        # An absent component is distinct from an empty one.
        ((None,), ("",)),
        ((None, "a"), ("", "a")),
        # A missing component is distinct from a present one, so a shorter sequence cannot
        # encode as a longer one.
        (("a",), ("a", "")),
        (("a",), ("a", None)),
        # The type name written ahead of each value is length-prefixed in its own right, so a
        # value carrying that text cannot stand in for where the next component begins.
        (("a builtins.str b", "c"), ("a", "b builtins.str c")),
        (("builtins.str", "a"), ("builtins.stra",)),
    ],
)
def test_encode_is_unambiguous(left: typing.Tuple, right: typing.Tuple) -> None:
    assert encode_cache_key(left) != encode_cache_key(right)


def test_encode_accepts_an_iterator() -> None:
    assert encode_cache_key(iter(("a", "b"))) == encode_cache_key(("a", "b"))


@pytest.mark.parametrize("single", ["ab", b"ab", bytearray(b"ab")])
def test_encode_rejects_a_single_string_rather_than_encoding_it_per_character(single: typing.Any) -> None:
    """A str is iterable, so accepting one would key "ab" the same as ("a", "b")."""
    with pytest.raises(TypeError, match="collection of components"):
        encode_cache_key(single)


@pytest.mark.parametrize("single", ["ab", b"ab", bytearray(b"ab")])
def test_encode_provider_key_rejects_a_single_string_for_its_components(single: typing.Any) -> None:
    """get_cache_key_components is meant to be overridden, so this path needs the guard too."""
    with pytest.raises(TypeError, match="collection of components"):
        encode_provider_key(Alpha(), single)


@pytest.mark.parametrize("unordered", [{"a", "b"}, frozenset(("a", "b")), {"a": "b"}])
def test_encode_rejects_an_unordered_component(unordered: typing.Any) -> None:
    """str() of a set depends on iteration order, so it would key differently per process."""
    with pytest.raises(TypeError, match="ordered"):
        encode_cache_key((unordered,))


@pytest.mark.parametrize("unordered", [{"a", "b"}, frozenset(("a", "b")), {"a": "b"}])
def test_encode_rejects_an_unordered_component_list(unordered: typing.Any) -> None:
    """The component list itself has to be rejected, not only a component within it.

    ``get_cache_key_components`` is the documented override point, so a caller can hand this a
    mapping or a set. Iterating a mapping yields its keys, so it would encode with its values
    dropped: without this, ``encode_cache_key({"x": 1})``, ``encode_cache_key({"x": 2})`` and ``encode_cache_key(["x"])`` all
    produced one key, and two configurations differing only in a value shared an entry.
    """
    with pytest.raises(TypeError, match="ordered"):
        encode_cache_key(unordered)

    with pytest.raises(TypeError, match="ordered"):
        encode_provider_key(Alpha(), unordered)


def test_encode_distinguishes_a_nested_sequence_from_its_elements() -> None:
    assert encode_cache_key((["a", "b"],)) != encode_cache_key(("a", "b"))
    assert encode_cache_key((["a", "b"],)) != encode_cache_key(("ab",))
    assert encode_cache_key((["a", "b"],)) == encode_cache_key((("a", "b"),))


def test_encode_distinguishes_sequence_element_order() -> None:
    assert encode_cache_key((["a", "b"],)) != encode_cache_key((["b", "a"],))


def test_encode_distinguishes_an_empty_sequence_from_an_absent_one() -> None:
    assert encode_cache_key(([],)) != encode_cache_key((None,))
    assert encode_cache_key(([],)) != encode_cache_key(("",))


def test_encode_handles_values_a_byte_charset_could_not_represent() -> None:
    """A lone surrogate is encoded rather than replaced, so two values do not collide."""
    assert encode_cache_key(("\ud800",)) != encode_cache_key(("\ud801",))
    assert encode_cache_key(("\ud800",)) == encode_cache_key(("\ud800",))


def test_encode_handles_non_string_components() -> None:
    assert encode_cache_key((900,)) == encode_cache_key((900,))
    assert encode_cache_key((900,)) != encode_cache_key((901,))
    assert encode_cache_key((True,)) != encode_cache_key((False,))
    assert encode_cache_key((True,)) != encode_cache_key((None,))


@pytest.mark.parametrize(
    "typed, as_string",
    [
        (900, "900"),
        (True, "True"),
        (False, "False"),
        (0, "0"),
        (1.5, "1.5"),
    ],
)
def test_encode_distinguishes_a_value_from_its_string_form(typed: typing.Any, as_string: str) -> None:
    """str() is not injective across types, so the type takes part in the key alongside it."""
    assert encode_cache_key((typed,)) != encode_cache_key((as_string,))


def test_encode_distinguishes_values_whose_string_forms_are_identical() -> None:
    """The type is what separates these; str() alone cannot.

    An int subclass stringifies to the same text as the int it wraps, so this fails if the type
    stops taking part in the digest. ``1`` versus ``True`` would not do: their string forms
    already differ, so that pair passes with or without the type. A plain subclass rather than
    an IntEnum, whose str() returns the member name below Python 3.11 and the number from 3.11
    on, so the premise would hold on only some supported versions.
    """

    class Shade(int):
        pass

    assert str(Shade(1)) == str(1)
    assert encode_cache_key((Shade(1),)) != encode_cache_key((1,))


def test_encode_provider_key_is_stable_for_identical_input() -> None:
    assert encode_provider_key(Alpha(), ("a",), "b") == encode_provider_key(Alpha(), ("a",), "b")


def test_encode_provider_key_distinguishes_provider_classes() -> None:
    """Two providers configured with the same parameters must not share an entry."""
    assert encode_provider_key(Alpha(), ("a",), "b") != encode_provider_key(Beta(), ("a",), "b")


def test_encode_provider_key_separates_components_from_plugin_specific_key() -> None:
    assert encode_provider_key(Alpha(), ("a",), "b") != encode_provider_key(Alpha(), ("a", "b"), "")
    assert encode_provider_key(Alpha(), (), "ab") != encode_provider_key(Alpha(), ("a",), "b")


def test_encode_provider_key_defaults_the_plugin_specific_key() -> None:
    assert encode_provider_key(Alpha(), ("a",)) == encode_provider_key(Alpha(), ("a",), "")


def test_encode_provider_key_retains_no_component_in_clear() -> None:
    key: str = encode_provider_key(Alpha(), ("hunter2",), "s3kr3t")
    assert "hunter2" not in key
    assert "s3kr3t" not in key
    assert len(key) == 64
