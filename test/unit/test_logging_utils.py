import logging

import pytest  # type: ignore

from redshift_connector import RedshiftProperty
from redshift_connector.utils.logging_utils import (
    SensitiveUrlParameterFilter,
    mask_secure_info_in_props,
    mask_sensitive_url_parameters,
    redact_sensitive_url_parameters,
)

secret_rp_values = (
    "password",
    "access_key_id",
    "session_token",
    "secret_access_key",
    "client_id",
    "client_secret",
    "web_identity_token",
)


@pytest.mark.parametrize("rp_arg", secret_rp_values)
def test_mask_secure_info_in_props_obscures_secret_value(rp_arg) -> None:
    rp: RedshiftProperty = RedshiftProperty()
    secret_value: str = "SECRET_VALUE"
    rp.put(rp_arg, secret_value)
    result = mask_secure_info_in_props(rp)
    assert result.__getattribute__(rp_arg) != secret_value


def test_mask_secure_info_in_props_no_info() -> None:
    assert mask_secure_info_in_props(None) is None  # type: ignore


# CWE-532: credential bearing query parameters must not be logged.
mask_url_cases = (
    # (input, must not contain, must contain)
    (
        "https://idp/home/amazon_aws/app?onetimetoken=SECRET",
        "SECRET",
        "onetimetoken=***",
    ),
    # value masked but surrounding parameters preserved
    (
        "https://idp/home/a/b?onetimetoken=SECRET&RelayState=keepme",
        "SECRET",
        "RelayState=keepme",
    ),
    # a requests exception message embeds the full URL
    (
        "401 Client Error: Unauthorized for url: https://idp/home/a/b?onetimetoken=SECRET",
        "SECRET",
        "401 Client Error",
    ),
    # parameter names are matched case insensitively
    ("https://idp/home/a/b?ONETIMETOKEN=SECRET", "SECRET", "***"),
)


@pytest.mark.parametrize("text,forbidden,expected", mask_url_cases)
def test_mask_sensitive_url_parameters_masks_credentials(text, forbidden, expected) -> None:
    result = mask_sensitive_url_parameters(text)
    assert forbidden not in result
    assert expected in result


unaffected_urls = (
    "https://idp/api/v1/authn",
    "https://idp/home/amazon_aws/app",
    "https://idp/oauth2/authorize?client_id=abc&state=xyz",
)


@pytest.mark.parametrize("url", unaffected_urls)
def test_mask_sensitive_url_parameters_leaves_other_urls_unchanged(url) -> None:
    assert mask_sensitive_url_parameters(url) == url


def test_mask_sensitive_url_parameters_does_not_match_longer_parameter_names() -> None:
    url = "https://idp/a?xonetimetoken=KEEP"
    assert mask_sensitive_url_parameters(url) == url


def test_mask_sensitive_url_parameters_discloses_nothing_when_masking_fails() -> None:
    class Unprintable:
        def __str__(self) -> str:
            raise RuntimeError("cannot render")

    assert mask_sensitive_url_parameters(Unprintable()) == "***"


@pytest.mark.parametrize(
    "text",
    [
        "https://idp/a?onetimetoken=abc&def",  # the value contains a delimiter
        "https://idp/a?sessionToken=abc&def",  # the credential is repeated under another name
        "no url here: abc&def",
    ],
)
def test_mask_sensitive_url_parameters_masks_secret_values(text) -> None:
    result = mask_sensitive_url_parameters(text, ("abc&def",))
    assert "abc" not in result
    assert "def" not in result
    assert "***" in result


@pytest.mark.parametrize(
    "secret,encoded",
    [
        ("ab%cd", "ab%25cd"),
        ("ab cd", "ab%20cd"),
        ("ab cd", "ab+cd"),
        ("a&b/c", "a%26b%2Fc"),
    ],
)
def test_mask_sensitive_url_parameters_masks_url_encoded_secret_values(secret, encoded) -> None:
    result = mask_sensitive_url_parameters("https://idp/a?sessionToken={}&x=1".format(encoded), (secret,))
    assert result == "https://idp/a?sessionToken=***&x=1"


def test_mask_sensitive_url_parameters_ignores_empty_secret_values() -> None:
    assert mask_sensitive_url_parameters("https://idp/a", ("",)) == "https://idp/a"


@pytest.mark.parametrize("value", [None, 12345, b"bytes", object()])
def test_mask_sensitive_url_parameters_accepts_non_str(value) -> None:
    # Masking sits on logging and error paths, so it must never raise.
    assert isinstance(mask_sensitive_url_parameters(value), str)


# Punctuation directly after the value must survive masking, so error text such as
# "... with url: /a?onetimetoken=TOK (Caused by ...)" stays intact.
delimiter_cases = (
    ("(https://idp/a?onetimetoken=TOK)", "(https://idp/a?onetimetoken=***)"),
    ("[https://idp/a?onetimetoken=TOK]", "[https://idp/a?onetimetoken=***]"),
    ("https://idp/a?onetimetoken=TOK;next=1", "https://idp/a?onetimetoken=***;next=1"),
    ("https://idp/a?onetimetoken=TOK,more", "https://idp/a?onetimetoken=***,more"),
    ("https://idp/a?onetimetoken=TOK&next=1", "https://idp/a?onetimetoken=***&next=1"),
    ('{"url": "https://idp/a?onetimetoken=TOK"}', '{"url": "https://idp/a?onetimetoken=***"}'),
    ("'https://idp/a?onetimetoken=TOK'", "'https://idp/a?onetimetoken=***'"),
    ("<https://idp/a?onetimetoken=TOK>", "<https://idp/a?onetimetoken=***>"),
    ("{https://idp/a?onetimetoken=TOK}", "{https://idp/a?onetimetoken=***}"),
)


@pytest.mark.parametrize("text,expected", delimiter_cases)
def test_mask_sensitive_url_parameters_preserves_trailing_delimiters(text, expected) -> None:
    assert mask_sensitive_url_parameters(text) == expected


def test_sensitive_url_parameter_filter_masks_msg_and_args() -> None:
    log_filter = SensitiveUrlParameterFilter()
    record = logging.LogRecord(
        name="urllib3.connectionpool",
        level=logging.DEBUG,
        pathname=__file__,
        lineno=1,
        msg='%s "GET %s HTTP/1.1" %s',
        args=("https://idp:443", "/home/a/b?onetimetoken=TOK", 200),
        exc_info=None,
    )

    assert log_filter.filter(record) is True
    assert "TOK" not in record.getMessage()
    assert "onetimetoken=***" in record.getMessage()
    # non-str args are left untouched
    assert record.args[2] == 200


def test_sensitive_url_parameter_filter_masks_secret_value_in_msg_and_args() -> None:
    log_filter = SensitiveUrlParameterFilter(secret_values=("abc&def",))
    record = logging.LogRecord(
        name="urllib3.connection",
        level=logging.WARNING,
        pathname=__file__,
        lineno=1,
        msg="Failed to parse headers for abc&def (url=%s) %s",
        args=("https://idp/a?sessionToken=abc&def", 200),
        exc_info=None,
    )

    assert log_filter.filter(record) is True
    assert "abc" not in record.msg
    assert "abc" not in record.getMessage()
    assert record.args[1] == 200


def test_sensitive_url_parameter_filter_masks_secret_value_in_dict_args() -> None:
    log_filter = SensitiveUrlParameterFilter(secret_values=("abc&def",))
    record = logging.LogRecord(
        name="urllib3.connection",
        level=logging.WARNING,
        pathname=__file__,
        lineno=1,
        msg="requesting %(url)s",
        args=({"url": "https://idp/a?sessionToken=abc&def", "status": 200},),
        exc_info=None,
    )
    assert isinstance(record.args, dict)

    assert log_filter.filter(record) is True
    assert record.getMessage() == "requesting https://idp/a?sessionToken=***"
    assert record.args["status"] == 200


def test_sensitive_url_parameter_filter_masks_dict_args() -> None:
    log_filter = SensitiveUrlParameterFilter()
    record = logging.LogRecord(
        name="urllib3.connectionpool",
        level=logging.DEBUG,
        pathname=__file__,
        lineno=1,
        msg="requesting %(url)s",
        # logging passes mapping style args as a 1-tuple and unwraps it onto record.args,
        # so build the record the way Logger._log does rather than passing a bare dict.
        args=({"url": "https://idp/a?onetimetoken=TOK"},),
        exc_info=None,
    )
    assert isinstance(record.args, dict)

    assert log_filter.filter(record) is True
    assert "TOK" not in record.getMessage()


def test_redact_sensitive_url_parameters_masks_then_uninstalls(caplog) -> None:
    logger = logging.getLogger("test_redact_target")
    filters_before = list(logger.filters)

    with caplog.at_level(logging.DEBUG, logger="test_redact_target"):
        with redact_sensitive_url_parameters("test_redact_target"):
            logger.debug("GET %s", "https://idp/a?onetimetoken=TOK")
        # the filter must not outlive the block, so this record is NOT masked
        logger.debug("GET %s", "https://idp/a?onetimetoken=TOK")

    masked, unmasked = caplog.records[0].getMessage(), caplog.records[1].getMessage()
    assert "TOK" not in masked
    assert "onetimetoken=***" in masked
    assert "onetimetoken=TOK" in unmasked
    assert logger.filters == filters_before, "filter leaked past the context manager"


def test_redact_sensitive_url_parameters_covers_every_named_logger(caplog) -> None:
    # A filter on a logger does not apply to records propagated from its children, so each
    # logger has to be named. Guards against covering one and missing a sibling.
    first = logging.getLogger("test_redact_a.child")
    second = logging.getLogger("test_redact_b.child")
    first_before, second_before = list(first.filters), list(second.filters)

    with caplog.at_level(logging.DEBUG):
        with redact_sensitive_url_parameters("test_redact_a.child", "test_redact_b.child"):
            first.debug("GET %s", "https://idp/a?onetimetoken=TOK")
            second.debug("retrying %s", "https://idp/a?onetimetoken=TOK")

    assert len(caplog.records) == 2
    for record in caplog.records:
        assert "TOK" not in record.getMessage()
        assert "onetimetoken=***" in record.getMessage()
    assert first.filters == first_before
    assert second.filters == second_before


def test_redact_sensitive_url_parameters_removes_filter_if_installation_fails(mocker) -> None:
    first = logging.getLogger("test_redact_c")
    second = logging.getLogger("test_redact_d")
    first_before = list(first.filters)
    mocker.patch.object(second, "addFilter", side_effect=RuntimeError("boom"))

    with pytest.raises(RuntimeError):
        with redact_sensitive_url_parameters("test_redact_c", "test_redact_d"):
            pass

    assert first.filters == first_before
