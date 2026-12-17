import logging
import typing

import pytest  # type: ignore

from redshift_connector.plugin.common_credentials_provider import (
    CommonCredentialsProvider,
)
from redshift_connector.redshift_property import RedshiftProperty

# The auth token is the bearer credential used to authenticate to Amazon Redshift. It must
# never reach a log record. Regression tests for CWE-532, ticket P577934768.
AUTH_TOKEN: str = "SyntheticIdcAccessToken-DoNotLog-P577934768"


class StubCredentialsProvider(CommonCredentialsProvider):
    """Minimal concrete subclass: CommonCredentialsProvider.get_auth_token is abstract."""

    def __init__(self: "StubCredentialsProvider", token: typing.Optional[str] = AUTH_TOKEN) -> None:
        super().__init__()
        self.token = token

    def get_auth_token(self: "StubCredentialsProvider") -> str:
        return typing.cast(str, self.token)

    def get_cache_key(self: "StubCredentialsProvider") -> str:
        return "stub-cache-key"

    def check_required_parameters(self: "StubCredentialsProvider") -> None:
        pass


def make_stub_provider(token: typing.Optional[str] = AUTH_TOKEN) -> StubCredentialsProvider:
    provider: StubCredentialsProvider = StubCredentialsProvider(token=token)
    provider.add_parameter(RedshiftProperty())
    return provider


def test_refresh_does_not_log_auth_token(caplog) -> None:
    provider = make_stub_provider()

    with caplog.at_level(logging.DEBUG, logger="redshift_connector.plugin.common_credentials_provider"):
        provider.refresh()

    assert caplog.text, "expected debug log output to assert against"
    assert AUTH_TOKEN not in caplog.text
    assert "length={}".format(len(AUTH_TOKEN)) in caplog.text


def test_refresh_still_stores_the_real_token() -> None:
    # Masking is for logs only: the token itself must still reach the credential holder.
    provider = make_stub_provider()
    provider.disable_cache = True

    provider.refresh()

    assert provider.last_refreshed_credentials is not None
    assert provider.last_refreshed_credentials.access_token == AUTH_TOKEN


def test_refresh_logs_zero_length_for_missing_token(caplog) -> None:
    # The log statement runs before the None check, so it must tolerate a missing token
    # rather than raising TypeError on len(None).
    provider = make_stub_provider(token=None)

    with caplog.at_level(logging.DEBUG, logger="redshift_connector.plugin.common_credentials_provider"):
        with pytest.raises(Exception):
            provider.refresh()

    assert "length=0" in caplog.text
