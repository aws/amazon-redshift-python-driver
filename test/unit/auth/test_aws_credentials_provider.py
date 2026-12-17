import typing
from unittest.mock import MagicMock, patch

import pytest  # type: ignore

from redshift_connector import InterfaceError
from redshift_connector.auth.aws_credentials_provider import (
    AWSCredentialsProvider,
    AWSDirectCredentialsHolder,
)
from redshift_connector.credentials_holder import AWSProfileCredentialsHolder
from redshift_connector.redshift_property import RedshiftProperty
from redshift_connector.utils.cache_key_encoder import encode_provider_key


def _make_aws_credentials_obj_with_profile() -> AWSCredentialsProvider:
    cred_provider: AWSCredentialsProvider = AWSCredentialsProvider()
    rp: RedshiftProperty = RedshiftProperty()
    profile_name: str = "myProfile"

    rp.profile = profile_name

    cred_provider.add_parameter(rp)
    return cred_provider


def _make_aws_credentials_obj_with_credentials() -> AWSCredentialsProvider:
    cred_provider: AWSCredentialsProvider = AWSCredentialsProvider()
    rp: RedshiftProperty = RedshiftProperty()
    access_key_id: str = "my_access"
    secret_key: str = "my_secret"
    session_token: str = "my_session"

    rp.access_key_id = access_key_id
    rp.secret_access_key = secret_key
    rp.session_token = session_token

    cred_provider.add_parameter(rp)
    return cred_provider


def test_create_aws_credentials_provider_with_profile() -> None:
    cred_provider: AWSCredentialsProvider = _make_aws_credentials_obj_with_profile()
    assert cred_provider.profile == "myProfile"
    assert cred_provider.access_key_id is None
    assert cred_provider.secret_access_key is None
    assert cred_provider.session_token is None


def test_create_aws_credentials_provider_with_credentials() -> None:
    cred_provider: AWSCredentialsProvider = _make_aws_credentials_obj_with_credentials()
    assert cred_provider.profile is None
    assert cred_provider.access_key_id == "my_access"
    assert cred_provider.secret_access_key == "my_secret"
    assert cred_provider.session_token == "my_session"


def test_get_cache_key_with_profile() -> None:
    cred_provider: AWSCredentialsProvider = _make_aws_credentials_obj_with_profile()
    assert cred_provider.get_cache_key() == encode_provider_key(cred_provider, ("myProfile",))


def test_get_cache_key_with_credentials() -> None:
    cred_provider: AWSCredentialsProvider = _make_aws_credentials_obj_with_credentials()
    assert cred_provider.get_cache_key() == encode_provider_key(cred_provider, ("my_access", "my_secret", "my_session"))


def test_get_cache_key_covers_every_credential_component() -> None:
    """A session is built from all three values, so all three must select the cache entry."""
    base: AWSCredentialsProvider = _make_aws_credentials_obj_with_credentials()

    for attribute in ("access_key_id", "secret_access_key", "session_token"):
        other: AWSCredentialsProvider = _make_aws_credentials_obj_with_credentials()
        setattr(other, attribute, "other_value")

        assert other.get_cache_key() != base.get_cache_key(), attribute


def test_get_cache_key_retains_no_credential_in_clear() -> None:
    cred_provider: AWSCredentialsProvider = _make_aws_credentials_obj_with_credentials()
    key: str = cred_provider.get_cache_key()

    assert len(key) == 64
    int(key, 16)

    for secret in ("my_access", "my_secret", "my_session"):
        assert secret not in key


def test_get_cache_key_keys_on_the_profile_whenever_one_was_supplied() -> None:
    """refresh() prefers any supplied profile, so the key must describe that same session."""
    cred_provider: AWSCredentialsProvider = AWSCredentialsProvider()
    properties: RedshiftProperty = RedshiftProperty()
    properties.profile = ""
    properties.access_key_id = "my_access"
    properties.secret_access_key = "my_secret"
    cred_provider.add_parameter(properties)

    assert cred_provider.get_cache_key() == encode_provider_key(cred_provider, ("",))


def test_get_cache_key_distinguishes_profile_from_access_key() -> None:
    """A profile name and an access key id are different parameters, so they key differently."""
    with_profile: AWSCredentialsProvider = AWSCredentialsProvider()
    profile_props: RedshiftProperty = RedshiftProperty()
    profile_props.profile = "shared"
    with_profile.add_parameter(profile_props)

    with_keys: AWSCredentialsProvider = AWSCredentialsProvider()
    key_props: RedshiftProperty = RedshiftProperty()
    key_props.access_key_id = "shared"
    with_keys.add_parameter(key_props)

    assert with_profile.get_cache_key() != with_keys.get_cache_key()


def test_get_credentials_checks_cache_first(mocker) -> None:
    mocked_credential_holder = MagicMock()

    def mock_set_cache(cp: AWSCredentialsProvider, key: str = "tomato") -> None:
        cp.cache[key] = mocked_credential_holder  # type: ignore

    cred_provider: AWSCredentialsProvider = AWSCredentialsProvider()
    mocker.patch("redshift_connector.auth.AWSCredentialsProvider.get_cache_key", return_value="tomato")

    with patch("redshift_connector.auth.AWSCredentialsProvider.refresh") as mocked_refresh:
        mocked_refresh.side_effect = mock_set_cache(cred_provider)  # type: ignore
        get_cache_key_spy = mocker.spy(cred_provider, "get_cache_key")

        assert cred_provider.get_credentials() == mocked_credential_holder

        assert get_cache_key_spy.called is True
        assert get_cache_key_spy.call_count == 1


def test_get_credentials_refresh_error_is_raised(mocker) -> None:
    cred_provider: AWSCredentialsProvider = AWSCredentialsProvider()
    mocker.patch("redshift_connector.auth.AWSCredentialsProvider.get_cache_key", return_value="tomato")
    expected_exception = "Refreshing IdP credentials failed"

    with patch("redshift_connector.auth.AWSCredentialsProvider.refresh") as mocked_refresh:
        mocked_refresh.side_effect = Exception(expected_exception)

        with pytest.raises(InterfaceError, match=expected_exception):
            cred_provider.get_credentials()


def test_refresh_uses_profile_if_present(mocker) -> None:
    cred_provider: AWSCredentialsProvider = _make_aws_credentials_obj_with_profile()
    mocked_boto_session: MagicMock = MagicMock()

    with patch("boto3.Session", return_value=mocked_boto_session):
        cred_provider.refresh()

        cache_key: str = cred_provider.get_cache_key()

        assert cache_key in cred_provider.cache
        assert isinstance(cred_provider.cache[cache_key], AWSProfileCredentialsHolder)
        assert typing.cast(AWSProfileCredentialsHolder, cred_provider.cache[cache_key]).profile == "myProfile"


def test_refresh_uses_credentials_if_present(mocker) -> None:
    cred_provider: AWSCredentialsProvider = _make_aws_credentials_obj_with_credentials()
    mocked_boto_session: MagicMock = MagicMock()

    with patch("boto3.Session", return_value=mocked_boto_session):
        cred_provider.refresh()

        cache_key: str = cred_provider.get_cache_key()

        assert cache_key in cred_provider.cache
        assert isinstance(cred_provider.cache[cache_key], AWSDirectCredentialsHolder)
        assert typing.cast(AWSDirectCredentialsHolder, cred_provider.cache[cache_key]).access_key_id == "my_access"
        assert typing.cast(AWSDirectCredentialsHolder, cred_provider.cache[cache_key]).secret_access_key == "my_secret"
        assert typing.cast(AWSDirectCredentialsHolder, cred_provider.cache[cache_key]).session_token == "my_session"
