import base64
import typing
from test.unit.plugin.data import saml_response_data
from unittest.mock import MagicMock, patch

import pytest  # type: ignore

from redshift_connector import InterfaceError, RedshiftProperty
from redshift_connector.credentials_holder import CredentialsHolder
from redshift_connector.plugin import SamlCredentialsProvider


@patch.multiple(SamlCredentialsProvider, __abstractmethods__=set())
def make_valid_saml_credentials_provider() -> typing.Tuple[SamlCredentialsProvider, RedshiftProperty]:
    rp: RedshiftProperty = RedshiftProperty()
    rp.user_name = "AzureDiamond"
    rp.password = "hunter2"
    scp: SamlCredentialsProvider = SamlCredentialsProvider()  # type: ignore
    scp.add_parameter(rp)
    return scp, rp


def test_default_parameters_saml_credentials_provider() -> None:
    acp, _ = make_valid_saml_credentials_provider()
    assert acp.ssl_insecure == False
    assert acp.do_verify_ssl_cert() == True


def test_get_cache_key_format_as_expected() -> None:
    scp, _ = make_valid_saml_credentials_provider()
    cache_key: str = scp.get_cache_key()

    # A fixed-length hexadecimal digest, so no component can appear in the key as supplied,
    # whatever its length. The absence of this password follows from the alphabet rather than
    # from the digest, since a non-hexadecimal string cannot appear in hexadecimal output; what
    # pins the digest is test_cache_key_encoder.py, which holds the key at 64 characters for
    # inputs far longer than that.
    assert len(cache_key) == 64
    int(cache_key, 16)
    assert typing.cast(str, scp.password) == "hunter2"
    assert typing.cast(str, scp.password) not in cache_key

    assert scp.get_cache_key() == cache_key


@pytest.mark.parametrize(
    "attribute, value",
    [
        ("user_name", "someone_else"),
        ("password", "correct horse"),
        ("idp_host", "other.example.com"),
        ("idpPort", 8443),
        ("duration", 1800),
        ("preferred_role", "arn:aws:iam::123456789012:role/other"),
        ("db_user", "other_db_user"),
        ("region", "us-west-2"),
        ("principal", "arn:aws:iam::123456789012:saml-provider/other"),
        ("ssl_insecure", True),
    ],
)
def test_get_cache_key_covers_each_base_component(attribute: str, value: typing.Any) -> None:
    """Every component the base class contributes has to move the key on its own."""
    baseline, _ = make_valid_saml_credentials_provider()
    varied, _ = make_valid_saml_credentials_provider()
    setattr(varied, attribute, value)

    assert varied.get_cache_key() != baseline.get_cache_key()


def test_get_credentials_uses_cache_when_exists(mocker) -> None:
    scp, _ = make_valid_saml_credentials_provider()
    mock_credentials = MagicMock()
    mock_credentials.is_expired.return_value = False
    scp.cache[scp.get_cache_key()] = mock_credentials

    spy = mocker.spy(SamlCredentialsProvider, "refresh")

    assert scp.get_credentials() == mock_credentials
    assert spy.called is False


def test_get_credentials_calls_refresh_when_cache_expired(mocker) -> None:
    scp, _ = make_valid_saml_credentials_provider()
    mock_credentials = MagicMock()
    mock_credentials.is_expired.return_value = True
    scp.cache[scp.get_cache_key()] = mock_credentials

    mocker.patch("redshift_connector.plugin.SamlCredentialsProvider.refresh", return_value=None)
    spy = mocker.spy(SamlCredentialsProvider, "refresh")

    scp.get_credentials()

    assert spy.called
    assert spy.call_count == 1


def test_get_credentials_sets_db_user_when_present(mocker) -> None:
    scp, _ = make_valid_saml_credentials_provider()
    mocked_db_user: str = "test_db_user"
    scp.db_user = mocked_db_user
    mock_credentials = MagicMock()
    mock_credentials.is_expired.return_value = True
    mock_credentials.metadata = MagicMock()
    scp.cache[scp.get_cache_key()] = mock_credentials

    mocker.patch("redshift_connector.plugin.SamlCredentialsProvider.refresh", return_value=None)
    spy = mocker.spy(mock_credentials.metadata, "set_db_user")

    scp.get_credentials()

    assert spy.called
    assert spy.call_count == 1
    assert spy.call_args[0][0] == mocked_db_user


def test_refresh_get_saml_assertion_fails(mocker) -> None:
    scp, _ = make_valid_saml_credentials_provider()

    with patch("redshift_connector.plugin.SamlCredentialsProvider.get_saml_assertion") as mocked_get_saml_assertion:
        mocked_get_saml_assertion.side_effect = Exception("bad robot")

        with pytest.raises(InterfaceError, match="Failed to get SAML assertion"):
            scp.refresh()


def test_refresh_saml_assertion_missing_role_should_fail(mocker) -> None:
    scp, _ = make_valid_saml_credentials_provider()
    mocked_data: str = "test"
    mocker.patch("redshift_connector.plugin.SamlCredentialsProvider.get_saml_assertion", return_value=mocked_data)

    with pytest.raises(
        InterfaceError,
        match="No roles were found in SAML assertion. Please verify IdP configuration provides ARNs in the SAML https://aws.amazon.com/SAML/Attributes/Role Attribute.",
    ):
        scp.refresh()


def test_refresh_saml_assertion_passed_to_boto(mocker) -> None:
    scp, _ = make_valid_saml_credentials_provider()
    mocker.patch(
        "redshift_connector.plugin.SamlCredentialsProvider.get_saml_assertion",
        return_value=base64.b64encode(saml_response_data.saml_response),
    )

    mocked_response: typing.Dict[str, typing.Any] = {
        "Credentials": {"Expiration": "test_expiry", "Things": "much data", "Other Things": "more data"}
    }

    mocked_boto = MagicMock()
    mocked_boto_response = MagicMock()
    mocked_boto_response.return_value = mocked_response
    mocked_boto.assume_role_with_saml = mocked_boto_response

    credential_holder_spy = mocker.spy(CredentialsHolder, "__init__")

    mocker.patch("boto3.client", return_value=mocked_boto)

    scp.refresh()
    assert credential_holder_spy.called
    assert credential_holder_spy.call_count == 1
    assert credential_holder_spy.call_args[0][1] == mocked_response["Credentials"]
