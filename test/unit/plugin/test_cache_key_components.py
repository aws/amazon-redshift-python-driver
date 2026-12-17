"""Verifies that every plugin's credential cache key covers the parameters it is built from.

A cache key must identify the full set of connection parameters that decide which credentials a
connection receives. These tests drive each plugin through ``add_parameter`` and check three
things: the key is stable, every credential-determining parameter changes it, and parameters
that cannot change which credentials are resolved do not change it.
"""

import typing
from unittest.mock import MagicMock, patch

import pytest  # type: ignore
import requests

from redshift_connector.auth.aws_credentials_provider import AWSCredentialsProvider
from redshift_connector.error import InterfaceError
from redshift_connector.plugin import (
    AdfsCredentialsProvider,
    AzureCredentialsProvider,
    BasicJwtCredentialsProvider,
    BrowserAzureCredentialsProvider,
    BrowserAzureOAuth2CredentialsProvider,
    BrowserIdcAuthPlugin,
    BrowserSamlCredentialsProvider,
    OktaCredentialsProvider,
    PingCredentialsProvider,
)
from redshift_connector.plugin.azure_utils import (
    UNRESOLVED_PARTITION_PREFIX,
    requested_microsoft_idp_host,
)
from redshift_connector.plugin.idp_token_auth_plugin import IdpTokenAuthPlugin
from redshift_connector.plugin.plugin_utils import MICROSOFT_COMMERCIAL_HOST
from redshift_connector.redshift_property import RedshiftProperty
from redshift_connector.utils.cache_key_encoder import encode_provider_key

#: Connection properties every plugin below is given, so that each case differs only in the
#: parameter under test. Values are chosen to be valid for every plugin: idp_partition must be
#: one of the accepted partitions, and the Identity Center plugins validate issuer_url.
BASE_PROPERTIES: typing.Dict[str, typing.Any] = {
    "user_name": "AzureDiamond",
    "password": "hunter2",
    "idp_host": "idp.example.com",
    "idpPort": 443,
    "duration": 900,
    "preferred_role": "arn:aws:iam::123456789012:role/role-one",
    "db_user": "dbuser",
    "region": "us-east-1",
    "principal": "arn:aws:iam::123456789012:saml-provider/provider-one",
    "ssl_insecure": False,
    "app_id": "app-one",
    "app_name": "application_one",
    "partner_sp_id": "sp-one",
    "login_to_rp": "urn:amazon:webservices",
    "login_url": "https://idp.example.com/login",
    "idp_tenant": "tenant-one",
    "client_id": "client-one",
    "client_secret": "secret-one",
    "idp_partition": "commercial",
    "scope": "scope-one",
    "provider_name": "provider-one",
    "role_session_name": "session-one",
    "web_identity_token": "token-one",
    "issuer_url": "https://identitycenter.example.com/start",
    "idc_region": "us-east-1",
    "idc_client_display_name": "display-one",
    "token": "idc-token-one",
    "token_type": "ACCESS_TOKEN",
    "access_key_id": "access-one",
    "secret_access_key": "secret-key-one",
    "session_token": "session-token-one",
    "endpoint_url": "https://redshift.us-east-1.amazonaws.com",
    "host": "cluster-one.abc123.us-east-1.redshift.amazonaws.com",
    "cluster_identifier": "cluster-one",
    "serverless_work_group": "workgroup-one",
    "is_serverless": False,
    "idp_response_timeout": 120,
    "listen_port": 7890,
}

#: Alternative values used when varying a parameter. Each must be a value the plugin accepts.
ALTERNATIVE_VALUES: typing.Dict[str, typing.Any] = {
    "idpPort": 8443,
    "duration": 1800,
    "ssl_insecure": True,
    "idp_partition": "us-gov",
    "idp_response_timeout": 240,
    "listen_port": 7891,
    "serverless_work_group": "workgroup-two",
    "is_serverless": True,
}

#: The parameters each plugin's key must cover. A plugin inherits the entries of its base
#: class, which are listed once under the base and spliced in below.
SAML_BASE_PARAMETERS: typing.List[str] = [
    "user_name",
    "password",
    "idp_host",
    "idpPort",
    "duration",
    "preferred_role",
    "db_user",
    "region",
    "principal",
    "ssl_insecure",
]

JWT_BASE_PARAMETERS: typing.List[str] = [
    "provider_name",
    "role_session_name",
    "ssl_insecure",
]

#: Parameters that are normalized before they reach the key, so that unsetting them is
#: equivalent to supplying the value they default to rather than being a distinct key. The
#: normalization is covered by its own tests below.
NORMALIZED_PARAMETERS: typing.Set[str] = {"idp_partition"}

#: plugin class -> (parameters the key must cover, parameters the key must ignore)
PLUGIN_KEY_PARAMETERS: typing.Dict[type, typing.Tuple[typing.List[str], typing.List[str]]] = {
    OktaCredentialsProvider: (SAML_BASE_PARAMETERS + ["app_id", "app_name"], []),
    PingCredentialsProvider: (SAML_BASE_PARAMETERS + ["partner_sp_id"], []),
    AdfsCredentialsProvider: (SAML_BASE_PARAMETERS + ["login_to_rp"], []),
    BrowserSamlCredentialsProvider: (
        SAML_BASE_PARAMETERS + ["login_url"],
        # Configure the local listener that receives the response rather than selecting which
        # response is returned.
        ["idp_response_timeout", "listen_port"],
    ),
    AzureCredentialsProvider: (
        SAML_BASE_PARAMETERS + ["idp_tenant", "client_id", "client_secret", "idp_partition"],
        [],
    ),
    BrowserAzureCredentialsProvider: (
        SAML_BASE_PARAMETERS + ["idp_tenant", "client_id", "idp_partition"],
        ["idp_response_timeout"],
    ),
    BasicJwtCredentialsProvider: (JWT_BASE_PARAMETERS + ["web_identity_token"], []),
    BrowserAzureOAuth2CredentialsProvider: (
        JWT_BASE_PARAMETERS + ["idp_tenant", "client_id", "idp_partition", "scope"],
        ["idp_response_timeout", "listen_port"],
    ),
    BrowserIdcAuthPlugin: (
        ["issuer_url", "idc_region", "idc_client_display_name"],
        ["listen_port", "idp_response_timeout"],
    ),
    IdpTokenAuthPlugin: (
        [
            "token",
            "access_key_id",
            "secret_access_key",
            "session_token",
            "endpoint_url",
            "region",
            "host",
            "cluster_identifier",
            # The minted token is scoped to the cluster or workgroup the host resolves to, and
            # the flag decides which of the two is used.
            "serverless_work_group",
            "is_serverless",
        ],
        # Labels the token for the startup message rather than deciding which token is minted.
        ["token_type"],
    ),
}


def _make_properties(**overrides: typing.Any) -> RedshiftProperty:
    properties: RedshiftProperty = RedshiftProperty()

    for name, value in BASE_PROPERTIES.items():
        setattr(properties, name, value)

    for name, value in overrides.items():
        setattr(properties, name, value)

    return properties


def _make_provider(plugin: type, **overrides: typing.Any):
    provider = plugin()
    provider.add_parameter(_make_properties(**overrides))
    return provider


def _alternative_value(parameter: str) -> typing.Any:
    if parameter in ALTERNATIVE_VALUES:
        return ALTERNATIVE_VALUES[parameter]

    return "{}-alternative".format(BASE_PROPERTIES[parameter])


def _parameter_cases() -> typing.List[typing.Tuple[type, str]]:
    return [(plugin, parameter) for plugin, (covered, _) in PLUGIN_KEY_PARAMETERS.items() for parameter in covered]


def _ignored_parameter_cases() -> typing.List[typing.Tuple[type, str]]:
    return [(plugin, parameter) for plugin, (_, ignored) in PLUGIN_KEY_PARAMETERS.items() for parameter in ignored]


@pytest.mark.parametrize("plugin", list(PLUGIN_KEY_PARAMETERS))
def test_cache_key_is_stable_for_identical_parameters(plugin: type) -> None:
    assert _make_provider(plugin).get_cache_key() == _make_provider(plugin).get_cache_key()


@pytest.mark.parametrize("plugin", list(PLUGIN_KEY_PARAMETERS))
def test_cache_key_is_a_fixed_length_digest(plugin: type) -> None:
    key: str = _make_provider(plugin).get_cache_key()
    assert len(key) == 64
    int(key, 16)


@pytest.mark.parametrize("plugin, parameter", _parameter_cases())
def test_cache_key_covers_credential_determining_parameter(plugin: type, parameter: str) -> None:
    baseline: str = _make_provider(plugin).get_cache_key()
    varied: str = _make_provider(plugin, **{parameter: _alternative_value(parameter)}).get_cache_key()

    assert varied != baseline


@pytest.mark.parametrize("plugin, parameter", _ignored_parameter_cases())
def test_cache_key_ignores_parameter_that_cannot_select_credentials(plugin: type, parameter: str) -> None:
    baseline: str = _make_provider(plugin).get_cache_key()
    varied: str = _make_provider(plugin, **{parameter: _alternative_value(parameter)}).get_cache_key()

    assert varied == baseline


@pytest.mark.parametrize("plugin", list(PLUGIN_KEY_PARAMETERS))
def test_cache_key_covers_an_absent_parameter_distinctly(plugin: type) -> None:
    """Unsetting a parameter must not produce the key of some other set of parameters."""
    covered, _ = PLUGIN_KEY_PARAMETERS[plugin]
    unsettable: typing.List[str] = [
        parameter
        for parameter in covered
        if parameter not in NORMALIZED_PARAMETERS and isinstance(BASE_PROPERTIES[parameter], str)
    ]
    keys: typing.Set[str] = {_make_provider(plugin).get_cache_key()}

    for parameter in unsettable:
        keys.add(_make_provider(plugin, **{parameter: None}).get_cache_key())

    assert len(keys) == 1 + len(unsettable)


def test_different_plugins_with_identical_parameters_do_not_collide() -> None:
    keys: typing.Dict[str, type] = {}

    for plugin in PLUGIN_KEY_PARAMETERS:
        key: str = _make_provider(plugin).get_cache_key()
        assert key not in keys, "{} collides with {}".format(plugin.__name__, keys.get(key))
        keys[key] = plugin


def test_no_credential_appears_in_a_plugin_cache_key_in_clear() -> None:
    for plugin in PLUGIN_KEY_PARAMETERS:
        key: str = _make_provider(plugin).get_cache_key()

        for secret in ("hunter2", "secret-one", "token-one", "idc-token-one", "secret-key-one", "session-token-one"):
            assert secret not in key, plugin.__name__


@pytest.mark.parametrize(
    "plugin, first, second",
    [
        # Two parameters that sit next to each other in the key. Moving a character from one to
        # the other must not produce the same key, so neither can absorb its neighbour.
        (OktaCredentialsProvider, {"app_id": "ab", "app_name": "c"}, {"app_id": "a", "app_name": "bc"}),
        (
            AzureCredentialsProvider,
            {"idp_tenant": "ab", "client_id": "c"},
            {"idp_tenant": "a", "client_id": "bc"},
        ),
        (
            BrowserIdcAuthPlugin,
            {"issuer_url": "https://a.example.com/ab", "idc_region": "c"},
            {"issuer_url": "https://a.example.com/a", "idc_region": "bc"},
        ),
        (
            IdpTokenAuthPlugin,
            {"access_key_id": "ab", "secret_access_key": "c"},
            {"access_key_id": "a", "secret_access_key": "bc"},
        ),
    ],
)
def test_adjacent_parameters_cannot_absorb_one_another(
    plugin: type, first: typing.Dict[str, str], second: typing.Dict[str, str]
) -> None:
    assert _make_provider(plugin, **first).get_cache_key() != _make_provider(plugin, **second).get_cache_key()


def test_browser_idc_register_client_cache_key_covers_registration_parameters() -> None:
    """The registration request is built from all four, so all four must select the entry."""
    baseline: str = _make_provider(BrowserIdcAuthPlugin).get_register_client_cache_key()

    for parameter in ("issuer_url", "idc_region", "listen_port", "idc_client_display_name"):
        varied: str = _make_provider(
            BrowserIdcAuthPlugin, **{parameter: _alternative_value(parameter)}
        ).get_register_client_cache_key()

        assert varied != baseline, parameter


def test_browser_idc_register_client_cache_key_is_unambiguous() -> None:
    """An issuer URL contains ':', which a joined key would use as its own separator."""
    first: str = _make_provider(
        BrowserIdcAuthPlugin, issuer_url="https://a.example.com/x", idc_region="us-east-1"
    ).get_register_client_cache_key()
    second: str = _make_provider(
        BrowserIdcAuthPlugin, issuer_url="https://a.example.com/x:us-east-1", idc_region=""
    ).get_register_client_cache_key()

    assert first != second


def test_ping_default_partner_sp_id_keys_the_same_as_the_explicit_default() -> None:
    """The key describes the request that is actually made, so the default is not a second entry."""
    defaulted = _make_provider(PingCredentialsProvider, partner_sp_id=None)
    explicit = _make_provider(PingCredentialsProvider, partner_sp_id=PingCredentialsProvider.DEFAULT_PARTNER_SP_ID)

    assert defaulted.get_cache_key() == explicit.get_cache_key()


def test_ping_cache_key_is_unchanged_by_resolving_the_requested_partner_sp_id() -> None:
    """The requested value is not written back, so the store and lookup keys stay the same."""
    provider = _make_provider(PingCredentialsProvider, partner_sp_id=None)
    before: str = provider.get_cache_key()

    assert provider.get_requested_partner_sp_id() == PingCredentialsProvider.DEFAULT_PARTNER_SP_ID
    assert provider.partner_sp_id is None
    assert provider.get_cache_key() == before


def test_ping_cache_key_is_unchanged_by_requesting_the_assertion() -> None:
    """The key is built before get_saml_assertion and again after, to store the result.

    get_saml_assertion is where the default used to be written back over partner_sp_id, which
    would move the key between those two points. The request is failed immediately, because the
    write-back happened before the first call went out.
    """
    provider = _make_provider(PingCredentialsProvider, partner_sp_id=None)
    before: str = provider.get_cache_key()

    failing_session = MagicMock()
    failing_session.__enter__ = MagicMock(return_value=failing_session)
    failing_session.__exit__ = MagicMock(return_value=False)
    failing_session.get.side_effect = requests.exceptions.Timeout("no network in unit tests")

    with patch("requests.Session", return_value=failing_session):
        with pytest.raises(InterfaceError):
            provider.get_saml_assertion()

    assert failing_session.get.called
    assert provider.partner_sp_id is None
    assert provider.get_cache_key() == before

    # The request still carries the default, which is applied where the URL is built rather than
    # written back onto the field the key reads. Spelled out rather than built from
    # DEFAULT_PARTNER_SP_ID, so a typo in that constant fails here instead of comparing with
    # itself and passing.
    requested_url: str = failing_session.get.call_args[0][0]
    assert "PartnerSpId=urn%3Aamazon%3Awebservices" in requested_url


def test_ping_sends_an_explicit_partner_spid_unchanged() -> None:
    provider = _make_provider(PingCredentialsProvider, partner_sp_id="urn:example:sp")

    failing_session = MagicMock()
    failing_session.__enter__ = MagicMock(return_value=failing_session)
    failing_session.__exit__ = MagicMock(return_value=False)
    failing_session.get.side_effect = requests.exceptions.Timeout("no network in unit tests")

    with patch("requests.Session", return_value=failing_session):
        with pytest.raises(InterfaceError):
            provider.get_saml_assertion()

    # The URL is built by plain substitution, so the value goes out exactly as supplied.
    requested_url: str = failing_session.get.call_args[0][0]
    assert "PartnerSpId=urn:example:sp" in requested_url


def test_ping_sends_an_empty_partner_spid_rather_than_the_default() -> None:
    """The default applies only when partner_spid is unset, not when it is set to empty.

    ``get_requested_partner_sp_id`` tests ``is None``; a falsy test would send the default here
    instead, which is a different request from the one the caller asked for.
    """
    provider = _make_provider(PingCredentialsProvider, partner_sp_id="")

    failing_session = MagicMock()
    failing_session.__enter__ = MagicMock(return_value=failing_session)
    failing_session.__exit__ = MagicMock(return_value=False)
    failing_session.get.side_effect = requests.exceptions.Timeout("no network in unit tests")

    with patch("requests.Session", return_value=failing_session):
        with pytest.raises(InterfaceError):
            provider.get_saml_assertion()

    requested_url: str = failing_session.get.call_args[0][0]
    assert "PartnerSpId=&" in requested_url or requested_url.endswith("PartnerSpId=")
    assert "urn%3Aamazon%3Awebservices" not in requested_url


@pytest.mark.parametrize(
    "plugin",
    [AzureCredentialsProvider, BrowserAzureCredentialsProvider, BrowserAzureOAuth2CredentialsProvider],
)
def test_azure_idp_partition_keys_on_the_selected_host(plugin: type) -> None:
    """Values that select the same host share an entry; values that do not, do not."""
    commercial: typing.Set[str] = {
        _make_provider(plugin, idp_partition=value).get_cache_key()
        for value in (None, "", "commercial", "COMMERCIAL", " commercial ")
    }

    assert len(commercial) == 1
    assert _make_provider(plugin, idp_partition="us-gov").get_cache_key() not in commercial


@pytest.mark.parametrize(
    "plugin", [AzureCredentialsProvider, BrowserAzureCredentialsProvider, BrowserAzureOAuth2CredentialsProvider]
)
def test_azure_partition_naming_a_host_does_not_key_as_that_host(plugin: type) -> None:
    """A partition that does not resolve must not be able to name a host it did not select."""
    provider = _make_provider(plugin)
    provider.idp_partition = MICROSOFT_COMMERCIAL_HOST

    commercial: str = _make_provider(plugin, idp_partition="commercial").get_cache_key()

    assert provider.get_cache_key() != commercial


def test_unresolved_partition_is_reported_outside_the_host_namespace() -> None:
    resolved: str = requested_microsoft_idp_host("commercial")
    unresolved: str = requested_microsoft_idp_host(MICROSOFT_COMMERCIAL_HOST)

    assert resolved == MICROSOFT_COMMERCIAL_HOST
    assert unresolved != resolved
    assert unresolved.startswith(UNRESOLVED_PARTITION_PREFIX)
    # A host name never contains ':', so the two namespaces cannot overlap.
    assert ":" in UNRESOLVED_PARTITION_PREFIX
    assert ":" not in resolved


def test_browser_azure_cache_key_survives_the_listener_being_bound() -> None:
    """get_listen_socket assigns listen_port partway through refresh().

    The key is taken before refresh() and used again to store the result, so it has to be
    unaffected by that assignment or the store would not be found by the read that follows it.
    """
    provider = _make_provider(BrowserAzureCredentialsProvider)
    before: str = provider.get_cache_key()

    listen_socket = provider.get_listen_socket()
    try:
        assert provider.listen_port != BASE_PROPERTIES["listen_port"]
        assert provider.get_cache_key() == before
    finally:
        listen_socket.close()


def test_browser_azure_oauth2_cache_key_survives_the_listener_being_bound() -> None:
    """This plugin has its own get_listen_socket that assigns listen_port, as above."""
    provider = _make_provider(BrowserAzureOAuth2CredentialsProvider)
    before: str = provider.get_cache_key()

    listen_socket = provider.get_listen_socket()
    try:
        assert provider.listen_port != BASE_PROPERTIES["listen_port"]
        assert provider.get_cache_key() == before
    finally:
        listen_socket.close()


def test_idp_token_cache_key_is_taken_from_a_snapshot_not_the_live_properties() -> None:
    """The key must not depend on when it was asked for.

    This plugin keeps a reference to the caller's RedshiftProperty so the token-resolving paths
    can read the cluster context as it ends up. The key is built from the values captured in
    add_parameter instead, so later writes to that object cannot move it.
    """
    properties: RedshiftProperty = _make_properties()
    provider = IdpTokenAuthPlugin()
    provider.add_parameter(properties)

    before: str = provider.get_cache_key()

    properties.host = "cluster-two.abc123.us-east-1.redshift.amazonaws.com"
    properties.cluster_identifier = "cluster-two"
    properties.serverless_work_group = "workgroup-two"
    # Flipped too, because it selects which of the values above the key reads: a key built
    # from the live properties rather than the snapshot would still match without this.
    properties.is_serverless = not properties._is_serverless

    assert provider.redshift_property is properties
    assert provider.get_cache_key() == before


def test_aws_credentials_provider_keys_on_its_own_class() -> None:
    """The class component is what keeps this provider's keys apart from the plugins'."""
    aws_provider: AWSCredentialsProvider = AWSCredentialsProvider()
    aws_provider.add_parameter(_make_properties())

    plugin_keys: typing.Set[str] = {_make_provider(plugin).get_cache_key() for plugin in PLUGIN_KEY_PARAMETERS}

    assert aws_provider.get_cache_key() not in plugin_keys
    # No profile is supplied here, so the access keys are what the session is built from.
    # Pinning the component list is what makes this more than a restatement of the digests
    # being distinct.
    assert aws_provider.get_cache_key() == encode_provider_key(
        aws_provider,
        (
            BASE_PROPERTIES["access_key_id"],
            BASE_PROPERTIES["secret_access_key"],
            BASE_PROPERTIES["session_token"],
        ),
    )
