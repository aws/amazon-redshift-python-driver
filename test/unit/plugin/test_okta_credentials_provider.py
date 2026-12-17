import json
import logging
import typing
from unittest.mock import MagicMock, Mock, patch

import pytest  # type: ignore
import requests

from redshift_connector import InterfaceError, RedshiftProperty
from redshift_connector.plugin import OktaCredentialsProvider
from redshift_connector.plugin.credential_provider_constants import okta_headers


def make_valid_okta_credentials_provider() -> typing.Tuple[OktaCredentialsProvider, RedshiftProperty]:
    rp: RedshiftProperty = RedshiftProperty()
    rp.user_name = "AzureDiamond"
    rp.password = "hunter2"
    rp.idp_host = "test_idp_host"
    rp.app_id = "test_app_id"
    rp.app_name = "test_app_name"
    ocp: OktaCredentialsProvider = OktaCredentialsProvider()
    ocp.add_parameter(rp)
    return ocp, rp


def test_add_parameter_sets_okta_specific() -> None:
    ocp, rp = make_valid_okta_credentials_provider()

    assert ocp.app_id == rp.app_id
    assert ocp.app_name == rp.app_name


@pytest.mark.parametrize("value", [None, ""])
def test_get_saml_assertion_missing_app_id_should_fail(value) -> None:
    ocp, _ = make_valid_okta_credentials_provider()
    ocp.app_id = value

    with pytest.raises(InterfaceError, match="Missing required connection property: app_id"):
        ocp.get_saml_assertion()


def test_get_saml_assertion_should_call_okta_authentication(mocker) -> None:
    ocp, _ = make_valid_okta_credentials_provider()
    mocked_session_token: str = "my_first_session_token"
    mocker.patch(
        "redshift_connector.plugin.OktaCredentialsProvider.okta_authentication",
        return_value=mocked_session_token,
    )
    mocker.patch(
        "redshift_connector.plugin.OktaCredentialsProvider.handle_saml_assertion",
        return_value=None,
    )

    spy_okta_authentication = mocker.spy(OktaCredentialsProvider, "okta_authentication")
    spy_handle_saml_assertion = mocker.spy(OktaCredentialsProvider, "handle_saml_assertion")

    ocp.get_saml_assertion()

    assert spy_okta_authentication.called
    assert spy_okta_authentication.call_count == 1

    assert spy_handle_saml_assertion.called
    assert spy_handle_saml_assertion.call_count == 1
    assert spy_handle_saml_assertion.call_args[0][0] == mocked_session_token


@pytest.mark.parametrize(
    "error",
    [
        requests.exceptions.HTTPError,
        requests.exceptions.Timeout,
        requests.exceptions.TooManyRedirects,
        requests.exceptions.RequestException,
    ],
)
def test_okta_authentication_request_fails_should_fail(mocker, error) -> None:
    ocp, _ = make_valid_okta_credentials_provider()

    with patch("requests.post") as mock_request:
        mock_request.side_effect = error
        with pytest.raises(InterfaceError):
            ocp.okta_authentication()


def test_okta_authentication_no_status_in_response_should_fail(mocker) -> None:
    ocp, _ = make_valid_okta_credentials_provider()
    MockRequest: MagicMock = MagicMock()
    MockRequest.raise_for_status.return_value = None
    MockRequest.json.return_value = {"animal": "raccoon"}

    mocker.patch("requests.post", return_value=MockRequest)

    with pytest.raises(InterfaceError) as e:
        ocp.okta_authentication()
    assert "Request for authentication with Okta IdP failed. The status key was missing." in str(e.value)


def test_okta_authentication_not_success_status_in_response_should_fail(mocker) -> None:
    ocp, _ = make_valid_okta_credentials_provider()
    MockRequest: MagicMock = MagicMock()
    MockRequest.raise_for_status.return_value = None
    MockRequest.json.return_value = {"status": "FAILURE"}

    mocker.patch("requests.post", return_value=MockRequest)

    with pytest.raises(InterfaceError) as e:
        ocp.okta_authentication()
    assert (
        "Request for authentication with Okta IdP failed due to a unsuccessful status in the authentication response payload"
        in str(e.value)
    )


def test_okta_authentication_should_return_session_token(mocker) -> None:
    ocp, _ = make_valid_okta_credentials_provider()
    MockRequest: MagicMock = MagicMock()
    MockRequest.raise_for_status.return_value = None
    mocked_session_token: str = "my_first_session_token"
    MockRequest.json.return_value = {"status": "SUCCESS", "sessionToken": mocked_session_token}

    mocker.patch("requests.post", return_value=MockRequest)

    assert ocp.okta_authentication() == mocked_session_token


def test_okta_authentication_payload_is_correct(mocker) -> None:
    ocp, _ = make_valid_okta_credentials_provider()
    MockRequest: MagicMock = MagicMock()
    MockRequest.raise_for_status.return_value = None

    mocked_session_token: str = "my_first_session_token"
    MockRequest.json.return_value = {"status": "SUCCESS", "sessionToken": mocked_session_token}

    mocker.patch("requests.post", return_value=MockRequest)
    spy = mocker.spy(requests, "post")

    ocp.okta_authentication()
    assert spy.called
    assert spy.call_count == 1

    assert spy.call_args[0][0] == "https://{host}/api/v1/authn".format(host=ocp.idp_host)

    payload: typing.Dict = json.loads(spy.call_args[1]["data"])

    assert payload["username"] == ocp.user_name
    assert payload["password"] == ocp.password
    assert spy.call_args[1]["headers"] == okta_headers


@pytest.mark.parametrize(
    "error",
    [
        requests.exceptions.HTTPError,
        requests.exceptions.Timeout,
        requests.exceptions.TooManyRedirects,
        requests.exceptions.RequestException,
    ],
)
def test_handle_saml_assertion_request_fails_should_fail(mocker, error) -> None:
    ocp, _ = make_valid_okta_credentials_provider()

    with patch("requests.get") as mock_request:
        mock_request.side_effect = error
        with pytest.raises(InterfaceError):
            ocp.handle_saml_assertion("test")


def test_handle_saml_assertion_valid_html_response_should_success(mocker) -> None:
    ocp, _ = make_valid_okta_credentials_provider()
    MockRequest: MagicMock = MagicMock()
    MockRequest.raise_for_status.return_value = None
    mocked_saml_response: str = "my_first_saml_response"
    MockRequest.text = '<html><body><input name="SAMLResponse" type="hidden" value="{}"/><input name="RelayState" type="hidden" value=""/></body></html>'.format(
        mocked_saml_response
    )
    mocker.patch("requests.get", return_value=MockRequest)

    assert ocp.handle_saml_assertion("test") == mocked_saml_response


@pytest.mark.parametrize(
    "data",
    ["<html></html>", None, "", '<html><body><input name="RelayState" type="hidden" value=""/></body></html>'],
)
def test_handle_saml_assertion_invalid_html_response_should_fail(mocker, data) -> None:
    ocp, _ = make_valid_okta_credentials_provider()
    MockRequest: MagicMock = MagicMock()
    MockRequest.raise_for_status.return_value = None
    MockRequest.text = data
    mocker.patch("requests.get", return_value=MockRequest)

    with pytest.raises(InterfaceError):
        ocp.handle_saml_assertion("test")


# Regression tests (CWE-532): the Okta onetimetoken query parameter must not reach any
# log record or exception message.
OKTA_SESSION_TOKEN: str = "SyntheticOktaSessionToken-DoNotLog"


def test_handle_saml_assertion_does_not_log_session_token(mocker, caplog) -> None:
    ocp, _ = make_valid_okta_credentials_provider()
    MockRequest: MagicMock = MagicMock()
    MockRequest.raise_for_status.return_value = None
    MockRequest.text = '<html><body><input name="SAMLResponse" type="hidden" value="x"/></body></html>'
    mocker.patch("requests.get", return_value=MockRequest)

    with caplog.at_level("DEBUG", logger="redshift_connector.plugin.okta_credentials_provider"):
        ocp.handle_saml_assertion(OKTA_SESSION_TOKEN)

    assert caplog.text, "expected debug log output to assert against"
    assert OKTA_SESSION_TOKEN not in caplog.text
    assert "onetimetoken=***" in caplog.text


def test_handle_saml_assertion_still_requests_the_unmasked_url(mocker) -> None:
    # Masking is for logs and errors only: the real token must still be sent to Okta.
    ocp, _ = make_valid_okta_credentials_provider()
    MockRequest: MagicMock = MagicMock()
    MockRequest.raise_for_status.return_value = None
    MockRequest.text = '<html><body><input name="SAMLResponse" type="hidden" value="x"/></body></html>'
    spy = mocker.patch("requests.get", return_value=MockRequest)

    ocp.handle_saml_assertion(OKTA_SESSION_TOKEN)

    assert "onetimetoken={}".format(OKTA_SESSION_TOKEN) in spy.call_args[0][0]


@pytest.mark.parametrize(
    "error",
    [
        requests.exceptions.HTTPError,
        requests.exceptions.Timeout,
        requests.exceptions.TooManyRedirects,
        requests.exceptions.RequestException,
    ],
)
def test_handle_saml_assertion_request_failure_does_not_leak_session_token(mocker, caplog, error) -> None:
    # A requests exception message embeds the full request URL, so the raised error
    # carries the token irrespective of log level.
    ocp, _ = make_valid_okta_credentials_provider()
    message: str = "401 Client Error for url: https://test_idp_host/home/a/b?onetimetoken={}".format(OKTA_SESSION_TOKEN)

    with patch("requests.get") as mock_request:
        mock_request.side_effect = error(message)
        with caplog.at_level("DEBUG", logger="redshift_connector.plugin.okta_credentials_provider"):
            with pytest.raises(InterfaceError) as ex:
                ocp.handle_saml_assertion(OKTA_SESSION_TOKEN)

    assert OKTA_SESSION_TOKEN not in str(ex.value)
    assert OKTA_SESSION_TOKEN not in caplog.text


def test_handle_saml_assertion_invalid_url_does_not_leak_session_token(mocker) -> None:
    ocp, _ = make_valid_okta_credentials_provider()
    ocp.idp_host = "not a valid host"

    with pytest.raises(InterfaceError) as ex:
        ocp.handle_saml_assertion(OKTA_SESSION_TOKEN)

    assert "invalid web address" in str(ex.value)
    assert OKTA_SESSION_TOKEN not in str(ex.value)


@pytest.mark.parametrize(
    "error",
    [
        requests.exceptions.HTTPError,
        requests.exceptions.Timeout,
        requests.exceptions.TooManyRedirects,
        requests.exceptions.RequestException,
    ],
)
def test_handle_saml_assertion_failure_token_absent_from_traceback(error) -> None:
    # The chained cause carries the unmasked URL and a traceback prints it, so the token
    # must be absent from the whole rendered traceback, not just from str(exception).
    import traceback

    ocp, _ = make_valid_okta_credentials_provider()
    message: str = "401 Client Error for url: https://test_idp_host/home/a/b?onetimetoken={}".format(OKTA_SESSION_TOKEN)

    with patch("requests.get") as mock_request:
        mock_request.side_effect = error(message)
        try:
            ocp.handle_saml_assertion(OKTA_SESSION_TOKEN)
        except InterfaceError:
            rendered = traceback.format_exc()

    assert OKTA_SESSION_TOKEN not in rendered


def test_handle_saml_assertion_invalid_url_token_absent_from_traceback() -> None:
    import traceback

    ocp, _ = make_valid_okta_credentials_provider()
    ocp.idp_host = "not a valid host"

    try:
        ocp.handle_saml_assertion(OKTA_SESSION_TOKEN)
    except InterfaceError:
        rendered = traceback.format_exc()

    assert OKTA_SESSION_TOKEN not in rendered


def test_handle_saml_assertion_masks_http_client_logs(mocker, caplog) -> None:
    # The HTTP client logs request URLs at DEBUG, so the driver must mask its records too.
    ocp, _ = make_valid_okta_credentials_provider()
    MockRequest: MagicMock = MagicMock()
    MockRequest.raise_for_status.return_value = None
    MockRequest.text = '<html><body><input name="SAMLResponse" type="hidden" value="x"/></body></html>'

    urllib3_logger = logging.getLogger("urllib3.connectionpool")
    retry_logger = logging.getLogger("urllib3.util.retry")
    connection_logger = logging.getLogger("urllib3.connection")
    filters_before = {lg.name: list(lg.filters) for lg in (urllib3_logger, retry_logger, connection_logger)}

    def log_like_urllib3(*args, **kwargs):
        urllib3_logger.debug(
            '%s "%s %s HTTP/1.1" %s %s',
            "https://test_idp_host:443",
            "GET",
            "/home/a/b?onetimetoken={}".format(OKTA_SESSION_TOKEN),
            200,
            None,
        )
        # urllib3.util.retry logs the URL it is retrying on its own logger
        retry_logger.debug(
            "Incremented Retry for (url='%s'): %r",
            "/home/a/b?onetimetoken={}".format(OKTA_SESSION_TOKEN),
            None,
        )
        # urllib3 2.x logs the URL on its connection logger when response headers cannot be parsed
        connection_logger.warning(
            "Failed to parse headers (url=%s): %s",
            "https://test_idp_host:443/home/a/b?onetimetoken={}".format(OKTA_SESSION_TOKEN),
            "bad header",
        )
        return MockRequest

    mocker.patch("requests.get", side_effect=log_like_urllib3)

    with caplog.at_level(logging.DEBUG):
        ocp.handle_saml_assertion(OKTA_SESSION_TOKEN)

    http_client_records = [record for record in caplog.records if record.name.startswith("urllib3.")]
    assert len(http_client_records) == 3, "expected the connectionpool, retry and connection records"
    for record in http_client_records:
        assert OKTA_SESSION_TOKEN not in record.getMessage()
        assert "onetimetoken=***" in record.getMessage()
    assert OKTA_SESSION_TOKEN not in caplog.text
    # the filter must not be left installed on loggers the driver does not own
    for lg in (urllib3_logger, retry_logger, connection_logger):
        assert lg.filters == filters_before[lg.name]


@pytest.mark.parametrize(
    "error",
    [
        requests.exceptions.HTTPError,
        requests.exceptions.Timeout,
        requests.exceptions.TooManyRedirects,
        requests.exceptions.RequestException,
    ],
)
def test_handle_saml_assertion_failure_has_no_cause_or_context(error) -> None:
    # The original exception carries the unmasked URL, so it must not be reachable from the
    # raised one, whether through __cause__ or through __context__.
    ocp, _ = make_valid_okta_credentials_provider()

    with patch("requests.get") as mock_request:
        mock_request.side_effect = error("failed for url: https://test_idp_host/a?onetimetoken=TOK")
        with pytest.raises(InterfaceError) as ex:
            ocp.handle_saml_assertion(OKTA_SESSION_TOKEN)

    assert ex.value.__cause__ is None
    assert ex.value.__context__ is None


def test_handle_saml_assertion_invalid_url_has_no_cause_or_context() -> None:
    ocp, _ = make_valid_okta_credentials_provider()
    ocp.idp_host = "not a valid host"

    with pytest.raises(InterfaceError) as ex:
        ocp.handle_saml_assertion(OKTA_SESSION_TOKEN)

    assert ex.value.__cause__ is None
    assert ex.value.__context__ is None


@pytest.mark.parametrize(
    "message_template",
    [
        "failed for url: https://test_idp_host/a?onetimetoken={token}",
        # the redirect repeats the credential under another parameter name
        "failed for url: https://test_idp_host/a?sessionToken={token}&x=1",
    ],
)
def test_handle_saml_assertion_masks_token_containing_delimiters(message_template) -> None:
    token: str = "abc&def;ghi"
    ocp, _ = make_valid_okta_credentials_provider()

    with patch("requests.get") as mock_request:
        mock_request.side_effect = requests.exceptions.HTTPError(message_template.format(token=token))
        with pytest.raises(InterfaceError) as ex:
            ocp.handle_saml_assertion(token)

    for fragment in ("abc", "def", "ghi"):
        assert fragment not in str(ex.value)


def test_handle_saml_assertion_passes_session_token_to_http_client_log_filter(mocker, caplog) -> None:
    # The parameter pattern cannot mask a token with a delimiter that a redirect repeats under
    # another name; only the exact value passed to the filter can.
    token: str = "abc&def"
    ocp, _ = make_valid_okta_credentials_provider()
    MockRequest: MagicMock = MagicMock()
    MockRequest.raise_for_status.return_value = None
    MockRequest.text = '<html><body><input name="SAMLResponse" type="hidden" value="x"/></body></html>'
    urllib3_logger = logging.getLogger("urllib3.connectionpool")

    def log_like_urllib3(*args, **kwargs):
        urllib3_logger.debug('%s "GET %s HTTP/1.1" %s', "https://test_idp_host:443", "/a?sessionToken=" + token, 200)
        return MockRequest

    mocker.patch("requests.get", side_effect=log_like_urllib3)

    with caplog.at_level(logging.DEBUG):
        ocp.handle_saml_assertion(token)

    records = [record for record in caplog.records if record.name == "urllib3.connectionpool"]
    assert len(records) == 1
    assert "abc" not in records[0].getMessage()
    assert "def" not in records[0].getMessage()
    assert "sessionToken=***" in records[0].getMessage()


def test_handle_saml_assertion_masks_url_encoded_token_in_error() -> None:
    token: str = "ab%cd"
    ocp, _ = make_valid_okta_credentials_provider()

    with patch("requests.get") as mock_request:
        mock_request.side_effect = requests.exceptions.HTTPError("failed for url: https://idp/a?sessionToken=ab%25cd")
        with pytest.raises(InterfaceError) as ex:
            ocp.handle_saml_assertion(token)

    assert "ab%25cd" not in str(ex.value)
    assert "ab%cd" not in str(ex.value)
