import contextlib
import copy
import logging
import re
import socket
import typing
import urllib.parse

if typing.TYPE_CHECKING:
    from redshift_connector import RedshiftProperty


def make_divider_block() -> str:
    return "=" * 35


# Query string parameters whose values are credentials and must never be written to a log
# or carried in an exception message. Okta embeds a single use session token in the Okta
# application URL as "onetimetoken".
SENSITIVE_URL_PARAMETERS: typing.Tuple[str, ...] = ("onetimetoken",)

# The value runs to the next delimiter. Closing punctuation is excluded alongside the query
# string separators so that surrounding text, such as a URL inside parentheses, survives.
_SENSITIVE_URL_PARAMETER_PATTERN: typing.Pattern = re.compile(
    r"(?i)\b({})=[^&\s\"'<>)\],;}}]*".format("|".join(re.escape(p) for p in SENSITIVE_URL_PARAMETERS))
)


def mask_sensitive_url_parameters(text: typing.Any, secret_values: typing.Iterable[str] = ()) -> str:
    """
    Replaces the value of any credential bearing query string parameter with ``***``, and
    every occurrence of each of ``secret_values``.

    The exact values are masked as well because the parameter pattern stops at delimiter
    characters, and because a redirect can repeat a credential under another parameter name.

    Accepts a URL or any text that embeds one. The latter matters because a ``requests``
    exception message includes the full request URL, so masking only the URL we build
    ourselves would still leak the token by way of the raised error.

    Only the query string ``name=value`` form is masked. A parameter rendered some other
    way, such as the JSON ``{"onetimetoken": "..."}``, is left alone: nothing in this
    driver or in the HTTP client beneath it logs that form, and matching it would mean
    rewriting unrelated text that merely mentions the name.

    Parameters
    ----------
    text: typing.Any
        A URL, or any value whose string form may contain one.
    secret_values: typing.Iterable[str]
        Credential values to mask wherever they appear in the text, in raw and URL-encoded form.

    Returns
    -------
    The text with sensitive query parameter values replaced: str
    """
    try:
        masked: str = str(text)
        for secret in secret_values:
            if secret:
                # requests re-encodes URLs, so the encoded forms of the value can appear too
                for form in {secret, urllib.parse.quote(secret, safe=""), urllib.parse.quote_plus(secret)}:
                    masked = masked.replace(form, "***")
        return _SENSITIVE_URL_PARAMETER_PATTERN.sub(r"\1=***", masked)
    except Exception:
        # Masking must never be the reason a log call or an error path fails. Fall back to
        # disclosing nothing rather than risking disclosure of the raw value.
        return "***"


class SensitiveUrlParameterFilter(logging.Filter):
    """
    Rewrites credential bearing query string parameters out of a log record.

    Needed because the HTTP client beneath this driver logs request URLs at DEBUG. A filter
    rewrites the record rather than dropping it, so no diagnostics are lost.
    """

    def __init__(self: "SensitiveUrlParameterFilter", secret_values: typing.Iterable[str] = ()) -> None:
        super().__init__()
        self.secret_values: typing.Tuple[str, ...] = tuple(secret_values)

    def filter(self: "SensitiveUrlParameterFilter", record: logging.LogRecord) -> bool:
        try:
            if isinstance(record.msg, str):
                record.msg = mask_sensitive_url_parameters(record.msg, self.secret_values)
            if isinstance(record.args, dict):
                record.args = {
                    key: mask_sensitive_url_parameters(value, self.secret_values) if isinstance(value, str) else value
                    for key, value in record.args.items()
                }
            elif record.args:
                record.args = tuple(
                    mask_sensitive_url_parameters(arg, self.secret_values) if isinstance(arg, str) else arg
                    for arg in record.args
                )
        except Exception:
            # Never drop or break a record because masking failed.
            pass
        return True


@contextlib.contextmanager
def redact_sensitive_url_parameters(
    *logger_names: str, secret_values: typing.Iterable[str] = ()
) -> typing.Iterator[None]:
    """
    Masks credential bearing query string parameters in anything the named loggers emit for
    the duration of the block.

    Scoped rather than installed at import, so this driver does not permanently alter the
    logging configuration of a library it does not own. Records from other threads pass
    through the filter while it is installed, but only a sensitive parameter is rewritten,
    so they are unaffected.

    A filter attached to a logger applies only to records emitted through that logger, not
    to records propagated from its children, so each logger must be named individually.

    Parameters
    ----------
    logger_names: str
        Loggers to filter, for example ``"urllib3.connectionpool"``.
    secret_values: typing.Iterable[str]
        Credential values to mask wherever they appear in a record.
    """
    log_filter: SensitiveUrlParameterFilter = SensitiveUrlParameterFilter(secret_values)
    loggers: typing.List[logging.Logger] = [logging.getLogger(name) for name in logger_names]
    try:
        for logger in loggers:
            logger.addFilter(log_filter)
        yield
    finally:
        for logger in loggers:
            logger.removeFilter(log_filter)


def mask_secure_info_in_props(info: "RedshiftProperty") -> "RedshiftProperty":
    from redshift_connector import RedshiftProperty

    logging_allow_list: typing.Tuple[str, ...] = (
        # "access_key_id",
        "allow_db_user_override",
        "app_id",
        "app_name",
        "application_name",
        "auth_profile",
        "auto_create",
        # "client_id",
        "client_protocol_version",
        # "client_secret",
        "cluster_identifier",
        "credentials_provider",
        "database_metadata_current_db_only",
        "enable_table_types",
        "db_groups",
        "db_name",
        "db_user",
        "duration",
        "endpoint_url",
        "force_lowercase",
        "group_federation",
        "host",
        "iam",
        "iam_disable_cache",
        "idc_client_display_name",
        "idc_region",
        "identity_namespace",
        "idp_host",
        "idpPort",
        "idp_response_timeout",
        "idp_tenant",
        "issuer_url",
        "is_serverless",
        "listen_port",
        "login_url",
        "max_prepared_statements",
        "numeric_to_float",
        "partner_sp_id",
        # "password",
        "port",
        "preferred_role",
        "principal",
        "profile",
        "provider_name",
        "region",
        "role_arn",
        "role_session_name",
        "scope",
        # "secret_access_key",
        "serverless_acct_id",
        "serverless_work_group",
        # "session_token",
        "source_address",
        "ssl",
        "ssl_insecure",
        "sslmode",
        "tcp_keepalive",
        "tcp_keepalive_idle",
        "tcp_keepalive_interval",
        "tcp_keepalive_count",
        "token_type",
        "timeout",
        "unix_sock",
        "user_name",
        # "web_identity_token",
    )

    if info is None:
        return info

    temp: RedshiftProperty = RedshiftProperty()

    def is_populated(field: typing.Optional[str]):
        return field is not None and field != ""

    for parameter, value in info.__dict__.items():
        if parameter in logging_allow_list:
            temp.put(parameter, value)
        elif is_populated(value):
            try:
                temp.put(parameter, "***")
            except AttributeError:
                pass

    return temp
