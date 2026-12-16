from typing import Optional, Set
from urllib.parse import urlsplit, parse_qsl, urlencode, urlunsplit

SENSITIVE_PARAMS = {
    "api_key",
    "token",
    "key",
    "access_token",
    "apikey",
    "api-key",
    "access-token",
    "secret",
    "password",
    "pwd",
    "client_secret",
    "client_id",
    "username",
}


def sanitize_url(url: str, sensitive: Optional[Set[str]] = None) -> str:
    """Removes URL credentials and replaces sensitive query parameters with '***'.

    Args:
        url: The URL to sanitize
        sensitive: Set of parameter names to redact (if not provided,
            uses the default set: SENSITIVE_PARAMS)

    Returns:
        str: The sanitized URL
    """
    if not sensitive:
        sensitive = SENSITIVE_PARAMS

    parsed = urlsplit(url)
    host_and_port = parsed.netloc.rsplit("@", 1)[-1]
    sensitive_names = {name.lower() for name in sensitive}
    qs = parse_qsl(parsed.query, keep_blank_values=True)
    qs = [(k, "***" if k.lower() in sensitive_names else v) for k, v in qs]
    new_query = urlencode(qs, safe="*")  # Don't encode asterisks
    return urlunsplit(parsed._replace(netloc=host_and_port, query=new_query))
