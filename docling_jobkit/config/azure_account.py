"""Resolve and validate the Azure storage account for credential-based access.

This module must not import the Azure SDK, so config code can use it without the
``azure`` extra.

With credential-based access, ``DefaultAzureCredential`` sends a bearer token to
the account URL. A client request must therefore not be able to point that URL at a
host it controls. Untrusted account URLs must use HTTPS and a known Azure Blob host
suffix.
"""

import re
from typing import NamedTuple
from urllib.parse import urlsplit

AZURE_BLOB_HOST_SUFFIXES = (
    ".blob.core.windows.net",
    ".blob.core.chinacloudapi.cn",
    ".blob.core.usgovcloudapi.net",
)

_ACCOUNT_NAME_RE = re.compile(r"^[a-z0-9]{3,24}$")


class AzureAccount(NamedTuple):
    name: str
    url: str


def resolve_azure_account(account_name: str, *, trusted: bool) -> AzureAccount:
    """Return the account name and blob service URL for ``account_name``.

    ``account_name`` is a storage account name or an account URL. Set ``trusted`` only
    for operator configuration. A trusted URL may use any HTTPS host, for example a
    private endpoint. An untrusted URL must use a known Azure Blob host suffix.
    """
    value = account_name.strip()
    if "://" not in value:
        if not _ACCOUNT_NAME_RE.fullmatch(value):
            raise ValueError(
                "Azure account_name must be a storage account name (3-24 lowercase "
                "letters and digits) or an https account URL"
            )
        return AzureAccount(name=value, url=f"https://{value}.blob.core.windows.net")

    parts = urlsplit(value)
    host = (parts.hostname or "").lower()
    try:
        port = parts.port
    except ValueError:
        port = -1
    if (
        parts.scheme != "https"
        or not host
        or parts.username is not None
        or parts.password is not None
        or port is not None
        or parts.path not in ("", "/")
        or parts.query
        or parts.fragment
    ):
        raise ValueError(
            "Azure account URL must be a plain https URL with a host and no "
            "credentials, port, path, query, or fragment"
        )
    if not trusted and not host.endswith(AZURE_BLOB_HOST_SUFFIXES):
        raise ValueError("Azure account URL host is not an Azure Blob Storage host")
    return AzureAccount(name=host.split(".")[0], url=f"https://{host}")
