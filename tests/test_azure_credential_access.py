from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock, patch

import pytest

from docling.datamodel.service.sources import AzureBlobCoordinates

from docling_jobkit.config.azure_account import resolve_azure_account
from docling_jobkit.config.target_config import AzurePresignedConfig
from docling_jobkit.connectors.auth_context import allow_default_azure_credential
from docling_jobkit.connectors.azure_blob import helper, sas
from docling_jobkit.connectors.azure_blob.helper import get_azure_blob_connection


def _coords(account_name: str = "acct", connection_string: str | None = None):
    # ``model_construct`` skips validation, so this also works with a docling
    # release whose ``connection_string`` is still required.
    return AzureBlobCoordinates.model_construct(
        account_name=account_name,
        container="c",
        connection_string=connection_string,
        blob_prefix="",
        max_num_elements=None,
    )


@pytest.fixture(autouse=True)
def _reset_state():
    helper._default_azure_credential.cache_clear()
    sas._keys.clear()
    yield
    helper._default_azure_credential.cache_clear()
    sas._keys.clear()


# --- account resolution -----------------------------------------------------


def test_resolve_account_name_builds_blob_url():
    account = resolve_azure_account("myacct", trusted=False)
    assert (account.name, account.url) == (
        "myacct",
        "https://myacct.blob.core.windows.net",
    )


def test_resolve_account_url_on_azure_host_is_allowed():
    account = resolve_azure_account(
        "https://myacct.blob.core.windows.net/", trusted=False
    )
    assert (account.name, account.url) == (
        "myacct",
        "https://myacct.blob.core.windows.net",
    )


@pytest.mark.parametrize(
    "value",
    [
        "https://evil.example.com",  # attacker host would receive the bearer token
        "https://myacct.blob.core.windows.net.evil.example.com",
        "https://evilblob.core.windows.net",  # no dot before the suffix
        "http://myacct.blob.core.windows.net",  # no TLS
        "https://user:pw@myacct.blob.core.windows.net",
        "https://myacct.blob.core.windows.net:8443",
        "https://myacct.blob.core.windows.net:notaport",  # unparsable port
        "https://myacct.blob.core.windows.net/path",
        "https://myacct.blob.core.windows.net/?x=1",
        "169.254.169.254",
        "UPPER",
        "ab",
    ],
)
def test_resolve_untrusted_account_rejects_hostile_values(value: str):
    with pytest.raises(ValueError):
        resolve_azure_account(value, trusted=False)


def test_resolve_trusted_account_allows_private_endpoint_but_not_http():
    account = resolve_azure_account(
        "https://acct.privatelink.example.net", trusted=True
    )
    assert account.url == "https://acct.privatelink.example.net"
    with pytest.raises(ValueError):
        resolve_azure_account("http://acct.privatelink.example.net", trusted=True)


# --- connection -------------------------------------------------------------


def test_connection_string_still_used_when_present():
    with patch.object(helper, "BlobServiceClient") as client_cls:
        get_azure_blob_connection(
            _coords(connection_string="UseDevelopmentStorage=true")
        )
    client_cls.from_connection_string.assert_called_once_with(
        "UseDevelopmentStorage=true"
    )
    client_cls.assert_not_called()


def test_request_without_connection_string_is_rejected_by_default():
    with patch.object(helper, "BlobServiceClient") as client_cls:
        with pytest.raises(ValueError, match="not enabled"):
            get_azure_blob_connection(_coords())
    client_cls.assert_not_called()


def test_opt_in_uses_default_azure_credential():
    credential = object()
    with (
        patch.object(helper, "BlobServiceClient") as client_cls,
        patch(
            "azure.identity.DefaultAzureCredential", return_value=credential
        ) as cred_cls,
        allow_default_azure_credential(),
    ):
        get_azure_blob_connection(_coords("myacct"))
        get_azure_blob_connection(_coords("myacct"))
    client_cls.assert_called_with(
        account_url="https://myacct.blob.core.windows.net", credential=credential
    )
    cred_cls.assert_called_once()  # shared across connections


def test_opt_in_never_sends_the_token_to_a_hostile_host():
    with (
        patch.object(helper, "BlobServiceClient") as client_cls,
        patch("azure.identity.DefaultAzureCredential") as cred_cls,
        allow_default_azure_credential(),
    ):
        with pytest.raises(ValueError):
            get_azure_blob_connection(_coords("https://evil.example.com"))
    client_cls.assert_not_called()
    cred_cls.assert_not_called()


def test_trusted_account_needs_no_opt_in():
    with (
        patch.object(helper, "BlobServiceClient") as client_cls,
        patch("azure.identity.DefaultAzureCredential"),
    ):
        get_azure_blob_connection(_coords("myacct"), trusted_account=True)
    client_cls.assert_called_once()


# --- presigned config -------------------------------------------------------


def test_presigned_config_accepts_missing_connection_string():
    config = AzurePresignedConfig(azure_coords=_coords("myacct"))
    assert config.get_account_key() is None


def test_presigned_config_rejects_invalid_account_without_connection_string():
    with pytest.raises(ValueError):
        AzurePresignedConfig(azure_coords=_coords("http://evil"))


# --- user delegation key cache ---------------------------------------------


def _service(expiries: list[datetime]) -> MagicMock:
    service = MagicMock()
    service.get_user_delegation_key.side_effect = lambda start, expiry: (
        expiries.append(expiry) or object()
    )
    return service


def test_delegation_key_is_cached_between_calls():
    expiries: list[datetime] = []
    service = _service(expiries)
    now = datetime.now(timezone.utc)
    kwargs = dict(account_url="u", min_remaining=timedelta(hours=1))

    first = sas.get_cached_user_delegation_key(service, now=now, **kwargs)
    second = sas.get_cached_user_delegation_key(
        service, now=now + timedelta(hours=1), **kwargs
    )

    assert first == second
    service.get_user_delegation_key.assert_called_once()
    assert expiries[0] - now <= timedelta(days=7)


def test_delegation_key_is_refreshed_before_it_expires():
    expiries: list[datetime] = []
    service = _service(expiries)
    now = datetime.now(timezone.utc)
    kwargs = dict(account_url="u", min_remaining=timedelta(hours=1))

    sas.get_cached_user_delegation_key(service, now=now, **kwargs)
    # Less than min_remaining + margin is left on the cached key.
    later = expiries[0] - timedelta(minutes=30)
    sas.get_cached_user_delegation_key(service, now=later, **kwargs)

    assert service.get_user_delegation_key.call_count == 2
    assert expiries[1] > expiries[0]


def test_long_url_lifetime_does_not_refetch_the_key_every_call():
    expiries: list[datetime] = []
    service = _service(expiries)
    now = datetime.now(timezone.utc)
    kwargs = dict(account_url="u", min_remaining=timedelta(days=7))

    sas.get_cached_user_delegation_key(service, now=now, **kwargs)
    sas.get_cached_user_delegation_key(
        service, now=now + timedelta(minutes=1), **kwargs
    )

    service.get_user_delegation_key.assert_called_once()


def test_signer_caps_sas_expiry_at_key_expiry():
    service = _service([])
    with patch("azure.storage.blob.generate_blob_sas", return_value="sig=x") as gen:
        expires_at = datetime.now(timezone.utc) + timedelta(days=30)
        effective, sign = sas.build_user_delegation_signer(
            service,
            account_name="acct",
            account_url="u",
            container_name="c",
            expires_at=expires_at,
        )
        assert sign("b") == "sig=x"

    assert effective < expires_at
    assert effective - datetime.now(timezone.utc) <= timedelta(days=7)
    kwargs = gen.call_args.kwargs
    assert kwargs["expiry"] == effective
    assert "account_key" not in kwargs
    assert kwargs["user_delegation_key"] is not None
