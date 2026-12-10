import logging
from functools import lru_cache

from azure.core.exceptions import ClientAuthenticationError, HttpResponseError
from azure.storage.blob import BlobServiceClient, ContainerClient

from docling.datamodel.service.sources import AzureBlobCoordinates

from docling_jobkit.config.azure_account import resolve_azure_account
from docling_jobkit.connectors.auth_context import is_default_azure_credential_allowed

# Suppress verbose Azure SDK HTTP logging
logging.getLogger("azure.core.pipeline.policies.http_logging_policy").setLevel(
    logging.WARNING
)


def is_azure_blob_authentication_error(exc: BaseException) -> bool:
    return isinstance(exc, ClientAuthenticationError) or (
        isinstance(exc, HttpResponseError)
        and getattr(exc, "status_code", None) in {401, 403}
    )


@lru_cache(maxsize=1)
def _default_azure_credential():
    """One shared credential per process. It caches and refreshes its own tokens."""
    from azure.identity import DefaultAzureCredential

    return DefaultAzureCredential()


def get_azure_blob_connection(
    coords: AzureBlobCoordinates,
    *,
    trusted_account: bool = False,
) -> tuple[BlobServiceClient, ContainerClient]:
    """Connect with the connection string, or else with ``DefaultAzureCredential``.

    Credential-based access needs ``trusted_account=True`` (operator configuration)
    or an operator opt-in through ``allow_default_azure_credential()``.
    """
    if coords.connection_string:
        service_client = BlobServiceClient.from_connection_string(
            coords.connection_string
        )
    else:
        if not trusted_account and not is_default_azure_credential_allowed():
            raise ValueError(
                "Azure Blob Storage requires a connection_string. Credential-based "
                "access is not enabled on this server."
            )
        account = resolve_azure_account(coords.account_name, trusted=trusted_account)
        service_client = BlobServiceClient(
            account_url=account.url, credential=_default_azure_credential()
        )
    container_client = service_client.get_container_client(coords.container)
    return service_client, container_client
