import logging
from pathlib import Path
from typing import BinaryIO

from pydantic import BaseModel

from docling.datamodel.service.sources import AzureBlobCoordinates
from docling.datamodel.service.targets import AzureBlobTarget

from docling_jobkit.connectors.errors import map_connector_authentication_errors
from docling_jobkit.connectors.target_processor import BaseTargetProcessor

_log = logging.getLogger(__name__)


def _is_authentication_error(exc: BaseException) -> bool:
    from docling_jobkit.connectors.azure_blob.helper import (
        is_azure_blob_authentication_error,
    )

    return is_azure_blob_authentication_error(exc)


class AzureBlobTargetProcessor(BaseTargetProcessor):
    def __init__(self, coords: AzureBlobCoordinates):
        super().__init__()
        self._coords = coords

    @classmethod
    def check_dependencies(cls) -> None:
        from azure.storage.blob import BlobServiceClient  # noqa: F401

    @classmethod
    def uses_server_identity(cls, config: BaseModel) -> bool:
        return isinstance(config, AzureBlobCoordinates) and not config.connection_string

    @classmethod
    def get_config_types(cls) -> tuple[type[BaseModel], ...]:
        return (AzureBlobTarget,)

    @map_connector_authentication_errors("Azure Blob Storage", _is_authentication_error)
    def _initialize(self):
        from docling_jobkit.connectors.azure_blob.helper import (
            get_azure_blob_connection,
        )

        self._service_client, self._container_client = get_azure_blob_connection(
            self._coords
        )

    def _finalize(self):
        self._service_client.close()

    def _build_full_blob_name(self, target_filename: str) -> str:
        return (
            f"{self._coords.blob_prefix}{target_filename}"
            if self._coords.blob_prefix
            else target_filename
        )

    def build_artifact_uri(self, target_filename: str) -> str:
        full_name = self._build_full_blob_name(target_filename)
        return (
            f"azure://{self._coords.account_name}/{self._coords.container}/{full_name}"
        )

    @map_connector_authentication_errors("Azure Blob Storage", _is_authentication_error)
    def upload_file(
        self,
        filename: str | Path,
        target_filename: str,
        content_type: str,
    ) -> None:
        """Upload a local file from disk into Azure Blob Storage."""
        from docling_jobkit.connectors.azure_blob.upload_support import (
            upload_azure_blob_file,
        )

        full_name = self._build_full_blob_name(target_filename)
        blob_client = self._container_client.get_blob_client(full_name)
        _log.info(
            "Uploading to azure://%s/%s/%s",
            self._coords.account_name,
            self._coords.container,
            full_name,
        )
        upload_azure_blob_file(
            blob_client,
            filename=filename,
            content_type=content_type,
        )

    @map_connector_authentication_errors("Azure Blob Storage", _is_authentication_error)
    def upload_object(
        self,
        obj: str | bytes | BinaryIO,
        target_filename: str,
        content_type: str,
    ) -> None:
        """Upload an in-memory object into Azure Blob Storage."""
        from docling_jobkit.connectors.azure_blob.upload_support import (
            upload_azure_blob_object,
        )

        full_name = self._build_full_blob_name(target_filename)
        blob_client = self._container_client.get_blob_client(full_name)
        _log.info(
            "Uploading to azure://%s/%s/%s",
            self._coords.account_name,
            self._coords.container,
            full_name,
        )
        upload_azure_blob_object(
            blob_client,
            obj=obj,
            content_type=content_type,
        )
