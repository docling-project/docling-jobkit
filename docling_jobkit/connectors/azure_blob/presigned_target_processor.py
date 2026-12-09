from __future__ import annotations

from collections.abc import Callable
from datetime import datetime, timedelta, timezone
from pathlib import Path

from docling.datamodel.base_models import ConversionStatus, ErrorItem
from docling.datamodel.service.responses import (
    ArtifactRef,
    ConfidenceScores,
    DocumentArtifactItem,
)
from docling.datamodel.service.targets import PresignedUrlTarget
from docling.utils.profiling import ProfilingItem

from docling_jobkit.config.azure_account import resolve_azure_account
from docling_jobkit.config.target_config import AzurePresignedConfig
from docling_jobkit.connectors.artifact_paths import (
    ArtifactType,
    build_task_scoped_key,
)
from docling_jobkit.connectors.azure_blob.sas import build_user_delegation_signer
from docling_jobkit.connectors.azure_blob.target_processor import (
    AzureBlobTargetProcessor,
)
from docling_jobkit.datamodel.source_identity import SourceIdentity
from docling_jobkit.datamodel.task import Task

_METADATA_FIELDS = ("tenant_id", "user_id", "project_id")


class AzureBlobPresignedTargetProcessor(AzureBlobTargetProcessor):
    # The coordinates come from server configuration, not from a client request.
    _trusted_account = True

    def __init__(
        self,
        target: PresignedUrlTarget,
        *,
        azure_presigned_config: AzurePresignedConfig,
        task: Task,
    ):
        del target
        super().__init__(azure_presigned_config.azure_coords)
        self._config = azure_presigned_config
        self._task = task
        self._account_key = azure_presigned_config.get_account_key()
        self._account = resolve_azure_account(
            azure_presigned_config.azure_coords.account_name, trusted=True
        )
        self._uploaded_artifacts: dict[int, list[tuple[ArtifactType, str, str]]] = {}

    def upload_artifact_file(
        self,
        *,
        source: SourceIdentity,
        artifact_type: ArtifactType,
        path: Path,
        target_filename: str,
        mime_type: str,
    ) -> None:
        from docling_jobkit.connectors.azure_blob.upload_support import (
            upload_azure_blob_file,
        )

        blob_name = build_task_scoped_key(
            key_prefix=self._coords.blob_prefix,
            date_partition_format=self._config.date_partition_format,
            task=self._task,
            source_uri=source.source_uri,
            artifact_filename=target_filename,
        )
        blob_client = self._container_client.get_blob_client(blob_name)
        upload_azure_blob_file(
            blob_client,
            filename=path,
            content_type=mime_type,
            metadata=self._build_object_metadata(),
        )
        self._uploaded_artifacts.setdefault(source.source_index, []).append(
            (artifact_type, mime_type, blob_name)
        )

    def build_document_artifact_item(
        self,
        *,
        source: SourceIdentity,
        filename: str,
        status: ConversionStatus,
        errors: list[ErrorItem],
        timings: dict[str, ProfilingItem],
        confidence: ConfidenceScores | None = None,
    ) -> DocumentArtifactItem:
        expires_at = datetime.now(timezone.utc) + timedelta(
            seconds=self._config.url_expiration
        )
        expires_at, sign = self._build_signer(expires_at)
        artifacts = [
            ArtifactRef(
                artifact_type=artifact_type,
                mime_type=mime_type,
                uri=self._build_sas_url(blob_name, sign),
                url_expires_at=expires_at,
            )
            for artifact_type, mime_type, blob_name in self._uploaded_artifacts.get(
                source.source_index, []
            )
        ]
        return DocumentArtifactItem(
            source_index=source.source_index,
            source_uri=source.source_uri,
            filename=filename,
            status=status,
            errors=errors,
            timings=timings,
            artifacts=artifacts,
            confidence=confidence,
        )

    def _build_signer(
        self, expires_at: datetime
    ) -> tuple[datetime, Callable[[str], str]]:
        """Return the effective expiry and a function that signs one blob name.

        With an account key, the SAS expires at ``expires_at``. Without one, the SAS
        is a user delegation SAS. It expires at ``expires_at`` or at the delegation
        key expiry, whichever is earlier.
        """
        from azure.storage.blob import BlobSasPermissions, generate_blob_sas

        if self._account_key is not None:
            account_key = self._account_key

            def sign_with_account_key(blob_name: str) -> str:
                return generate_blob_sas(
                    account_name=self._account.name,
                    container_name=self._coords.container,
                    blob_name=blob_name,
                    account_key=account_key,
                    permission=BlobSasPermissions(read=True),
                    expiry=expires_at,
                )

            return expires_at, sign_with_account_key

        return build_user_delegation_signer(
            self._service_client,
            account_name=self._account.name,
            account_url=self._account.url,
            container_name=self._coords.container,
            expires_at=expires_at,
        )

    def _build_sas_url(self, blob_name: str, sign: Callable[[str], str]) -> str:
        blob_client = self._container_client.get_blob_client(blob_name)
        return f"{blob_client.url}?{sign(blob_name)}"

    def _build_object_metadata(self) -> dict[str, str]:
        return {
            field_name: str(value)
            for field_name in _METADATA_FIELDS
            if (value := self._task.metadata.get(field_name)) is not None
        }
