"""Task input must not act with the identity of the server unless the operator opts in."""

from pathlib import Path
from typing import Any

import pytest
from pydantic import BaseModel

from docling.datamodel.service.requests import (
    AzureBlobSourceRequest,
    GoogleCloudStorageSourceRequest,
    GoogleDriveSourceRequest,
    S3SourceRequest,
)
from docling.datamodel.service.sources import S3Coordinates
from docling.datamodel.service.targets import (
    GoogleCloudStorageTarget,
    GoogleDriveTarget,
    PresignedUrlTarget,
    S3Target,
)

from docling_jobkit.config.target_config import S3PresignedConfig
from docling_jobkit.connectors.connector_factory import (
    get_source_connector_factory,
    get_target_connector_factory,
)
from docling_jobkit.connectors.errors import (
    ConnectorAuthenticationError,
    SourceConnectorAuthenticationError,
)
from docling_jobkit.connectors.opensearch.models import (
    OpenSearchAWSIAMAuth,
    OpenSearchBasicAuth,
    OpenSearchChunkTarget,
    OpenSearchDocTarget,
)
from docling_jobkit.connectors.source_processor_factory import get_source_processor
from docling_jobkit.connectors.target_processor_factory import get_target_processor
from docling_jobkit.convert.source_expansion import expand_task_sources
from docling_jobkit.datamodel.task import Task
from docling_jobkit.public_errors import classify_public_task_failure

S3 = {"endpoint": "s3.example.com", "bucket": "server-artifacts"}
S3_KEYS = {"access_key": "client-key", "secret_key": "client-secret"}
DRIVE_CREDENTIALS = {
    "client_id": "id",
    "project_id": "project",
    "auth_uri": "https://accounts.google.com/o/oauth2/auth",
    "token_uri": "https://oauth2.googleapis.com/token",
    "auth_provider_x509_cert_url": "https://www.googleapis.com/oauth2/v1/certs",
    "client_secret": "client-secret",
    "redirect_uris": ["http://localhost"],
}

SOURCES_WITH_SERVER_IDENTITY = [
    pytest.param(S3SourceRequest(**S3), id="s3"),
    pytest.param(S3SourceRequest(**S3, access_key="", secret_key=""), id="s3-empty"),
    pytest.param(GoogleCloudStorageSourceRequest(bucket="b"), id="gcs"),
    pytest.param(
        GoogleDriveSourceRequest(
            path_id="x",
            refresh_token="client-token",
            credentials_path="/etc/server/credentials.json",
        ),
        id="drive-credentials-path",
    ),
    pytest.param(
        GoogleDriveSourceRequest(
            path_id="x",
            refresh_token="client-token",
            token_path="/etc/server/overwritten.json",
            credentials=DRIVE_CREDENTIALS,
        ),
        id="drive-token-path",
    ),
    # A docling release can make this field optional. The guard must hold then too.
    pytest.param(
        AzureBlobSourceRequest.model_construct(
            account_name="acct", container="c", connection_string=None
        ),
        id="azure",
    ),
]
TARGETS_WITH_SERVER_IDENTITY = [
    pytest.param(S3Target(**S3), id="s3"),
    pytest.param(GoogleCloudStorageTarget(bucket="b"), id="gcs"),
    pytest.param(
        GoogleDriveTarget(
            path_id="x", refresh_token="t", credentials_path="/etc/server/c.json"
        ),
        id="drive",
    ),
    pytest.param(
        OpenSearchDocTarget(
            hosts=["h"], index="i", auth=OpenSearchAWSIAMAuth(region="us-east-1")
        ),
        id="opensearch-doc",
    ),
    pytest.param(
        OpenSearchChunkTarget(
            hosts=["h"],
            index="i",
            auth=OpenSearchAWSIAMAuth(
                region="us-east-1", assume_role_arn="arn:aws:iam::1:role/r"
            ),
        ),
        id="opensearch-assume-role",
    ),
]


@pytest.mark.parametrize("source", SOURCES_WITH_SERVER_IDENTITY)
def test_source_with_server_identity_needs_opt_in(source: BaseModel) -> None:
    with pytest.raises(SourceConnectorAuthenticationError, match="server identity"):
        get_source_processor(source)

    assert (
        get_source_processor(source, allow_server_identity_for_tasks=True) is not None
    )


@pytest.mark.parametrize("target", TARGETS_WITH_SERVER_IDENTITY)
def test_target_with_server_identity_needs_opt_in(target: BaseModel) -> None:
    with pytest.raises(ConnectorAuthenticationError, match="server identity"):
        get_target_processor(target)

    assert (
        get_target_processor(target, allow_server_identity_for_tasks=True) is not None
    )


@pytest.mark.parametrize(
    "source",
    [
        S3SourceRequest(**S3, **S3_KEYS),
        AzureBlobSourceRequest(
            account_name="acct", container="c", connection_string="AccountName=acct"
        ),
        GoogleDriveSourceRequest(
            path_id="x", refresh_token="t", credentials=DRIVE_CREDENTIALS
        ),
    ],
)
def test_source_with_own_credentials_needs_no_opt_in(source: BaseModel) -> None:
    assert get_source_processor(source) is not None


@pytest.mark.parametrize(
    "target",
    [
        S3Target(**S3, **S3_KEYS),
        OpenSearchDocTarget(hosts=["h"], index="i"),
        OpenSearchDocTarget(
            hosts=["h"], index="i", auth=OpenSearchBasicAuth(username="u", password="p")
        ),
        OpenSearchDocTarget(
            hosts=["h"],
            index="i",
            auth=OpenSearchAWSIAMAuth(
                region="us-east-1", aws_access_key_id="k", aws_secret_access_key="s"
            ),
        ),
    ],
)
def test_target_with_own_credentials_needs_no_opt_in(target: BaseModel) -> None:
    assert get_target_processor(target) is not None


def test_task_source_is_refused_before_any_connection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def _fail(_coords: Any) -> None:
        raise AssertionError("a connection was opened with the server identity")

    monkeypatch.setattr(
        "docling_jobkit.connectors.s3.source_processor.get_s3_connection", _fail
    )
    task = Task(task_id="t", sources=[S3SourceRequest(**S3)])

    with pytest.raises(SourceConnectorAuthenticationError) as exc_info:
        expand_task_sources(task)

    failure = classify_public_task_failure(exc_info.value, task_id="t")
    assert not failure.retryable
    assert "requires explicit credentials" in failure.message


def test_managed_presigned_storage_keeps_the_server_identity(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """The opt-in covers task input only, not the operator's presigned config."""
    used: list[S3Coordinates] = []

    class _Client:
        def close(self) -> None: ...

    def _connect(coords: S3Coordinates) -> tuple[_Client, None]:
        used.append(coords)
        return _Client(), None

    monkeypatch.setattr(
        "docling_jobkit.connectors.s3.target_processor.get_s3_connection", _connect
    )
    coords = S3Coordinates(**S3)

    with get_target_processor(
        PresignedUrlTarget(),
        presigned_config=S3PresignedConfig(s3_coords=coords),
        task=Task(task_id="t", sources=[]),
    ):
        pass

    assert used == [coords]


# Connectors that can fall back to credentials of the server. The tests above cover them.
GUARDED_KINDS = {
    "azure_blob",
    "google_cloud_storage",
    "google_drive",
    "opensearch_chunks",
    "opensearch_doc",
    "s3",
}
# Connectors whose config always has its own credentials, or that connect without any.
KINDS_WITHOUT_SERVER_IDENTITY = {
    "astradb_chunks",
    "box",
    "databricks_volumes",
    "file",
    "filenet",
    "http",
    "kafka_chunks",
    "local_path",
    "presigned_url",
    "put",
    "sharepoint",
}


def test_every_connector_has_a_server_identity_decision() -> None:
    """A new connector must be added to one set. Check its credential fallback first."""
    registered = set(get_source_connector_factory(False).registered_kinds) | set(
        get_target_connector_factory(False).registered_kinds
    )

    assert registered == GUARDED_KINDS | KINDS_WITHOUT_SERVER_IDENTITY
