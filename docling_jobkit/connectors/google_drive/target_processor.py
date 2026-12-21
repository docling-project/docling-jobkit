from io import BytesIO
from pathlib import Path
from typing import BinaryIO

from pydantic import BaseModel

from docling.datamodel.service.sources import GoogleDriveCoordinates
from docling.datamodel.service.targets import GoogleDriveTarget

from docling_jobkit.connectors.target_processor import BaseTargetProcessor


class GoogleDriveTargetProcessor(BaseTargetProcessor):
    def __init__(self, coords: GoogleDriveCoordinates):
        super().__init__()
        self._coords = coords

    @classmethod
    def check_dependencies(cls) -> None:
        from googleapiclient.discovery import build  # noqa: F401

    @classmethod
    def uses_server_identity(cls, config: BaseModel) -> bool:
        # Both fields are paths on the server. ``token_path`` is also written.
        return isinstance(config, GoogleDriveCoordinates) and bool(
            config.token_path or config.credentials_path
        )

    @classmethod
    def get_config_types(cls) -> tuple[type[BaseModel], ...]:
        return (GoogleDriveTarget,)

    def _initialize(self):
        from docling_jobkit.connectors.google_drive.helper import get_service

        self._service = get_service(self._coords)

    def _finalize(self):
        return

    def upload_file(
        self,
        filename: str | Path,
        target_filename: str,
        content_type: str,
    ) -> None:
        """
        Upload a local file from disk to Google Drive.
        """
        from docling_jobkit.connectors.google_drive.helper import upload_file

        upload_file(
            service=self._service,
            filename=filename,
            target_filename=target_filename,
            content_type=content_type,
            coords=self._coords,
        )

    def upload_object(
        self,
        obj: str | bytes | BinaryIO,
        target_filename: str,
        content_type: str,
    ) -> None:
        """
        Upload an in-memory object (bytes or file-like) to Google Drive.
        """
        from docling_jobkit.connectors.google_drive.helper import upload_file

        if isinstance(obj, (bytes, bytearray)):
            body: BinaryIO = BytesIO(obj)
        elif isinstance(obj, str):
            body = BytesIO(obj.encode())
        else:
            body = obj  # assume it's a file-like object

        upload_file(
            service=self._service,
            file_stream=body,
            target_filename=target_filename,
            content_type=content_type,
            coords=self._coords,
        )
