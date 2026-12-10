import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterator

from pydantic import BaseModel
from typing_extensions import override

from docling_core.types.io import DocumentStream

from docling_jobkit.connectors.local_path.models import LocalPathSource
from docling_jobkit.connectors.source_processor import (
    BaseSourceProcessor,
    SourceDocumentRef,
)
from docling_jobkit.convert.materialization import (
    SourceLimitExceededError,
    normalize_max_file_size,
)


def _should_ignore_file(file_path: Path) -> bool:
    """
    Check if a file should be ignored based on common patterns for
    hidden files, temporary files, and system metadata files.

    Returns True if the file should be ignored, False otherwise.
    """
    name = file_path.name

    # Hidden files (starting with .)
    if name.startswith("."):
        return True

    # Vim temporary files
    if name.endswith(("~", ".swp", ".swo")):
        return True

    # Emacs temporary files
    if name.startswith("#") and name.endswith("#"):
        return True

    # Microsoft Office temporary files
    if name.startswith("~$"):
        return True

    # Windows thumbnail cache
    if name.lower() == "thumbs.db":
        return True

    # Desktop.ini (Windows)
    if name.lower() == "desktop.ini":
        return True

    return False


_BRACE_GROUP = re.compile(r"\{([^{}]*,[^{}]*)\}")


def _expand_braces(pattern: str) -> list[str]:
    """Expand `{a,b}` groups, innermost first. Other braces stay literal."""
    group = _BRACE_GROUP.search(pattern)
    if group is None:
        return [pattern]
    head, tail = pattern[: group.start()], pattern[group.end() :]
    return [
        expanded
        for alternative in group.group(1).split(",")
        for expanded in _expand_braces(head + alternative + tail)
    ]


class LocalPathFileIdentifier(BaseModel):
    path: Path
    size: int
    last_modified: datetime | None = None


class LocalPathSourceProcessor(
    BaseSourceProcessor[LocalPathSource, LocalPathFileIdentifier]
):
    def __init__(self, source: LocalPathSource):
        super().__init__(source)
        self._source = source

    @classmethod
    def get_config_types(cls) -> tuple[type[BaseModel], ...]:
        return (LocalPathSource,)

    def _initialize(self):
        """Validate that the path exists."""
        if not self._source.path.exists():
            raise FileNotFoundError(f"Path does not exist: {self._source.path}")

    def _finalize(self):
        """No cleanup needed for local filesystem."""

    def _list_document_ids(self) -> Iterator[LocalPathFileIdentifier]:
        """
        List all files based on the source configuration.
        - If path is a file, yield that single file
        - If path is a directory, discover files based on pattern and recursive settings
        """
        path = self._source.path

        if path.is_file():
            # Single file case
            stat = path.stat()
            yield LocalPathFileIdentifier(
                path=path,
                size=stat.st_size,
                last_modified=datetime.fromtimestamp(stat.st_mtime, tz=timezone.utc),
            )
        elif path.is_dir():
            # Directory case - use glob or rglob based on recursive setting
            glob = path.rglob if self._source.recursive else path.glob
            patterns = _expand_braces(self._source.pattern)
            # One glob per brace alternative, a file matched twice is listed once
            files = (
                glob(patterns[0])
                if len(patterns) == 1
                else dict.fromkeys(
                    file_path for pattern in patterns for file_path in glob(pattern)
                )
            )

            for file_path in files:
                # Only yield actual files, not directories
                # Skip hidden files, temporary files, and system metadata
                if file_path.is_file() and not _should_ignore_file(file_path):
                    stat = file_path.stat()
                    yield LocalPathFileIdentifier(
                        path=file_path,
                        size=stat.st_size,
                        last_modified=datetime.fromtimestamp(
                            stat.st_mtime, tz=timezone.utc
                        ),
                    )
        else:
            raise ValueError(f"Path is neither a file nor a directory: {path}")

    def _count_documents(self) -> int:
        """Count total number of documents."""
        return sum(1 for _ in self._list_document_ids())

    def _fetch_document_by_id(
        self,
        identifier: LocalPathFileIdentifier,
        *,
        max_file_size: int | None = None,
    ) -> DocumentStream:
        """Fetch a document by opening the file from the local filesystem."""
        limit = normalize_max_file_size(max_file_size)
        if limit is not None and identifier.size > limit:
            raise SourceLimitExceededError(
                f"Source '{identifier.path}' exceeds max_file_size={limit} bytes"
            )

        file_path = identifier.path

        # Open file in binary mode and return as DocumentStream
        with open(file_path, "rb") as f:
            content = f.read()

        from io import BytesIO

        buffer = BytesIO(content)

        return DocumentStream(name=str(file_path), stream=buffer)

    @override
    def _make_document_ref(
        self, identifier: LocalPathFileIdentifier, source_index: int
    ) -> SourceDocumentRef[LocalPathFileIdentifier]:
        file_path = identifier.path
        return SourceDocumentRef(
            id=identifier,
            source_index=source_index,
            source_uri=str(file_path),
            filename=str(file_path),
        )

    def _fetch_documents(
        self, *, max_file_size: int | None = None
    ) -> Iterator[DocumentStream]:
        """Iterate through all documents."""
        for identifier in self._list_document_ids():
            yield self._fetch_document_by_id(
                identifier,
                max_file_size=max_file_size,
            )
