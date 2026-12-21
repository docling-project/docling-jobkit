"""Run one extraction task in the current process (local and RQ engines).

The Ray engine splits a task into per-source requests and runs them on its
converter replicas. It uses the same building blocks: ref listing with one
fetch per document, ``DocumentExtractionManager.extract_document`` and
``ExtractionResultWriter``. The result format, the target handling and the
callbacks are therefore the same on every engine.
"""

import logging
import time
from contextlib import ExitStack
from dataclasses import dataclass
from functools import partial
from typing import TYPE_CHECKING, Any, Callable, Optional

from pydantic import BaseModel

from docling.datamodel.base_models import DocumentStream
from docling.datamodel.service.responses import DoclingTaskResult

from docling_jobkit.config.target_config import PresignedConfig
from docling_jobkit.connectors.artifact_paths import hash_path_component
from docling_jobkit.connectors.source_processor import (
    ChunkingNotSupportedError,
    ConverterSource,
)
from docling_jobkit.connectors.source_processor_factory import get_source_processor
from docling_jobkit.convert.chunk_execution import _resolve_headers
from docling_jobkit.convert.extraction_manager import DocumentExtractionManager
from docling_jobkit.convert.extraction_results import ExtractionResultWriter
from docling_jobkit.convert.results import CallbackMode, _maybe_emit_set_num_docs
from docling_jobkit.datamodel.source_identity import SourceIdentity
from docling_jobkit.datamodel.task import Task
from docling_jobkit.public_errors import (
    PipelineInitializationError,
    build_public_error_item,
)

if TYPE_CHECKING:
    from docling_jobkit.orchestrators.callback_invoker import CallbackInvoker

_log = logging.getLogger(__name__)

# Refs listed per connector call. Listing reads metadata only.
_LISTING_CHUNK_SIZE = 128


@dataclass(frozen=True)
class _Work:
    """One document to extract: its identity, its name and how to fetch it."""

    identity: SourceIdentity
    filename: str
    fetch: Callable[[], ConverterSource]


def source_filename(source: ConverterSource) -> str:
    """Public file name of an expanded source, without a query string."""
    if isinstance(source, DocumentStream):
        return source.name
    return str(source).split("?", 1)[0].rstrip("/").rsplit("/", 1)[-1] or "document"


def _list_extraction_work(
    task: Task,
    stack: ExitStack,
    *,
    max_file_size: int | None,
    allow_external_plugins: bool,
) -> tuple[list[_Work], Optional[dict[str, Any]]]:
    """List the task's documents without fetching the documents of a connector.

    A connector that lists refs (object storage, local path) gives one fetch
    function for each ref, as on the Ray engine: the documents are fetched one
    at a time during extraction. Its processor stays open in ``stack``. Inline
    sources and connectors that cannot list refs are expanded now.
    """
    work: list[_Work] = []
    headers: Optional[dict[str, Any]] = None
    for source_index, source in enumerate(task.sources):
        if isinstance(source, DocumentStream):
            work.append(_inline_work(source_index, source, source.name))
            continue
        if not isinstance(source, BaseModel):
            raise RuntimeError(f"Unsupported runtime task source: {type(source)!r}")
        processor = stack.enter_context(
            get_source_processor(source, allow_external_plugins=allow_external_plugins)
        )
        if headers is None:
            headers = processor.converter_headers()
        try:
            refs = [
                ref.model_copy(update={"source_index": source_index})
                for chunk in processor.iterate_document_chunks(_LISTING_CHUNK_SIZE)
                for ref in chunk.refs
            ]
        except ChunkingNotSupportedError:
            for expanded in processor.iterate_converter_sources(
                max_file_size=max_file_size
            ):
                uri = (
                    expanded.name
                    if isinstance(expanded, DocumentStream)
                    else str(expanded)
                )
                work.append(_inline_work(source_index, expanded, uri))
            continue
        if headers is None:
            headers = _resolve_headers(processor, refs)
        work.extend(
            _Work(
                identity=SourceIdentity(
                    source_index=ref.source_index,
                    source_uri=ref.source_uri,
                    source_key=hash_path_component(ref.source_uri),
                ),
                filename=ref.filename,
                fetch=partial(
                    processor.fetch_converter_source_by_ref,
                    ref,
                    max_file_size=max_file_size,
                ),
            )
            for ref in refs
        )
    return work, headers


def _inline_work(source_index: int, source: ConverterSource, uri: str) -> _Work:
    return _Work(
        identity=SourceIdentity(
            source_index=source_index,
            source_uri=uri,
            source_key=hash_path_component(uri),
        ),
        filename=source_filename(source),
        fetch=lambda: source,
    )


def run_extraction_task(
    task: Task,
    extraction_manager: DocumentExtractionManager,
    *,
    presigned_config: PresignedConfig | None = None,
    callback_invoker: "CallbackInvoker | None" = None,
    debug_error_details: bool = False,
    allow_external_plugins: bool = False,
    task_wide_exceptions: tuple[type[BaseException], ...] = (),
) -> DoclingTaskResult:
    """Extract the task's documents one at a time and build the task result.

    A failure that applies to the full request (model selection, pipeline
    setup, or an exception type in ``task_wide_exceptions``, such as the job
    timeout of the engine) fails the task. A failure to fetch or extract one
    document is recorded on that document and the other documents continue.
    """
    start_time = time.monotonic()
    extract_options = task.extract_options
    if extract_options is None:
        raise RuntimeError("Extraction task is missing extract_options.")
    extract_spec = task.extract_spec
    if extract_spec is None:
        raise RuntimeError("Extraction task is missing extract_spec.")

    model_name = extraction_manager.resolve_extraction_model(
        extract_options
    ).model_spec.name
    with ExitStack() as stack:
        work, headers = _list_extraction_work(
            task,
            stack,
            max_file_size=extraction_manager.config.max_file_size,
            allow_external_plugins=allow_external_plugins,
        )
        _maybe_emit_set_num_docs(
            callback_invoker=callback_invoker,
            callbacks=task.callbacks,
            task_id=task.task_id,
            total_docs=len(work),
            callback_mode=CallbackMode.FULL,
        )
        writer = stack.enter_context(
            ExtractionResultWriter(
                task,
                total_docs=len(work),
                presigned_config=presigned_config,
                callback_invoker=callback_invoker,
                debug_error_details=debug_error_details,
                allow_external_plugins=allow_external_plugins,
                model_name=model_name,
            )
        )
        for item in work:
            try:
                # The fetched document is not kept after this call.
                result = extraction_manager.extract_document(
                    item.fetch(), extract_spec, extract_options, headers
                )
            except PipelineInitializationError:
                raise
            except task_wide_exceptions:
                raise
            except Exception as exc:
                _log.warning(
                    "Extraction of document %s in task %s failed: %s",
                    item.identity.source_index,
                    task.task_id,
                    exc.__class__.__name__,
                )
                writer.add_failure(
                    item.identity, item.filename, build_public_error_item(exc)
                )
                continue
            writer.add(result, item.identity)
            del result
        task_result, _ = writer.finish(start_time)
    return task_result
