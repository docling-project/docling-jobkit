"""Run one extraction task in the current process (local and RQ engines).

The Ray engine splits a task into per-source requests and runs them on its
converter replicas. It uses the same building blocks: source expansion with
identities, ``DocumentExtractionManager.extract_document`` and
``ExtractionResultWriter``. The result format, the target handling and the
callbacks are therefore the same on every engine.
"""

import logging
import time
from typing import TYPE_CHECKING

from docling.datamodel.base_models import DocumentStream
from docling.datamodel.service.responses import DoclingTaskResult

from docling_jobkit.config.target_config import PresignedConfig
from docling_jobkit.connectors.source_processor import ConverterSource
from docling_jobkit.convert.extraction_manager import DocumentExtractionManager
from docling_jobkit.convert.extraction_results import ExtractionResultWriter
from docling_jobkit.convert.results import CallbackMode, _maybe_emit_set_num_docs
from docling_jobkit.convert.source_expansion import expand_task_sources_with_identities
from docling_jobkit.datamodel.task import Task
from docling_jobkit.public_errors import (
    PipelineInitializationError,
    build_public_error_item,
)

if TYPE_CHECKING:
    from docling_jobkit.orchestrators.callback_invoker import CallbackInvoker

_log = logging.getLogger(__name__)


def source_filename(source: ConverterSource) -> str:
    """Public file name of an expanded source, without a query string."""
    if isinstance(source, DocumentStream):
        return source.name
    return str(source).split("?", 1)[0].rstrip("/").rsplit("/", 1)[-1] or "document"


def run_extraction_task(
    task: Task,
    extraction_manager: DocumentExtractionManager,
    *,
    presigned_config: PresignedConfig | None = None,
    callback_invoker: "CallbackInvoker | None" = None,
    debug_error_details: bool = False,
    allow_external_plugins: bool = False,
) -> DoclingTaskResult:
    """Extract the task's documents one at a time and build the task result.

    A failure that applies to the full request (model selection, pipeline
    setup) fails the task. A failure of one document is recorded on that
    document and the other documents continue.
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
    sources, identities, headers = expand_task_sources_with_identities(
        task,
        max_file_size=extraction_manager.config.max_file_size,
        allow_external_plugins=allow_external_plugins,
    )
    _maybe_emit_set_num_docs(
        callback_invoker=callback_invoker,
        callbacks=task.callbacks,
        task_id=task.task_id,
        total_docs=len(sources),
        callback_mode=CallbackMode.FULL,
    )
    with ExtractionResultWriter(
        task,
        total_docs=len(sources),
        presigned_config=presigned_config,
        callback_invoker=callback_invoker,
        debug_error_details=debug_error_details,
        allow_external_plugins=allow_external_plugins,
        model_name=model_name,
    ) as writer:
        for source, identity in zip(sources, identities, strict=True):
            try:
                result = extraction_manager.extract_document(
                    source, extract_spec, extract_options, headers
                )
            except PipelineInitializationError:
                raise
            except Exception as exc:
                _log.warning(
                    "Extraction of document %s in task %s failed: %s",
                    identity.source_index,
                    task.task_id,
                    exc.__class__.__name__,
                )
                writer.add_failure(
                    identity, source_filename(source), build_public_error_item(exc)
                )
                continue
            writer.add(result, identity)
        task_result, _ = writer.finish(start_time)
    return task_result
