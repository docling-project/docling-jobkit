"""Ray Serve coordinator/converter deployments for document processing."""

from __future__ import annotations

import asyncio
import dataclasses
import datetime
import gc
import logging
import shutil
import tempfile
import threading
import time
from collections.abc import Awaitable, Callable
from contextlib import ExitStack
from copy import deepcopy
from dataclasses import dataclass
from functools import partial
from io import BytesIO
from pathlib import Path
from typing import Any, Iterator, Optional, cast

import ray
from pydantic import BaseModel
from ray import ObjectRef, serve
from ray.serve.handle import DeploymentResponse

from docling.datamodel.base_models import (
    ConversionStatus,
    DocumentStream,
    ErrorItem,
)
from docling.datamodel.document import ConversionResult
from docling.datamodel.extraction import DocumentExtractionResult, ExtractionSpec
from docling.datamodel.service.callbacks import (
    ProgressSetNumDocs,
    ProgressUpdateProcessed,
)
from docling.datamodel.service.options import (
    ConvertDocumentsOptions,
    ExtractDocumentsOptions,
)
from docling.datamodel.service.responses import FailurePhase, PublicFailureInfo
from docling.datamodel.service.sources import FileSource, HttpSource, S3Coordinates
from docling.datamodel.service.targets import PresignedUrlTarget
from docling.datamodel.service.tasks import TaskType
from docling.datamodel.settings import settings as docling_settings
from docling.utils.profiling import ProfilingItem
from docling_core.types.doc.document import DoclingDocument

from docling_jobkit.connectors.artifact_paths import hash_path_component
from docling_jobkit.connectors.connector_factory import (
    get_source_connector_factory,
    get_target_connector_factory,
)
from docling_jobkit.connectors.source_processor import (
    ConverterSource,
    DocumentChunk,
    SourceDocumentRef,
)
from docling_jobkit.connectors.source_processor_factory import get_source_processor
from docling_jobkit.convert.chunk_execution import _resolve_headers, open_chunk_sources
from docling_jobkit.convert.chunking import (
    DocumentChunkerManager,
    process_chunkable_results,
)
from docling_jobkit.convert.extraction_manager import (
    DocumentExtractionManager,
    DocumentExtractionManagerConfig,
)
from docling_jobkit.convert.extraction_results import ExtractionResultWriter
from docling_jobkit.convert.manager import (
    DoclingConverterManager,
    DoclingConverterManagerConfig,
)
from docling_jobkit.convert.materialization import (
    MaterializationError,
    MaterializationLimits,
    materialize_and_preflight,
)
from docling_jobkit.convert.results import (
    CallbackMode,
    _build_processed_docs_item,
    _is_exportable_status,
    _maybe_emit_document_completed,
    _process_exportable_results_internal,
    process_exportable_results,
)
from docling_jobkit.convert.source_expansion import (
    expand_task_sources,
    expand_task_sources_with_identities,
)
from docling_jobkit.datamodel.convert import normalize_page_range
from docling_jobkit.datamodel.exportable_document import (
    ExportableDocument,
    source_to_public_uri,
)
from docling_jobkit.datamodel.result import (
    DoclingTaskResult,
    DocumentArtifactItem,
    ExportDocumentResponse,
    ExportResult,
    ExtractionTaskResult,
    PresignedArtifactResult,
    RemoteTargetResult,
    ResultType,
)
from docling_jobkit.datamodel.source_identity import SourceIdentity
from docling_jobkit.datamodel.task import Task
from docling_jobkit.datamodel.task_meta import TaskStatus
from docling_jobkit.orchestrators.callback_invoker import CallbackInvoker
from docling_jobkit.orchestrators.completion_callbacks import (
    emit_task_completed_callback,
)
from docling_jobkit.orchestrators.ray.config import (
    RayOrchestratorConfig,
    parse_memory_bytes,
)
from docling_jobkit.orchestrators.ray.failure_classification import (
    classify_ray_public_task_failure,
    is_request_wide_capability_failure,
    task_target_kind,
)
from docling_jobkit.orchestrators.ray.logging_utils import (
    configure_ray_actor_logging,
)
from docling_jobkit.orchestrators.ray.metrics_recorder import RayMetricsRecorder
from docling_jobkit.orchestrators.ray.metrics_utils import (
    ConversionMetrics,
    get_metrics_from_exportable_doc,
)
from docling_jobkit.orchestrators.ray.models import (
    ConverterFailureResult,
    ConverterRequest,
    ConverterTaskResult,
    ExtractChunkRequest,
    ExtractPassthroughRequest,
    MaterializedConvertRequest,
    PassthroughTaskRequest,
    SliceConvertRequest,
    SlicePlan,
    SliceSpec,
    SourceChunkConvertRequest,
    TaskUpdate,
)
from docling_jobkit.orchestrators.ray.redis_helper import RedisStateManager
from docling_jobkit.public_errors import (
    build_public_error_item,
    build_public_error_item_from_failure,
    is_client_actionable_failure,
)

_log = logging.getLogger(__name__)

_SOURCE_CHUNK_CALLBACK_MODE = CallbackMode.CHILD_ONLY

# Number of emit_* calls between recreations of an actor's RayMetricsRecorder.
# Constructing RayMetricsRecorder() eagerly at actor __init__ time registers
# its OpenTelemetry instruments during actor startup -- the exact window
# where a transient GCS connection hiccup has been observed to silently
# wedge that registration: emit_metrics() keeps succeeding with no error,
# but the metric never reaches /metrics. Deferring creation to first use
# (see _refresh_metrics_recorder) avoids the highest-risk window, since
# Serve only routes traffic to a replica once it is already confirmed
# healthy. Periodically recreating the instruments thereafter bounds how
# long a wedge -- at startup or later -- can persist without a full actor
# restart; Ray's metrics backend already aggregates same-named metrics
# across actors by design, so re-registering under the same name mid-life
# is safe and picked up seamlessly by Prometheus as a continuation of the
# same series.
_METRICS_RECORDER_REFRESH_INTERVAL = 2000


def _refresh_metrics_recorder(
    current: RayMetricsRecorder | None,
    call_count: int,
    generate_metrics: bool,
) -> tuple[RayMetricsRecorder | None, int]:
    """Return a (possibly newly constructed) metrics recorder and call count.

    Lazily creates the recorder on first use, then periodically recreates it
    every _METRICS_RECORDER_REFRESH_INTERVAL calls to self-heal a wedged
    registration. See the module-level comment above for why this exists.
    """
    if not generate_metrics:
        return None, 0
    if current is None or call_count >= _METRICS_RECORDER_REFRESH_INTERVAL:
        return RayMetricsRecorder(), 0
    return current, call_count


# Back-off between retries when a coordinator is fully starved of converter units
# (the tenant's whole budget is held by its own sibling tasks and nothing is in
# flight on this coordinator to wait on). Only this rare case polls; coordinators
# with in-flight children wait on child completion instead.
_CONVERTER_UNIT_POLL_INTERVAL_S = 0.25


async def _await_converter_response(response: Any, timeout_s: Optional[float]) -> Any:
    """Await a converter call, cancelling it when the wait is cancelled or times out.

    Ray Serve passes a parent request's cancellation on to child requests only for
    direct-ingress deployments, so the coordinator cancels its converter calls
    itself. Otherwise a cancelled or timed-out task keeps a converter busy.
    """
    try:
        if timeout_s is None:
            return await response
        try:
            return await asyncio.wait_for(response, timeout=timeout_s)
        except asyncio.TimeoutError:
            raise TimeoutError(
                f"Converter call exceeded converter_request_timeout ({timeout_s:.0f}s)"
            ) from None
    except (asyncio.CancelledError, TimeoutError):
        if isinstance(response, DeploymentResponse):
            response.cancel()
        raise


@dataclass(eq=False)
class _ConversionThread:
    """A converter call running in a worker thread (identity-hashed)."""

    finished: bool = False
    abandoned_at: Optional[float] = None


def _abandoned_conversion_grace_s(config: RayOrchestratorConfig) -> float:
    if config.abandoned_conversion_grace_s is not None:
        return config.abandoned_conversion_grace_s
    return (config.document_timeout or 0.0) + 60.0


def _recycle_on_abandoned_conversion(config: RayOrchestratorConfig) -> bool:
    """Whether a replica may report unhealthy over an abandoned conversion.

    After the replica reports unhealthy, Serve stops it and force-kills it once
    graceful_shutdown_timeout_s has passed. The replica keeps taking requests
    until then, so the grace period must let any such request finish; otherwise
    an unrelated conversion would be killed with it.
    """
    if not config.recycle_converter_on_abandoned_conversion:
        return False
    graceful = config.graceful_shutdown_timeout_s
    document_timeout = config.document_timeout
    if graceful is None or document_timeout is None or graceful < document_timeout:
        _log.warning(
            "recycle_converter_on_abandoned_conversion is disabled: it requires "
            "graceful_shutdown_timeout_s (%s) >= document_timeout (%s)",
            graceful,
            document_timeout,
        )
        return False
    return True


DEFAULT_SERVE_APP_NAME = "docling_processor"

try:
    import psutil

    PSUTIL_AVAILABLE = True
except ImportError:
    PSUTIL_AVAILABLE = False
    _log.warning("psutil not available - memory monitoring disabled")


def _is_pdf_source(source: Any) -> bool:
    if isinstance(source, FileSource):
        return source.filename.lower().endswith(".pdf")
    if isinstance(source, HttpSource):
        return str(source.url).lower().split("?", 1)[0].endswith(".pdf")
    return False


def _to_exportable_documents(
    task: Task,
    conv_results: list[ConversionResult],
) -> list[ExportableDocument]:
    return [
        ExportableDocument.from_conversion_result(
            conv_res,
            source_index=idx,
            source_uri=(
                source_to_public_uri(task.sources[idx])
                if idx < len(task.sources)
                else str(conv_res.input.file)
            ),
            target_document_version=task.target_document_version,
        )
        for idx, conv_res in enumerate(conv_results)
    ]


def _to_exportable_documents_from_chunk(
    task: Task,
    chunk: DocumentChunk[Any, Any],
    conv_results: list[ConversionResult],
) -> list[ExportableDocument]:
    exportable: list[ExportableDocument] = []
    for idx, conv_res in enumerate(conv_results):
        ref = chunk.refs[idx] if idx < len(chunk.refs) else None
        exportable.append(
            ExportableDocument.from_conversion_result(
                conv_res,
                source_index=ref.source_index if ref is not None else idx,
                source_uri=(
                    ref.source_uri if ref is not None else str(conv_res.input.file)
                ),
                target_document_version=task.target_document_version,
            )
        )
    return exportable


def _count_documents_for_task(
    task: Task,
    *,
    allow_external_plugins: bool = False,
    allow_server_identity_for_tasks: bool = False,
) -> int | None:
    """Return the total document count for a single-source expandable task.

    Opens the source processor for each non-stream source and calls
    ``count_documents()``.  Returns ``None`` when the task has no sources,
    when every source returns ``None`` (i.e. the connector does not support
    pre-listing), or when the source is a raw ``DocumentStream`` (already
    materialised — caller should use ``len(task.sources)`` directly).

    The result is used as ``expected_doc_count`` so that progress callbacks
    report the correct ``total_docs`` for multi-document connectors that go
    through the passthrough path (Azure Blob, Local Path, FileNet, GCS,
    Google Drive, SharePoint).
    """
    total: int | None = None
    for source in task.sources:
        if isinstance(source, DocumentStream):
            # Already a single materialised document; contributes 1.
            total = (total or 0) + 1
            continue
        if not isinstance(source, BaseModel):
            continue
        with get_source_processor(
            source,
            allow_external_plugins=allow_external_plugins,
            allow_server_identity_for_tasks=allow_server_identity_for_tasks,
        ) as proc:
            n = proc.count_documents()
        if n is None:
            # This source cannot pre-count; bail out — we cannot give a
            # reliable total if any source is opaque.
            return None
        total = (total or 0) + n
    return total


def _is_s3_fanout_task(task: Task, *, allow_external_plugins: bool = False) -> bool:
    first_target = task.targets[0] if task.targets else None
    target_factory = get_target_connector_factory(allow_external_plugins)
    target_mode = (
        target_factory.result_mode(first_target)  # type: ignore[arg-type]
        if target_factory.supports(first_target)  # type: ignore[arg-type]
        else None
    )
    return (
        task.task_type == TaskType.CONVERT
        and target_mode in {"artifacts", "presigned"}
        and len(task.sources) > 0
        and any(isinstance(source, S3Coordinates) for source in task.sources)
    )


def _validate_no_s3_source_in_passthrough(task: Task) -> None:
    if any(isinstance(source, S3Coordinates) for source in task.sources):
        raise RuntimeError(
            "S3Coordinates sources must not reach the passthrough path; "
            "routing should have directed this task to the S3 fan-out handler."
        )


def _source_filename(source: ConverterSource) -> str:
    if isinstance(source, DocumentStream):
        return source.name
    return str(source).split("?", 1)[0].rstrip("/").rsplit("/", 1)[-1] or "document"


def _rewound(source: ConverterSource) -> ConverterSource:
    """Return the source ready to read again; a retry must not see an empty stream."""
    if isinstance(source, DocumentStream):
        source.stream.seek(0)
    return source


def _offset_chunk_refs(
    chunk: DocumentChunk[Any, Any], source_index_offset: int, chunk_index: int
) -> DocumentChunk[Any, Any]:
    refs = [
        ref.model_copy(update={"source_index": ref.source_index + source_index_offset})
        for ref in chunk.refs
    ]
    return DocumentChunk(source=chunk.source, refs=refs, chunk_index=chunk_index)


def _aggregate_s3_fanout_results(
    task: Task,
    child_results: list[ConverterTaskResult],
    processing_time: float,
) -> DoclingTaskResult:
    result: PresignedArtifactResult | RemoteTargetResult | ExtractionTaskResult
    if child_results and all(
        isinstance(child_result.task_result.result, ExtractionTaskResult)
        for child_result in child_results
    ):
        # Children arrive in dispatch order; a stable sort on the request index
        # keeps each source's expanded order.
        result = ExtractionTaskResult(
            documents=sorted(
                (
                    document
                    for child_result in child_results
                    for document in cast(
                        ExtractionTaskResult, child_result.task_result.result
                    ).documents
                ),
                key=lambda document: document.source_index,
            )
        )
    elif all(
        isinstance(child_result.task_result.result, PresignedArtifactResult)
        for child_result in child_results
    ):
        presigned_results = [
            cast(PresignedArtifactResult, child_result.task_result.result)
            for child_result in child_results
        ]
        documents = sorted(
            (
                document
                for presigned_result in presigned_results
                for document in presigned_result.documents
            ),
            key=lambda document: document.source_index,
        )
        result = PresignedArtifactResult(documents=documents)
    else:
        result = RemoteTargetResult()

    return DoclingTaskResult(
        result=result,
        processing_time=processing_time,
        num_succeeded=sum(
            child_result.task_result.num_succeeded for child_result in child_results
        ),
        num_partially_succeeded=sum(
            child_result.task_result.num_partially_succeeded
            for child_result in child_results
        ),
        num_failed=sum(
            child_result.task_result.num_failed for child_result in child_results
        ),
        num_converted=sum(
            child_result.task_result.num_converted for child_result in child_results
        ),
    )


def _emit_s3_update_processed(
    task: Task,
    callback_invoker: Optional[CallbackInvoker],
    child_results: list[ConverterTaskResult],
    summary: DoclingTaskResult,
) -> None:
    if not callback_invoker or not task.callbacks:
        return
    callback_invoker.invoke_callbacks_async(
        callbacks=task.callbacks,
        task_id=task.task_id,
        progress=ProgressUpdateProcessed(
            num_processed=sum(len(result.processed_docs) for result in child_results),
            num_succeeded=summary.num_succeeded,
            num_partially_succeeded=summary.num_partially_succeeded,
            num_failed=summary.num_failed,
            docs=[doc for result in child_results for doc in result.processed_docs],
        ),
    )


def _failed_task_placeholder(task_size: int) -> DoclingTaskResult:
    return DoclingTaskResult(
        result=RemoteTargetResult(),
        processing_time=0.0,
        num_converted=0,
        num_succeeded=0,
        num_partially_succeeded=0,
        num_failed=task_size,
    )


def _build_failed_source_chunk_exportable_document(
    ref: SourceDocumentRef[Any],
    error: ErrorItem,
) -> ExportableDocument:
    return ExportableDocument(
        file=Path(ref.filename),
        status=ConversionStatus.FAILURE,
        errors=[error],
        source_index=ref.source_index,
        source_uri=ref.source_uri,
    )


def _build_failed_source_chunk_result(
    chunk: DocumentChunk[Any, Any],
    error: ErrorItem,
    *,
    target: Any,
    debug_error_details: bool,
) -> ConverterTaskResult:
    failed_documents = [
        _build_failed_source_chunk_exportable_document(ref, error) for ref in chunk.refs
    ]
    processed_docs = [
        _build_processed_docs_item(
            exportable_document,
            debug_error_details=debug_error_details,
        )
        for exportable_document in failed_documents
    ]
    if isinstance(target, PresignedUrlTarget):
        presigned_result = PresignedArtifactResult(documents=[])
        for exportable_document in failed_documents:
            source_index = exportable_document.source_index
            if source_index is None:
                raise RuntimeError(
                    "Failed source chunk document is missing source_index"
                )
            presigned_result.documents.append(
                DocumentArtifactItem(
                    source_index=source_index,
                    source_uri=exportable_document.source_uri
                    or str(exportable_document.file),
                    filename=exportable_document.file.name,
                    status=exportable_document.status,
                    errors=exportable_document.errors,
                    timings=exportable_document.timings,
                    artifacts=[],
                )
            )
        result: RemoteTargetResult | PresignedArtifactResult = presigned_result
    else:
        result = RemoteTargetResult()
    return ConverterTaskResult(
        task_result=DoclingTaskResult(
            result=result,
            processing_time=0.0,
            num_succeeded=0,
            num_partially_succeeded=0,
            num_failed=len(failed_documents),
            num_converted=len(failed_documents),
        ),
        processed_docs=processed_docs,
    )


def _build_materialization_failure_result(
    task: Task,
    source: FileSource | HttpSource,
    exc: MaterializationError,
    start_time: float,
    *,
    debug_error_details: bool,
    allow_external_plugins: bool,
) -> DoclingTaskResult:
    """Per-document result + progress callbacks for an admission-time source rejection.

    Emits the same SET_NUM_DOCS / DOCUMENT_COMPLETED / UPDATE_PROCESSED callbacks a
    source rejected inside the converter produces on the passthrough path, so metering
    stays in parity. The result is built inline rather than routed through
    process_exportable_results: a preflight rejection must not initialize target storage
    (no presigned client setup, no presigned_config requirement) nor depend on
    task.convert_options, both of which would turn a source failure into a target/config
    failure and skip these callbacks.
    """
    filename = source.filename if isinstance(source, FileSource) else "document.pdf"
    error_item = build_public_error_item(exc)
    failed_document = ExportableDocument(
        file=Path(filename),
        status=ConversionStatus.FAILURE,
        errors=[error_item],
        source_index=0,
        source_uri=source_to_public_uri(source),
    )

    callback_invoker = CallbackInvoker() if task.callbacks else None
    if callback_invoker and task.callbacks:
        callback_invoker.invoke_callbacks_async(
            callbacks=task.callbacks,
            task_id=task.task_id,
            progress=ProgressSetNumDocs(num_docs=1),
        )
        _maybe_emit_document_completed(
            callback_invoker=callback_invoker,
            callbacks=task.callbacks,
            task_id=task.task_id,
            exportable_document=failed_document,
            total_processed=1,
            total_docs=1,
            callback_mode=CallbackMode.FULL,
            debug_error_details=debug_error_details,
        )
        callback_invoker.invoke_callbacks_async(
            callbacks=task.callbacks,
            task_id=task.task_id,
            progress=ProgressUpdateProcessed(
                num_processed=1,
                num_succeeded=0,
                num_partially_succeeded=0,
                num_failed=1,
                docs=[
                    _build_processed_docs_item(
                        failed_document, debug_error_details=debug_error_details
                    )
                ],
            ),
        )

    # Mirror the success-path result shape (convert/results.py) via result_mode()
    # rather than enumerating concrete storage target types, so plugin artifact
    # targets get the same RemoteTargetResult envelope on a preflight failure that
    # they get on success. supports() is False for InBody/Zip (service-only
    # targets), which fall through to the in-body ExportResult.
    first_target = task.targets[0] if task.targets else None
    target_factory = get_target_connector_factory(allow_external_plugins)
    target_mode = (
        target_factory.result_mode(first_target)  # type: ignore[arg-type]
        if target_factory.supports(first_target)  # type: ignore[arg-type]
        else None
    )
    if target_mode == "presigned":
        result: ResultType = PresignedArtifactResult(
            documents=[
                DocumentArtifactItem(
                    source_index=0,
                    source_uri=failed_document.source_uri,
                    filename=filename,
                    status=ConversionStatus.FAILURE,
                    errors=[error_item],
                )
            ]
        )
    elif target_mode == "artifacts":
        result = RemoteTargetResult()
    else:
        result = ExportResult(
            document=ExportDocumentResponse(filename=filename),
            status=ConversionStatus.FAILURE,
            errors=[error_item],
        )

    return DoclingTaskResult(
        result=result,
        processing_time=time.monotonic() - start_time,
        num_converted=1,
        num_succeeded=0,
        num_partially_succeeded=0,
        num_failed=1,
    )


def _build_slice_plan(
    total_pages: int,
    requested_page_range: tuple[int, int],
    max_page_slice_size: int,
) -> SlicePlan:
    requested_page_range = normalize_page_range(requested_page_range)
    start_page, end_page = requested_page_range
    if start_page > total_pages:
        raise ValueError(
            f"Requested page_range starts at {start_page}, but the document has only {total_pages} pages"
        )

    effective_range = (start_page, min(end_page, total_pages))
    slices: list[SliceSpec] = []
    slice_index = 0
    for slice_start in range(
        effective_range[0], effective_range[1] + 1, max_page_slice_size
    ):
        slice_end = min(slice_start + max_page_slice_size - 1, effective_range[1])
        slices.append(
            SliceSpec(page_range=(slice_start, slice_end), slice_index=slice_index)
        )
        slice_index += 1

    return SlicePlan(
        total_pages=total_pages,
        slices=slices,
        effective_page_range=effective_range,
    )


def _merge_timings(
    exportable_documents: list[ExportableDocument],
) -> dict[str, ProfilingItem]:
    merged: dict[str, ProfilingItem] = {}
    for exportable_document in exportable_documents:
        for name, item in exportable_document.timings.items():
            if name not in merged:
                merged[name] = deepcopy(item)
                continue

            merged_item = merged[name]
            merged_item.count += item.count
            merged_item.times.extend(item.times)
            merged_item.start_timestamps.extend(item.start_timestamps)

    return merged


def _build_failed_slice_result(
    filename: str,
    page_range: tuple[int, int],
    slice_index: int,
    exc: Exception,
    *,
    debug_error_details: bool,
) -> ExportableDocument:
    return ExportableDocument(
        file=Path(filename),
        status=ConversionStatus.FAILURE,
        errors=[build_public_error_item(exc)],
        source_index=0,
        source_uri=filename,
        page_range=page_range,
        slice_index=slice_index,
    )


def _slice_sort_key(result: ExportableDocument) -> int:
    if result.slice_index is None:
        raise RuntimeError("Slice result is missing slice_index")
    return result.slice_index


def _assemble_slice_results(
    slice_results: list[ExportableDocument],
) -> ExportableDocument:
    ordered_results = sorted(slice_results, key=_slice_sort_key)
    successful_results = [
        result
        for result in ordered_results
        if _is_exportable_status(result.status) and result.document is not None
    ]
    if not successful_results:
        raise RuntimeError("No successful child chunks were produced")

    assembled_doc = (
        successful_results[0].document
        if len(successful_results) == 1
        else DoclingDocument.concatenate(
            [
                result.document
                for result in successful_results
                if result.document is not None
            ]
        )
    )
    final_status = (
        ConversionStatus.SUCCESS
        if all(result.status == ConversionStatus.SUCCESS for result in ordered_results)
        else ConversionStatus.PARTIAL_SUCCESS
    )
    errors = [error for result in ordered_results for error in result.errors]

    return ExportableDocument(
        file=successful_results[0].file,
        document_hash=successful_results[0].document_hash,
        document_type=successful_results[0].document_type,
        status=final_status,
        errors=errors,
        timings=_merge_timings(ordered_results),
        document=assembled_doc,
        source_index=successful_results[0].source_index,
        source_uri=successful_results[0].source_uri,
    )


def _finalize_slice_results(
    *,
    task: Task,
    slice_refs: list[ObjectRef],
    work_dir: Path,
    presigned_config: Any,
    callback_invoker: Optional[CallbackInvoker],
    start_time: float,
    debug_error_details: bool,
    allow_external_plugins: bool,
    allow_server_identity_for_tasks: bool,
    chunker_manager: Optional[DocumentChunkerManager] = None,
    chunking_options: Any = None,
) -> tuple[DoclingTaskResult, ConversionMetrics]:
    """Fetch child slice outputs, merge them, and build the parent task result.

    Returns the task result alongside the merged document's metrics record
    (see get_metrics_from_exportable_doc); the caller emits it through the
    coordinator's own RayMetricsRecorder, since the coordinator constructs
    one whenever generate_metrics is enabled.
    """
    # This is the only place where full slice documents enter the coordinator's
    # heap, and it runs inside the slice_finalization_semaphore guard.
    slice_results: list[ExportableDocument] = ray.get(slice_refs)
    merged_document = _assemble_slice_results(slice_results)
    merged_document.target_document_version = task.target_document_version

    task_result = process_exportable_results(
        task=task,
        exportable_documents=[merged_document],
        work_dir=work_dir,
        presigned_config=presigned_config,
        callback_invoker=callback_invoker,
        start_time=start_time,
        debug_error_details=debug_error_details,
        allow_external_plugins=allow_external_plugins,
        allow_server_identity_for_tasks=allow_server_identity_for_tasks,
        chunker_manager=chunker_manager,
        chunking_options=chunking_options,
    )
    return task_result, get_metrics_from_exportable_doc(merged_document)


@serve.deployment
class DoclingProcessorConverterDeployment:
    """Warm conversion replica with no Redis lifecycle responsibility."""

    def __init__(
        self,
        converter_manager_config: DoclingConverterManagerConfig,
        config: RayOrchestratorConfig,
    ) -> None:
        configure_ray_actor_logging(config.log_level)

        self.config = config
        self.converter_manager_config = converter_manager_config
        # Let docling's model-backend clients include raw transport errors.
        docling_settings.debug.error_details = config.debug_error_details

        try:
            replica_context = serve.get_replica_context()
            self.replica_id = str(replica_context.replica_id)
        except RuntimeError:
            self.replica_id = "unknown"

        _log.info(
            "Converter replica %s: initializing DoclingConverterManager",
            self.replica_id,
        )
        self.cm = DoclingConverterManager(config=converter_manager_config)
        # Extraction manager shares the converter config's limits/plugins/artifacts
        # and carries its own operator model-gating fields (see §3.3/§3.5).
        self.ecm: DocumentExtractionManager | None = None
        _log.setLevel(self.config.log_level.upper())
        self.scratch_dir = config.scratch_dir
        if self.scratch_dir is not None:
            self.scratch_dir.mkdir(exist_ok=True, parents=True)

        self.tasks_processed = 0
        self.documents_processed = 0
        self.last_task_time: Optional[datetime.datetime] = None
        self.memory_warnings = 0
        self._chunker_manager: DocumentChunkerManager | None = None
        # Conversions whose request was cancelled while their thread kept running;
        # each one leaves the set when its thread finishes.
        self._abandoned_lock = threading.Lock()
        self._abandoned: set[_ConversionThread] = set()
        self._recycle_on_abandoned = _recycle_on_abandoned_conversion(config)
        self._abandoned_grace_s = _abandoned_conversion_grace_s(config)

        # Pipeline timing histograms stay empty unless the operator also sets
        # DOCLING_DEBUG_PROFILE_PIPELINE_TIMINGS=true, which docling reads on
        # startup to enable ConversionResult.timings collection.
        # Lazily-initialized (and periodically refreshed) by _get_metrics();
        # see _refresh_metrics_recorder for why this isn't built here.
        self.metrics: RayMetricsRecorder | None = None
        self._metrics_call_count = 0

    def _get_metrics(self) -> RayMetricsRecorder | None:
        self.metrics, self._metrics_call_count = _refresh_metrics_recorder(
            self.metrics, self._metrics_call_count, self.config.generate_metrics
        )
        if self.metrics is not None:
            self._metrics_call_count += 1
        return self.metrics

    async def process_converter_request(  # noqa: C901
        self, request: ConverterRequest, tenant_id: str
    ) -> ConverterTaskResult | ConverterFailureResult | ObjectRef:
        if self.config.enable_oom_protection and PSUTIL_AVAILABLE:
            await self._check_memory()

        if isinstance(request, PassthroughTaskRequest):
            request_start = time.monotonic()
            conv_results = await self._run_with_retry(
                request.task.task_id,
                lambda: self._convert_passthrough_task(request.task),
                task=request.task,
            )
            if isinstance(conv_results, ConverterFailureResult):
                metrics_recorder = self._get_metrics()
                if metrics_recorder is not None:
                    metrics_recorder.emit_failure_metrics(tenant_id=tenant_id)
                return conv_results
            exportable = _to_exportable_documents(request.task, conv_results)
            metrics_recorder = self._get_metrics()
            if metrics_recorder is not None:
                metrics = [get_metrics_from_exportable_doc(doc) for doc in exportable]
                metrics_recorder.emit_metrics(metrics=metrics, tenant_id=tenant_id)
            try:
                result = await asyncio.to_thread(
                    lambda: self._build_task_result(
                        request.task,
                        exportable,
                        expected_doc_count=request.expected_doc_count,
                        start_time=request_start,
                    )
                )
            except Exception as exc:
                return ConverterFailureResult(
                    failure=classify_ray_public_task_failure(
                        exc,
                        task_id=request.task.task_id,
                        phase=FailurePhase.EXECUTION,
                        details={
                            "task_size": str(len(request.task.sources)),
                            "target_kind": task_target_kind(request.task),
                        },
                    )
                )
            self.documents_processed += result.task_result.num_converted
        elif isinstance(request, (ExtractPassthroughRequest, ExtractChunkRequest)):
            extraction = await self._process_extraction_request(request)
            if isinstance(extraction, ConverterFailureResult):
                return extraction
            result = extraction
            self.documents_processed += result.task_result.num_converted
        elif isinstance(request, MaterializedConvertRequest):
            request_start = time.monotonic()
            conv_results = await self._run_with_retry(
                request.filename,
                lambda: self._convert_materialized_request(request),
                task=request.task,
            )
            if isinstance(conv_results, ConverterFailureResult):
                metrics_recorder = self._get_metrics()
                if metrics_recorder is not None:
                    metrics_recorder.emit_failure_metrics(tenant_id=tenant_id)
                return conv_results
            exportable = _to_exportable_documents(request.task, conv_results)
            metrics_recorder = self._get_metrics()
            if metrics_recorder is not None:
                metrics = [get_metrics_from_exportable_doc(doc) for doc in exportable]
                metrics_recorder.emit_metrics(metrics=metrics, tenant_id=tenant_id)
            try:
                result = await asyncio.to_thread(
                    lambda: self._build_task_result(
                        request.task,
                        exportable,
                        expected_doc_count=request.source_count,
                        start_time=request_start,
                    )
                )
            except Exception as exc:
                return ConverterFailureResult(
                    failure=classify_ray_public_task_failure(
                        exc,
                        task_id=request.task.task_id,
                        phase=FailurePhase.EXECUTION,
                        details={
                            "task_size": str(len(request.task.sources)),
                            "target_kind": task_target_kind(request.task),
                        },
                    )
                )
            self.documents_processed += result.task_result.num_converted
        elif isinstance(request, SourceChunkConvertRequest):
            request_start = time.monotonic()
            conv_results = await self._run_with_retry(
                f"{request.task.task_id}:chunk:{request.chunk.chunk_index}",
                lambda: self._convert_source_chunk_request(request),
                task=request.task,
            )
            if isinstance(conv_results, ConverterFailureResult):
                metrics_recorder = self._get_metrics()
                if metrics_recorder is not None:
                    metrics_recorder.emit_failure_metrics(tenant_id=tenant_id)
                return conv_results
            exportable = _to_exportable_documents_from_chunk(
                request.task, request.chunk, conv_results
            )
            metrics_recorder = self._get_metrics()
            if metrics_recorder is not None:
                metrics = [get_metrics_from_exportable_doc(doc) for doc in exportable]
                metrics_recorder.emit_metrics(metrics=metrics, tenant_id=tenant_id)
            try:
                result = await asyncio.to_thread(
                    lambda: self._build_task_result(
                        request.task,
                        exportable,
                        expected_doc_count=request.expected_doc_count,
                        start_time=request_start,
                        callback_mode=_SOURCE_CHUNK_CALLBACK_MODE,
                    )
                )
            except Exception as exc:
                return ConverterFailureResult(
                    failure=classify_ray_public_task_failure(
                        exc,
                        task_id=request.task.task_id,
                        phase=FailurePhase.EXECUTION,
                        details={
                            "task_size": str(len(request.task.sources)),
                            "target_kind": task_target_kind(request.task),
                        },
                    )
                )
            self.documents_processed += result.task_result.num_converted
        elif isinstance(request, SliceConvertRequest):
            slice_ref, slice_status = await self._run_with_retry(
                f"{request.filename}:{request.page_range}",
                lambda: self._process_slice_convert(request),
            )
            if _is_exportable_status(slice_status):
                self.documents_processed += 1
            result = slice_ref
        else:
            raise ValueError(f"Unsupported converter request: {type(request)!r}")

        self.tasks_processed += 1
        self.last_task_time = datetime.datetime.now(datetime.timezone.utc)
        return result

    async def _run_with_retry(
        self, task_label: str, func: Any, *, task: Task | None = None
    ) -> Any:
        max_retries = self.config.max_task_retries
        retry_delay = self.config.retry_delay
        last_exception: Optional[Exception] = None

        for attempt in range(max_retries + 1):
            conversion = _ConversionThread()
            try:
                return await asyncio.to_thread(self._run_conversion, func, conversion)
            except asyncio.CancelledError:
                # to_thread cannot stop the conversion: it keeps running and using
                # CPU after the request is gone. See check_health().
                if self._mark_abandoned(conversion):
                    _log.warning(
                        "Converter replica %s: request for %s was cancelled; its "
                        "conversion thread keeps running until it finishes",
                        self.replica_id,
                        task_label,
                    )
                raise
            except Exception as exc:  # pragma: no cover - exercised in tests via mocks
                last_exception = exc
                failure = None
                if task is not None:
                    failure = classify_ray_public_task_failure(
                        exc,
                        task_id=task.task_id,
                        phase=FailurePhase.EXECUTION,
                        details={
                            "task_size": str(len(task.sources)),
                            "target_kind": task_target_kind(task),
                        },
                    )
                    if is_client_actionable_failure(failure):
                        if not failure.retryable or attempt >= max_retries:
                            _log.info(
                                "Converter replica %s: %s failed with client-actionable source error: %s",
                                self.replica_id,
                                task_label,
                                failure.message,
                            )
                            return ConverterFailureResult(failure=failure)

                if attempt < max_retries:
                    _log.warning(
                        "Converter replica %s: %s failed (attempt %s/%s): %s",
                        self.replica_id,
                        task_label,
                        attempt + 1,
                        max_retries + 1,
                        failure.message if failure is not None else exc,
                        exc_info=exc,
                    )
                    await asyncio.sleep(retry_delay)
                else:
                    # Include the real traceback: the caller re-raises and the
                    # client only sees the sanitized failure message, so this is
                    # the last place the root cause is recoverable from logs.
                    _log.error(
                        "Converter replica %s: %s failed after %s attempts: %s",
                        self.replica_id,
                        task_label,
                        max_retries + 1,
                        failure.message if failure is not None else exc,
                        exc_info=exc,
                    )

        raise last_exception or RuntimeError("Converter request failed")

    def _run_conversion(self, func: Any, conversion: _ConversionThread) -> Any:
        try:
            return func()
        finally:
            with self._abandoned_lock:
                conversion.finished = True
                self._abandoned.discard(conversion)

    def _mark_abandoned(self, conversion: _ConversionThread) -> bool:
        with self._abandoned_lock:
            if conversion.finished:
                return False
            conversion.abandoned_at = time.monotonic()
            self._abandoned.add(conversion)
            return True

    @property
    def abandoned_conversions(self) -> int:
        """Conversions still running although their request was cancelled."""
        with self._abandoned_lock:
            return len(self._abandoned)

    async def check_health(self) -> None:
        """Called periodically by Ray Serve; raising makes Serve replace the replica.

        A cancelled request leaves its conversion thread running, so this replica
        would take new work while still converting the abandoned document. Only a
        restart of the replica process stops that thread. Threads that end within
        the grace period, e.g. through docling's own document_timeout, do not
        trigger a restart.
        """
        if not self._recycle_on_abandoned:
            return
        now = time.monotonic()
        with self._abandoned_lock:
            stuck = sum(
                1
                for conversion in self._abandoned
                if conversion.abandoned_at is not None
                and now - conversion.abandoned_at > self._abandoned_grace_s
            )
        if stuck:
            raise RuntimeError(
                f"Converter replica {self.replica_id} has {stuck} conversion(s) "
                f"still running more than {self._abandoned_grace_s:.0f}s after "
                "their request was cancelled; requesting a restart"
            )

    def _get_chunker_manager(self) -> DocumentChunkerManager:
        chunker_manager = self._chunker_manager
        if chunker_manager is None:
            chunker_manager = DocumentChunkerManager()
            self._chunker_manager = chunker_manager
        return chunker_manager

    async def _process_extraction_request(
        self, request: ExtractPassthroughRequest | ExtractChunkRequest
    ) -> ConverterTaskResult | ConverterFailureResult:
        """Extract documents one at a time and keep only the small outcomes.

        Each document is fetched, extracted, written to the target and reported
        before the next one is fetched. A retry covers only the document that
        failed: a document that has an outcome is never extracted again, because
        a repeated model call is billed again.
        """
        request_start = time.monotonic()
        task = request.task
        extract_options = task.extract_options
        if extract_options is None:
            raise RuntimeError("Extraction task is missing extract_options.")
        extract_spec = task.extract_spec
        if extract_spec is None:
            raise RuntimeError("Extraction task is missing extract_spec.")
        cm_config = self.converter_manager_config

        def failure(exc: Exception) -> ConverterFailureResult:
            return ConverterFailureResult(
                failure=classify_ray_public_task_failure(
                    exc,
                    task_id=task.task_id,
                    phase=FailurePhase.EXECUTION,
                    details={
                        "task_size": str(len(task.sources)),
                        "target_kind": task_target_kind(task),
                    },
                )
            )

        try:
            model_name = (
                self._get_extraction_manager()
                .resolve_extraction_model(extract_options)
                .model_spec.name
            )
        except Exception as exc:
            return failure(exc)

        with ExitStack() as stack:
            work: list[tuple[SourceIdentity, str, Callable[[], ConverterSource]]]
            if isinstance(request, ExtractChunkRequest):
                processor = await asyncio.to_thread(
                    stack.enter_context,
                    get_source_processor(
                        request.chunk.source,
                        allow_external_plugins=cm_config.allow_external_plugins,
                    ),
                )
                headers = _resolve_headers(processor, request.chunk.refs)
                work = [
                    (
                        SourceIdentity(
                            source_index=ref.source_index,
                            source_uri=ref.source_uri,
                            source_key=hash_path_component(ref.source_uri),
                        ),
                        ref.filename,
                        partial(
                            processor.fetch_converter_source_by_ref,
                            ref,
                            max_file_size=cm_config.max_file_size,
                        ),
                    )
                    for ref in request.chunk.refs
                ]
                total_docs = request.expected_doc_count
                callback_mode = _SOURCE_CHUNK_CALLBACK_MODE
            else:
                # Inline sources only (file, HTTP, streams): their expansion
                # holds what the request already carries.
                expanded = await self._run_with_retry(
                    task.task_id,
                    lambda: expand_task_sources_with_identities(
                        task,
                        max_file_size=cm_config.max_file_size,
                        allow_external_plugins=cm_config.allow_external_plugins,
                    ),
                    task=task,
                )
                if isinstance(expanded, ConverterFailureResult):
                    return expanded
                sources, identities, headers = expanded
                if request.source_indices is not None:
                    identities = [
                        dataclasses.replace(
                            identity,
                            source_index=request.source_indices[identity.source_index],
                        )
                        for identity in identities
                    ]
                work = [
                    (identity, _source_filename(source), partial(_rewound, source))
                    for identity, source in zip(identities, sources, strict=True)
                ]
                total_docs = len(work)
                callback_mode = (
                    CallbackMode.FULL
                    if request.source_indices is None
                    else _SOURCE_CHUNK_CALLBACK_MODE
                )

            callback_invoker = CallbackInvoker() if task.callbacks else None
            if callback_invoker is not None and callback_mode == CallbackMode.FULL:
                callback_invoker.invoke_callbacks_async(
                    callbacks=task.callbacks,
                    task_id=task.task_id,
                    progress=ProgressSetNumDocs(num_docs=total_docs),
                )
            writer = stack.enter_context(
                ExtractionResultWriter(
                    task,
                    total_docs=total_docs,
                    presigned_config=self.config.presigned_config,
                    callback_invoker=callback_invoker,
                    callback_mode=callback_mode,
                    debug_error_details=self.config.debug_error_details,
                    allow_external_plugins=cm_config.allow_external_plugins,
                    model_name=model_name,
                )
            )
            for identity, filename, fetch in work:
                try:
                    outcome = await self._run_with_retry(
                        f"{task.task_id}:{identity.source_key}",
                        partial(
                            self._extract_one,
                            fetch,
                            extract_spec,
                            extract_options,
                            headers,
                        ),
                        task=task,
                    )
                except Exception as exc:
                    if is_request_wide_capability_failure(exc):
                        return failure(exc)
                    await asyncio.to_thread(
                        writer.add_failure,
                        identity,
                        filename,
                        build_public_error_item(exc),
                    )
                    continue
                if isinstance(outcome, ConverterFailureResult):
                    await asyncio.to_thread(
                        writer.add_failure,
                        identity,
                        filename,
                        build_public_error_item_from_failure(outcome.failure),
                    )
                else:
                    await asyncio.to_thread(writer.add, outcome, identity)
                del outcome
            try:
                task_result, processed_docs = writer.finish(request_start)
            except Exception as exc:
                return failure(exc)
        return ConverterTaskResult(
            task_result=task_result, processed_docs=processed_docs
        )

    def _extract_one(
        self,
        fetch: Callable[[], ConverterSource],
        extract_spec: ExtractionSpec,
        extract_options: ExtractDocumentsOptions,
        headers: Optional[dict[str, Any]],
    ) -> DocumentExtractionResult:
        """Fetch and extract one document. Its bytes are dropped on return."""
        results = list(
            self._get_extraction_manager().extract_documents(
                sources=[fetch()],
                extraction_spec=extract_spec,
                options=extract_options,
                headers=headers,
            )
        )
        if len(results) != 1:
            raise RuntimeError("Extraction did not return exactly one result.")
        return results[0]

    def _get_extraction_manager(self) -> DocumentExtractionManager:
        manager = self.ecm
        if manager is None:
            config = self.converter_manager_config
            manager = DocumentExtractionManager(
                DocumentExtractionManagerConfig(
                    artifacts_path=config.artifacts_path,
                    options_cache_size=config.options_cache_size,
                    enable_remote_services=config.enable_remote_services,
                    allow_external_plugins=config.allow_external_plugins,
                    max_num_pages=config.max_num_pages,
                    max_file_size=config.max_file_size,
                    default_extraction_preset=config.default_extraction_preset,
                    allowed_extraction_presets=config.allowed_extraction_presets,
                    custom_extraction_presets=config.custom_extraction_presets,
                    allow_custom_extraction_config=config.allow_custom_extraction_config,
                    allowed_extraction_engines=config.allowed_extraction_engines,
                    allowed_formats=config.allowed_extraction_formats,
                    strip_extraction_schema_annotations=(
                        config.strip_extraction_schema_annotations
                    ),
                )
            )
            self.ecm = manager
        return manager

    def _build_task_result(
        self,
        task: Task,
        exportable_documents: list[ExportableDocument],
        *,
        expected_doc_count: Optional[int] = None,
        start_time: Optional[float] = None,
        callback_mode: CallbackMode = CallbackMode.FULL,
    ) -> ConverterTaskResult:
        callback_invoker = CallbackInvoker() if task.callbacks else None
        temp_dir_kwargs: dict[str, Any] = {
            "prefix": f"docling_converter_{task.task_id}_",
        }
        if self.config.scratch_dir is not None:
            temp_dir_kwargs["dir"] = str(self.config.scratch_dir)
            Path(temp_dir_kwargs["dir"]).mkdir(exist_ok=True, parents=True)

        with tempfile.TemporaryDirectory(**temp_dir_kwargs) as temp_dir:
            workdir = Path(temp_dir)
            if task.task_type == TaskType.CONVERT:
                chunking_options = None
                if task.convert_options is not None:
                    chunking_options = self.cm.parse_chunking_options(
                        task.convert_options
                    )
                processed = _process_exportable_results_internal(
                    task=task,
                    exportable_documents=exportable_documents,
                    work_dir=workdir,
                    presigned_config=self.config.presigned_config,
                    callback_invoker=callback_invoker,
                    debug_error_details=self.config.debug_error_details,
                    expected_doc_count=expected_doc_count,
                    start_time=start_time,
                    callback_mode=callback_mode,
                    allow_external_plugins=(
                        self.converter_manager_config.allow_external_plugins
                    ),
                    allow_server_identity_for_tasks=(
                        self.converter_manager_config.allow_server_identity_for_tasks
                    ),
                    chunker_manager=self._get_chunker_manager(),
                    chunking_options=chunking_options,
                )
                task_result = processed.task_result
                processed_docs = processed.processed_docs
            elif task.task_type == TaskType.CHUNK:
                task_result = process_chunkable_results(
                    task=task,
                    exportable_documents=exportable_documents,
                    work_dir=workdir,
                    chunker_manager=self._get_chunker_manager(),
                    callback_invoker=callback_invoker,
                    debug_error_details=self.config.debug_error_details,
                    expected_doc_count=expected_doc_count,
                    start_time=start_time,
                )
                processed_docs = []
            else:
                raise ValueError(f"Unsupported task type: {task.task_type}")

        return ConverterTaskResult(
            task_result=task_result,
            processed_docs=processed_docs,
        )

    def _convert_passthrough_task(self, task: Task) -> list[ConversionResult]:
        _validate_no_s3_source_in_passthrough(task)
        convert_sources, headers = expand_task_sources(
            task,
            max_file_size=self.converter_manager_config.max_file_size,
            allow_external_plugins=self.converter_manager_config.allow_external_plugins,
            allow_server_identity_for_tasks=self.converter_manager_config.allow_server_identity_for_tasks,
        )
        convert_opts = task.convert_options or ConvertDocumentsOptions()
        return list(
            self.cm.convert_documents(
                sources=convert_sources, options=convert_opts, headers=headers
            )
        )

    def _convert_materialized_request(
        self, request: MaterializedConvertRequest
    ) -> list[ConversionResult]:
        payload = ray.get(request.artifact_ref)
        return list(
            self.cm.convert_documents(
                sources=[
                    DocumentStream(name=request.filename, stream=BytesIO(payload))
                ],
                options=request.task.convert_options or ConvertDocumentsOptions(),
            )
        )

    def _convert_source_chunk_request(
        self, request: SourceChunkConvertRequest
    ) -> list[ConversionResult]:
        with open_chunk_sources(
            request.chunk,
            max_file_size=self.converter_manager_config.max_file_size,
            allow_external_plugins=self.converter_manager_config.allow_external_plugins,
            allow_server_identity_for_tasks=self.converter_manager_config.allow_server_identity_for_tasks,
        ) as (convert_sources, headers):
            return list(
                self.cm.convert_documents(
                    sources=convert_sources,
                    options=request.task.convert_options or ConvertDocumentsOptions(),
                    headers=headers,
                )
            )

    def _process_slice_convert(
        self, request: SliceConvertRequest
    ) -> tuple[ObjectRef, ConversionStatus]:
        payload = ray.get(request.artifact_ref)
        options = request.options.model_copy(update={"page_range": request.page_range})
        conv_results = list(
            self.cm.convert_documents(
                sources=[
                    DocumentStream(name=request.filename, stream=BytesIO(payload))
                ],
                options=options,
            )
        )
        if not conv_results:
            raise RuntimeError("Slice conversion returned no results")

        exportable = ExportableDocument.from_conversion_result(
            conv_results[0],
            source_index=0,
            source_uri=request.filename,
            page_range=request.page_range,
            slice_index=request.slice_index,
        )
        # Move the ExportableDocument (which holds a full DoclingDocument) to the
        # Ray plasma store. The coordinator receives only an ObjectRef handle so
        # the large document object never lands on the coordinator's heap until it
        # is explicitly loaded inside the semaphore-guarded finalization step.
        return ray.put(exportable), exportable.status

    async def _check_memory(self) -> None:
        if not PSUTIL_AVAILABLE:
            return

        try:
            process = psutil.Process()
            memory_mb = process.memory_info().rss / 1024 / 1024
            limit_str = self.config.converter_actor_memory_request
            if not limit_str:
                return

            limit_bytes = parse_memory_bytes(limit_str)
            if limit_bytes is None:
                return

            limit_mb = limit_bytes / (1024 * 1024)
            if memory_mb > limit_mb * self.config.memory_warning_threshold:
                self.memory_warnings += 1
                _log.warning(
                    "Converter replica %s: high memory usage %.0fMB / %.0fMB",
                    self.replica_id,
                    memory_mb,
                    limit_mb,
                )
                if self.memory_warnings > 3:
                    gc.collect()
                    self.memory_warnings = 0
        except Exception as exc:  # pragma: no cover - observability only
            _log.warning(
                "Converter replica %s: memory check failed: %s",
                self.replica_id,
                exc,
            )

    async def clear_cache(self) -> None:
        _log.info("Converter replica %s: clearing converter cache", self.replica_id)
        self.cm.clear_cache()
        gc.collect()
        self.memory_warnings = 0


@serve.deployment
class DoclingProcessorCoordinatorDeployment:
    """Cheap coordinator that owns the parent task lifecycle and result assembly."""

    def __init__(
        self,
        converter_manager_config: DoclingConverterManagerConfig,
        config: RayOrchestratorConfig,
        redis_url: str,
        converter_handle: Any,
    ) -> None:
        configure_ray_actor_logging(config.log_level)

        self.config = config
        self.converter_manager_config = converter_manager_config
        self.converter_handle = converter_handle

        try:
            replica_context = serve.get_replica_context()
            self.replica_id = str(replica_context.replica_id)
        except RuntimeError:
            self.replica_id = "unknown"

        self.redis_manager = RedisStateManager(
            redis_url=redis_url,
            results_ttl=config.results_ttl,
            task_metadata_ttl=config.task_metadata_ttl,
            task_timeout=config.task_timeout,
            dispatcher_interval=config.dispatcher_interval,
            log_level=config.log_level,
            allow_external_plugins=converter_manager_config.allow_external_plugins,
        )
        self.scratch_dir = config.scratch_dir or Path(
            tempfile.mkdtemp(prefix=f"docling_serve_{self.replica_id}_")
        )
        self.scratch_dir.mkdir(exist_ok=True, parents=True)

        self.tasks_processed = 0
        self.documents_processed = 0
        self.last_task_time: Optional[datetime.datetime] = None
        self._slice_finalization_semaphore = asyncio.Semaphore(
            self.config.max_concurrent_coordinator_slice_finalizations
        )
        # Lazily-initialized chunker manager for use during slice finalization
        # and single-doc result processing on the coordinator.
        self._chunker_manager: Optional[DocumentChunkerManager] = None
        # Lazily-initialized converter manager used only to resolve chunking
        # presets during slice finalization (the coordinator does not convert).
        self._converter_manager: Optional[DoclingConverterManager] = None

        # Pipeline timing histograms stay empty unless the operator also sets
        # DOCLING_DEBUG_PROFILE_PIPELINE_TIMINGS=true, which docling reads on
        # startup to enable ConversionResult.timings collection.
        # Lazily-initialized (and periodically refreshed) by _get_metrics();
        # see _refresh_metrics_recorder for why this isn't built here.
        self.metrics: RayMetricsRecorder | None = None
        self._metrics_call_count = 0

        _log.setLevel(self.config.log_level.upper())

    def _get_metrics(self) -> RayMetricsRecorder | None:
        self.metrics, self._metrics_call_count = _refresh_metrics_recorder(
            self.metrics, self._metrics_call_count, self.config.generate_metrics
        )
        if self.metrics is not None:
            self._metrics_call_count += 1
        return self.metrics

    async def process_task(self, task: Task) -> DoclingTaskResult:
        task_start = datetime.datetime.now(datetime.timezone.utc)
        tenant_id = task.metadata.get("tenant_id", "default")
        task_size = len(task.sources)
        heartbeat_task: Optional[asyncio.Task[None]] = None
        workdir = self.scratch_dir / task.task_id

        try:
            await self.redis_manager.mark_task_started(
                task_id=task.task_id,
                tenant_id=tenant_id,
            )
        except Exception as exc:  # pragma: no cover - best effort status update
            _log.warning(
                "Coordinator replica %s: failed to mark %s as STARTED: %s",
                self.replica_id,
                task.task_id,
                exc,
            )

        try:
            execution_lease_written = False
            try:
                await self.redis_manager.write_task_execution_lease(
                    task_id=task.task_id,
                    tenant_id=tenant_id,
                    replica_id=self.replica_id,
                )
                execution_lease_written = True
            except Exception as exc:
                _log.error(
                    "Coordinator replica %s: failed to write execution lease for %s: %s",
                    self.replica_id,
                    task.task_id,
                    exc,
                )

            if execution_lease_written:
                heartbeat_task = asyncio.create_task(
                    self._maintain_execution_heartbeat(task.task_id)
                )

            workdir.mkdir(exist_ok=True, parents=True)
            result = await self._process_task(task, workdir)

            if isinstance(result, ConverterFailureResult):
                self.tasks_processed += 1
                self.documents_processed += task_size
                self.last_task_time = datetime.datetime.now(datetime.timezone.utc)
                await self._finalize_client_actionable_task_failure(
                    task=task,
                    tenant_id=tenant_id,
                    task_size=task_size,
                    failure=result.failure,
                )
                duration = (
                    (self.last_task_time - task_start).total_seconds()
                    if self.last_task_time
                    else 0.0
                )
                _log.info(
                    "Coordinator replica %s: task %s failed in %.2fs: %s",
                    self.replica_id,
                    task.task_id,
                    duration,
                    result.failure.message,
                )
                return _failed_task_placeholder(task_size)

            self.tasks_processed += 1
            self.documents_processed += task_size
            self.last_task_time = datetime.datetime.now(datetime.timezone.utc)

            terminalization = await self.redis_manager.finalize_task_success_atomic(
                tenant_id=tenant_id,
                task_id=task.task_id,
                task_size=task_size,
                result=result,
            )
            if (
                terminalization.status_changed
                and terminalization.final_status == TaskStatus.SUCCESS
                and terminalization.result_key is not None
            ):
                emit_task_completed_callback(task, "success")
                try:
                    await self.redis_manager.publish_update(
                        TaskUpdate(
                            task_id=task.task_id,
                            task_status=TaskStatus.SUCCESS,
                            result_key=terminalization.result_key,
                            progress=None,
                        )
                    )
                    await self.redis_manager.update_tenant_stats(
                        tenant_id,
                        delta_total_tasks=1,
                        delta_total_documents=task_size,
                        delta_successful_documents=result.num_succeeded,
                        delta_failed_documents=result.num_failed,
                    )
                except (
                    Exception
                ) as follow_up_exc:  # pragma: no cover - observability only
                    _log.warning(
                        "Coordinator replica %s: durable success follow-up failed for %s: %s",
                        self.replica_id,
                        task.task_id,
                        follow_up_exc,
                    )

            duration = (
                (self.last_task_time - task_start).total_seconds()
                if self.last_task_time
                else 0.0
            )
            _log.info(
                "Coordinator replica %s: task %s completed in %.2fs",
                self.replica_id,
                task.task_id,
                duration,
            )
            return result
        except Exception as exc:
            failure = classify_ray_public_task_failure(
                exc,
                task_id=task.task_id,
                phase=FailurePhase.EXECUTION,
                details={
                    "task_size": str(task_size),
                    "target_kind": task_target_kind(task),
                },
            )
            error_message = failure.message
            # The client only receives the sanitized ``failure.message`` (e.g.
            # "Internal processing error."). Log the real exception with its
            # traceback here so an operator can actually diagnose the failure;
            # INTERNAL failures otherwise leave no server-side breadcrumb.
            _log.error(
                "Coordinator replica %s: task %s failed (category=%s, phase=%s): %s",
                self.replica_id,
                task.task_id,
                failure.category.value,
                failure.phase.value,
                exc,
                exc_info=exc,
            )
            terminalization = await self.redis_manager.finalize_task_failure_atomic(
                tenant_id=tenant_id,
                task_id=task.task_id,
                task_size=task_size,
                error_message=error_message,
                failure=failure,
            )
            if (
                terminalization.status_changed
                and terminalization.final_status == TaskStatus.FAILURE
            ):
                # Schedule before fallible Redis follow-up. The durable gate gives
                # at-most-once scheduling, not guaranteed callback delivery.
                emit_task_completed_callback(task, "failure", failure)
                try:
                    await self.redis_manager.publish_update(
                        TaskUpdate(
                            task_id=task.task_id,
                            task_status=TaskStatus.FAILURE,
                            error_message=error_message,
                            failure=failure,
                        )
                    )
                    await self.redis_manager.update_tenant_stats(
                        tenant_id,
                        delta_total_tasks=1,
                        delta_total_documents=task_size,
                        delta_failed_documents=task_size,
                    )
                except (
                    Exception
                ) as follow_up_exc:  # pragma: no cover - observability only
                    _log.warning(
                        "Coordinator replica %s: durable failure follow-up failed for %s: %s",
                        self.replica_id,
                        task.task_id,
                        follow_up_exc,
                    )
            raise
        finally:
            if heartbeat_task is not None:
                heartbeat_task.cancel()
                try:
                    await heartbeat_task
                except asyncio.CancelledError:
                    pass
            if workdir.exists():
                shutil.rmtree(workdir, ignore_errors=True)

    async def _finalize_client_actionable_task_failure(
        self,
        *,
        task: Task,
        tenant_id: str,
        task_size: int,
        failure: PublicFailureInfo,
    ) -> None:
        """Persist and publish a terminal failure produced before conversion starts."""
        error_message = failure.message
        terminalization = await self.redis_manager.finalize_task_failure_atomic(
            tenant_id=tenant_id,
            task_id=task.task_id,
            task_size=task_size,
            error_message=error_message,
            failure=failure,
        )
        if (
            terminalization.status_changed
            and terminalization.final_status == TaskStatus.FAILURE
        ):
            emit_task_completed_callback(task, "failure", failure)
            try:
                await self.redis_manager.publish_update(
                    TaskUpdate(
                        task_id=task.task_id,
                        task_status=TaskStatus.FAILURE,
                        error_message=error_message,
                        failure=failure,
                    )
                )
                await self.redis_manager.update_tenant_stats(
                    tenant_id,
                    delta_total_tasks=1,
                    delta_total_documents=task_size,
                    delta_failed_documents=task_size,
                )
            except Exception as follow_up_exc:  # pragma: no cover - observability only
                _log.warning(
                    "Coordinator replica %s: durable failure follow-up failed for %s: %s",
                    self.replica_id,
                    task.task_id,
                    follow_up_exc,
                )

    def _get_chunker_manager(self) -> DocumentChunkerManager:
        if self._chunker_manager is None:
            self._chunker_manager = DocumentChunkerManager()
        return self._chunker_manager

    def _get_converter_manager(self) -> DoclingConverterManager:
        if self._converter_manager is None:
            self._converter_manager = DoclingConverterManager(
                config=self.converter_manager_config
            )
        return self._converter_manager

    def _resolve_chunking_options(
        self, convert_options: ConvertDocumentsOptions
    ) -> Any:
        """Resolve chunking presets to concrete options on the coordinator.

        Mirrors ``DoclingProcessorConverterDeployment._build_task_result`` so the
        slice-finalization path chunks with the same options the non-sliced path
        would use. Without this, ``convert_options.chunking_options`` is often
        ``None`` (the caller only sets a preset), which silently disables chunk
        export for sliced (large) documents.
        """
        return self._get_converter_manager().parse_chunking_options(convert_options)

    async def _process_task(
        self, task: Task, workdir: Path
    ) -> DoclingTaskResult | ConverterFailureResult:
        task = self._with_default_document_timeout(task)
        if task.task_type == TaskType.CONVERT:
            return await self._process_convert_task(task, workdir)
        if task.task_type == TaskType.CHUNK:
            return await self._process_chunk_task(task, workdir)
        if task.task_type == TaskType.EXTRACT:
            return await self._process_extract_task(task, workdir)
        raise ValueError(f"Unknown task type: {task.task_type}")

    def _with_default_document_timeout(self, task: Task) -> Task:
        """Apply config.document_timeout when the task's options do not set one."""
        default_timeout = self.config.document_timeout
        options = task.convert_options or ConvertDocumentsOptions()
        if default_timeout is None or options.document_timeout is not None:
            return task
        return task.model_copy(
            update={
                "convert_options": options.model_copy(
                    update={"document_timeout": default_timeout}
                )
            }
        )

    async def _process_convert_task(
        self, task: Task, workdir: Path
    ) -> DoclingTaskResult | ConverterFailureResult:
        convert_options = task.convert_options or ConvertDocumentsOptions()
        materialized_start_time = time.monotonic()

        if _is_s3_fanout_task(
            task,
            allow_external_plugins=(
                self.converter_manager_config.allow_external_plugins
            ),
        ):
            return await self._process_s3_fanout_task(task, materialized_start_time)

        if self._should_materialize_pdf(task):
            # "Passthrough" keeps the original task sources intact and lets the
            # converter expand or fetch them when it executes the task. We only
            # materialize for the single-PDF fanout path, where the coordinator
            # must read one PDF up front to enforce preflight limits, determine
            # page count, and share the same bytes across slice requests.
            source = task.sources[0]
            if not isinstance(source, (FileSource, HttpSource)):
                raise TypeError(
                    "Materialized PDF path only supports FileSource and HttpSource"
                )
            try:
                materialized = await materialize_and_preflight(
                    source,
                    limits=MaterializationLimits(
                        max_file_size=self.converter_manager_config.max_file_size,
                        max_num_pages=self.converter_manager_config.max_num_pages,
                    ),
                )
            except MaterializationError as exc:
                # Any admission-time source failure -- limit rejection, an
                # unreachable/erroring URL, or a PDF that fails preflight -- is
                # surfaced as a document-level FAILURE for this source, emitting the
                # same progress callbacks as a source the converter rejects on the
                # passthrough path (metering parity).
                return _build_materialization_failure_result(
                    task,
                    source,
                    exc,
                    materialized_start_time,
                    debug_error_details=self.config.debug_error_details,
                    allow_external_plugins=(
                        self.converter_manager_config.allow_external_plugins
                    ),
                )
            artifact_ref = ray.put(materialized.content_bytes)
            page_count = materialized.page_count
            filename = materialized.filename
            del (
                materialized
            )  # release heap copy; bytes live in plasma store via artifact_ref
            try:
                slice_plan = _build_slice_plan(
                    total_pages=page_count,
                    requested_page_range=convert_options.page_range,
                    max_page_slice_size=self.config.max_page_slice_size,
                )
                effective_pages = (
                    slice_plan.effective_page_range[1]
                    - slice_plan.effective_page_range[0]
                    + 1
                )
                if effective_pages > self.config.max_page_slice_size:
                    # _run_slice_plan returns ObjectRefs pointing to ExportableDocuments
                    # in the plasma store. The coordinator holds only handles here —
                    # the actual document data stays in plasma until _finalize_slice_results
                    # loads it inside the semaphore guard below.
                    slice_refs = await self._run_slice_plan(
                        artifact_ref=artifact_ref,
                        filename=filename,
                        slice_plan=slice_plan,
                        options=convert_options,
                        task=task,
                    )
                    callback_invoker = CallbackInvoker() if task.callbacks else None
                    try:
                        async with self._slice_finalization_semaphore:
                            task_result, slice_metrics = await asyncio.to_thread(
                                _finalize_slice_results,
                                task=task,
                                slice_refs=slice_refs,
                                work_dir=workdir,
                                presigned_config=self.config.presigned_config,
                                callback_invoker=callback_invoker,
                                start_time=materialized_start_time,
                                debug_error_details=self.config.debug_error_details,
                                allow_external_plugins=(
                                    self.converter_manager_config.allow_external_plugins
                                ),
                                allow_server_identity_for_tasks=(
                                    self.converter_manager_config.allow_server_identity_for_tasks
                                ),
                                chunker_manager=self._get_chunker_manager(),
                                chunking_options=self._resolve_chunking_options(
                                    convert_options
                                ),
                            )
                    finally:
                        # Release ObjectRefs so plasma can free the slice documents
                        # once finalization is done. Error shells (inline
                        # ExportableDocuments) are also released here.
                        del slice_refs
                    metrics_recorder = self._get_metrics()
                    if metrics_recorder is not None:
                        tenant_id = task.metadata.get("tenant_id", "default")
                        metrics_recorder.emit_metrics(
                            metrics=[slice_metrics], tenant_id=tenant_id
                        )
                    return task_result
                else:
                    converter_result = await self._run_single_converter_call(
                        task,
                        MaterializedConvertRequest(
                            artifact_ref=artifact_ref,
                            filename=filename,
                            task=task.model_copy(update={"sources": []}),
                            source_count=len(task.sources),
                        ),
                    )
                    if isinstance(converter_result, ConverterFailureResult):
                        return converter_result
                    return converter_result.task_result
            finally:
                del artifact_ref
        else:
            # Pre-count documents so the converter can emit callbacks with the
            # correct total_docs. This runs in the coordinator's event loop via
            # asyncio.to_thread because source listing (e.g. Azure Blob, GCS)
            # involves synchronous network I/O.
            expected_doc_count = await asyncio.to_thread(
                lambda: _count_documents_for_task(
                    task,
                    allow_external_plugins=(
                        self.converter_manager_config.allow_external_plugins
                    ),
                    allow_server_identity_for_tasks=(
                        self.converter_manager_config.allow_server_identity_for_tasks
                    ),
                )
            )
            converter_result = await self._run_single_converter_call(
                task,
                PassthroughTaskRequest(
                    task=task,
                    expected_doc_count=expected_doc_count,
                ),
            )
            if isinstance(converter_result, ConverterFailureResult):
                return converter_result
            return converter_result.task_result

    async def _process_chunk_task(
        self, task: Task, workdir: Path
    ) -> DoclingTaskResult | ConverterFailureResult:
        del workdir
        converter_result = await self._run_single_converter_call(
            task, PassthroughTaskRequest(task=task)
        )
        if isinstance(converter_result, ConverterFailureResult):
            return converter_result
        return converter_result.task_result

    async def _process_extract_task(
        self, task: Task, workdir: Path
    ) -> DoclingTaskResult | ConverterFailureResult:
        """Extract inline sources in one call and expandable sources per chunk.

        Chunks list only refs (metadata); each converter request fetches and
        extracts its refs one at a time, so no replica holds a whole prefix.
        """
        del workdir
        source_factory = get_source_connector_factory(
            self.converter_manager_config.allow_external_plugins
        )
        expandable = [
            index
            for index, source in enumerate(task.sources)
            if not isinstance(source, DocumentStream)
            and source_factory.is_expandable(source)
        ]
        if not expandable:
            converter_result = await self._run_single_converter_call(
                task, ExtractPassthroughRequest(task=task)
            )
            if isinstance(converter_result, ConverterFailureResult):
                return converter_result
            return converter_result.task_result

        task_start = time.monotonic()
        timeout = self.config.s3_source_listing_timeout_s
        try:
            chunks: list[DocumentChunk[Any, Any]] = await asyncio.wait_for(
                asyncio.to_thread(
                    lambda: list(self._iter_extraction_chunks(task, expandable))
                ),
                timeout=timeout,
            )
        except asyncio.TimeoutError:
            raise RuntimeError(
                f"Source listing timed out after {timeout}s — verify that the "
                "source is reachable and the supplied credentials are valid."
            )
        inline = sorted(set(range(len(task.sources))) - set(expandable))
        total_docs = len(inline) + sum(len(chunk.refs) for chunk in chunks)
        if not total_docs:
            raise RuntimeError("No documents were extracted.")
        callback_invoker = CallbackInvoker() if task.callbacks else None
        if callback_invoker is not None:
            callback_invoker.invoke_callbacks_async(
                callbacks=task.callbacks,
                task_id=task.task_id,
                progress=ProgressSetNumDocs(num_docs=total_docs),
            )

        results: list[ConverterTaskResult] = []
        if inline:
            inline_task = task.model_copy(
                update={"sources": [task.sources[i] for i in inline]}
            )
            inline_result = await self._run_single_converter_call(
                inline_task,
                ExtractPassthroughRequest(task=inline_task, source_indices=inline),
            )
            if isinstance(inline_result, ConverterFailureResult):
                return inline_result
            results.append(inline_result)

        def _on_request_wide_failure(
            completed_results: list[ConverterTaskResult],
        ) -> None:
            done = results + completed_results
            _emit_s3_update_processed(
                task,
                callback_invoker,
                done,
                _aggregate_s3_fanout_results(task, done, time.monotonic() - task_start),
            )

        results += await self._fan_out_chunks(
            task,
            chunks,
            execute=lambda chunk: self._execute_extract_chunk(chunk, task, total_docs),
            on_failure=lambda chunk, error: self._handle_failed_extract_chunk(
                chunk=chunk,
                error=error,
                task=task,
                total_docs=total_docs,
                callback_invoker=callback_invoker,
            ),
            on_request_wide_failure=_on_request_wide_failure,
        )
        aggregated = _aggregate_s3_fanout_results(
            task, results, time.monotonic() - task_start
        )
        _emit_s3_update_processed(task, callback_invoker, results, aggregated)
        return aggregated

    def _iter_extraction_chunks(
        self, task: Task, source_indices: list[int]
    ) -> Iterator[DocumentChunk[Any, Any]]:
        """List ref chunks; each ref keeps its original request index."""
        chunk_index = 0
        for source_index in source_indices:
            with get_source_processor(
                task.sources[source_index],
                allow_external_plugins=(
                    self.converter_manager_config.allow_external_plugins
                ),
            ) as source_processor:
                for chunk in source_processor.iterate_document_chunks(
                    self.config.s3_dispatch_batch_size
                ):
                    yield DocumentChunk(
                        source=chunk.source,
                        refs=[
                            ref.model_copy(update={"source_index": source_index})
                            for ref in chunk.refs
                        ],
                        chunk_index=chunk_index,
                    )
                    chunk_index += 1

    async def _execute_extract_chunk(
        self,
        chunk: DocumentChunk[Any, Any],
        task: Task,
        expected_doc_count: int,
    ) -> ConverterTaskResult | ConverterFailureResult:
        child_task = task.model_copy(update={"sources": [chunk.source]})
        return await _await_converter_response(
            self.converter_handle.process_converter_request.remote(
                request=ExtractChunkRequest(
                    task=child_task,
                    chunk=chunk,
                    expected_doc_count=expected_doc_count,
                ),
                tenant_id=task.metadata.get("tenant_id", "default"),
            ),
            self._converter_timeout_s(len(chunk.refs)),
        )

    def _handle_failed_extract_chunk(
        self,
        *,
        chunk: DocumentChunk[Any, Any],
        error: ErrorItem,
        task: Task,
        total_docs: int,
        callback_invoker: Optional[CallbackInvoker],
    ) -> ConverterTaskResult:
        """Report every ref of a failed chunk as a failed document.

        The chunk is not sent again: its replica may have extracted some refs
        already, and a repeated model call is billed again.
        """
        writer = ExtractionResultWriter(
            task,
            total_docs=total_docs,
            callback_invoker=callback_invoker,
            callback_mode=_SOURCE_CHUNK_CALLBACK_MODE,
            debug_error_details=self.config.debug_error_details,
        )
        for ref in chunk.refs:
            writer.add_failure(
                SourceIdentity(
                    source_index=ref.source_index,
                    source_uri=ref.source_uri,
                    source_key=hash_path_component(ref.source_uri),
                ),
                ref.filename,
                error,
            )
        task_result, processed_docs = writer.finish(time.monotonic())
        return ConverterTaskResult(
            task_result=task_result, processed_docs=processed_docs
        )

    async def _converter_unit_ceiling(self, tenant_id: str) -> int:
        """Per-tenant in-flight converter-unit ceiling (= max_concurrent_tasks)."""
        limits = await self.redis_manager.get_tenant_limits(tenant_id)
        return limits.max_concurrent_tasks

    async def _acquire_converter_unit_blocking(
        self, tenant_id: str, task_id: str, ceiling: int
    ) -> bool:
        """Block until one converter unit is acquired for the task.

        Returns False if the task no longer holds an execution lease
        (terminalized/reconciled) so the caller can abort.
        """
        while True:
            granted = await self.redis_manager.acquire_converter_unit(
                tenant_id, task_id, ceiling
            )
            if granted < 0:
                return False
            if granted >= 1:
                return True
            await asyncio.sleep(_CONVERTER_UNIT_POLL_INTERVAL_S)

    async def _run_single_converter_call(self, task: Task, request: Any) -> Any:
        """Dispatch a single (non-fanned-out) converter call under one converter unit."""
        tenant_id = task.metadata.get("tenant_id", "default")
        ceiling = await self._converter_unit_ceiling(tenant_id)
        acquired = await self._acquire_converter_unit_blocking(
            tenant_id, task.task_id, ceiling
        )
        if not acquired:
            raise RuntimeError(
                f"Task {task.task_id} was terminalized before converter dispatch"
            )
        try:
            return await _await_converter_response(
                self.converter_handle.process_converter_request.remote(
                    request=request, tenant_id=tenant_id
                ),
                self._converter_timeout_s(len(task.sources)),
            )
        finally:
            await self.redis_manager.release_converter_units(tenant_id, task.task_id, 1)

    def _converter_timeout_s(self, doc_count: int) -> Optional[float]:
        timeout = self.config.converter_request_timeout
        if timeout is None:
            return None
        return timeout * max(doc_count, 1)

    def _iter_source_chunks_for_s3_fanout(
        self, task: Task
    ) -> Iterator[DocumentChunk[Any, Any]]:
        source_index_offset = 0
        chunk_index = 0
        for source in task.sources:
            if isinstance(source, DocumentStream):
                raise TypeError(
                    "Raw DocumentStream sources are not supported in Ray source-chunk fan-out"
                )
            with get_source_processor(
                source,
                allow_external_plugins=(
                    self.converter_manager_config.allow_external_plugins
                ),
                allow_server_identity_for_tasks=(
                    self.converter_manager_config.allow_server_identity_for_tasks
                ),
            ) as source_processor:
                source_doc_count = 0
                for chunk in source_processor.iterate_document_chunks(
                    self.config.s3_dispatch_batch_size
                ):
                    adjusted_chunk = _offset_chunk_refs(
                        chunk, source_index_offset, chunk_index
                    )
                    yield adjusted_chunk
                    source_doc_count += len(adjusted_chunk.refs)
                    chunk_index += 1
                source_index_offset += source_doc_count

    async def _process_s3_fanout_task(
        self, task: Task, task_start: float
    ) -> DoclingTaskResult:
        # Pre-collect all source chunk metadata in a thread pool worker so that
        # S3 list_objects_v2 pagination — synchronous network I/O in boto3 — never
        # blocks the coordinator's event loop. The coordinator handles up to
        # max_ongoing_requests tasks concurrently; a blocked event loop would stall
        # heartbeats, dispatch calls, and all other in-flight tasks on this replica.
        #
        # Using asyncio.to_thread moves the entire listing into a worker thread.
        # asyncio.wait_for adds a hard outer time limit that catches:
        #   - unreachable S3 endpoints (connect_timeout in boto3 caps per-attempt,
        #     but listing a large bucket requires many paginator calls)
        #   - misconfigured credentials that cause silent retries or hangs
        #   - pathological S3 responses that are individually within boto3's
        #     read_timeout but collectively stall progress
        # If the timeout fires, asyncio.wait_for cancels the asyncio.to_thread
        # future, but the underlying OS thread will continue running until boto3's
        # own socket timeout triggers and the thread returns. The thread cannot be
        # forcibly killed — it exits naturally when boto3 raises. The coordinator
        # task is already marked failed at that point so the thread result is
        # discarded.
        #
        # Memory: chunk refs hold only key strings and metadata (not file bytes),
        # so pre-collecting the full listing is bounded — ~200 bytes per key.
        timeout = self.config.s3_source_listing_timeout_s
        try:
            all_chunks: list[DocumentChunk[Any, Any]] = await asyncio.wait_for(
                asyncio.to_thread(
                    lambda: list(self._iter_source_chunks_for_s3_fanout(task))
                ),
                timeout=timeout,
            )
        except asyncio.TimeoutError:
            raise RuntimeError(
                f"S3 source listing timed out after {timeout}s — verify that the "
                "S3 endpoint is reachable and the supplied credentials are valid."
            )

        if not all_chunks:
            raise RuntimeError("No S3 source documents were found for fan-out task.")

        total_docs = sum(len(chunk.refs) for chunk in all_chunks)
        callback_invoker = CallbackInvoker() if task.callbacks else None
        if callback_invoker and task.callbacks and total_docs:
            callback_invoker.invoke_callbacks_async(
                callbacks=task.callbacks,
                task_id=task.task_id,
                progress=ProgressSetNumDocs(num_docs=total_docs),
            )

        def _on_request_wide_failure(
            completed_results: list[ConverterTaskResult],
        ) -> None:
            _emit_s3_update_processed(
                task,
                callback_invoker,
                completed_results,
                _aggregate_s3_fanout_results(
                    task, completed_results, time.monotonic() - task_start
                ),
            )

        ordered_results = await self._fan_out_chunks(
            task,
            all_chunks,
            execute=lambda chunk: self._execute_source_chunk(chunk, task, total_docs),
            on_failure=lambda chunk, error: self._handle_failed_source_chunk(
                chunk=chunk,
                error=error,
                task=task,
                total_docs=total_docs,
                callback_invoker=callback_invoker,
            ),
            on_request_wide_failure=_on_request_wide_failure,
        )
        aggregated = _aggregate_s3_fanout_results(
            task=task,
            child_results=ordered_results,
            processing_time=time.monotonic() - task_start,
        )
        _emit_s3_update_processed(task, callback_invoker, ordered_results, aggregated)

        return aggregated

    async def _fan_out_chunks(
        self,
        task: Task,
        chunks: list[DocumentChunk[Any, Any]],
        *,
        execute: Callable[
            [DocumentChunk[Any, Any]], Awaitable[ConverterTaskResult | Any]
        ],
        on_failure: Callable[[DocumentChunk[Any, Any], ErrorItem], ConverterTaskResult],
        on_request_wide_failure: Callable[[list[ConverterTaskResult]], None],
    ) -> list[ConverterTaskResult]:
        """Run one converter request per chunk and return the results in chunk order.

        A failed chunk becomes document-level failures through ``on_failure``;
        a request-wide capability failure calls ``on_request_wide_failure`` with
        the finished results and is raised.
        """
        # Fan-out is gated purely by the tenant's in-flight converter-unit budget
        # (= max_concurrent_tasks). A child only launches once a unit is acquired;
        # in-flight count therefore self-adjusts to available tenant capacity with
        # no separate per-task parallelism knob.
        #
        # NOTE: this acquire/launch/drain loop is intentionally duplicated in
        # _dispatch_slice_conversions. The bookkeeping differs just enough
        # (chunk-keyed results and per-child failure wrapping here vs. bare
        # ObjectRefs there) that a shared abstraction would obscure the gating
        # logic. Keep the acquire/release semantics of both loops in sync.
        tenant_id = task.metadata.get("tenant_id", "default")
        ceiling = await self._converter_unit_ceiling(tenant_id)
        pending_chunks = iter(chunks)
        in_flight: dict[asyncio.Task[ConverterTaskResult], DocumentChunk[Any, Any]] = {}
        child_results: list[tuple[DocumentChunk[Any, Any], ConverterTaskResult]] = []
        next_chunk = next(pending_chunks, None)

        try:
            while next_chunk is not None or in_flight:
                while next_chunk is not None:
                    granted = await self.redis_manager.acquire_converter_unit(
                        tenant_id, task.task_id, ceiling
                    )
                    if granted < 0:
                        raise RuntimeError(
                            f"Task {task.task_id} was terminalized during S3 fan-out"
                        )
                    if granted == 0:
                        break  # at tenant ceiling; drain an in-flight child first
                    in_flight[asyncio.create_task(execute(next_chunk))] = next_chunk
                    next_chunk = next(pending_chunks, None)
                if not in_flight:
                    # Fully starved: budget held by sibling tasks. Back off, retry.
                    await asyncio.sleep(_CONVERTER_UNIT_POLL_INTERVAL_S)
                    continue
                done, _ = await asyncio.wait(
                    set(in_flight), return_when=asyncio.FIRST_COMPLETED
                )
                for completed in done:
                    chunk = in_flight.pop(completed)
                    await self.redis_manager.release_converter_units(
                        tenant_id, task.task_id, 1
                    )
                    try:
                        converter_result = await completed
                    except Exception as exc:
                        if is_request_wide_capability_failure(exc):
                            on_request_wide_failure(
                                [result for _, result in child_results]
                            )
                            raise
                        _log.warning(
                            "Coordinator replica %s: source chunk %s for task %s failed: %s",
                            self.replica_id,
                            chunk.chunk_index,
                            task.task_id,
                            exc,
                        )
                        converter_result = on_failure(
                            chunk, build_public_error_item(exc)
                        )
                    else:
                        if isinstance(converter_result, ConverterFailureResult):
                            # A per-source converter request returned a structured,
                            # client-actionable failure (e.g. a missing or too-large
                            # S3 object). The fan-out aggregator only understands
                            # ConverterTaskResult, so without this the whole task
                            # would abort on a single bad source. Record it as a
                            # document-level FAILURE and keep going.
                            _log.warning(
                                "Coordinator replica %s: source chunk %s for task %s "
                                "returned client-actionable failure: %s",
                                self.replica_id,
                                chunk.chunk_index,
                                task.task_id,
                                converter_result.failure.message,
                            )
                            converter_result = on_failure(
                                chunk,
                                build_public_error_item_from_failure(
                                    converter_result.failure
                                ),
                            )
                    child_results.append((chunk, converter_result))
        finally:
            if in_flight:
                for child_task in in_flight:
                    child_task.cancel()
                await asyncio.gather(*in_flight, return_exceptions=True)
                await self.redis_manager.release_converter_units(
                    tenant_id, task.task_id, len(in_flight)
                )

        ordered_results = [
            converter_result
            for _, converter_result in sorted(
                child_results, key=lambda item: item[0].chunk_index
            )
        ]
        return ordered_results

    def _handle_failed_source_chunk(
        self,
        *,
        chunk: DocumentChunk[Any, Any],
        error: ErrorItem,
        task: Task,
        total_docs: int,
        callback_invoker: Optional[CallbackInvoker],
    ) -> ConverterTaskResult:
        """Turn a failed source chunk into a document-level FAILURE result.

        Shared by both the raised-exception and the returned-
        ``ConverterFailureResult`` paths in the fan-out drain loop, so that a
        single unreachable/invalid source becomes a per-document failure instead
        of aborting the whole task, and emits the same completion callbacks.
        """
        converter_result = _build_failed_source_chunk_result(
            chunk,
            error,
            target=task.target,
            debug_error_details=self.config.debug_error_details,
        )
        if callback_invoker and task.callbacks:
            for ref in chunk.refs:
                exportable_document = _build_failed_source_chunk_exportable_document(
                    ref, error
                )
                _maybe_emit_document_completed(
                    callback_invoker=callback_invoker,
                    callbacks=task.callbacks,
                    task_id=task.task_id,
                    exportable_document=exportable_document,
                    total_processed=1,
                    total_docs=total_docs,
                    callback_mode=_SOURCE_CHUNK_CALLBACK_MODE,
                    debug_error_details=self.config.debug_error_details,
                )
        return converter_result

    async def _execute_source_chunk(
        self,
        chunk: DocumentChunk[Any, Any],
        task: Task,
        expected_doc_count: int,
    ) -> ConverterTaskResult:
        child_task = task.model_copy(update={"sources": [chunk.source]})
        tenant_id = task.metadata.get("tenant_id", "default")
        # The chunk carries only source + refs, so it is safe to cloudpickle as-is.
        # The converter reconstructs its own source processor from chunk.source and
        # fetches each ref via fetch_converter_source_by_ref().
        return await _await_converter_response(
            self.converter_handle.process_converter_request.remote(
                request=SourceChunkConvertRequest(
                    task=child_task,
                    chunk=chunk,
                    expected_doc_count=expected_doc_count,
                ),
                tenant_id=tenant_id,
            ),
            None,
        )

    def _should_materialize_pdf(self, task: Task) -> bool:
        return (
            self.config.enable_pdf_page_slice_fanout
            and task.task_type == TaskType.CONVERT
            and len(task.sources) == 1
            and isinstance(task.sources[0], (FileSource, HttpSource))
            and _is_pdf_source(task.sources[0])
        )

    async def _run_slice_plan(
        self,
        artifact_ref: Any,
        filename: str,
        slice_plan: SlicePlan,
        options: ConvertDocumentsOptions,
        task: Task,
    ) -> list[ObjectRef]:
        requests = [
            SliceConvertRequest(
                artifact_ref=artifact_ref,
                filename=filename,
                options=options,
                page_range=page_slice.page_range,
                slice_index=page_slice.slice_index,
            )
            for page_slice in slice_plan.slices
        ]

        # Slice fan-out is gated by the tenant converter-unit budget, like S3
        # fan-out — no per-task parallelism knob.
        #
        # NOTE: this acquire/launch/drain loop is intentionally duplicated in
        # _handle_s3_fanout (which additionally wraps per-child failures and
        # keys results by chunk). A shared abstraction would obscure the gating
        # logic. Keep the acquire/release semantics of both loops in sync.
        tenant_id = task.metadata.get("tenant_id", "default")
        ceiling = await self._converter_unit_ceiling(tenant_id)
        in_flight: set[asyncio.Task[ObjectRef]] = set()
        pending_requests = iter(requests)
        collected_results: list[ObjectRef] = []
        next_request = next(pending_requests, None)

        try:
            while next_request is not None or in_flight:
                while next_request is not None:
                    granted = await self.redis_manager.acquire_converter_unit(
                        tenant_id, task.task_id, ceiling
                    )
                    if granted < 0:
                        raise RuntimeError(
                            f"Task {task.task_id} was terminalized during slice fan-out"
                        )
                    if granted == 0:
                        break  # at tenant ceiling; drain an in-flight slice first
                    in_flight.add(
                        asyncio.create_task(
                            self._execute_slice_request(
                                request=next_request, tenant_id=tenant_id
                            )
                        )
                    )
                    next_request = next(pending_requests, None)
                if not in_flight:
                    await asyncio.sleep(_CONVERTER_UNIT_POLL_INTERVAL_S)
                    continue
                done, in_flight = await asyncio.wait(
                    in_flight, return_when=asyncio.FIRST_COMPLETED
                )
                for completed in done:
                    await self.redis_manager.release_converter_units(
                        tenant_id, task.task_id, 1
                    )
                    collected_results.append(await completed)
        finally:
            if in_flight:
                for slice_task in in_flight:
                    slice_task.cancel()
                await asyncio.gather(*in_flight, return_exceptions=True)
                await self.redis_manager.release_converter_units(
                    tenant_id, task.task_id, len(in_flight)
                )

        return collected_results

    async def _execute_slice_request(
        self, request: SliceConvertRequest, tenant_id: str
    ) -> ObjectRef:
        try:
            # On success the converter returns an ObjectRef pointing to the
            # ExportableDocument in the plasma store — the coordinator never
            # holds the document object itself while waiting for other slices.
            return await _await_converter_response(
                self.converter_handle.process_converter_request.remote(
                    request=request, tenant_id=tenant_id
                ),
                self._converter_timeout_s(1),
            )
        except Exception as exc:
            _log.warning(
                "Coordinator replica %s: slice %s for %s failed: %s",
                self.replica_id,
                request.page_range,
                request.filename,
                exc,
            )
            return ray.put(
                _build_failed_slice_result(
                    filename=request.filename,
                    page_range=request.page_range,
                    slice_index=request.slice_index,
                    exc=exc,
                    debug_error_details=self.config.debug_error_details,
                )
            )

    async def _maintain_execution_heartbeat(self, task_id: str) -> None:
        interval = max(self.config.heartbeat_interval, 0.01)
        while True:
            try:
                updated = await self.redis_manager.update_task_execution_heartbeat(
                    task_id
                )
                if not updated:
                    return
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # pragma: no cover - observability only
                _log.warning(
                    "Coordinator replica %s [EXEC-HEARTBEAT] %s failed: %s",
                    self.replica_id,
                    task_id,
                    exc,
                )
            await asyncio.sleep(interval)


def _build_deployment_options(
    *,
    name: str,
    min_replicas: int,
    max_replicas: int,
    target_requests_per_replica: float,
    max_ongoing_requests: float,
    num_cpus: float,
    memory_limit: Optional[str],
    upscale_delay_s: float,
    downscale_delay_s: float,
    graceful_shutdown_wait_loop_s: Optional[float],
    graceful_shutdown_timeout_s: Optional[float],
    max_replicas_per_node: Optional[int] = None,
) -> dict[str, Any]:
    deployment_options: dict[str, Any] = {
        "name": name,
        "autoscaling_config": {
            "min_replicas": min_replicas,
            "max_replicas": max_replicas,
            "target_ongoing_requests": target_requests_per_replica,
            "upscale_delay_s": upscale_delay_s,
            "downscale_delay_s": downscale_delay_s,
        },
        "ray_actor_options": {"num_cpus": num_cpus},
        "max_ongoing_requests": max_ongoing_requests,
    }

    if max_replicas_per_node is not None:
        deployment_options["max_replicas_per_node"] = max_replicas_per_node

    memory_bytes = parse_memory_bytes(memory_limit)
    if memory_bytes is not None:
        deployment_options["ray_actor_options"]["memory"] = memory_bytes
    if graceful_shutdown_wait_loop_s is not None:
        deployment_options["graceful_shutdown_wait_loop_s"] = (
            graceful_shutdown_wait_loop_s
        )
    if graceful_shutdown_timeout_s is not None:
        deployment_options["graceful_shutdown_timeout_s"] = graceful_shutdown_timeout_s

    return deployment_options


def create_deployment(
    converter_manager_config: DoclingConverterManagerConfig,
    config: RayOrchestratorConfig,
    redis_url: str,
    app_name: str = DEFAULT_SERVE_APP_NAME,
) -> Any:
    coordinator_target_requests_per_replica = (
        config.coordinator_target_requests_per_replica
    )
    coordinator_max_ongoing_requests_per_replica = (
        config.coordinator_max_ongoing_requests_per_replica
    )
    coordinator_actor_num_cpus = config.coordinator_actor_num_cpus
    coordinator_min_actors = config.coordinator_min_actors
    coordinator_max_actors = config.coordinator_max_actors
    assert coordinator_min_actors is not None
    assert coordinator_max_actors is not None
    assert coordinator_target_requests_per_replica is not None
    assert coordinator_max_ongoing_requests_per_replica is not None
    assert coordinator_actor_num_cpus is not None

    converter_options = _build_deployment_options(
        name="converter",
        min_replicas=config.min_actors,
        max_replicas=config.max_actors,
        target_requests_per_replica=config.target_requests_per_replica,
        max_ongoing_requests=(
            config.max_ongoing_requests_per_replica
            or config.target_requests_per_replica
        ),
        num_cpus=config.converter_actor_num_cpus,
        memory_limit=config.converter_actor_memory_request,
        upscale_delay_s=config.upscale_delay_s,
        downscale_delay_s=config.downscale_delay_s,
        graceful_shutdown_wait_loop_s=config.graceful_shutdown_wait_loop_s,
        graceful_shutdown_timeout_s=config.graceful_shutdown_timeout_s,
        max_replicas_per_node=config.converter_max_replicas_per_node,
    )
    coordinator_options = _build_deployment_options(
        name="coordinator",
        min_replicas=coordinator_min_actors,
        max_replicas=coordinator_max_actors,
        target_requests_per_replica=coordinator_target_requests_per_replica,
        max_ongoing_requests=coordinator_max_ongoing_requests_per_replica,
        num_cpus=coordinator_actor_num_cpus,
        memory_limit=config.coordinator_actor_memory_request,
        upscale_delay_s=config.upscale_delay_s,
        downscale_delay_s=config.downscale_delay_s,
        graceful_shutdown_wait_loop_s=config.graceful_shutdown_wait_loop_s,
        graceful_shutdown_timeout_s=config.graceful_shutdown_timeout_s,
        max_replicas_per_node=config.coordinator_max_replicas_per_node,
    )

    _log.info(
        "Creating Ray Serve app '%s' with coordinator '%s' and converter '%s'",
        app_name,
        coordinator_options["name"],
        converter_options["name"],
    )

    converter = DoclingProcessorConverterDeployment.options(  # type: ignore[attr-defined]
        **converter_options
    ).bind(
        converter_manager_config=converter_manager_config,
        config=config,
    )
    coordinator = DoclingProcessorCoordinatorDeployment.options(  # type: ignore[attr-defined]
        **coordinator_options,
    ).bind(
        converter_manager_config=converter_manager_config,
        config=config,
        redis_url=redis_url,
        converter_handle=converter,
    )
    return coordinator


def deploy_processor(
    converter_manager_config: DoclingConverterManagerConfig,
    config: RayOrchestratorConfig,
    redis_url: str,
    app_name: str = DEFAULT_SERVE_APP_NAME,
) -> Any:
    deployment = create_deployment(
        converter_manager_config=converter_manager_config,
        config=config,
        redis_url=redis_url,
        app_name=app_name,
    )

    handle = serve.run(deployment, name=app_name, route_prefix=f"/{app_name}")
    _log.info("Ray Serve app '%s' is running", app_name)
    return handle
