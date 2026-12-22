import base64
import logging
import shutil
import signal
import tempfile
import threading
import weakref
from contextlib import nullcontext
from contextvars import ContextVar, Token
from pathlib import Path
from typing import Any, Callable, ContextManager, Literal, Optional, Union

import msgpack
import redis as sync_redis
from rq import SimpleWorker, get_current_job
from rq.timeouts import (
    BaseTimeoutException,
    JobTimeoutException,
    UnixSignalDeathPenalty,
)

from docling.datamodel.base_models import DocumentStream
from docling.datamodel.service.sources import FileSource
from docling.datamodel.service.tasks import TaskType
from docling.datamodel.settings import settings as docling_settings

from docling_jobkit.convert.chunking import (
    DocumentChunkerManager,
    process_chunkable_results,
)
from docling_jobkit.convert.extraction_execution import run_extraction_task
from docling_jobkit.convert.extraction_manager import (
    DocumentExtractionManager,
    DocumentExtractionManagerConfig,
)
from docling_jobkit.convert.manager import (
    DoclingConverterManager,
    DoclingConverterManagerConfig,
)
from docling_jobkit.convert.results import process_exportable_results
from docling_jobkit.convert.source_expansion import expand_task_sources
from docling_jobkit.datamodel.exportable_document import (
    ExportableDocument,
    source_to_public_uri,
)
from docling_jobkit.datamodel.result import DoclingTaskResult
from docling_jobkit.datamodel.task import Task, validate_task
from docling_jobkit.datamodel.task_meta import TaskStatus
from docling_jobkit.orchestrators.callback_invoker import CallbackInvoker
from docling_jobkit.orchestrators.rq.orchestrator import (
    _HEARTBEAT_INTERVAL,
    _HEARTBEAT_TTL,
    RQOrchestrator,
    RQOrchestratorConfig,
    _TaskUpdate,
)
from docling_jobkit.orchestrators.serialization import make_msgpack_safe
from docling_jobkit.public_errors import build_public_task_error

_log = logging.getLogger(__name__)

_PhaseContextFactory = Callable[[str], ContextManager[Any]]
_SourcePreparedHook = Callable[[int, Any, dict[str, str], Optional[bytes]], None]
_SourcesPreparedHook = Callable[[list[dict[str, str]], int, bool], None]
_ResultStoredHook = Callable[[str, int], None]
_FailureHook = Callable[[Task, Exception, list[dict[str, str]]], None]


class _JobTimeoutInterrupt(BaseException):
    """Unignorable timeout interrupt raised by ``_UnignorableDeathPenalty``.

    Subclasses ``BaseException`` rather than ``Exception`` so broad
    ``except Exception:`` handlers inside conversion backends cannot swallow an
    RQ job timeout and return a truncated document as ``SUCCESS``. Converted
    back to the configured RQ timeout exception (``JobTimeoutException``) at
    the task and death-penalty boundaries so RQ failure handling stays
    unchanged.
    """


_active_death_penalty: ContextVar[Optional["_UnignorableDeathPenalty"]] = ContextVar(
    "_active_death_penalty", default=None
)


class _UnignorableDeathPenalty(UnixSignalDeathPenalty):
    """RQ death penalty that ``except Exception:`` handlers cannot swallow."""

    def __init__(
        self,
        timeout: int,
        exception: type[BaseTimeoutException] = BaseTimeoutException,
        **kwargs: Any,
    ) -> None:
        super().__init__(timeout, exception, **kwargs)
        self._timed_out = False
        self._timeout_message = (
            f"Task exceeded maximum timeout value ({self._timeout} seconds)"
        )
        self._ctx_token: Optional[Token[Optional[_UnignorableDeathPenalty]]] = None

    def build_timeout_exception(self) -> BaseTimeoutException:
        return self._exception(self._timeout_message)

    def handle_death_penalty(self, signum: int, frame: Any) -> None:
        self._timed_out = True
        raise _JobTimeoutInterrupt(self._timeout_message)

    def __enter__(self) -> None:
        self._timed_out = False
        self._ctx_token = _active_death_penalty.set(self)
        super().__enter__()

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> Literal[False]:
        timed_out_in_body = self._timed_out
        try:
            self.cancel_death_penalty()
        except (_JobTimeoutInterrupt, BaseTimeoutException):
            # Alarm fired while leaving the block; body is already done.
            pass
        finally:
            if self._ctx_token is not None:
                _active_death_penalty.reset(self._ctx_token)
                self._ctx_token = None

        if exc_type is _JobTimeoutInterrupt:
            raise self.build_timeout_exception() from None
        if timed_out_in_body and exc_type is None:
            raise self.build_timeout_exception()
        return False


def _null_phase_cm(_: str) -> ContextManager[Any]:
    return nullcontext()


# One extraction manager per converter manager, so that the extraction models
# stay cached across jobs. The job signature stays the same.
_extraction_managers: weakref.WeakKeyDictionary[
    DoclingConverterManager, DocumentExtractionManager
] = weakref.WeakKeyDictionary()
_extraction_managers_lock = threading.Lock()


def get_extraction_manager(
    conversion_manager: DoclingConverterManager,
) -> DocumentExtractionManager:
    """Return the extraction manager that uses this converter's configuration."""
    with _extraction_managers_lock:
        manager = _extraction_managers.get(conversion_manager)
        if manager is None:
            manager = DocumentExtractionManager(
                DocumentExtractionManagerConfig.from_converter_config(
                    conversion_manager.config
                )
            )
            _extraction_managers[conversion_manager] = manager
        return manager


def _prepare_convert_sources(
    task: Task,
    *,
    max_file_size: int | None = None,
    allow_external_plugins: bool = False,
    allow_server_identity_for_tasks: bool = False,
    on_source_prepared: Optional[_SourcePreparedHook] = None,
) -> tuple[
    list[Union[str, DocumentStream]],
    Optional[dict[str, Any]],
    list[dict[str, str]],
]:
    convert_sources, headers = expand_task_sources(
        task,
        max_file_size=max_file_size,
        allow_external_plugins=allow_external_plugins,
        allow_server_identity_for_tasks=allow_server_identity_for_tasks,
    )
    source_info: list[dict[str, str]] = []

    for idx, source in enumerate(task.sources):
        raw_bytes: Optional[bytes] = None
        if isinstance(source, DocumentStream):
            info = {"type": "DocumentStream", "name": source.name}
        else:
            info = {
                "type": type(source).__name__,
                "kind": str(source.kind),  # type: ignore[attr-defined]
            }
            if isinstance(source, FileSource):
                raw_bytes = base64.b64decode(source.base64_string)
                info["filename"] = source.filename

        source_info.append(info)
        if on_source_prepared:
            on_source_prepared(idx, source, info, raw_bytes)

    return convert_sources, headers, source_info


def _run_conversion(
    task: Task,
    conversion_manager: DoclingConverterManager,
    orchestrator_config: RQOrchestratorConfig,
    workdir: Path,
    callback_invoker: Optional[CallbackInvoker],
    source_info: list[dict[str, str]],
    *,
    phase_cm: _PhaseContextFactory,
    on_source_prepared: Optional[_SourcePreparedHook] = None,
    on_sources_prepared: Optional[_SourcesPreparedHook] = None,
) -> DoclingTaskResult:
    """Convert or chunk the task's documents. Fills ``source_info``."""
    with phase_cm("prepare_sources"):
        convert_sources, headers, prepared_info = _prepare_convert_sources(
            task,
            max_file_size=conversion_manager.config.max_file_size,
            allow_external_plugins=orchestrator_config.allow_external_plugins,
            allow_server_identity_for_tasks=orchestrator_config.allow_server_identity_for_tasks,
            on_source_prepared=on_source_prepared,
        )
        source_info.extend(prepared_info)
        if on_sources_prepared:
            on_sources_prepared(
                source_info,
                len(convert_sources),
                headers is not None,
            )

    if not task.convert_options:
        raise RuntimeError("No conversion options")

    with phase_cm("convert_documents"):
        conv_results = conversion_manager.convert_documents(
            sources=convert_sources,
            options=task.convert_options,
            headers=headers,
        )

    exportable_documents = (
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
    )

    chunking_options = conversion_manager.parse_chunking_options(task.convert_options)
    chunker_manager = DocumentChunkerManager()
    with phase_cm("process_results"):
        if task.task_type == TaskType.CONVERT:
            with phase_cm("process_export_results"):
                processed_results = process_exportable_results(
                    task=task,
                    exportable_documents=exportable_documents,
                    work_dir=workdir,
                    presigned_config=orchestrator_config.presigned_config,
                    callback_invoker=callback_invoker,
                    debug_error_details=orchestrator_config.debug_error_details,
                    expected_doc_count=len(convert_sources),
                    allow_external_plugins=orchestrator_config.allow_external_plugins,
                    allow_server_identity_for_tasks=orchestrator_config.allow_server_identity_for_tasks,
                    chunker_manager=chunker_manager,
                    chunking_options=chunking_options,
                )
        elif task.task_type == TaskType.CHUNK:
            with phase_cm("process_chunk_results"):
                processed_results = process_chunkable_results(
                    task=task,
                    exportable_documents=exportable_documents,
                    work_dir=workdir,
                    callback_invoker=callback_invoker,
                    debug_error_details=orchestrator_config.debug_error_details,
                    expected_doc_count=len(convert_sources),
                )
        else:
            raise RuntimeError(f"Unsupported task type: {task.task_type}")
    return processed_results


def _run_docling_task(
    task: Task,
    conversion_manager: DoclingConverterManager,
    orchestrator_config: RQOrchestratorConfig,
    scratch_dir: Path,
    *,
    phase_cm: Optional[_PhaseContextFactory] = None,
    on_source_prepared: Optional[_SourcePreparedHook] = None,
    on_sources_prepared: Optional[_SourcesPreparedHook] = None,
    on_result_stored: Optional[_ResultStoredHook] = None,
    on_failure: Optional[_FailureHook] = None,
) -> str:
    job = get_current_job()
    assert job is not None

    conn = job.connection
    task_id = task.task_id
    workdir = scratch_dir / task_id
    phase_cm = phase_cm or _null_phase_cm
    source_info: list[dict[str, str]] = []
    result_key: Optional[str] = None

    callback_invoker = CallbackInvoker() if task.callbacks else None

    try:
        with phase_cm("notify.task_started"):
            conn.publish(
                orchestrator_config.sub_channel,
                _TaskUpdate(
                    task_id=task_id,
                    task_status=TaskStatus.STARTED,
                ).model_dump_json(),
            )

        if not conversion_manager:
            raise RuntimeError("No converter")

        processed_results: DoclingTaskResult
        if task.task_type == TaskType.EXTRACT:
            with phase_cm("extract_documents"):
                processed_results = run_extraction_task(
                    task,
                    get_extraction_manager(conversion_manager),
                    presigned_config=orchestrator_config.presigned_config,
                    callback_invoker=callback_invoker,
                    debug_error_details=orchestrator_config.debug_error_details,
                    allow_external_plugins=orchestrator_config.allow_external_plugins,
                    # The job timeout applies to the full job, not to one
                    # document: it must reach RQ and fail the job.
                    task_wide_exceptions=(JobTimeoutException,),
                )
        else:
            processed_results = _run_conversion(
                task,
                conversion_manager,
                orchestrator_config,
                workdir,
                callback_invoker,
                source_info,
                phase_cm=phase_cm,
                on_source_prepared=on_source_prepared,
                on_sources_prepared=on_sources_prepared,
            )

        active_penalty = _active_death_penalty.get()
        if active_penalty is not None and active_penalty._timed_out:
            raise active_penalty.build_timeout_exception()

        with phase_cm("serialize_and_store"):
            safe_data = make_msgpack_safe(processed_results.model_dump())
            packed = msgpack.packb(safe_data, use_bin_type=True)
            result_key = f"{orchestrator_config.results_prefix}:{task_id}"
            conn.setex(result_key, orchestrator_config.results_ttl, packed)
            if on_result_stored:
                on_result_stored(result_key, len(packed))

        with phase_cm("notify.task_success"):
            conn.publish(
                orchestrator_config.sub_channel,
                _TaskUpdate(
                    task_id=task_id,
                    task_status=TaskStatus.SUCCESS,
                    result_key=result_key,
                ).model_dump_json(),
            )

        return result_key
    except (Exception, _JobTimeoutInterrupt) as raw_exc:
        if isinstance(raw_exc, _JobTimeoutInterrupt):
            active_penalty = _active_death_penalty.get()
            e: Exception = (
                active_penalty.build_timeout_exception()
                if active_penalty is not None
                else JobTimeoutException(str(raw_exc))
            )
        else:
            e = raw_exc
        if on_failure:
            on_failure(task, e, source_info)
        else:
            _log.error(f"Conversion task {task_id} failed: {e}")
        # Only publish FAILURE if the result was never committed to Redis; if
        # serialize_and_store succeeded but notify.task_success failed, the
        # result is retrievable and a spurious FAILURE would mislead subscribers.
        if result_key is None:
            conn.publish(
                orchestrator_config.sub_channel,
                _TaskUpdate(
                    task_id=task_id,
                    task_status=TaskStatus.FAILURE,
                    error_message=build_public_task_error(e),
                ).model_dump_json(),
            )
        if isinstance(raw_exc, _JobTimeoutInterrupt):
            raise e from None
        raise
    finally:
        with phase_cm("cleanup"):
            if workdir.exists():
                shutil.rmtree(workdir)


class CustomRQWorker(SimpleWorker):
    if hasattr(signal, "SIGALRM"):
        death_penalty_class = _UnignorableDeathPenalty

    def __init__(
        self,
        *args,
        orchestrator_config: RQOrchestratorConfig,
        cm_config: DoclingConverterManagerConfig,
        scratch_dir: Path,
        **kwargs,
    ):
        self.orchestrator_config = orchestrator_config
        # Let docling's model-backend clients include raw transport errors.
        docling_settings.debug.error_details = orchestrator_config.debug_error_details
        self.conversion_manager = DoclingConverterManager(cm_config)
        self.scratch_dir = scratch_dir

        if "default_result_ttl" not in kwargs:
            kwargs["default_result_ttl"] = self.orchestrator_config.results_ttl

        # Call parent class constructor
        super().__init__(*args, **kwargs)

    def _heartbeat_loop(self, job_id: str, stop_event: threading.Event) -> None:
        """Write a liveness key to Redis every _HEARTBEAT_INTERVAL seconds.

        Runs in a daemon thread for the duration of a single job. SimpleWorker
        blocks its main thread during job execution, so the RQ-level heartbeat
        is not maintained. This thread provides the equivalent liveness signal
        that the standard forking Worker gets for free from its parent process.

        The key expires after _HEARTBEAT_TTL seconds without a refresh. If the
        worker process is killed the thread dies with it and the key expires
        naturally, allowing the orchestrator watchdog to detect the dead job.
        """
        key = f"{self.orchestrator_config.heartbeat_key_prefix}:{job_id}"
        conn = None
        try:
            conn = sync_redis.Redis.from_url(self.orchestrator_config.redis_url)
            # Write immediately so the key exists before the first watchdog scan.
            conn.set(key, "1", ex=_HEARTBEAT_TTL)
            while not stop_event.wait(timeout=_HEARTBEAT_INTERVAL):
                try:
                    conn.set(key, "1", ex=_HEARTBEAT_TTL)
                except Exception as e:
                    _log.error(
                        f"Heartbeat write failed for {job_id}: {e}; reconnecting"
                    )
                    try:
                        conn.close()
                    except Exception:
                        pass
                    conn = sync_redis.Redis.from_url(self.orchestrator_config.redis_url)
        except Exception as e:
            _log.error(f"Heartbeat thread error for {job_id}: {e}")
        finally:
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass

    def perform_job(self, job, queue):
        stop_event = threading.Event()
        heartbeat_thread = threading.Thread(
            target=self._heartbeat_loop,
            args=(job.id, stop_event),
            daemon=True,
            name=f"heartbeat-{job.id}",
        )
        heartbeat_thread.start()
        try:
            # Add to job's kwargs conversion manager
            if hasattr(job, "kwargs"):
                job.kwargs["conversion_manager"] = self.conversion_manager
                job.kwargs["orchestrator_config"] = self.orchestrator_config
                job.kwargs["scratch_dir"] = self.scratch_dir

            return super().perform_job(job, queue)
        except Exception as e:
            # Custom error handling for individual jobs
            self.log.error(f"Job {job.id} failed: {e}")
            raise
        finally:
            stop_event.set()
            heartbeat_thread.join(timeout=5)


def docling_task(
    task_data: dict,
    conversion_manager: DoclingConverterManager,
    orchestrator_config: RQOrchestratorConfig,
    scratch_dir: Path,
):
    _log.debug("started task")
    task = validate_task(
        task_data,
        allow_external_plugins=orchestrator_config.allow_external_plugins,
    )
    _log.debug(f"task_id inside task is: {task.task_id}")
    result_key = _run_docling_task(
        task,
        conversion_manager,
        orchestrator_config,
        scratch_dir,
    )
    _log.debug("ended task")
    return result_key


def clear_cache_task(conversion_manager: DoclingConverterManager, **_):
    """RQ job that clears the converter cache on the worker."""
    _log.info("Clearing converter cache on worker")
    conversion_manager.clear_cache()
    get_extraction_manager(conversion_manager).clear_cache()
    import gc

    gc.collect()
    _log.info("Converter cache cleared")


def run_worker(
    rq_config: Optional[RQOrchestratorConfig] = None,
    cm_config: Optional[DoclingConverterManagerConfig] = None,
):
    # create a new connection in thread, Redis and ConversionManager are not pickle
    rq_config = rq_config or RQOrchestratorConfig()
    scratch_dir = rq_config.scratch_dir or Path(tempfile.mkdtemp(prefix="docling_"))
    redis_conn, rq_queue = RQOrchestrator.make_rq_queue(rq_config)
    cm_config = cm_config or DoclingConverterManagerConfig()
    worker = CustomRQWorker(
        [rq_queue],
        connection=redis_conn,
        orchestrator_config=rq_config,
        cm_config=cm_config,
        scratch_dir=scratch_dir,
    )
    worker.work()


if __name__ == "__main__":
    run_worker()
