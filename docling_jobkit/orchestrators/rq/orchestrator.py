import asyncio
import base64
import datetime
import json
import logging
import mimetypes
import uuid
import warnings
from pathlib import Path
from typing import Any, Optional

import msgpack
import redis
import redis.asyncio as async_redis
from pydantic import BaseModel, model_validator
from rq import Queue
from rq.exceptions import NoSuchJobError
from rq.job import Job, JobStatus
from rq.registry import StartedJobRegistry

from docling.datamodel.base_models import DocumentStream
from docling.datamodel.service.callbacks import CallbackSpec
from docling.datamodel.service.chunking import BaseChunkerOptions
from docling.datamodel.service.options import ConvertDocumentsOptions
from docling.datamodel.service.requests import FileSourceRequest
from docling.datamodel.service.targets import InBodyTarget
from docling.datamodel.service.tasks import TaskProcessingMeta, TaskType

from docling_jobkit.config.target_config import PresignedConfig
from docling_jobkit.connectors.connector_factory import get_source_connector_factory
from docling_jobkit.datamodel.chunking import ChunkingExportOptions
from docling_jobkit.datamodel.result import DoclingTaskResult
from docling_jobkit.datamodel.task import Task, TaskSource, TaskTarget, validate_task
from docling_jobkit.datamodel.task_meta import TaskStatus
from docling_jobkit.orchestrators._redis_gate import RedisCallerGate
from docling_jobkit.orchestrators.base_orchestrator import (
    BaseOrchestrator,
    TaskNotFoundError,
)
from docling_jobkit.orchestrators.serialization import dump_model_with_secrets
from docling_jobkit.redis_urls import (
    create_async_client,
    create_sync_client,
    parse_redis_url,
)

_log = logging.getLogger(__name__)


def _normalize_mimetype(mimetype: str) -> Optional[str]:
    """Normalize a mimetype for routing: lowercase, strip parameters."""
    if not mimetype:
        return None
    return mimetype.split(";", 1)[0].strip().lower() or None


def _guess_mimetype_from_name(filename: str) -> Optional[str]:
    """Best-effort mimetype from a filename/URL (for sources without one)."""
    if not filename:
        return None
    guessed, _ = mimetypes.guess_type(filename)
    return _normalize_mimetype(guessed) if guessed else None


def _validate_queue_routing(
    routing: Optional[dict[str, str]],
) -> dict[str, str]:
    """Validate the queue-routing override map.

    Keys are mimetype patterns (exact, ``type/*`` or ``*/*``), values are
    queue names. Returns an empty dict when unset/empty; logs a warning and
    degrades to single-queue behavior on invalid entries rather than failing
    the orchestrator.
    """
    if not routing:
        return {}
    valid: dict[str, str] = {}
    for pattern, queue in routing.items():
        pattern_clean = (pattern or "").strip().lower()
        queue_clean = (queue or "").strip()
        if not pattern_clean or not queue_clean:
            _log.warning(
                "Ignoring invalid queue-routing entry %r -> %r", pattern, queue
            )
            continue
        if pattern_clean != "*/*" and (
            pattern_clean.count("/") != 1
            or (pattern_clean.endswith("/*") is False and "*" in pattern_clean)
        ):
            _log.warning(
                "Ignoring queue-routing pattern %r (must be a mimetype, "
                "'type/*' or '*/*')",
                pattern,
            )
            continue
        valid[pattern_clean] = queue_clean
    return valid


def _match_queue_routing(mimetype: str, routing: dict[str, str]) -> Optional[str]:
    """Match a normalized mimetype against the routing map.

    Exact match first, then ``type/*``, then ``*/*``; iteration follows the
    map's insertion order and the first matching pattern wins.
    """
    for pattern, queue in routing.items():
        if pattern == mimetype:
            return queue
    mime_type = mimetype.split("/", 1)[0]
    for pattern, queue in routing.items():
        if pattern == f"{mime_type}/*":
            return queue
    if "*/*" in routing:
        return routing["*/*"]
    return None


class RQOrchestratorConfig(BaseModel):
    redis_url: str = "redis://localhost:6379/"
    queue_name: str = "convert"
    # Optional per-mimetype queue routing: maps mimetype patterns to queue
    # names, e.g. {"video/*": "gpu-queue", "image/*": "gpu-queue"}. Only the
    # listed patterns divert from queue_name; everything else is enqueued to
    # queue_name as before. Unset/empty/invalid -> single-queue behavior.
    queue_routing_override: Optional[dict[str, str]] = None
    results_ttl: int = 3_600 * 4
    failure_ttl: int = 3_600 * 4
    job_timeout: int = 3_600 * 4  # RQ death penalty per job; -1 disables it
    results_prefix: str = "docling:results"
    heartbeat_key_prefix: str = "docling:job:alive"
    sub_channel: str = "docling:updates"
    scratch_dir: Optional[Path] = None
    redis_max_connections: int = 50
    redis_socket_timeout: Optional[float] = None
    redis_socket_connect_timeout: Optional[float] = None
    redis_health_check_interval: float = 30.0
    redis_gate_concurrency: Optional[int] = None
    redis_gate_reserved_connections: int = 10
    redis_gate_wait_timeout: float = 0.25
    redis_gate_status_poll_wait_timeout: float = 5.0
    zombie_reaper_interval: float = 300.0
    zombie_reaper_max_age: float = 3600.0
    result_removal_delay: int = 300  # seconds until result key expires after fetch
    debug_error_details: bool = False
    presigned_config: PresignedConfig | None = None
    allowed_target_kinds: Optional[set[str]] = None
    allow_external_plugins: bool = False

    @model_validator(mode="after")
    def validate_redis_url(self) -> "RQOrchestratorConfig":
        """Fail at startup on an unparsable URL instead of at first use."""
        try:
            parse_redis_url(self.redis_url)
        except ValueError as exc:
            raise ValueError(f"Invalid redis_url: {exc}") from exc
        return self

    @model_validator(mode="after")
    def resolve_redis_gate_concurrency(self) -> "RQOrchestratorConfig":
        if self.redis_gate_concurrency is None:
            self.redis_gate_concurrency = max(
                1, self.redis_max_connections - self.redis_gate_reserved_connections
            )
        return self


class _TaskUpdate(BaseModel):
    task_id: str
    task_status: TaskStatus
    result_key: Optional[str] = None
    error_message: Optional[str] = None


class _RQJobGone:
    """Sentinel: the RQ job has been deleted or TTL-expired."""


_HEARTBEAT_TTL = 60  # seconds before an unrefreshed key expires
_HEARTBEAT_INTERVAL = 20  # seconds between heartbeat writes
_WATCHDOG_INTERVAL = 30.0  # seconds between watchdog scans
_WATCHDOG_GRACE_PERIOD = (
    90.0  # don't flag tasks started less than this many seconds ago
)
_RQ_JOB_GONE = _RQJobGone()
_TASK_METADATA_PREFIX = "docling:tasks:"

# Task-update subscription: re-subscribe backoff after the connection drops
# (reset by a successful subscribe), poll window and PING interval on the
# dedicated connection. The last two match the Ray orchestrator's subscriber.
_PUBSUB_RETRY_MIN_DELAY = 1.0
_PUBSUB_RETRY_MAX_DELAY = 30.0
_PUBSUB_POLL_TIMEOUT = 15.0
_PUBSUB_HEALTH_CHECK_INTERVAL = 15.0


def _encode_document_stream(source: "DocumentStream") -> str:
    return base64.b64encode(source.stream.read()).decode()


class RQOrchestrator(BaseOrchestrator):
    @staticmethod
    def _redis_connection_kwargs(
        config: RQOrchestratorConfig,
    ) -> dict[str, Any]:
        """Default connection kwargs shared by all Redis clients of a config."""
        return {
            "max_connections": config.redis_max_connections,
            "socket_timeout": config.redis_socket_timeout,
            "socket_connect_timeout": config.redis_socket_connect_timeout,
            "health_check_interval": config.redis_health_check_interval,
        }

    @staticmethod
    def make_rq_queue(config: RQOrchestratorConfig) -> tuple[redis.Redis, Queue]:
        conn = create_sync_client(
            config.redis_url,
            base_connection_kwargs=RQOrchestrator._redis_connection_kwargs(config),
        )
        rq_queue = Queue(
            config.queue_name,
            connection=conn,
            default_timeout=config.job_timeout,
            result_ttl=config.results_ttl,
            failure_ttl=config.failure_ttl,
        )
        _log.info(
            f"RQ Redis connection initialized (url scheme: "
            f"{config.redis_url.split('://')[0] if '://' in config.redis_url else 'unknown'}, "
            f"max_connections={config.redis_max_connections}, "
            f"socket_timeout={config.redis_socket_timeout}, "
            f"socket_connect_timeout={config.redis_socket_connect_timeout})"
        )
        return conn, rq_queue

    def __init__(
        self,
        config: RQOrchestratorConfig,
    ):
        super().__init__()
        self.config = config
        self.allowed_target_kinds = config.allowed_target_kinds
        assert self.config.redis_gate_concurrency is not None
        self._redis_gate = RedisCallerGate(self.config.redis_gate_concurrency)
        self._redis_conn, self._rq_queue = self.make_rq_queue(self.config)

        # Queue routing: validate the override map and pre-build one Queue
        # object per target (default + all routed names), sharing this
        # orchestrator's connection and the same timeout/TTL settings.
        self._queue_routing = _validate_queue_routing(
            self.config.queue_routing_override
        )
        self._rq_queues: dict[str, Queue] = {self.config.queue_name: self._rq_queue}
        for routed_queue in self._queue_routing.values():
            if routed_queue not in self._rq_queues:
                self._rq_queues[routed_queue] = Queue(
                    routed_queue,
                    connection=self._redis_conn,
                    default_timeout=config.job_timeout,
                    result_ttl=config.results_ttl,
                    failure_ttl=config.failure_ttl,
                )
        if self._queue_routing:
            routing_desc = ", ".join(
                f"{pattern} -> '{queue}'"
                for pattern, queue in self._queue_routing.items()
            )
            _log.info(
                f"RQ queue routing override active: {routing_desc}; "
                f"default queue '{self.config.queue_name}'"
            )

        # Create async connection with same configuration
        self._async_redis_conn = create_async_client(
            self.config.redis_url,
            base_connection_kwargs=RQOrchestrator._redis_connection_kwargs(config),
        )
        self._task_result_keys: dict[str, str] = {}
        self._rq_job_function = "docling_jobkit.orchestrators.rq.worker.docling_task"
        _log.info(
            f"RQ async Redis connection initialized with max_connections="
            f"{config.redis_max_connections}"
        )

    async def notify_end_job(self, task_id):
        # TODO: check if this is necessary
        pass

    async def enqueue(
        self,
        sources: list[TaskSource],
        target: TaskTarget | None = None,
        task_type: TaskType = TaskType.CONVERT,
        options: ConvertDocumentsOptions | None = None,
        convert_options: ConvertDocumentsOptions | None = None,
        chunking_options: BaseChunkerOptions | None = None,
        chunking_export_options: ChunkingExportOptions | None = None,
        callbacks: list[CallbackSpec] | None = None,
        metadata: dict[str, Any] | None = None,
        targets: list[TaskTarget] | None = None,
        target_document_version: str | None = None,
        source_mimetypes: Optional[list[str]] = None,
    ) -> Task:
        resolved_targets = self._resolve_enqueue_targets(target, targets)
        self._validate_targets(resolved_targets)
        async with self._redis_gate.acquire(self.config.redis_gate_wait_timeout):
            if options is not None and convert_options is None:
                convert_options = options
                warnings.warn(
                    "'options' is deprecated and will be removed in a future version. "
                    "Use 'conversion_options' instead.",
                    DeprecationWarning,
                    stacklevel=2,
                )
            task_id = str(uuid.uuid4())
            source_factory = get_source_connector_factory(
                self.config.allow_external_plugins
            )
            rq_sources: list[TaskSource] = []
            for source in sources:
                if isinstance(source, DocumentStream):
                    encoded_doc = await asyncio.to_thread(
                        _encode_document_stream, source
                    )
                    rq_sources.append(
                        FileSourceRequest(
                            filename=source.name, base64_string=encoded_doc
                        )
                    )
                else:
                    rq_sources.append(source_factory.validate_config(source))
            chunking_export_options = chunking_export_options or ChunkingExportOptions()
            task = validate_task(
                {
                    "task_id": task_id,
                    "task_type": task_type,
                    "sources": rq_sources,
                    "convert_options": convert_options,
                    "chunking_options": chunking_options,
                    "chunking_export_options": chunking_export_options,
                    "targets": resolved_targets,
                    "callbacks": callbacks or [],
                    "metadata": metadata or {},
                    "target_document_version": target_document_version,
                },
                allow_external_plugins=self.config.allow_external_plugins,
            )
            task_data = dump_model_with_secrets(task, serialize_as_any=True)

            # Queue routing: the first source that matches an override pattern
            # sends the whole task to its queue (a task is one RQ job, so it
            # cannot be split across queues); everything else goes to the
            # default queue.
            target_queue = self.config.queue_name
            routed_from: Optional[str] = None
            if self._queue_routing:
                for idx, src in enumerate(rq_sources):
                    mimetype = None
                    if source_mimetypes and idx < len(source_mimetypes):
                        mimetype = _normalize_mimetype(source_mimetypes[idx])
                    if not mimetype:
                        mimetype = _guess_mimetype_from_name(
                            getattr(src, "filename", "") or ""
                        )
                    if not mimetype:
                        continue
                    matched = _match_queue_routing(mimetype, self._queue_routing)
                    if matched is not None:
                        target_queue = matched
                        routed_from = mimetype
                        break
            enqueue_queue = self._rq_queues.get(target_queue, self._rq_queue)
            _log.info(
                f"Task {task_id} enqueued to queue '{target_queue}'"
                + (f" (routed {routed_from})" if routed_from else "")
                + f"; sources: {[getattr(s, 'filename', '?') for s in rq_sources]}"
            )

            await asyncio.to_thread(
                enqueue_queue.enqueue,
                self._rq_job_function,
                kwargs={"task_data": task_data},
                job_id=task_id,
                job_timeout=self.config.job_timeout,
                failure_ttl=self.config.failure_ttl,
            )
            await self.init_task_tracking(task)
            await self._store_task_in_redis(task)
            return task

    async def queue_size(self) -> int:
        # Aggregate across the default queue and every routed target so the
        # reported depth covers all queues tasks may land in.
        total = 0
        for queue in self._rq_queues.values():
            total += queue.count
        return total

    async def _refresh_task_from_rq(self, task_id: str) -> None:
        task = await self.get_raw_task(task_id=task_id)
        if task.is_completed():
            return

        def _fetch_job_info(tid: str):
            j = Job.fetch(tid, connection=self._redis_conn)
            s = j.get_status()
            rq_result = j.latest_result() if s == JobStatus.FINISHED else None
            return s, rq_result

        job_status, rq_result = await asyncio.to_thread(_fetch_job_info, task_id)

        if job_status == JobStatus.FINISHED:
            if rq_result is not None and rq_result.type == rq_result.Type.SUCCESSFUL:
                task.set_status(TaskStatus.SUCCESS)
                task_result_key = str(rq_result.return_value)
                self._task_result_keys[task_id] = task_result_key
            else:
                task.set_status(TaskStatus.FAILURE)

        elif job_status in (
            JobStatus.QUEUED,
            JobStatus.SCHEDULED,
            JobStatus.STOPPED,
            JobStatus.DEFERRED,
        ):
            task.set_status(TaskStatus.PENDING)
        elif job_status == JobStatus.STARTED:
            task.set_status(TaskStatus.STARTED)
        else:
            task.set_status(TaskStatus.FAILURE)

    async def _update_task_from_rq(self, task_id: str) -> None:
        original_status = (
            self.tasks[task_id].task_status if task_id in self.tasks else None
        )
        await self._refresh_task_from_rq(task_id)
        if task_id in self.tasks:
            new_status = self.tasks[task_id].task_status
            if original_status != new_status:
                await self._store_task_in_redis(self.tasks[task_id])

    async def task_status(self, task_id: str, wait: float = 0.0) -> Task:
        del wait
        async with self._redis_gate.acquire(
            self.config.redis_gate_status_poll_wait_timeout
        ):
            _log.debug(f"Task {task_id} status check")

            task_from_redis = await self._get_task_from_redis(task_id)
            if task_from_redis is not None and task_from_redis.is_completed():
                try:
                    job_exists = await asyncio.to_thread(
                        Job.exists, task_id, self._redis_conn
                    )
                except Exception as exc:
                    _log.warning(
                        f"Task {task_id} terminal in Redis, but RQ existence check failed: {exc}"
                    )
                    job_exists = True
                if job_exists:
                    self.tasks[task_id] = task_from_redis
                else:
                    self.tasks.pop(task_id, None)
                    self._task_result_keys.pop(task_id, None)
                return task_from_redis

            rq_result = await self._get_task_from_rq_direct(task_id)
            if isinstance(rq_result, Task):
                self.tasks[task_id] = rq_result
                await self._store_task_in_redis(rq_result)
                return rq_result

            job_is_gone = isinstance(rq_result, _RQJobGone)
            task = await self._get_task_from_redis(task_id)
            if task is not None:
                if job_is_gone:
                    if task.is_completed():
                        self.tasks.pop(task_id, None)
                        self._task_result_keys.pop(task_id, None)
                        return task

                    previous_status = task.task_status
                    task.set_status(TaskStatus.FAILURE)
                    task.error_message = (
                        "Task orphaned: RQ job expired while status was "
                        f"{previous_status.value}. Likely caused by worker restart or Redis eviction."
                    )
                    self.tasks.pop(task_id, None)
                    self._task_result_keys.pop(task_id, None)
                    await self._store_task_in_redis(task)
                    return task

                if task.task_status in (TaskStatus.PENDING, TaskStatus.STARTED):
                    fresh_rq_task = await self._get_task_from_rq_direct(task_id)
                    if (
                        isinstance(fresh_rq_task, Task)
                        and fresh_rq_task.task_status != task.task_status
                    ):
                        self.tasks[task_id] = fresh_rq_task
                        await self._store_task_in_redis(fresh_rq_task)
                        return fresh_rq_task

                return task

            if job_is_gone:
                self.tasks.pop(task_id, None)
                raise TaskNotFoundError(task_id)

            try:
                parent_task = await BaseOrchestrator.get_raw_task(self, task_id)
                await self._store_task_in_redis(parent_task)
                return parent_task
            except TaskNotFoundError:
                raise

    async def get_queue_position(self, task_id: str) -> Optional[int]:
        async with self._redis_gate.acquire(self.config.redis_gate_wait_timeout):
            try:

                def _fetch_position(tid: str) -> Optional[int]:
                    j = Job.fetch(tid, connection=self._redis_conn)
                    queue_pos = j.get_position()
                    return queue_pos + 1 if queue_pos is not None else None

                return await asyncio.to_thread(_fetch_position, task_id)
            except Exception as e:
                _log.error("An error occour getting queue position.", exc_info=e)
                return None

    async def task_result(
        self,
        task_id: str,
    ) -> Optional[DoclingTaskResult]:
        async with self._redis_gate.acquire(self.config.redis_gate_wait_timeout):
            result_key = self._task_result_keys.get(
                task_id, f"{self.config.results_prefix}:{task_id}"
            )
            packed = await self._async_redis_conn.get(result_key)
            if packed is None:
                return None
            self._task_result_keys[task_id] = result_key
            result = DoclingTaskResult.model_validate(
                msgpack.unpackb(packed, raw=False, strict_map_key=False)
            )
            return result

    async def _on_task_status_changed(self, task: Task) -> None:
        await self._store_task_in_redis(task)

    async def _get_task_from_redis(self, task_id: str) -> Task | None:
        try:
            task_data = await self._async_redis_conn.get(
                f"{_TASK_METADATA_PREFIX}{task_id}:metadata"
            )
            if not task_data:
                return None

            data: dict[str, Any] = json.loads(task_data)
            meta = data.get("processing_meta") or {}
            meta.setdefault("num_docs", 0)
            meta.setdefault("num_processed", 0)
            meta.setdefault("num_succeeded", 0)
            meta.setdefault("num_partially_succeeded", 0)
            meta.setdefault("num_failed", 0)

            task_kwargs: dict[str, Any] = {
                "task_id": data["task_id"],
                "task_type": data["task_type"],
                "task_status": TaskStatus(data["task_status"]),
                "processing_meta": meta,
                "error_message": data.get("error_message"),
            }
            for field_name in (
                "created_at",
                "started_at",
                "finished_at",
                "last_update_at",
                "target",
                "targets",
                "sources",
                "convert_options",
                "chunking_options",
                "chunking_export_options",
                "callbacks",
                "metadata",
                "target_document_version",
            ):
                if data.get(field_name) is not None:
                    task_kwargs[field_name] = data[field_name]
            # Backwards compat: tasks stored before the multi-target migration
            # have neither 'target' nor 'targets'. Default to InBodyTarget so
            # the validator does not reject legacy Redis entries.
            if "target" not in task_kwargs and "targets" not in task_kwargs:
                task_kwargs["targets"] = [InBodyTarget().model_dump()]
            return validate_task(
                task_kwargs,
                allow_external_plugins=self.config.allow_external_plugins,
            )
        except Exception as exc:
            _log.error(f"Redis get task {task_id}: {exc}")
            return None

    async def _get_task_from_rq_direct(self, task_id: str) -> Task | _RQJobGone | None:
        try:
            original_task = self.tasks.get(task_id)
            if original_task is not None and original_task.is_completed():
                return original_task

            job_task_data: dict[str, Any] = {}
            try:
                job = await asyncio.to_thread(
                    Job.fetch, task_id, connection=self._redis_conn
                )
                job_task_data = job.kwargs.get("task_data") or {}
            except NoSuchJobError:
                pass

            temp_task = Task(
                task_id=task_id,
                task_type=TaskType.CONVERT,
                task_status=TaskStatus.PENDING,
                target=InBodyTarget(),
                processing_meta={
                    "num_docs": 0,
                    "num_processed": 0,
                    "num_succeeded": 0,
                    "num_partially_succeeded": 0,
                    "num_failed": 0,
                },
                metadata=job_task_data.get("metadata") or {},
                target_document_version=job_task_data.get("target_document_version"),
            )

            self.tasks[task_id] = temp_task
            try:
                await self._refresh_task_from_rq(task_id)
                updated_task = self.tasks.get(task_id)
                if updated_task and updated_task.task_status != TaskStatus.PENDING:
                    return updated_task
                return None
            finally:
                if original_task is not None:
                    self.tasks[task_id] = original_task
                elif self.tasks.get(task_id) == temp_task:
                    del self.tasks[task_id]
        except NoSuchJobError:
            return _RQ_JOB_GONE
        except Exception as exc:
            _log.error(f"RQ check {task_id}: {exc}")
            return None

    async def get_raw_task(self, task_id: str) -> Task:
        if task_id in self.tasks:
            return self.tasks[task_id]

        task = await self._get_task_from_redis(task_id)
        if task is not None:
            self.tasks[task_id] = task
            return task

        raise TaskNotFoundError(task_id)

    async def _store_task_in_redis(self, task: Task) -> None:
        try:
            meta: Any = task.processing_meta
            if isinstance(meta, TaskProcessingMeta):
                meta = meta.model_dump()
            elif not isinstance(meta, dict):
                meta = {
                    "num_docs": 0,
                    "num_processed": 0,
                    "num_succeeded": 0,
                    "num_partially_succeeded": 0,
                    "num_failed": 0,
                }

            data = task.model_dump(mode="json", serialize_as_any=True)
            data["task_status"] = task.task_status.value
            data["processing_meta"] = meta
            await self._async_redis_conn.set(
                f"{_TASK_METADATA_PREFIX}{task.task_id}:metadata",
                json.dumps(data),
                ex=self.config.results_ttl,
            )
        except Exception as exc:
            _log.error(f"Store task {task.task_id}: {exc}")

    async def _reap_zombie_tasks(self) -> None:
        while True:
            await asyncio.sleep(self.config.zombie_reaper_interval)
            try:
                now = datetime.datetime.now(datetime.timezone.utc)
                cutoff = now - datetime.timedelta(
                    seconds=self.config.zombie_reaper_max_age
                )
                to_remove: list[str] = []
                for task_id, task in list(self.tasks.items()):
                    if (
                        task.is_completed()
                        and task.finished_at
                        and task.finished_at < cutoff
                    ):
                        to_remove.append(task_id)
                for task_id in to_remove:
                    self.tasks.pop(task_id, None)
                    self._task_result_keys.pop(task_id, None)
                if to_remove:
                    _log.info(f"Reaped {len(to_remove)} zombie tasks from tracking")
            except Exception as exc:
                _log.error(f"Zombie reaper error: {exc}")

    def _build_pubsub_redis(self) -> async_redis.Redis:
        """Build the dedicated client for the task-update subscription.

        Unlike the command pool, this connection has no read socket_timeout: a
        subscriber waits for the next published message, so an idle gap is
        expected, not a failure. A dead connection is still detected through
        the PING health check and TCP keepalive. Same approach as the Ray
        orchestrator's subscriber (ray/redis_helper.py).

        Built through the shared client factory so Sentinel/TLS URLs
        (``rediss+sentinel://``) work; the pubsub-specific kwargs apply to
        both the sentinel and the master connections (sentinel connections
        still get the finite default socket timeout from the factory).
        """
        return create_async_client(
            self.config.redis_url,
            base_connection_kwargs={
                "socket_timeout": None,
                "socket_connect_timeout": self.config.redis_socket_connect_timeout,
                "socket_keepalive": True,
                "health_check_interval": _PUBSUB_HEALTH_CHECK_INTERVAL,
            },
        )

    async def _listen_for_updates(self) -> None:
        """Apply task updates published by the workers, for the orchestrator's lifetime.

        The subscription is re-established whenever the Redis connection drops.
        Without that, a single Redis restart or network blip ended the listener
        silently: workers kept publishing updates, but nobody was subscribed any
        more and in-memory task status stopped moving until the process was
        restarted. Only cancellation ends the listener.

        Updates published while the subscription is down are not replayed; a
        status poll still rebuilds such a task from its RQ job.
        """
        client: Optional[async_redis.Redis] = None
        delay = _PUBSUB_RETRY_MIN_DELAY
        try:
            while True:
                pubsub = None
                try:
                    if client is None:
                        client = self._build_pubsub_redis()
                    pubsub = client.pubsub()
                    await pubsub.subscribe(self.config.sub_channel)
                    _log.debug("Listening for updates...")
                    delay = _PUBSUB_RETRY_MIN_DELAY
                    while True:
                        message = await pubsub.get_message(
                            ignore_subscribe_messages=True,
                            timeout=_PUBSUB_POLL_TIMEOUT,
                        )
                        if message is None or message["type"] != "message":
                            continue
                        try:
                            await self._apply_update(message)
                        except Exception:
                            _log.exception("Failed to apply a task update, skipping it")
                except (
                    redis.exceptions.ConnectionError,
                    redis.exceptions.TimeoutError,
                ) as exc:
                    _log.warning(
                        f"Pub/sub connection lost ({exc}), resubscribing in {delay:.0f}s"
                    )
                    # Drop the possibly broken client; the next round builds a new one.
                    if client is not None:
                        try:
                            await client.aclose()
                        except Exception:
                            pass
                        client = None
                finally:
                    if pubsub is not None:
                        try:
                            await pubsub.aclose()
                        except Exception:
                            pass

                await asyncio.sleep(delay)
                delay = min(delay * 2, _PUBSUB_RETRY_MAX_DELAY)
        except asyncio.CancelledError:
            _log.debug("Pub/sub listener stopped (shutdown).")
        finally:
            if client is not None:
                try:
                    await client.aclose()
                except Exception:
                    pass

    async def _apply_update(self, message: dict) -> None:
        data = _TaskUpdate.model_validate_json(message["data"])
        try:
            task = await self.get_raw_task(task_id=data.task_id)
            if task.is_completed():
                # A status poll may have rebuilt this task from the
                # RQ job before this update arrived; that rebuild
                # carries no error_message. Keep the worker's
                # reason instead of dropping it.
                if (
                    data.task_status == TaskStatus.FAILURE
                    and task.task_status == TaskStatus.FAILURE
                    and task.error_message is None
                    and data.error_message is not None
                ):
                    task.error_message = data.error_message
                    await self._on_task_status_changed(task)
                else:
                    _log.debug("Task already completed. No update will be done.")
                return

            # Update the status
            task.set_status(data.task_status)
            # Store error message on failure
            if (
                data.task_status == TaskStatus.FAILURE
                and data.error_message is not None
            ):
                task.error_message = data.error_message
            # Update the results lookup
            if data.task_status == TaskStatus.SUCCESS and data.result_key is not None:
                self._task_result_keys[data.task_id] = data.result_key

            await self._on_task_status_changed(task)

            if self.notifier:
                try:
                    await self.notifier.notify_task_subscribers(task.task_id)
                    await self.notifier.notify_queue_positions()
                except Exception as e:
                    _log.error(f"Notifier error for task {data.task_id}: {e}")

        except TaskNotFoundError:
            _log.warning(f"Task {data.task_id} not found.")

    async def _watchdog_task(self) -> None:
        """Detect orphaned STARTED tasks whose worker heartbeat key has expired.

        Runs every _WATCHDOG_INTERVAL seconds. For each task in STARTED state
        that is older than _WATCHDOG_GRACE_PERIOD, checks whether the worker's
        liveness key ({heartbeat_key_prefix}:{task_id}) still exists in Redis. If
        the key is absent the worker process has died — publishes a FAILURE update to
        the pub/sub channel so that polling clients and WebSocket subscribers are
        notified within ~90 seconds of the kill instead of waiting 4 hours.

        Note: the grace period is tracked by the watchdog itself (first_seen_started)
        rather than task.started_at. Task objects may be recreated on every poll,
        resetting started_at to the current time and making a
        task.started_at-based check unreliable.
        """
        _log.info("Watchdog starting")
        # Maps task_id -> time the watchdog first observed the task in STARTED state.
        # Independent of task.started_at which may be reset by polling machinery.
        first_seen_started: dict[str, datetime.datetime] = {}
        while True:
            await asyncio.sleep(_WATCHDOG_INTERVAL)
            try:
                now = datetime.datetime.now(datetime.timezone.utc)

                all_statuses = {
                    tid: t.task_status for tid, t in list(self.tasks.items())
                }
                _log.debug(
                    f"Watchdog scan: {len(self.tasks)} tasks in memory, "
                    f"statuses={all_statuses}"
                )

                # Determine which tasks are currently in STARTED state by
                # querying StartedJobRegistry directly — the authoritative,
                # cross-pod, durable source that is independent of request
                # routing and pod lifecycle.
                registry = StartedJobRegistry(
                    queue=self._rq_queue, connection=self._redis_conn
                )
                # cleanup=True so RQ can remove abandoned STARTED entries while
                # the watchdog still provides fast heartbeat-based failure
                # signaling for SimpleWorker pods.
                rq_started_ids = await asyncio.to_thread(registry.get_job_ids)
                currently_started = set(rq_started_ids)

                # Remove tasks that are no longer STARTED (completed, failed, gone).
                for task_id in list(first_seen_started.keys()):
                    if task_id not in currently_started:
                        _log.debug(
                            f"Watchdog: task {task_id} left STARTED, removing from tracking"
                        )
                        del first_seen_started[task_id]

                # Record first observation time for newly STARTED tasks.
                for task_id in currently_started:
                    if task_id not in first_seen_started:
                        _log.debug(
                            f"Watchdog: first observation of STARTED task {task_id}"
                        )
                        first_seen_started[task_id] = now

                # Check tasks that have been STARTED long enough to be past grace period.
                candidates = [
                    task_id
                    for task_id, first_seen in list(first_seen_started.items())
                    if (now - first_seen).total_seconds() > _WATCHDOG_GRACE_PERIOD
                ]

                _log.debug(
                    f"Watchdog: {len(currently_started)} started, "
                    f"{len(first_seen_started)} tracked, "
                    f"{len(candidates)} past grace period"
                )

                for task_id in candidates:
                    key = f"{self.config.heartbeat_key_prefix}:{task_id}"
                    alive = await self._async_redis_conn.exists(key)
                    age = (now - first_seen_started[task_id]).total_seconds()
                    _log.debug(
                        f"Watchdog: checking task {task_id} "
                        f"(age={age:.0f}s), heartbeat key alive={bool(alive)}"
                    )
                    if not alive:
                        _log.warning(
                            f"Task {task_id} heartbeat key missing — "
                            f"worker likely dead, publishing FAILURE"
                        )
                        await self._async_redis_conn.publish(
                            self.config.sub_channel,
                            _TaskUpdate(
                                task_id=task_id,
                                task_status=TaskStatus.FAILURE,
                                error_message=(
                                    "Worker heartbeat expired: worker pod "
                                    "likely killed mid-job"
                                ),
                            ).model_dump_json(),
                        )
                        # Update the RQ job status to FAILED and remove it
                        # from StartedJobRegistry. Without this, subsequent
                        # poll requests read a stale STARTED from the RQ job
                        # hash and overwrite the FAILURE we just published.
                        try:

                            def _mark_rq_failed(
                                tid: str,
                            ) -> None:
                                try:
                                    job = Job.fetch(
                                        tid,
                                        connection=self._redis_conn,
                                    )
                                    job.set_status(JobStatus.FAILED)
                                    registry.remove_executions(job)
                                except NoSuchJobError:
                                    _log.debug(
                                        f"RQ job {tid} no longer exists, "
                                        f"skipping started-registry cleanup"
                                    )
                                except Exception:
                                    _log.debug(
                                        f"Could not clean up RQ state for "
                                        f"task {tid} (may already be gone)"
                                    )

                            await asyncio.to_thread(_mark_rq_failed, task_id)
                            _log.info(
                                f"Task {task_id} marked FAILED in RQ "
                                f"and removed from StartedJobRegistry"
                            )
                        except Exception:
                            _log.exception(
                                f"Failed to clean up RQ state for task {task_id}"
                            )
                        # Remove from tracking so we don't re-publish if pub/sub is slow.
                        del first_seen_started[task_id]
            except Exception:
                _log.exception("Watchdog error")

    async def process_queue(self):
        # Create a pool of workers
        _log.debug("PubSub worker starting.")
        pubsub_task = asyncio.create_task(self._listen_for_updates())
        watchdog_task = asyncio.create_task(self._watchdog_task())

        # Wait for all workers to complete
        await asyncio.gather(pubsub_task, watchdog_task)
        _log.debug("PubSub worker completed.")

    async def delete_task(self, task_id: str):
        _log.info(f"Deleting result of task {task_id=}")

        # Delete the result data from Redis if it exists
        if task_id in self._task_result_keys:
            await self._async_redis_conn.delete(self._task_result_keys[task_id])
            del self._task_result_keys[task_id]

        # Delete the RQ job itself to free up Redis memory
        # This includes the job metadata and result stream
        try:

            def _delete_job(tid: str) -> None:
                j = Job.fetch(tid, connection=self._redis_conn)
                j.delete()

            await asyncio.to_thread(_delete_job, task_id)
            _log.debug(f"Deleted RQ job {task_id=}")
        except Exception as e:
            # Job may not exist or already be deleted - this is not an error
            _log.debug(f"Could not delete RQ job {task_id=}: {e}")

        await super().delete_task(task_id)

    async def on_result_fetched(self, task_id: str) -> None:
        """Set Redis EXPIRE on the result key instead of deleting immediately.

        Crash-safe: the TTL persists in Redis across API restarts.
        No sleeping coroutine accumulated.
        """
        result_key = self._task_result_keys.get(
            task_id, f"{self.config.results_prefix}:{task_id}"
        )
        await self._async_redis_conn.expire(
            result_key, self.config.result_removal_delay
        )
        self._task_result_keys.pop(task_id, None)
        try:

            def _delete_job(tid: str) -> None:
                j = Job.fetch(tid, connection=self._redis_conn)
                j.delete()

            await asyncio.to_thread(_delete_job, task_id)
        except Exception as e:
            _log.debug(f"Could not delete RQ job {task_id=}: {e}")
        await super().delete_task(task_id)

    async def warm_up_caches(self):
        pass

    async def check_connection(self):
        # Check redis connection is up
        try:
            self._redis_conn.ping()
        except Exception:
            raise RuntimeError("No connection to Redis")

    async def clear_converters(self):
        self._rq_queue.enqueue(
            "docling_jobkit.orchestrators.rq.worker.clear_cache_task",
        )

    async def close(self):
        """Close Redis connections and release resources."""
        try:
            # Close async client; sentinel clients own their pool, while
            # directly created clients only close their explicit pool here.
            await self._async_redis_conn.aclose()
            if not getattr(self._async_redis_conn, "auto_close_connection_pool", True):
                pool = getattr(self._async_redis_conn, "connection_pool", None)
                if pool is not None:
                    await pool.aclose()
            _log.info("Async Redis connection closed")
        except Exception as e:
            _log.error(f"Error closing async Redis connection: {e}")

        try:
            # Close sync connection pool
            self._redis_conn.close()
            _log.info("Sync Redis connection pool closed")
        except Exception as e:
            _log.error(f"Error closing sync Redis connection pool: {e}")
