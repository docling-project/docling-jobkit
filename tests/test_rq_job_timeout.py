import os
import signal
import time
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
from rq.timeouts import JobTimeoutException

from docling.datamodel.service.options import ConvertDocumentsOptions
from docling.datamodel.service.targets import InBodyTarget

from docling_jobkit.datamodel.result import DoclingTaskResult, RemoteTargetResult
from docling_jobkit.datamodel.task import Task
from docling_jobkit.datamodel.task_meta import TaskStatus
from docling_jobkit.orchestrators.rq.orchestrator import (
    RQOrchestratorConfig,
    _TaskUpdate,
)
from docling_jobkit.orchestrators.rq.worker import (
    CustomRQWorker,
    _active_death_penalty,
    _run_docling_task,
)

pytestmark = pytest.mark.skipif(
    not hasattr(signal, "SIGALRM"),
    reason="UnixSignalDeathPenalty requires SIGALRM",
)


def _fire_alarm_now() -> None:
    os.kill(os.getpid(), signal.SIGALRM)


def test_death_penalty_not_swallowed_by_except_exception():
    swallowed = False

    with pytest.raises(
        JobTimeoutException, match="Task exceeded maximum timeout value"
    ):
        with CustomRQWorker.death_penalty_class(
            1, JobTimeoutException, job_id="test-exc"
        ):
            try:
                _fire_alarm_now()
            except Exception:
                swallowed = True

    assert not swallowed
    assert _active_death_penalty.get() is None


def test_death_penalty_raises_even_if_bare_except_swallows_interrupt():
    with pytest.raises(
        JobTimeoutException, match="Task exceeded maximum timeout value"
    ):
        with CustomRQWorker.death_penalty_class(
            1, JobTimeoutException, job_id="test-bare"
        ):
            try:
                _fire_alarm_now()
            except BaseException:
                pass

    assert _active_death_penalty.get() is None


def test_death_penalty_normal_completion_returns_cleanly():
    with CustomRQWorker.death_penalty_class(5, JobTimeoutException, job_id="test-ok"):
        result = "done"

    assert result == "done"
    assert _active_death_penalty.get() is None


def test_run_docling_task_timeout_inside_except_exception_fails_without_storing_result(
    tmp_path: Path,
):
    published: list[str] = []
    stored: list[tuple[str, int, bytes]] = []
    failure_calls: list[Exception] = []

    class _Connection:
        def publish(self, _channel: str, payload: str) -> None:
            published.append(payload)

        def setex(self, key: str, ttl: int, value: bytes) -> None:
            stored.append((key, ttl, value))

    class _Job:
        connection = _Connection()

    def _fake_run_conversion(*_args: Any, **_kwargs: Any) -> DoclingTaskResult:
        try:
            _fire_alarm_now()
        except Exception:
            # Mirrors backends like MsWordDocumentBackend._walk_linear that
            # catch Exception and return a truncated document.
            return DoclingTaskResult(
                result=RemoteTargetResult(),
                processing_time=0.01,
                num_converted=1,
                num_succeeded=1,
                num_failed=0,
            )
        raise AssertionError("SIGALRM should have interrupted conversion")

    task = Task(
        task_id="timeout-task-1",
        target=InBodyTarget(),
        convert_options=ConvertDocumentsOptions(),
    )
    config = RQOrchestratorConfig(scratch_dir=tmp_path)

    with (
        patch(
            "docling_jobkit.orchestrators.rq.worker.get_current_job",
            return_value=_Job(),
        ),
        patch(
            "docling_jobkit.orchestrators.rq.worker._run_conversion",
            side_effect=_fake_run_conversion,
        ),
    ):
        with pytest.raises(JobTimeoutException):
            with CustomRQWorker.death_penalty_class(
                1, JobTimeoutException, job_id="timeout-task-1"
            ):
                _run_docling_task(
                    task=task,
                    conversion_manager=MagicMock(),
                    orchestrator_config=config,
                    scratch_dir=tmp_path,
                    on_failure=lambda _t, exc, _s: failure_calls.append(exc),
                )

    assert stored == []
    updates = [_TaskUpdate.model_validate_json(raw) for raw in published]
    statuses = [u.task_status for u in updates]
    assert TaskStatus.SUCCESS not in statuses
    assert TaskStatus.FAILURE in statuses
    assert len(failure_calls) == 1
    assert isinstance(failure_calls[0], JobTimeoutException)
    assert not (tmp_path / "timeout-task-1").exists()


def test_run_docling_task_timeout_inside_bare_except_does_not_store_or_publish_success(
    tmp_path: Path,
):
    published: list[str] = []
    stored: list[tuple[str, int, bytes]] = []

    class _Connection:
        def publish(self, _channel: str, payload: str) -> None:
            published.append(payload)

        def setex(self, key: str, ttl: int, value: bytes) -> None:
            stored.append((key, ttl, value))

    class _Job:
        connection = _Connection()

    def _fake_run_conversion(*_args: Any, **_kwargs: Any) -> DoclingTaskResult:
        try:
            _fire_alarm_now()
        except BaseException:
            return DoclingTaskResult(
                result=RemoteTargetResult(),
                processing_time=0.01,
                num_converted=1,
                num_succeeded=1,
                num_failed=0,
            )
        raise AssertionError("SIGALRM should have interrupted conversion")

    task = Task(
        task_id="timeout-task-2",
        target=InBodyTarget(),
        convert_options=ConvertDocumentsOptions(),
    )
    config = RQOrchestratorConfig(scratch_dir=tmp_path)

    with (
        patch(
            "docling_jobkit.orchestrators.rq.worker.get_current_job",
            return_value=_Job(),
        ),
        patch(
            "docling_jobkit.orchestrators.rq.worker._run_conversion",
            side_effect=_fake_run_conversion,
        ),
    ):
        with pytest.raises(JobTimeoutException):
            with CustomRQWorker.death_penalty_class(
                1, JobTimeoutException, job_id="timeout-task-2"
            ):
                _run_docling_task(
                    task=task,
                    conversion_manager=MagicMock(),
                    orchestrator_config=config,
                    scratch_dir=tmp_path,
                )

    assert stored == []
    updates = [_TaskUpdate.model_validate_json(raw) for raw in published]
    statuses = [u.task_status for u in updates]
    assert TaskStatus.SUCCESS not in statuses
    assert TaskStatus.FAILURE in statuses


def test_real_alarm_timeout_aborts_except_exception():
    swallowed = False
    t0 = time.monotonic()

    with pytest.raises(JobTimeoutException):
        with CustomRQWorker.death_penalty_class(
            1, JobTimeoutException, job_id="test-real-alarm"
        ):
            try:
                time.sleep(5)
            except Exception:
                swallowed = True

    elapsed = time.monotonic() - t0
    assert not swallowed
    assert elapsed < 3.0
