"""Extraction tasks on the local and RQ engines.

The orchestrators, the workers, the extraction manager and the result writer
are real. Only the model call is replaced, at the ``DocumentExtractor``
boundary of docling, so no model is downloaded or run.
"""

import asyncio
import base64
import time
import uuid
from pathlib import Path, PurePath
from types import SimpleNamespace

import pytest

from docling.datamodel.base_models import ConversionStatus
from docling.datamodel.extraction import DocumentScope, ExtractionItem, ExtractionSpec
from docling.datamodel.service.options import ExtractDocumentsOptions
from docling.datamodel.service.requests import FileSourceRequest
from docling.datamodel.service.responses import ExtractionTaskResult
from docling.datamodel.service.targets import InBodyTarget
from docling.datamodel.service.tasks import TaskType

from docling_jobkit.connectors.local_path.models import LocalPathSource
from docling_jobkit.convert import extraction_manager
from docling_jobkit.convert.manager import (
    DoclingConverterManager,
    DoclingConverterManagerConfig,
)
from docling_jobkit.datamodel.task_meta import TaskStatus
from docling_jobkit.orchestrators.base_orchestrator import BaseOrchestrator
from docling_jobkit.orchestrators.local.orchestrator import (
    LocalOrchestrator,
    LocalOrchestratorConfig,
)

_SPEC = ExtractionSpec(
    json_schema={"type": "object", "properties": {"total": {"type": "number"}}}
)


class _FakeExtractor:
    """Stands in for docling's DocumentExtractor: one result per source."""

    calls: list[dict] = []
    names: list[str] = []

    def __init__(self, **kwargs):
        del kwargs

    def extract_all(self, sources, **kwargs):
        _FakeExtractor.calls.append(kwargs)
        for source in sources:
            _FakeExtractor.names.append(source.name)
            if source.name.startswith("slow"):
                time.sleep(5)
            if source.name.startswith("broken"):
                raise RuntimeError("the model returned no answer")
            yield SimpleNamespace(
                input=SimpleNamespace(file=PurePath(source.name), format=None),
                status=ConversionStatus.SUCCESS,
                errors=[],
                items=[
                    ExtractionItem(
                        scope=DocumentScope(),
                        extracted_data={"total": source.stream.read().decode()},
                    )
                ],
            )


@pytest.fixture
def fake_extractor(monkeypatch):
    _FakeExtractor.calls = []
    _FakeExtractor.names = []
    monkeypatch.setattr(extraction_manager, "DocumentExtractor", _FakeExtractor)
    return _FakeExtractor


def _file(name: str, content: str) -> FileSourceRequest:
    return FileSourceRequest(
        filename=name, base64_string=base64.b64encode(content.encode()).decode()
    )


async def _wait_completed(orchestrator: BaseOrchestrator, task_id: str):
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        task = await orchestrator.task_status(task_id=task_id)
        if task.is_completed():
            return task
        await asyncio.sleep(0.1)
    raise TimeoutError(f"Task {task_id} did not complete.")


def _assert_extraction_result(result) -> None:
    assert result is not None
    assert isinstance(result.result, ExtractionTaskResult)
    documents = result.result.documents
    assert [(d.source_index, d.filename, d.status) for d in documents] == [
        (0, "invoice.pdf", ConversionStatus.SUCCESS),
        (1, "broken.pdf", ConversionStatus.FAILURE),
    ]
    assert documents[0].items[0].extracted_data == {"total": "42"}
    # A failed document is reported on the document; the task continues.
    assert documents[1].items == []
    assert "no answer" in documents[1].errors[0].error_message
    assert (result.num_succeeded, result.num_failed, result.num_converted) == (1, 1, 2)


def _sources_with_oversized_middle_document(tmp_path: Path) -> list:
    """A valid file, a storage document over the size limit, a valid file."""
    storage = tmp_path / "storage"
    storage.mkdir()
    (storage / "oversized.pdf").write_bytes(b"x" * 11)
    return [
        _file("first.pdf", "1"),
        LocalPathSource(path=storage),
        _file("last.pdf", "3"),
    ]


def _assert_middle_document_failed(result) -> None:
    """The fetch failure is reported on its document and the next one runs."""
    assert result is not None
    documents = result.result.documents
    assert [(d.source_index, d.status) for d in documents] == [
        (0, ConversionStatus.SUCCESS),
        (1, ConversionStatus.FAILURE),
        (2, ConversionStatus.SUCCESS),
    ]
    assert documents[1].filename.endswith("oversized.pdf")
    assert documents[2].items[0].extracted_data == {"total": "3"}
    assert (result.num_succeeded, result.num_failed) == (2, 1)


@pytest.mark.asyncio
async def test_local_engine_runs_extraction_task(fake_extractor):
    cm = DoclingConverterManager(
        DoclingConverterManagerConfig(max_num_pages=7, max_file_size=10_000)
    )
    orchestrator = LocalOrchestrator(
        config=LocalOrchestratorConfig(num_workers=1), converter_manager=cm
    )
    queue_task = asyncio.create_task(orchestrator.process_queue())
    try:
        task = await orchestrator.enqueue(
            task_type=TaskType.EXTRACT,
            sources=[_file("invoice.pdf", "42"), _file("broken.pdf", "0")],
            targets=[InBodyTarget()],
            extract_spec=_SPEC,
            extract_options=ExtractDocumentsOptions(page_range=(2, 3)),
        )
        task = await _wait_completed(orchestrator, task.task_id)
        assert task.task_status == TaskStatus.SUCCESS, task.error_message
        _assert_extraction_result(await orchestrator.task_result(task.task_id))
    finally:
        queue_task.cancel()

    # The converter limits and the request options reach the model call.
    assert fake_extractor.calls[0]["max_num_pages"] == 7
    assert fake_extractor.calls[0]["max_file_size"] == 10_000
    assert fake_extractor.calls[0]["page_range"] == (2, 3)
    assert fake_extractor.calls[0]["spec"] == _SPEC


@pytest.mark.asyncio
async def test_local_engine_continues_after_a_storage_fetch_failure(
    fake_extractor, tmp_path: Path
):
    cm = DoclingConverterManager(DoclingConverterManagerConfig(max_file_size=10))
    orchestrator = LocalOrchestrator(
        config=LocalOrchestratorConfig(num_workers=1), converter_manager=cm
    )
    queue_task = asyncio.create_task(orchestrator.process_queue())
    try:
        task = await orchestrator.enqueue(
            task_type=TaskType.EXTRACT,
            sources=_sources_with_oversized_middle_document(tmp_path),
            targets=[InBodyTarget()],
            extract_spec=_SPEC,
            extract_options=ExtractDocumentsOptions(),
        )
        task = await _wait_completed(orchestrator, task.task_id)
        assert task.task_status == TaskStatus.SUCCESS, task.error_message
        _assert_middle_document_failed(await orchestrator.task_result(task.task_id))
    finally:
        queue_task.cancel()

    assert fake_extractor.names == ["first.pdf", "last.pdf"]


@pytest.mark.asyncio
async def test_local_engine_applies_operator_preset_allow_list(fake_extractor):
    cm = DoclingConverterManager(
        DoclingConverterManagerConfig(
            default_extraction_preset="nuextract_2b",
            allowed_extraction_presets=["nuextract_2b"],
        )
    )
    orchestrator = LocalOrchestrator(
        config=LocalOrchestratorConfig(num_workers=1), converter_manager=cm
    )
    queue_task = asyncio.create_task(orchestrator.process_queue())
    try:
        task = await orchestrator.enqueue(
            task_type=TaskType.EXTRACT,
            sources=[_file("invoice.pdf", "42")],
            targets=[InBodyTarget()],
            extract_spec=_SPEC,
            extract_options=ExtractDocumentsOptions(extraction_preset="lift"),
        )
        task = await _wait_completed(orchestrator, task.task_id)
    finally:
        queue_task.cancel()

    assert task.task_status == TaskStatus.FAILURE
    # The task fails before any document reaches the model.
    assert fake_extractor.calls == []


async def _run_rq_extraction(
    tmp_path: Path,
    sources: list,
    *,
    cm_config: DoclingConverterManagerConfig | None = None,
    job_timeout: int | None = None,
):
    """Enqueue one extraction task and run a burst RQ worker for it."""
    from docling_jobkit.orchestrators.rq.orchestrator import (
        RQOrchestrator,
        RQOrchestratorConfig,
    )
    from docling_jobkit.orchestrators.rq.worker import CustomRQWorker

    # A queue of its own, so that a worker that runs in the background for
    # the other RQ tests does not take this job.
    config = RQOrchestratorConfig(
        queue_name=f"extract-test-{uuid.uuid4().hex}",
        scratch_dir=tmp_path,
        **({} if job_timeout is None else {"job_timeout": job_timeout}),
    )
    orchestrator = RQOrchestrator(config=config)
    task = await orchestrator.enqueue(
        task_type=TaskType.EXTRACT,
        sources=sources,
        targets=[InBodyTarget()],
        extract_spec=_SPEC,
        extract_options=ExtractDocumentsOptions(),
    )
    worker = CustomRQWorker(
        [orchestrator._rq_queue],
        connection=orchestrator._redis_conn,
        orchestrator_config=config,
        cm_config=cm_config or DoclingConverterManagerConfig(),
        scratch_dir=tmp_path,
    )
    # RQ installs signal handlers, so the worker runs in the main thread.
    worker.work(burst=True)
    return orchestrator, task.task_id


@pytest.mark.asyncio
async def test_rq_engine_runs_extraction_task(fake_extractor, tmp_path: Path):
    orchestrator, task_id = await _run_rq_extraction(
        tmp_path, [_file("invoice.pdf", "42"), _file("broken.pdf", "0")]
    )

    # The result goes through the Redis result store and comes back intact.
    _assert_extraction_result(await orchestrator.task_result(task_id))
    assert len(fake_extractor.calls) == 2


@pytest.mark.asyncio
async def test_rq_engine_continues_after_a_storage_fetch_failure(
    fake_extractor, tmp_path: Path
):
    orchestrator, task_id = await _run_rq_extraction(
        tmp_path,
        _sources_with_oversized_middle_document(tmp_path),
        cm_config=DoclingConverterManagerConfig(max_file_size=10),
    )

    _assert_middle_document_failed(await orchestrator.task_result(task_id))
    assert fake_extractor.names == ["first.pdf", "last.pdf"]


@pytest.mark.asyncio
async def test_rq_job_timeout_fails_the_extraction_task(fake_extractor, tmp_path: Path):
    orchestrator, task_id = await _run_rq_extraction(
        tmp_path,
        [_file("slow.pdf", "1"), _file("second.pdf", "2")],
        job_timeout=1,
    )

    task = await orchestrator.task_status(task_id=task_id)
    assert task.task_status == TaskStatus.FAILURE
    # The timeout stops the job: the next document is never extracted.
    assert fake_extractor.names == ["slow.pdf"]
