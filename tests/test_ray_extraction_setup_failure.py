"""Ray extraction: a pipeline setup failure fails the task once.

Uses the real ``DocumentExtractionManager`` with ``artifacts_path`` pointing to a
missing directory, which makes docling fail while it builds the extraction
pipeline. Only the Serve replica context and the converter manager are faked.
"""

import base64
from pathlib import Path

import pytest

pytest.importorskip("ray")

from docling.datamodel.base_models import ConversionStatus
from docling.datamodel.extraction import ExtractionSpec
from docling.datamodel.service.options import ExtractDocumentsOptions
from docling.datamodel.service.requests import FileSourceRequest
from docling.datamodel.service.targets import InBodyTarget
from docling.datamodel.service.tasks import TaskType

from docling_jobkit.convert.manager import DoclingConverterManagerConfig
from docling_jobkit.datamodel.task import Task
from docling_jobkit.orchestrators.ray import serve_deployment
from docling_jobkit.orchestrators.ray.config import RayOrchestratorConfig
from docling_jobkit.orchestrators.ray.models import (
    ConverterFailureResult,
    ExtractPassthroughRequest,
)
from docling_jobkit.public_errors import PipelineInitializationError

MD = base64.b64encode(b"# Title\n\nHello world.\n").decode()


def _converter(monkeypatch, tmp_path, artifacts_path, **overrides):
    from types import SimpleNamespace
    from unittest.mock import MagicMock

    monkeypatch.setattr(
        serve_deployment.serve,
        "get_replica_context",
        lambda: SimpleNamespace(replica_id="replica-1"),
    )
    monkeypatch.setattr(serve_deployment, "DoclingConverterManager", MagicMock)
    config = RayOrchestratorConfig(
        redis_url="redis://localhost:6379/",
        scratch_dir=tmp_path,
        retry_delay=0,
        **overrides,
    )
    return serve_deployment.DoclingProcessorConverterDeployment.func_or_class(
        converter_manager_config=DoclingConverterManagerConfig(
            artifacts_path=artifacts_path
        ),
        config=config,
    )


def _task() -> Task:
    return Task(
        task_id="setup-failure",
        task_type=TaskType.EXTRACT,
        sources=[
            FileSourceRequest(filename="a.md", base64_string=MD),
            FileSourceRequest(filename="b.md", base64_string=MD),
        ],
        target=InBodyTarget(),
        extract_spec=ExtractionSpec(json_schema={"type": "object"}),
        extract_options=ExtractDocumentsOptions(),
    )


@pytest.mark.parametrize("max_task_retries", [3, 0])
@pytest.mark.asyncio
async def test_setup_failure_fails_the_task_without_retries(
    monkeypatch, tmp_path: Path, max_task_retries: int
):
    converter = _converter(
        monkeypatch,
        tmp_path,
        tmp_path / "missing-artifacts",
        max_task_retries=max_task_retries,
    )
    attempts = []
    original = converter._extract_one

    def counting(*args, **kwargs):
        attempts.append(1)
        return original(*args, **kwargs)

    monkeypatch.setattr(converter, "_extract_one", counting)

    result = await converter._process_extraction_request(
        ExtractPassthroughRequest(task=_task())
    )

    assert isinstance(result, ConverterFailureResult)
    # One attempt for the first document; the second document is not tried.
    assert len(attempts) == 1


@pytest.mark.asyncio
async def test_bad_document_does_not_stop_the_next_one(monkeypatch, tmp_path: Path):
    converter = _converter(monkeypatch, tmp_path, None, max_task_retries=0)
    task = _task()
    task = task.model_copy(
        update={
            "sources": [
                FileSourceRequest(
                    filename="bad.pdf",
                    base64_string=base64.b64encode(b"%PDF-1.4 garbage").decode(),
                ),
                FileSourceRequest(filename="good.md", base64_string=MD),
            ]
        }
    )

    result = await converter._process_extraction_request(
        ExtractPassthroughRequest(task=task)
    )

    assert not isinstance(result, ConverterFailureResult)
    statuses = [d.status for d in result.task_result.result.documents]
    assert statuses == [ConversionStatus.FAILURE, ConversionStatus.SUCCESS]


def test_replayable_source_survives_a_closed_stream():
    from io import BytesIO

    from docling.datamodel.base_models import DocumentStream

    original = DocumentStream(name="a.md", stream=BytesIO(b"hello"))
    replay = serve_deployment._ReplayableSource(original)
    first = replay()
    assert first.stream.read() == b"hello"
    first.stream.close()
    second = replay()
    assert second.stream.read() == b"hello"
    assert not original.stream.closed


def test_extraction_manager_tags_pipeline_setup_failure(tmp_path: Path):
    from io import BytesIO

    from docling.datamodel.base_models import DocumentStream

    from docling_jobkit.convert.extraction_manager import (
        DocumentExtractionManager,
        DocumentExtractionManagerConfig,
    )

    manager = DocumentExtractionManager(
        DocumentExtractionManagerConfig(artifacts_path=tmp_path / "missing")
    )
    with pytest.raises(PipelineInitializationError, match="artifacts_path"):
        manager.extract_document(
            DocumentStream(name="a.md", stream=BytesIO(b"# Title\n")),
            ExtractionSpec(json_schema={"type": "object"}),
            ExtractDocumentsOptions(),
        )
