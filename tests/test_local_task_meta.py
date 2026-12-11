"""The local orchestrator must report per-document counters in processing_meta.

Regression test for https://github.com/docling-project/docling-jobkit/issues/294.
Conversion is stubbed out, so no models are needed.
"""

import asyncio
import base64
from types import SimpleNamespace

import pytest

from docling.datamodel.service.requests import FileSourceRequest as FileSource
from docling.datamodel.service.responses import ZipArchiveResult
from docling.datamodel.service.targets import ZipTarget

from docling_jobkit.convert.manager import DoclingConverterManagerConfig
from docling_jobkit.datamodel.result import DoclingTaskResult
from docling_jobkit.datamodel.task_meta import TaskStatus
from docling_jobkit.orchestrators.local import worker as local_worker
from docling_jobkit.orchestrators.local.orchestrator import (
    LocalOrchestrator,
    LocalOrchestratorConfig,
)


@pytest.mark.asyncio
async def test_zip_target_reports_partial_success(monkeypatch, tmp_path):
    # Only the attributes the worker touches; the real manager loads model plugins.
    cm = SimpleNamespace(
        config=DoclingConverterManagerConfig(),
        convert_documents=lambda **kwargs: iter(()),
        parse_chunking_options=lambda options: None,
    )
    monkeypatch.setattr(local_worker, "expand_task_sources", lambda *a, **k: ([], {}))

    fake_result = DoclingTaskResult(
        result=ZipArchiveResult(content=b"zip"),
        processing_time=0.1,
        num_converted=3,
        num_succeeded=1,
        num_partially_succeeded=1,
        num_failed=1,
    )
    monkeypatch.setattr(
        local_worker, "process_exportable_results", lambda **kwargs: fake_result
    )

    orchestrator = LocalOrchestrator(
        config=LocalOrchestratorConfig(
            num_workers=1, shared_models=True, scratch_dir=tmp_path
        ),
        converter_manager=cm,  # type: ignore[arg-type]
    )
    queue_task = asyncio.create_task(orchestrator.process_queue())
    try:
        source = FileSource(
            base64_string=base64.b64encode(b"%PDF-1.4").decode(), filename="a.pdf"
        )
        task = await orchestrator.enqueue(sources=[source], target=ZipTarget())

        for _ in range(100):
            task = await orchestrator.task_status(task.task_id)
            if task.is_completed():
                break
            await asyncio.sleep(0.05)

        assert task.task_status == TaskStatus.SUCCESS
        meta = task.processing_meta
        assert meta is not None
        assert meta.num_docs == 3
        assert meta.num_processed == 3
        assert meta.num_succeeded == 1
        assert meta.num_partially_succeeded == 1
        assert meta.num_failed == 1
    finally:
        queue_task.cancel()
        try:
            await queue_task
        except asyncio.CancelledError:
            pass
