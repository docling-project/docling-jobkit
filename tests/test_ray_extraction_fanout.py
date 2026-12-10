"""Ray extraction fan-out: chunked, streamed and never extracted twice.

The tests drive the real coordinator and converter deployment classes. Only the
storage listing/fetch, the extraction model and the Redis unit accounting are
replaced by small in-process fakes.
"""

from collections import Counter
from io import BytesIO
from pathlib import Path, PurePath
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

pytest.importorskip("ray")

from docling.datamodel.base_models import ConversionStatus, DocumentStream
from docling.datamodel.extraction import (
    DocumentScope,
    ExtractionItem,
    ExtractionSpec,
)
from docling.datamodel.service.callbacks import CallbackSpec, ProgressKind
from docling.datamodel.service.options import ExtractDocumentsOptions
from docling.datamodel.service.requests import (
    FileSourceRequest,
    S3SourceRequest,
)
from docling.datamodel.service.responses import ExtractionTaskResult
from docling.datamodel.service.targets import InBodyTarget
from docling.datamodel.service.tasks import TaskType

from docling_jobkit.connectors.source_processor import DocumentChunk, SourceDocumentRef
from docling_jobkit.convert.manager import DoclingConverterManagerConfig
from docling_jobkit.datamodel.task import Task
from docling_jobkit.orchestrators.ray import serve_deployment
from docling_jobkit.orchestrators.ray.config import RayOrchestratorConfig
from docling_jobkit.orchestrators.ray.models import (
    ExtractChunkRequest,
    ExtractPassthroughRequest,
)

S3_KEYS = [f"in/{i}.pdf" for i in range(5)]


class _Units:
    """In-process converter-unit accounting with no ceiling pressure."""

    async def get_tenant_limits(self, tenant_id):
        return SimpleNamespace(max_concurrent_tasks=100)

    async def acquire_converter_unit(self, tenant_id, task_id, ceiling):
        return 1

    async def release_converter_units(self, tenant_id, task_id, count):
        return count


class _Storage:
    """Fake S3 listing and fetch that counts the bytes held at one time."""

    def __init__(self, fail_once: set[str] = frozenset()):
        self.held = 0
        self.peak_held = 0
        self.fetches: Counter[str] = Counter()
        self._fail_once = set(fail_once)

    def processor(self, source, *, allow_external_plugins):
        storage = self

        class Processor:
            def __enter__(self):
                return self

            def __exit__(self, *exc):
                return False

            def iterate_document_chunks(self, chunk_size):
                refs = [
                    SourceDocumentRef(
                        id=key,
                        source_index=position,
                        source_uri=f"s3://bucket/{key}",
                        filename=PurePath(key).name,
                    )
                    for position, key in enumerate(S3_KEYS)
                ]
                for index in range(0, len(refs), chunk_size):
                    yield DocumentChunk(
                        source=source,
                        refs=refs[index : index + chunk_size],
                        chunk_index=index // chunk_size,
                    )

            def headers_for_ref(self, ref):
                return None

            def fetch_converter_source_by_ref(self, ref, *, max_file_size):
                storage.fetches[ref.id] += 1
                if ref.id in storage._fail_once:
                    storage._fail_once.discard(ref.id)
                    raise ConnectionError("storage connection reset")
                storage.held += 1
                storage.peak_held = max(storage.peak_held, storage.held)
                return DocumentStream(name=ref.filename, stream=BytesIO(b"pdf"))

        return Processor()


class _Extractor:
    """Fake extraction model: one prediction per document, counted per name."""

    def __init__(self, storage: _Storage):
        self.storage = storage
        self.calls: Counter[str] = Counter()

    def resolve_extraction_model(self, options):
        return SimpleNamespace(model_spec=SimpleNamespace(name="model"))

    def extract_documents(self, *, sources, extraction_spec, options, headers):
        results = []
        for source in sources:
            self.calls[source.name] += 1
            if source.name.endswith(".pdf") and source.name[0].isdigit():
                self.storage.held -= 1
            results.append(
                SimpleNamespace(
                    input=SimpleNamespace(file=PurePath(source.name), format=None),
                    status=ConversionStatus.SUCCESS,
                    errors=[],
                    items=[
                        ExtractionItem(
                            scope=DocumentScope(), extracted_data={"n": source.name}
                        )
                    ],
                )
            )
        return results


def _deployments(monkeypatch, tmp_path, storage, **config_overrides):
    monkeypatch.setattr(
        serve_deployment.serve,
        "get_replica_context",
        lambda: SimpleNamespace(replica_id="replica-1"),
    )
    monkeypatch.setattr(serve_deployment, "DoclingConverterManager", MagicMock)
    monkeypatch.setattr(serve_deployment, "get_source_processor", storage.processor)
    progress = []

    class Invoker:
        def invoke_callbacks_async(self, **kwargs):
            progress.append(kwargs["progress"])

    monkeypatch.setattr(serve_deployment, "CallbackInvoker", Invoker)
    config = RayOrchestratorConfig(
        redis_url="redis://localhost:6379/",
        scratch_dir=tmp_path,
        s3_dispatch_batch_size=2,
        retry_delay=0,
        **config_overrides,
    )
    converter = serve_deployment.DoclingProcessorConverterDeployment.func_or_class(
        converter_manager_config=DoclingConverterManagerConfig(), config=config
    )
    extractor = _Extractor(storage)
    converter.ecm = extractor
    requests = []

    async def remote(request, tenant_id):
        requests.append(request)
        return await converter.process_converter_request(request, tenant_id)

    coordinator = serve_deployment.DoclingProcessorCoordinatorDeployment.func_or_class(
        converter_manager_config=DoclingConverterManagerConfig(),
        config=config,
        redis_url=config.redis_url,
        converter_handle=SimpleNamespace(
            process_converter_request=SimpleNamespace(remote=remote)
        ),
    )
    coordinator.redis_manager = _Units()
    return coordinator, extractor, requests, progress


def _task() -> Task:
    return Task(
        task_id="t1",
        task_type=TaskType.EXTRACT,
        sources=[
            S3SourceRequest(
                endpoint="s3.example.com",
                access_key="key",
                secret_key="secret",
                bucket="bucket",
                key_prefix="in/",
            ),
            FileSourceRequest(filename="inline.md", base64_string="dGV4dA=="),
        ],
        target=InBodyTarget(),
        callbacks=[CallbackSpec(url="https://example.com/callback")],
        extract_spec=ExtractionSpec(json_schema={"type": "object"}),
        extract_options=ExtractDocumentsOptions(),
    )


@pytest.mark.asyncio
async def test_prefix_is_extracted_chunk_by_chunk_one_document_at_a_time(
    monkeypatch, tmp_path: Path
):
    storage = _Storage()
    coordinator, extractor, requests, progress = _deployments(
        monkeypatch, tmp_path, storage
    )

    result = await coordinator._process_extract_task(_task(), tmp_path)

    chunk_requests = [r for r in requests if isinstance(r, ExtractChunkRequest)]
    assert [len(r.chunk.refs) for r in chunk_requests] == [2, 2, 1]
    assert [type(r) for r in requests].count(ExtractPassthroughRequest) == 1
    # Each document is fetched, extracted and dropped before the next fetch.
    assert storage.peak_held == 1
    assert set(extractor.calls.values()) == {1}
    # Counts and order are aggregated across the chunks and the inline call.
    assert result.num_converted == result.num_succeeded == 6
    assert isinstance(result.result, ExtractionTaskResult)
    assert [(d.source_index, d.source_uri) for d in result.result.documents] == [
        (0, "s3://bucket/in/0.pdf"),
        (0, "s3://bucket/in/1.pdf"),
        (0, "s3://bucket/in/2.pdf"),
        (0, "s3://bucket/in/3.pdf"),
        (0, "s3://bucket/in/4.pdf"),
        (1, "inline.md"),
    ]
    kinds = [p.kind for p in progress]
    assert kinds[0] == ProgressKind.SET_NUM_DOCS and progress[0].num_docs == 6
    assert kinds.count(ProgressKind.DOCUMENT_COMPLETED) == 6
    assert kinds[-1] == ProgressKind.UPDATE_PROCESSED
    assert kinds.count(ProgressKind.UPDATE_PROCESSED) == 1
    assert progress[-1].num_processed == 6


@pytest.mark.asyncio
async def test_retry_covers_only_the_document_without_an_outcome(
    monkeypatch, tmp_path: Path
):
    # The fetch of the 4th document fails once, after documents 0-2 finished.
    storage = _Storage(fail_once={"in/3.pdf"})
    coordinator, extractor, _, _ = _deployments(
        monkeypatch, tmp_path, storage, max_task_retries=2
    )

    result = await coordinator._process_extract_task(_task(), tmp_path)

    assert result.num_succeeded == 6
    assert storage.fetches["in/3.pdf"] == 2
    assert {key: n for key, n in storage.fetches.items() if key != "in/3.pdf"} == {
        key: 1 for key in S3_KEYS if key != "in/3.pdf"
    }
    # No document reaches the model twice.
    assert set(extractor.calls.values()) == {1}


@pytest.mark.asyncio
async def test_failed_chunk_is_reported_not_sent_again(monkeypatch, tmp_path: Path):
    storage = _Storage()
    coordinator, _, requests, _ = _deployments(monkeypatch, tmp_path, storage)
    remote = coordinator.converter_handle.process_converter_request.remote

    async def failing_second_chunk(request, tenant_id):
        if isinstance(request, ExtractChunkRequest) and request.chunk.chunk_index == 1:
            requests.append(request)
            raise RuntimeError("replica lost")
        return await remote(request, tenant_id)

    coordinator.converter_handle.process_converter_request.remote = failing_second_chunk

    result = await coordinator._process_extract_task(_task(), tmp_path)

    chunk_indices = [
        r.chunk.chunk_index for r in requests if isinstance(r, ExtractChunkRequest)
    ]
    assert sorted(chunk_indices) == [0, 1, 2]
    assert (result.num_succeeded, result.num_failed) == (4, 2)
    failed = [d.source_uri for d in result.result.documents if d.errors]
    assert failed == ["s3://bucket/in/2.pdf", "s3://bucket/in/3.pdf"]


@pytest.mark.asyncio
async def test_chunk_timeout_scales_with_the_refs_in_the_chunk(
    monkeypatch, tmp_path: Path
):
    storage = _Storage()
    coordinator, _, _, _ = _deployments(
        monkeypatch, tmp_path, storage, converter_request_timeout=10.0
    )
    timeouts = []
    original = serve_deployment._await_converter_response

    async def recording(response, timeout_s):
        timeouts.append(timeout_s)
        return await original(response, timeout_s)

    monkeypatch.setattr(serve_deployment, "_await_converter_response", recording)

    await coordinator._process_extract_task(_task(), tmp_path)

    # One inline source, then chunks of 2, 2 and 1 refs.
    assert timeouts == [10.0, 20.0, 20.0, 10.0]
