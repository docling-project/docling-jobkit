import io
import zipfile
from pathlib import Path
from unittest.mock import Mock

import pytest

from docling.datamodel.base_models import ConversionStatus, OutputFormat
from docling.datamodel.service.chunking import HybridChunkerOptions
from docling.datamodel.service.options import ConvertDocumentsOptions
from docling.datamodel.service.responses import ZipArchiveResult
from docling.datamodel.service.targets import ZipTarget
from docling.datamodel.service.tasks import TaskType
from docling_core.types.doc.document import DoclingDocument

from docling_jobkit.convert.chunking import (
    DocumentChunkerManager,
    process_chunkable_results,
)
from docling_jobkit.convert.results import (
    process_exportable_results,
    single_document_zip_filename,
)
from docling_jobkit.datamodel.exportable_document import ExportableDocument
from docling_jobkit.datamodel.task import Task


def _converted(name: str) -> ExportableDocument:
    return ExportableDocument(
        file=Path(name),
        status=ConversionStatus.SUCCESS,
        document=DoclingDocument(name=Path(name).stem),
    )


def _failed(name: str) -> ExportableDocument:
    return ExportableDocument(file=Path(name), status=ConversionStatus.FAILURE)


def _convert_zip(tmp_path: Path, docs: list[ExportableDocument]) -> ZipArchiveResult:
    task = Task(
        task_id="task-1",
        target=ZipTarget(),
        convert_options=ConvertDocumentsOptions(to_formats=[OutputFormat.MARKDOWN]),
    )
    task_result = process_exportable_results(
        task=task, exportable_documents=docs, work_dir=tmp_path
    )
    assert isinstance(task_result.result, ZipArchiveResult)
    return task_result.result


def _chunk_zip(tmp_path: Path, docs: list[ExportableDocument]) -> ZipArchiveResult:
    task = Task(
        task_id="task-1",
        task_type=TaskType.CHUNK,
        chunking_options=HybridChunkerOptions(),
        target=ZipTarget(),
        convert_options=ConvertDocumentsOptions(),
    )
    chunker_manager = Mock(spec=DocumentChunkerManager)
    chunker_manager.chunk_document.return_value = []
    task_result = process_chunkable_results(
        task=task,
        exportable_documents=docs,
        work_dir=tmp_path,
        chunker_manager=chunker_manager,
    )
    assert isinstance(task_result.result, ZipArchiveResult)
    return task_result.result


def test_convert_zip_named_after_single_document(tmp_path: Path):
    result = _convert_zip(tmp_path, [_converted("report.pdf")])
    assert result.filename == "report.zip"


def test_convert_zip_unnamed_for_multiple_documents(tmp_path: Path):
    result = _convert_zip(tmp_path, [_converted("a.pdf"), _converted("b.pdf")])
    assert result.filename is None


def test_convert_zip_unnamed_when_one_of_two_documents_fails(tmp_path: Path):
    result = _convert_zip(tmp_path, [_converted("a.pdf"), _failed("b.pdf")])
    assert result.filename is None


def _converted_with_text(name: str, text: str) -> ExportableDocument:
    document = _converted(name)
    document.document.add_text(label="text", text=text)
    return document


def _zip_texts(result: ZipArchiveResult) -> dict[str, str]:
    with zipfile.ZipFile(io.BytesIO(result.content)) as archive:
        return {n: archive.read(n).decode().strip() for n in archive.namelist()}


@pytest.mark.parametrize(
    ("sources", "expected"),
    [
        (["report.md", "report.html"], ["report.md", "report_2.md"]),
        (["report.pdf", "report.pdf"], ["report.md", "report_2.md"]),
        (["Report.pdf", "report.pdf"], ["Report.md", "report_2.md"]),
        (
            ["report.pdf", "report.html", "report_2.pdf"],
            ["report.md", "report_2.md", "report_2_2.md"],
        ),
    ],
)
def test_convert_zip_keeps_documents_with_the_same_stem(
    tmp_path: Path, sources: list[str], expected: list[str]
):
    docs = [_converted_with_text(s, f"source {i}") for i, s in enumerate(sources)]
    result = _convert_zip(tmp_path, docs)
    assert _zip_texts(result) == {n: f"source {i}" for i, n in enumerate(expected)}


def test_convert_zip_chunks_keep_documents_with_the_same_stem(tmp_path: Path):
    task = Task(
        task_id="task-1",
        target=ZipTarget(),
        convert_options=ConvertDocumentsOptions(
            to_formats=[OutputFormat.MARKDOWN, OutputFormat.CHUNKS]
        ),
    )
    chunker_manager = Mock(spec=DocumentChunkerManager)
    chunker_manager.chunk_document.return_value = []
    task_result = process_exportable_results(
        task=task,
        exportable_documents=[_converted("report.md"), _converted("report.html")],
        work_dir=tmp_path,
        chunker_manager=chunker_manager,
        chunking_options=HybridChunkerOptions(),
    )
    assert isinstance(task_result.result, ZipArchiveResult)
    assert set(_zip_texts(task_result.result)) == {
        "report.md",
        "report.chunks.jsonl",
        "report_2.md",
        "report_2.chunks.jsonl",
    }


def test_chunk_zip_named_after_single_document(tmp_path: Path):
    result = _chunk_zip(tmp_path, [_converted("report.pdf")])
    assert result.filename == "report.zip"


def test_chunk_zip_unnamed_for_multiple_documents(tmp_path: Path):
    result = _chunk_zip(tmp_path, [_converted("a.pdf"), _converted("b.pdf")])
    assert result.filename is None


def test_chunk_zip_unnamed_when_one_of_two_documents_fails(tmp_path: Path):
    result = _chunk_zip(tmp_path, [_converted("a.pdf"), _failed("b.pdf")])
    assert result.filename is None


def test_chunk_zip_named_after_single_failed_document(tmp_path: Path):
    result = _chunk_zip(tmp_path, [_failed("report.pdf")])
    assert result.filename == "report.zip"


@pytest.mark.parametrize(
    ("source", "expected"),
    [
        ("report.pdf", "report.zip"),
        ("report.tar.gz", "report.tar.zip"),
        ("README", "README.zip"),
        ("dir/sub/report.pdf", "report.zip"),
        ("C:\\Users\\me\\report.pdf", "report.zip"),
        (Path("dir/report.pdf"), "report.zip"),
        ("rapport-été.pdf", "rapport-été.zip"),
        ('a"b.pdf', "a_b.zip"),
        ("rep\r\nort.pdf", "rep__ort.zip"),
        ("a:b*c?d<e>f|g.pdf", "a_b_c_d_e_f_g.zip"),
        ("report.", "report.zip"),
        (".pdf", "pdf.zip"),
        ("..pdf", "pdf.zip"),
        (".hidden.pdf", "hidden.zip"),
        ("a..pdf", "a.zip"),
        ("...", None),
        ("", None),
        (".", None),
        ("dir/", None),
    ],
)
def test_single_document_zip_filename(source: str | Path, expected: str | None):
    assert single_document_zip_filename([source]) == expected


def test_single_document_zip_filename_requires_exactly_one_source():
    assert single_document_zip_filename([]) is None
    assert single_document_zip_filename(["a.pdf", "b.pdf"]) is None
