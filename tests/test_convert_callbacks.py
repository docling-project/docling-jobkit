from pathlib import Path
from unittest.mock import MagicMock

from docling.datamodel.base_models import ConversionStatus
from docling.datamodel.service.callbacks import (
    CallbackSpec,
    ProgressDocumentCompleted,
    ProgressUpdateProcessed,
)
from docling.datamodel.service.options import ConvertDocumentsOptions
from docling.datamodel.service.targets import InBodyTarget

from docling_jobkit.convert.results import process_exportable_results
from docling_jobkit.datamodel.exportable_document import ExportableDocument
from docling_jobkit.datamodel.task import Task


def test_convert_callbacks_report_the_file_name_not_the_source_url(tmp_path: Path):
    signed_url = "https://bucket.example/doc.pdf?X-Amz-Signature=secret"
    callback_invoker = MagicMock()
    task = Task(
        task_id="task-1",
        target=InBodyTarget(),
        convert_options=ConvertDocumentsOptions(),
        callbacks=[CallbackSpec(url="http://callback.example")],
    )

    process_exportable_results(
        task=task,
        exportable_documents=[
            ExportableDocument(
                file=Path("doc.pdf"),
                status=ConversionStatus.FAILURE,
                source_index=0,
                source_uri=signed_url,
            )
        ],
        work_dir=tmp_path,
        callback_invoker=callback_invoker,
    )

    sources = []
    for call in callback_invoker.invoke_callbacks_async.call_args_list:
        progress = call.kwargs["progress"]
        if isinstance(progress, ProgressDocumentCompleted):
            sources.append(progress.document.source)
        elif isinstance(progress, ProgressUpdateProcessed):
            sources.extend(doc.source for doc in progress.docs)
    assert sources == ["doc.pdf", "doc.pdf"]
