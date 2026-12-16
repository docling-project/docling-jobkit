"""``md_formatting_fallback_mode`` must reach the markdown serializer on every export path."""

from pathlib import Path, PurePath

import pytest

from docling.datamodel.base_models import ConversionStatus
from docling_core.types.doc import DocItemLabel, FormattingFallbackMode, ImageRefMode
from docling_core.types.doc.document import DoclingDocument, Formatting, Script

from docling_jobkit.convert.export import _materialize_document_exports
from docling_jobkit.convert.results import _export_document_as_content
from docling_jobkit.datamodel.exportable_document import ExportableDocument


def _document_with_scripts() -> ExportableDocument:
    doc = DoclingDocument(name="scripts")
    group = doc.add_inline_group()
    doc.add_text(label=DocItemLabel.TEXT, text="1 m", parent=group)
    doc.add_text(
        label=DocItemLabel.TEXT,
        text="3",
        parent=group,
        formatting=Formatting(script=Script.SUPER),
    )
    doc.add_text(label=DocItemLabel.TEXT, text="of CO", parent=group)
    doc.add_text(
        label=DocItemLabel.TEXT,
        text="2",
        parent=group,
        formatting=Formatting(script=Script.SUB),
    )
    return ExportableDocument(
        file=PurePath("scripts.pdf"),
        status=ConversionStatus.SUCCESS,
        document=doc,
    )


def _export_content(mode: FormattingFallbackMode) -> str:
    response = _export_document_as_content(
        _document_with_scripts(),
        export_json=False,
        export_html=False,
        export_md=True,
        export_txt=False,
        export_doctags=False,
        export_doclang=False,
        image_mode=ImageRefMode.PLACEHOLDER,
        md_page_break_placeholder="",
        md_compact_tables=False,
        md_formatting_fallback_mode=mode,
        artifacts_dir=Path("artifacts"),
    )
    assert response.md_content is not None
    return response.md_content


def test_md_content_drops_scripts_by_default():
    md = _export_content(FormattingFallbackMode.NONE)

    assert "<sup>" not in md
    assert "<sub>" not in md


def test_md_content_keeps_scripts_as_html_tags():
    md = _export_content(FormattingFallbackMode.HTML)

    assert "1 m<sup>3</sup>" in md
    assert "CO<sub>2</sub>" in md


@pytest.mark.parametrize(
    ("mode", "expected"),
    [(FormattingFallbackMode.NONE, False), (FormattingFallbackMode.HTML, True)],
)
def test_markdown_file_honors_formatting_fallback(tmp_path: Path, mode, expected):
    artifacts = _materialize_document_exports(
        _document_with_scripts(),
        tmp_path,
        export_json=False,
        export_html=False,
        export_md=True,
        export_txt=False,
        export_doctags=False,
        export_doclang=False,
        export_dclx=False,
        image_export_mode=ImageRefMode.PLACEHOLDER,
        md_page_break_placeholder="",
        md_compact_tables=False,
        md_formatting_fallback_mode=mode,
        bundle_resources=False,
    )
    assert len(artifacts) == 1

    md = (tmp_path / "scripts.md").read_text(encoding="utf-8")
    assert ("1 m<sup>3</sup>" in md) is expected
