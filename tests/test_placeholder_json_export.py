from pathlib import Path, PurePath

from docling.datamodel.base_models import ConversionStatus
from docling_core.types.doc import DocItemLabel, DoclingDocument, ImageRefMode
from docling_core.types.doc.base import Size
from docling_core.types.doc.common.reference import ImageRef

from docling_jobkit.convert.results import _export_document_as_content
from docling_jobkit.datamodel.exportable_document import ExportableDocument

_TINY_PNG_DATA_URI = (
    "data:image/png;base64,"
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJ"
    "AAAADUlEQVR42mP8/5+hHgAHggJ/PchI7wAAAABJRU5ErkJggg=="
)


def _make_image_ref() -> ImageRef:
    return ImageRef(
        mimetype="image/png",
        dpi=72,
        size=Size(width=1, height=1),
        uri=_TINY_PNG_DATA_URI,
    )


def _document_with_embedded_images() -> ExportableDocument:
    document = DoclingDocument(name="img-test")
    document.add_picture(image=_make_image_ref())
    document.add_text(label=DocItemLabel.TEXT, text="Body text")
    return ExportableDocument(
        file=PurePath("img-test.pdf"),
        status=ConversionStatus.SUCCESS,
        document=document,
    )


def test_placeholder_json_strips_image_data():
    """JSON export with PLACEHOLDER mode must not contain image data."""
    response = _export_document_as_content(
        _document_with_embedded_images(),
        export_json=True,
        export_html=False,
        export_md=False,
        export_txt=False,
        export_doctags=False,
        export_doclang=False,
        image_mode=ImageRefMode.PLACEHOLDER,
        md_page_break_placeholder="",
        md_compact_tables=False,
        artifacts_dir=Path("artifacts"),
    )

    doc = response.json_content
    for picture in doc.pictures:
        assert picture.image is None, "picture should have no image in PLACEHOLDER mode"
    for table in doc.tables:
        assert table.image is None, "table should have no image in PLACEHOLDER mode"
    for page in doc.pages.values():
        assert page.image is None, "page should have no image in PLACEHOLDER mode"


def test_embedded_json_keeps_image_data():
    """JSON export with EMBEDDED mode must retain image data."""
    response = _export_document_as_content(
        _document_with_embedded_images(),
        export_json=True,
        export_html=False,
        export_md=False,
        export_txt=False,
        export_doctags=False,
        export_doclang=False,
        image_mode=ImageRefMode.EMBEDDED,
        md_page_break_placeholder="",
        md_compact_tables=False,
        artifacts_dir=Path("artifacts"),
    )

    doc = response.json_content
    has_image = any(p.image is not None for p in doc.pictures)
    assert has_image, "EMBEDDED mode should retain picture images"


def test_placeholder_does_not_mutate_original():
    """Stripping images for JSON must not affect the original document."""
    exportable = _document_with_embedded_images()
    original_pic_image = exportable.document.pictures[0].image

    _export_document_as_content(
        exportable,
        export_json=True,
        export_html=False,
        export_md=False,
        export_txt=False,
        export_doctags=False,
        export_doclang=False,
        image_mode=ImageRefMode.PLACEHOLDER,
        md_page_break_placeholder="",
        md_compact_tables=False,
        artifacts_dir=Path("artifacts"),
    )

    assert exportable.document.pictures[0].image is original_pic_image, (
        "original document must not be mutated"
    )
