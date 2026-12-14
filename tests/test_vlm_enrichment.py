from docling.datamodel.picture_classification_options import (
    DocumentPictureClassifierOptions,
)
from docling.datamodel.service.options import ConvertDocumentsOptions

from docling_jobkit.convert.manager import (
    DoclingConverterManager,
    DoclingConverterManagerConfig,
)


def test_vlm_external_plugins_forwarding():
    manager = DoclingConverterManager(
        DoclingConverterManagerConfig(allow_external_plugins=True)
    )
    options = manager.get_pdf_pipeline_opts(
        ConvertDocumentsOptions(pipeline="vlm")
    ).pipeline_options
    assert options.allow_external_plugins is True


def test_vlm_chart_extraction_forwarding():
    manager = DoclingConverterManager(
        DoclingConverterManagerConfig(
            custom_chart_extraction_presets={
                "remote": {
                    "engine_options": {
                        "engine_type": "api",
                        "url": "http://localhost:8000",
                    },
                    "model_spec": {
                        "name": "test",
                        "default_repo_id": "test/model",
                        "prompt": "describe",
                        "response_format": "markdown",
                    },
                }
            },
        )
    )
    options = manager.get_pdf_pipeline_opts(
        ConvertDocumentsOptions(
            pipeline="vlm",
            do_chart_extraction=True,
            chart_extraction_preset="remote",
        )
    ).pipeline_options
    assert options.do_chart_extraction is True
    assert options.chart_extraction_options.engine_options.url.host == "localhost"


def test_vlm_picture_classification_forwarding():
    classifier = DocumentPictureClassifierOptions.from_preset(
        "document_figure_classifier_v2"
    )
    classifier.model_spec.repo_id = "test/classifier"

    manager = DoclingConverterManager(
        DoclingConverterManagerConfig(
            custom_picture_classification_presets={"configured": classifier},
        )
    )
    options = manager.get_pdf_pipeline_opts(
        ConvertDocumentsOptions(
            pipeline="vlm",
            do_picture_classification=True,
            picture_classification_preset="configured",
        )
    ).pipeline_options
    assert options.do_picture_classification is True
    assert options.picture_classification_options == classifier
