from docling.datamodel.service.options import ConvertDocumentsOptions

from docling_jobkit.convert.manager import (
    DoclingConverterManager,
    DoclingConverterManagerConfig,
)


def test_custom_layout_is_default_alias():
    manager = DoclingConverterManager(
        DoclingConverterManagerConfig(
            default_layout_preset="configured",
            custom_layout_presets={"configured": {"kind": "docling_layout_default"}},
        )
    )
    assert manager._parse_layout_options(
        ConvertDocumentsOptions()
    ) == manager._parse_layout_options(
        ConvertDocumentsOptions(layout_preset="configured")
    )
    assert manager._parse_layout_options(
        ConvertDocumentsOptions(layout_preset="default")
    ) == manager._parse_layout_options(
        ConvertDocumentsOptions(layout_preset="configured")
    )


def test_default_ocr_preset_does_not_override_explicit_auto():
    for preset_id in ("remote", "kserve_v2_ocr"):
        manager = DoclingConverterManager(
            DoclingConverterManagerConfig(
                default_ocr_preset=preset_id,
                custom_ocr_presets={
                    preset_id: {
                        "kind": "kserve_v2_ocr",
                        "url": "http://localhost:8000",
                        "model_name": "ocr",
                    }
                },
            )
        )
        expected = manager._parse_ocr_options(
            ConvertDocumentsOptions(ocr_preset=preset_id)
        )
        assert expected.kind == "kserve_v2_ocr"
        assert manager._parse_ocr_options(ConvertDocumentsOptions()) == expected
        assert (
            manager._parse_ocr_options(ConvertDocumentsOptions(ocr_preset="default"))
            == expected
        )
        assert (
            manager._parse_ocr_options(ConvertDocumentsOptions(ocr_preset="auto")).kind
            == "auto"
        )


def test_picture_threshold_preserves_preset_and_explicit_override():
    manager = DoclingConverterManager(
        DoclingConverterManagerConfig(
            custom_picture_description_presets={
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
                    "picture_area_threshold": 0.01,
                }
            },
        )
    )
    for pipeline in ["standard", "vlm"]:
        common = dict(pipeline=pipeline, picture_description_preset="remote")
        option = manager.get_pdf_pipeline_opts(ConvertDocumentsOptions(**common))
        assert (
            option.pipeline_options.picture_description_options.picture_area_threshold
            == 0.01
        )
        option = manager.get_pdf_pipeline_opts(
            ConvertDocumentsOptions(**common, picture_description_area_threshold=0.2)
        )
        assert (
            option.pipeline_options.picture_description_options.picture_area_threshold
            == 0.2
        )


def test_picture_threshold_override_does_not_mutate_preset():
    manager = DoclingConverterManager(DoclingConverterManagerConfig())
    preset = manager._parse_picture_description_options(
        ConvertDocumentsOptions(do_picture_description=True)
    )
    preset.picture_area_threshold = 0.01

    manager = DoclingConverterManager(
        DoclingConverterManagerConfig(
            custom_picture_description_presets={"configured": preset},
        )
    )

    for pipeline in ["standard", "vlm"]:
        options = manager.get_pdf_pipeline_opts(
            ConvertDocumentsOptions(
                pipeline=pipeline,
                picture_description_preset="configured",
                picture_description_area_threshold=0.2,
            )
        ).pipeline_options

        assert options.picture_description_options.picture_area_threshold == 0.2
        assert preset.picture_area_threshold == 0.01
