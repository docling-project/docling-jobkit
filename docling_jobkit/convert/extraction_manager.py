"""Thin wrapper around docling's ``DocumentExtractor`` facade.

Unlike ``DoclingConverterManager`` this does not rebuild any pipeline-options
machinery — docling owns the extraction model registry and the per-format
backend defaults. The manager's only real job is the **operator-gating
boundary**: which extraction model a request is allowed to run against
(mirrors ``allow_custom_vlm_config`` / ``allow_custom_ocr_config`` in
``manager.py`` and docling's ``{stage}_preset`` + ``{stage}_custom_config``
convention).
"""

import logging
import sys
import threading
from collections.abc import Iterable, Iterator
from functools import lru_cache
from pathlib import Path
from typing import TYPE_CHECKING, Any, Optional, Union

from pydantic import BaseModel, Field

from docling.datamodel.base_models import DocumentStream, InputFormat
from docling.datamodel.extraction import DocumentExtractionResult, ExtractionSpec
from docling.datamodel.extraction_options import (
    ChannelSelection,
    ExtractionVlmOptions,
)
from docling.datamodel.pipeline_options import VlmExtractionPipelineOptions
from docling.datamodel.service.options import ExtractDocumentsOptions
from docling.document_extractor import (
    DEFAULT_EXTRACTION_FORMATS,
    DocumentExtractor,
    ExtractionFormatOption,
)
from docling.models.inference_engines.vlm.base import VlmEngineType
from docling.pipeline.extraction_vlm_pipeline import ExtractionVlmPipeline

from docling_jobkit.public_errors import PipelineInitializationError


def _raised_from_pipeline_setup(exc: BaseException) -> bool:
    """Return true when ``exc`` escaped while docling built an extraction pipeline.

    ``DocumentExtractor`` builds the pipeline of a format lazily, on the first
    document of that format, in ``_get_pipeline``. That step depends only on the
    request options and ``artifacts_path``, so its failure applies to the whole
    request. Errors raised later, while one document is extracted, do not pass
    through ``_get_pipeline``.
    """
    tb = exc.__traceback__
    while tb is not None:
        code = tb.tb_frame.f_code
        if code.co_name == "_get_pipeline" and code.co_filename.endswith(
            "document_extractor.py"
        ):
            return True
        tb = tb.tb_next
    return False


if TYPE_CHECKING:
    from docling_jobkit.convert.manager import DoclingConverterManagerConfig

_log = logging.getLogger(__name__)


# Extraction fields are defined in parallel in DoclingConverterManagerConfig
# (convert/manager.py); keep both in sync.
class DocumentExtractionManagerConfig(BaseModel):
    artifacts_path: Optional[Path] = None
    options_cache_size: int = 2
    enable_remote_services: bool = False
    allow_external_plugins: bool = False

    max_num_pages: int = sys.maxsize
    max_file_size: int = sys.maxsize

    # None -> serve the full docling default set (IMAGE/PDF/DOCX/HTML/MD/DCLX).
    allowed_formats: Optional[list[InputFormat]] = None

    # Operator model-selection gating (the security boundary).
    default_extraction_preset: str = "nuextract_2b"
    # None allows any built-in or operator-defined preset id.
    allowed_extraction_presets: Optional[list[str]] = None
    custom_extraction_presets: dict[str, ExtractionVlmOptions] = Field(
        default_factory=dict
    )
    allow_custom_extraction_config: bool = False
    allowed_extraction_engines: Optional[list[str]] = None

    # Remove free-text annotations from the schema text in generic chat
    # prompts. The validation still uses the full schema.
    strip_extraction_schema_annotations: bool = False

    @classmethod
    def from_converter_config(
        cls, config: "DoclingConverterManagerConfig"
    ) -> "DocumentExtractionManagerConfig":
        """Extraction config that shares the converter limits, plugins and artifacts."""
        return cls(
            artifacts_path=config.artifacts_path,
            options_cache_size=config.options_cache_size,
            enable_remote_services=config.enable_remote_services,
            allow_external_plugins=config.allow_external_plugins,
            max_num_pages=config.max_num_pages,
            max_file_size=config.max_file_size,
            default_extraction_preset=config.default_extraction_preset,
            allowed_extraction_presets=config.allowed_extraction_presets,
            custom_extraction_presets=config.custom_extraction_presets,
            allow_custom_extraction_config=config.allow_custom_extraction_config,
            allowed_extraction_engines=config.allowed_extraction_engines,
            allowed_formats=config.allowed_extraction_formats,
            strip_extraction_schema_annotations=(
                config.strip_extraction_schema_annotations
            ),
        )


class DocumentExtractionManager:
    def __init__(self, config: DocumentExtractionManagerConfig):
        self.config = config
        self._cache_lock = threading.Lock()
        self._get_extractor = self._create_extractor_cache(config.options_cache_size)

    def _create_extractor_cache(self, cache_size: int):
        @lru_cache(maxsize=cache_size)
        def _get_extractor(
            pipeline_options_json: str, formats: tuple[InputFormat, ...]
        ) -> DocumentExtractor:
            pipe_opts = VlmExtractionPipelineOptions.model_validate_json(
                pipeline_options_json
            )
            return DocumentExtractor(
                allowed_formats=list(formats),
                extraction_format_options={
                    fmt: ExtractionFormatOption(
                        pipeline_cls=ExtractionVlmPipeline,
                        pipeline_options=pipe_opts,
                    )
                    for fmt in formats
                },
            )

        return _get_extractor

    def clear_cache(self) -> None:
        with self._cache_lock:
            self._get_extractor.cache_clear()

    def _resolve_preset(self, preset_id: str) -> ExtractionVlmOptions:
        """Resolve a preset id through docling's registry, allow-list first."""
        allowed = self.config.allowed_extraction_presets
        if allowed is not None and preset_id not in allowed:
            raise ValueError(
                f"Extraction preset {preset_id!r} is not allowed. "
                f"Allowed presets: {', '.join(allowed)}"
            )
        if preset_id in self.config.custom_extraction_presets:
            return self.config.custom_extraction_presets[preset_id]
        try:
            return ExtractionVlmOptions.from_preset(preset_id)
        except KeyError as exc:
            available = sorted(
                {
                    *self.config.custom_extraction_presets,
                    *ExtractionVlmOptions.list_preset_ids(),
                }
            )
            raise ValueError(
                f"Extraction preset {preset_id!r} not found. "
                f"Available presets: {available}"
            ) from exc

    def resolve_extraction_model(
        self, options: ExtractDocumentsOptions | None = None
    ) -> ExtractionVlmOptions:
        """Operator-gated model selection; no task guidance is needed at startup."""
        if options is not None and options.extraction_custom_config is not None:
            if not self.config.allow_custom_extraction_config:
                raise ValueError(
                    "Custom extraction configuration is not allowed. "
                    "Please use a preset or contact your administrator."
                )
            custom = options.extraction_custom_config
            resolved = (
                custom
                if isinstance(custom, ExtractionVlmOptions)
                else ExtractionVlmOptions.model_validate(custom)
            )
        elif (
            options is not None
            and options.extraction_preset
            and options.extraction_preset != "default"
        ):
            resolved = self._resolve_preset(options.extraction_preset)
        else:
            # Unset or the explicit "default" sentinel -> operator default.
            resolved = self._resolve_preset(self.config.default_extraction_preset)

        engine = resolved.engine_options.engine_type
        allowed_engines = self.config.allowed_extraction_engines
        if allowed_engines is not None and engine not in allowed_engines:
            raise ValueError(
                f"Extraction engine {engine!r} is not allowed. "
                f"Allowed engines: {', '.join(allowed_engines)}"
            )
        if (
            VlmEngineType.is_api_variant(engine)
            and not self.config.enable_remote_services
        ):
            raise ValueError(
                "Remote extraction services are disabled by server policy."
            )
        return ExtractionVlmOptions.model_validate(
            {
                **resolved.model_dump(),
                "output_mode": options.extraction_output_mode
                if options is not None
                else "prompt_only",
            }
        )

    def extract_documents(
        self,
        sources: Iterable[Union[Path, str, DocumentStream]],
        extraction_spec: ExtractionSpec,
        options: ExtractDocumentsOptions,
        headers: Optional[dict[str, str]] = None,
    ) -> Iterable[DocumentExtractionResult]:
        vlm_options = self.resolve_extraction_model(options)
        pipe_opts = VlmExtractionPipelineOptions(
            vlm_options=vlm_options,
            input_channels=options.extraction_input_channels or ChannelSelection.AUTO,
            strip_schema_annotations=self.config.strip_extraction_schema_annotations,
            enable_remote_services=self.config.enable_remote_services,
            artifacts_path=self.config.artifacts_path,
        )
        # Backends default per format inside DocumentExtractor.__init__ (leave
        # `backend` unset); we only override pipeline_options so every allowed
        # format shares the one resolved model.
        formats = tuple(self.config.allowed_formats or DEFAULT_EXTRACTION_FORMATS)
        with self._cache_lock:
            extractor = self._get_extractor(pipe_opts.model_dump_json(), formats)
        # raises_on_error=False: per-document failures surface as FAILURE status
        # on each DocumentExtractionResult rather than aborting the whole task.
        # extract_all() is lazy: pipeline setup runs while the caller iterates,
        # so tag setup failures on each step, not only on the call.
        return self._tagged_results(
            self._extract_all(extractor, sources, extraction_spec, options, headers)
        )

    @staticmethod
    def _tagged_results(
        results: Iterable[DocumentExtractionResult],
    ) -> Iterator[DocumentExtractionResult]:
        iterator = iter(results)
        while True:
            try:
                result = next(iterator)
            except StopIteration:
                return
            except PipelineInitializationError:
                raise
            except Exception as exc:
                if _raised_from_pipeline_setup(exc):
                    raise PipelineInitializationError(str(exc)) from exc
                raise
            yield result

    def _extract_all(
        self,
        extractor: DocumentExtractor,
        sources: Iterable[Union[Path, str, DocumentStream]],
        extraction_spec: ExtractionSpec,
        options: ExtractDocumentsOptions,
        headers: Optional[dict[str, str]],
    ) -> Iterable[DocumentExtractionResult]:
        return extractor.extract_all(
            sources,
            spec=extraction_spec,
            page_range=options.page_range,
            max_num_pages=self.config.max_num_pages,
            max_file_size=self.config.max_file_size,
            headers=headers,
            raises_on_error=False,
        )

    def extract_document(
        self,
        source: Union[Path, str, DocumentStream],
        extraction_spec: ExtractionSpec,
        options: ExtractDocumentsOptions,
        headers: Optional[dict[str, Any]] = None,
    ) -> DocumentExtractionResult:
        """Extract one document and return its single result."""
        results = list(
            self.extract_documents(
                sources=[source],
                extraction_spec=extraction_spec,
                options=options,
                headers=headers,
            )
        )
        if len(results) != 1:
            raise RuntimeError("Extraction did not return exactly one result.")
        return results[0]
