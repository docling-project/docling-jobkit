from pydantic import BaseModel

from docling_jobkit.connectors.connector_factory import get_source_connector_factory
from docling_jobkit.connectors.errors import (
    SourceConnectorAuthenticationError,
    server_identity_message,
)
from docling_jobkit.connectors.source_processor import BaseSourceProcessor


def get_source_processor(
    source: BaseModel,
    *,
    allow_external_plugins: bool = False,
    allow_server_identity_for_tasks: bool = False,
) -> BaseSourceProcessor:
    """Instantiate the source processor for ``source`` via the connector factory.

    Thin wrapper: dispatch is driven by the pluggy-based
    :class:`SourceConnectorFactory` (keyed on the config model's ``kind``), so new
    source connectors are added by registering a plugin rather than editing this
    function.

    ``source`` is untrusted task input. Without ``allow_server_identity_for_tasks``, a source
    that has no credentials of its own is refused, so a client cannot act with the
    identity of the server.
    """
    factory = get_source_connector_factory(allow_external_plugins)
    if not allow_server_identity_for_tasks and factory.uses_server_identity(source):
        kind = str(source.model_dump(include={"kind"}).get("kind"))
        raise SourceConnectorAuthenticationError(
            server_identity_message(kind), source_kind=kind
        )
    return factory.create_instance(source)
