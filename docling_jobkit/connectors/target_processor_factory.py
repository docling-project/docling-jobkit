from typing import Any

from pydantic import BaseModel

from docling_jobkit.connectors.connector_factory import get_target_connector_factory
from docling_jobkit.connectors.errors import (
    ConnectorAuthenticationError,
    server_identity_message,
)
from docling_jobkit.connectors.target_processor import BaseTargetProcessor


def get_target_processor(
    target: BaseModel,
    *,
    allow_external_plugins: bool = False,
    allow_server_identity_for_tasks: bool = False,
    **kwargs: Any,
) -> BaseTargetProcessor:
    """Instantiate the target processor for ``target`` via the connector factory.

    ``target`` is untrusted task input. Without ``allow_server_identity_for_tasks``, a target
    that has no credentials of its own is refused. Managed presigned storage is not
    affected: its coordinates come from the operator through ``presigned_config``.
    """
    factory = get_target_connector_factory(allow_external_plugins)
    config = factory.validate_config(target)
    if not allow_server_identity_for_tasks and factory.uses_server_identity(config):
        kind = str(config.model_dump(include={"kind"}).get("kind"))
        raise ConnectorAuthenticationError(server_identity_message(kind))
    return factory.create_instance(config, **kwargs)
