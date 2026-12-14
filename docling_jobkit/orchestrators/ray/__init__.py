"""Ray orchestrator for distributed task processing with fair scheduling."""

from typing import TYPE_CHECKING

from docling_jobkit.orchestrators.ray.config import RayOrchestratorConfig
from docling_jobkit.orchestrators.ray.models import (
    TaskUpdate,
    TenantLimits,
    TenantStats,
)

if TYPE_CHECKING:
    from docling_jobkit.orchestrators.ray.orchestrator import RayOrchestrator


def __getattr__(name: str):
    # Importing the lightweight models must not require the optional Ray runtime.
    if name == "RayOrchestrator":
        from docling_jobkit.orchestrators.ray.orchestrator import RayOrchestrator

        return RayOrchestrator
    raise AttributeError(name)


__all__ = [
    "RayOrchestrator",
    "RayOrchestratorConfig",
    "TaskUpdate",
    "TenantLimits",
    "TenantStats",
]
