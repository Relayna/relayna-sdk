"""Relayna SDK. Load the service API lazily to keep worker-only imports lightweight."""

from importlib.metadata import PackageNotFoundError, version
from typing import TYPE_CHECKING, Any

from ._portable_types import FeedbackPendingError

if TYPE_CHECKING:
    from .service import RelaynaService as RelaynaService

try:
    __version__ = version("relayna")
except PackageNotFoundError:
    __version__ = "0.0.0"


def __getattr__(name: str) -> Any:
    if name == "RelaynaService":
        from .service import RelaynaService

        return RelaynaService
    raise AttributeError(name)


__all__ = ["FeedbackPendingError", "RelaynaService", "__version__"]
