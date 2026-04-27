"""SmartPipe — real-time ML pipeline benchmarking streaming vs batch."""

from importlib.metadata import PackageNotFoundError, version

try:
    __version__ = version("smartpipe")
except PackageNotFoundError:
    __version__ = "0.0.0+unknown"

__all__ = ["__version__"]
