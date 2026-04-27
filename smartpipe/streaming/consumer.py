"""Planned streaming consumer entrypoint.

The CLI implementation lives in `smartpipe.streaming.run`; this module keeps
the plan's import path available without duplicating pipeline code.
"""

from __future__ import annotations

from smartpipe.streaming.run import main

__all__ = ["main"]


if __name__ == "__main__":
    main()
