"""Planned batch job entrypoint.

The CLI implementation lives in `smartpipe.batch.run`; this module keeps the
plan's import path available without duplicating batch logic.
"""

from __future__ import annotations

from smartpipe.batch.run import BatchRunResult, main, run_batch_window

__all__ = ["BatchRunResult", "main", "run_batch_window"]


if __name__ == "__main__":
    main()
