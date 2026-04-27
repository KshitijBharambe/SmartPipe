"""Run the full benchmark harness and generate the comparison report."""

from __future__ import annotations

import subprocess
import sys
import time
from collections.abc import Iterator
from contextlib import contextmanager, nullcontext

import click

from smartpipe.benchmark.compare import write_report
from smartpipe.benchmark.run_batch import run_batch_benchmark
from smartpipe.benchmark.run_streaming import run_streaming_benchmark
from smartpipe.config import AppSettings, settings
from smartpipe.logging import configure_logging, get_logger


@contextmanager
def _managed_pipelines(app: AppSettings) -> Iterator[None]:
    """Run archive + streaming jobs around a benchmark invocation."""
    commands = [
        [sys.executable, "-m", "smartpipe.batch.archive", "--starting", "latest"],
        [sys.executable, "-m", "smartpipe.streaming.run", "--starting", "latest"],
    ]
    log = get_logger("smartpipe.benchmark.run")
    processes = [subprocess.Popen(command) for command in commands]
    try:
        time.sleep(app.benchmark.pipeline_startup_seconds)
        exited = [process.args for process in processes if process.poll() is not None]
        if exited:
            raise RuntimeError(f"managed benchmark pipeline exited during startup: {exited}")
        yield
    finally:
        for process in processes:
            if process.poll() is None:
                process.terminate()
        for process in processes:
            try:
                process.wait(timeout=app.kafka.producer_flush_timeout_seconds)
            except subprocess.TimeoutExpired:
                log.warning("benchmark.pipeline.kill", args=process.args)
                process.kill()
                process.wait()


@click.command()
@click.option("--skip-streaming", is_flag=True, help="reuse an existing streaming_metrics.json")
@click.option("--skip-batch", is_flag=True, help="reuse an existing batch_metrics.json")
@click.option(
    "--manage-pipelines/--no-manage-pipelines",
    default=True,
    show_default=True,
    help="start archive and streaming jobs for this benchmark run",
)
def main(skip_streaming: bool, skip_batch: bool, manage_pipelines: bool) -> None:
    app = settings()
    configure_logging(app.log_level)
    should_manage = manage_pipelines and not skip_streaming
    manager = _managed_pipelines(app) if should_manage else nullcontext()
    try:
        with manager:
            if not skip_streaming:
                run_streaming_benchmark(app)
            if not skip_batch:
                run_batch_benchmark(app)
        path = write_report(app)
    except (FileNotFoundError, RuntimeError, TimeoutError) as exc:
        raise click.ClickException(str(exc)) from exc
    click.echo(str(path))


if __name__ == "__main__":
    main()
