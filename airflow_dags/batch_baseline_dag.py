"""Hourly batch feature pipeline.

Reads the raw event archive on S3 for the last hour, recomputes features
using the same code as the streaming job, and lands them on
`s3a://<bucket>/features/batch/`. On success it triggers the feature-refresh
DAG which materializes the offline features into Redis using the same online
contract as the streaming job.
"""

from __future__ import annotations

import os
from datetime import UTC, datetime, timedelta

from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import dag, task  # noqa: F401  (`task` is exported for downstream tweaks)

from smartpipe.batch.run import run_batch_window
from smartpipe.config import settings


def _dag_start_date() -> datetime:
    return datetime.fromisoformat(os.environ["AIRFLOW_SMARTPIPE_START_DATE"]).astimezone(UTC)


def _run_batch(**_context: object) -> None:
    """Materialize the last `BATCH_WINDOW_LOOKBACK` of features."""
    app = settings()
    end = datetime.now(tz=UTC).replace(second=0, microsecond=0)
    run_batch_window(app=app, end_ts=end, lookback=app.batch.window_lookback)


@dag(
    dag_id="smartpipe_batch_baseline",
    description="Hourly batch feature pipeline mirroring the streaming path.",
    schedule=os.environ["BATCH_SCHEDULE"],
    start_date=_dag_start_date(),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "smartpipe", "retries": 1, "retry_delay": timedelta(minutes=5)},
    tags=["smartpipe", "batch", "features"],
)
def smartpipe_batch_baseline() -> None:
    run_batch = PythonOperator(
        task_id="run_batch_features",
        python_callable=_run_batch,
        execution_timeout=timedelta(hours=1),
    )
    refresh = TriggerDagRunOperator(
        task_id="trigger_feature_refresh",
        trigger_dag_id="smartpipe_feature_refresh",
        wait_for_completion=False,
        reset_dag_run=True,
    )
    run_batch >> refresh


smartpipe_batch_baseline()
