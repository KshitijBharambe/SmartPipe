"""Materialize batch features from the offline store into Redis.

Triggered by `smartpipe_batch_baseline` after each hourly batch run. It writes
the same per-user Redis hashes as the streaming path so scoring can switch
between batch and streaming features without format drift.
"""

from __future__ import annotations

import os
from datetime import UTC, datetime, timedelta

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import dag

from smartpipe.config import settings
from smartpipe.features.refresh import refresh_features


def _dag_start_date() -> datetime:
    return datetime.fromisoformat(os.environ["AIRFLOW_SMARTPIPE_START_DATE"]).astimezone(UTC)


def _materialize(**_context: object) -> None:
    app = settings()
    refresh_features(app=app, end_ts=datetime.now(tz=UTC))


@dag(
    dag_id="smartpipe_feature_refresh",
    description="Materialize the latest batch features into the Feast online store.",
    schedule=None,
    start_date=_dag_start_date(),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "smartpipe", "retries": 1, "retry_delay": timedelta(minutes=5)},
    tags=["smartpipe", "feast", "online"],
)
def smartpipe_feature_refresh() -> None:
    PythonOperator(
        task_id="materialize_incremental",
        python_callable=_materialize,
        execution_timeout=timedelta(minutes=30),
    )


smartpipe_feature_refresh()
