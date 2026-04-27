# SmartPipe — Real-Time ML Data Pipeline

End-to-end streaming ML pipeline for synthetic credit-card fraud detection. Kafka carries raw transactions, Spark computes shared stream/batch features, MinIO stores parquet artifacts, Redis serves online features, Airflow orchestrates the hourly batch baseline, and LightGBM trains the fraud classifier.

```text
[Generator] -> [Kafka transactions] -> [Spark streaming] -> [Redis online features] -> [LightGBM score]
                         |                    |
                         |                    +-> [MinIO features/streaming]
                         |
                         +-> [Raw archive job] -> [MinIO raw] -> [Airflow batch] -> [MinIO features/batch] -> [Redis refresh]
```

## Stack

- Python 3.13
- Apache Kafka (KRaft mode)
- PySpark 4.x Structured Streaming
- Apache Airflow 3.x (in Docker)
- Feast feature store (Parquet offline + Redis online)
- LightGBM model
- MinIO local S3
- Docker Compose for local infra
- `uv` for Python deps

## Quickstart

1. Install Python matching `.python-version`, `uv`, Docker, and a Java runtime supported by Spark 4.
2. Copy `.env.example` to `.env` if you want to customize defaults. `make bootstrap` creates and backfills `.env` automatically when missing keys are added.
3. Run `uv sync`.
4. Run `make bootstrap` to start Kafka, Redis, MinIO, Kafka UI, and Airflow.
5. Run `make feast-apply` once after the stack is up to register Feast entities/views.
6. In separate terminals, run `make archive`, `make stream`, and `make produce`.
7. Run `make batch && make refresh` to execute the batch baseline manually.
8. Run `make train` after batch features exist, then score a user with `make score USER_ID=u_00000001`.

## Make Targets

| Target | Action |
|--------|--------|
| `make bootstrap` | Start local infrastructure and create Kafka topics / MinIO bucket. |
| `make feast-apply` | Register Feast repo objects against Redis + parquet config. |
| `make produce` | Publish synthetic transactions at `BENCH_TARGET_RATE`. |
| `make archive` | Persist raw Kafka events to `S3_RAW_PREFIX`. |
| `make stream` | Compute streaming features and write Redis + parquet. |
| `make batch` | Recompute the hourly batch baseline from raw parquet. |
| `make refresh` | Materialize latest batch/offline features into the same Redis keys used by streaming and scoring. |
| `make train` | Train LightGBM and write model artifacts under `S3_MODEL_PREFIX`. |
| `make benchmark` | Start managed archive/streaming jobs, run both benchmark paths, and write the comparison report. |
| `make clean` | Stop compose services. |

## Benchmarking

The benchmark harness writes run artifacts to `BENCH_OUTPUT_DIR/BENCH_REPORT_SUBDIR`:

- `streaming_metrics.json`: sampled event-to-online-feature latency from Kafka through Spark/Redis.
- `batch_metrics.json`: batch job wall-clock plus batch-window feedback loop after materialization.
- `benchmark_report.md`: side-by-side report generated from those two metric files.

Run the full benchmark with:

```bash
make benchmark
```

If archive and streaming jobs are already running and you do not want the benchmark CLI to manage them, run:

```bash
uv run smartpipe-bench --no-manage-pipelines
```

Regenerate only the Markdown report from existing metrics with:

```bash
make benchmark-report
```

Report table shape:

| Metric | Batch | Streaming |
|--------|-------|-----------|
| Feedback loop (event -> online feature) | from `batch_metrics.json` | streaming p95 from `streaming_metrics.json` |
| p95 latency | batch feedback-loop latency | streaming measured p95 |
| Throughput | events/sec processed by batch job | events/sec produced during streaming run |
| Cost (compute-min) | local driver runtime minutes | local producer/poll runtime minutes |

## Verification

Use these checks before trusting a run:

```bash
uv run pytest
uv run ruff check .
uv run mypy smartpipe tests
docker compose --env-file .env.example config --quiet
```

Operational checks require the local stack:

```bash
make bootstrap
make feast-apply
make archive
make stream
make produce
make batch
make refresh
make train
make benchmark
```
