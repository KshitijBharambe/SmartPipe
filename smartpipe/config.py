"""Single source of truth for SmartPipe configuration.

Every tunable knob lives here, sourced from environment variables.
No magic numbers should appear in pipeline code — import from `settings()`.
"""

from __future__ import annotations

from functools import lru_cache
from pathlib import Path

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class KafkaSettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="KAFKA_", env_file=".env", extra="ignore")

    broker: str = Field(..., description="bootstrap.servers, host:port (comma list ok)")
    topic_transactions: str = Field(..., description="raw event topic")
    topic_predictions: str = Field(..., description="model output topic")
    topic_partitions: int = Field(..., description="partition count for topics on bootstrap")
    consumer_group: str = Field(..., description="streaming consumer group id")
    producer_linger_ms: int = Field(..., description="librdkafka linger.ms")
    producer_batch_num_messages: int = Field(..., description="librdkafka batch.num.messages")
    producer_compression: str = Field(..., description="librdkafka compression.type")
    producer_acks: str = Field(..., description="librdkafka acks")
    producer_idempotence: bool = Field(..., description="librdkafka enable.idempotence")
    producer_queue_buffering_max_kbytes: int = Field(..., description="producer queue cap")
    producer_queue_buffering_max_messages_multiplier: int = Field(
        ..., description="queue messages multiplier relative to batch.num.messages"
    )
    producer_poll_interval_seconds: float = Field(..., description="poll sleep on full producer queue")
    producer_report_interval_seconds: float = Field(..., description="progress log interval")
    producer_flush_timeout_seconds: float = Field(..., description="producer flush timeout")
    producer_batch_size_multiplier: int = Field(..., description="generator batch size multiplier")
    producer_chunk_size: int = Field(..., description="rate-control produce chunk size")

    @field_validator(
        "topic_partitions",
        "producer_linger_ms",
        "producer_batch_num_messages",
        "producer_queue_buffering_max_kbytes",
        "producer_queue_buffering_max_messages_multiplier",
        "producer_batch_size_multiplier",
        "producer_chunk_size",
    )
    @classmethod
    def _positive_ints(cls, v: int) -> int:
        if v <= 0:
            raise ValueError("must be positive")
        return v

    @field_validator("producer_poll_interval_seconds", "producer_report_interval_seconds", "producer_flush_timeout_seconds")
    @classmethod
    def _positive_floats(cls, v: float) -> float:
        if v <= 0.0:
            raise ValueError("must be positive")
        return v


class S3Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="S3_", env_file=".env", extra="ignore")

    endpoint_url: str = Field(..., description="S3-compatible endpoint (MinIO http://...)")
    region: str = Field(..., description="boto3 region_name")
    access_key: str = Field(..., description="access key id")
    secret_key: str = Field(..., description="secret access key")
    bucket: str = Field(..., description="primary bucket")
    raw_prefix: str = Field(..., description="prefix for raw archived events")
    streaming_features_prefix: str = Field(..., description="prefix for streaming features parquet")
    batch_features_prefix: str = Field(..., description="prefix for batch features parquet")
    checkpoint_prefix: str = Field(..., description="Spark Structured Streaming checkpoint root")
    model_prefix: str = Field(..., description="trained model artifacts prefix")

    @property
    def raw_uri(self) -> str:
        return f"s3a://{self.bucket}/{self.raw_prefix}"

    @property
    def streaming_features_uri(self) -> str:
        return f"s3a://{self.bucket}/{self.streaming_features_prefix}"

    @property
    def batch_features_uri(self) -> str:
        return f"s3a://{self.bucket}/{self.batch_features_prefix}"

    @property
    def checkpoint_uri(self) -> str:
        return f"s3a://{self.bucket}/{self.checkpoint_prefix}"

    @property
    def model_uri(self) -> str:
        return f"s3a://{self.bucket}/{self.model_prefix}"


class RedisSettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="REDIS_", env_file=".env", extra="ignore")

    url: str = Field(..., description="redis://host:port/db")
    feature_ttl_seconds: int = Field(..., description="TTL applied to per-user feature hashes")
    pipeline_flush_size: int = Field(..., description="rows buffered before Redis pipeline execute")

    @field_validator("feature_ttl_seconds", "pipeline_flush_size")
    @classmethod
    def _positive_ints(cls, v: int) -> int:
        if v <= 0:
            raise ValueError("must be positive")
        return v


class GeneratorSettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="GEN_", env_file=".env", extra="ignore")

    n_users: int = Field(..., description="population of synthetic users")
    n_merchants: int = Field(..., description="population of synthetic merchants")
    n_devices_per_user: int = Field(..., description="device pool per user")
    fraud_rate: float = Field(..., description="injected fraud rate, 0..1")
    seed: int = Field(..., description="rng seed")
    amount_lognorm_mu: float = Field(..., description="ln(amount) mean for legitimate txns")
    amount_lognorm_sigma: float = Field(..., description="ln(amount) stddev for legitimate txns")
    fraud_amount_multiplier: float = Field(
        ..., description="fraud amount multiplied by this factor"
    )
    home_country_prob: float = Field(..., description="probability legitimate txn in home country")

    @field_validator("fraud_rate", "home_country_prob")
    @classmethod
    def _frac_range(cls, v: float) -> float:
        if not 0.0 <= v <= 1.0:
            raise ValueError("must be within [0, 1]")
        return v


class StreamingSettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="STREAM_", env_file=".env", extra="ignore")

    watermark: str = Field(..., description="Spark watermark interval, e.g. '1 minute'")
    trigger_interval: str = Field(..., description="Spark processingTime trigger, e.g. '5 seconds'")
    rolling_window_short: str = Field(..., description="short rolling feature window, e.g. '1 minute'")
    rolling_window_long: str = Field(..., description="long rolling feature window, e.g. '5 minutes'")
    rolling_window_slide: str = Field(..., description="slide for rolling windows, e.g. '30 seconds'")
    max_offsets_per_trigger: int = Field(..., description="Kafka readStream maxOffsetsPerTrigger")
    archive_window: str = Field(..., description="raw archive window, e.g. '5 minutes'")


class BatchSettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="BATCH_", env_file=".env", extra="ignore")

    window_lookback: str = Field(..., description="batch window e.g. '1 hour'")
    schedule: str = Field(..., description="Airflow cron string")


class ModelSettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="MODEL_", env_file=".env", extra="ignore")

    name: str = Field(..., description="model artifact name")
    version: str = Field(..., description="semver tag")
    learning_rate: float = Field(..., description="LightGBM learning_rate")
    num_leaves: int = Field(..., description="LightGBM num_leaves")
    n_estimators: int = Field(..., description="LightGBM n_estimators")
    min_data_in_leaf: int = Field(..., description="LightGBM min_data_in_leaf")
    feature_fraction: float = Field(..., description="LightGBM feature_fraction")
    bagging_fraction: float = Field(..., description="LightGBM bagging_fraction")
    early_stopping_rounds: int = Field(..., description="LightGBM early stopping rounds")
    test_size: float = Field(..., description="holdout fraction")
    min_auc: float = Field(..., description="minimum acceptable holdout ROC-AUC")
    score_threshold: float = Field(..., description="probability threshold for positive fraud score")

    @field_validator("learning_rate", "feature_fraction", "bagging_fraction", "test_size", "min_auc", "score_threshold")
    @classmethod
    def _frac_positive(cls, v: float) -> float:
        if not 0.0 < v < 1.0:
            raise ValueError("must be within (0, 1)")
        return v

    @field_validator("num_leaves", "n_estimators", "min_data_in_leaf", "early_stopping_rounds")
    @classmethod
    def _positive_int(cls, v: int) -> int:
        if v <= 0:
            raise ValueError("must be positive")
        return v


class FeastSettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="FEAST_", env_file=".env", extra="ignore")

    repo_path: Path = Field(..., description="path to Feast feature_repo dir")
    project: str = Field(..., description="Feast project name")


class BenchmarkSettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="BENCH_", env_file=".env", extra="ignore")

    streaming_duration_seconds: int = Field(..., description="run length for streaming bench")
    batch_event_count: int = Field(..., description="event count for batch bench")
    target_rate: int = Field(..., description="target events/sec for benchmark producer")
    output_dir: Path = Field(..., description="dir for benchmark reports")
    report_subdir: str = Field(..., description="subdirectory name for the current report run")
    sample_size: int = Field(..., description="number of events sampled for latency probes")
    poll_interval_seconds: float = Field(..., description="Redis polling interval during benchmarks")
    poll_timeout_seconds: float = Field(..., description="maximum wait for online features")
    pipeline_startup_seconds: float = Field(..., description="time allowed for managed stream jobs to start")
    quantile_relative_error: float = Field(..., description="Spark approxQuantile relative error")

    @field_validator(
        "streaming_duration_seconds",
        "batch_event_count",
        "target_rate",
        "sample_size",
    )
    @classmethod
    def _positive_benchmark_ints(cls, v: int) -> int:
        if v <= 0:
            raise ValueError("must be positive")
        return v

    @field_validator("poll_interval_seconds", "poll_timeout_seconds", "pipeline_startup_seconds")
    @classmethod
    def _positive_benchmark_float(cls, v: float) -> float:
        if v <= 0.0:
            raise ValueError("must be positive")
        return v

    @field_validator("quantile_relative_error")
    @classmethod
    def _quantile_error_range(cls, v: float) -> float:
        if not 0.0 <= v < 1.0:
            raise ValueError("must be within [0, 1)")
        return v


class AppSettings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    env: str = Field("dev", description="environment name")
    log_level: str = Field("INFO", description="root log level")
    spark_master: str = Field(..., description="Spark master URL e.g. local[*] or spark://...:7077")
    spark_app_name: str = Field(..., description="Spark application name")
    spark_packages: str = Field(..., description="extra Spark packages, comma list")
    spark_driver_memory: str = Field(..., description="Spark driver heap, e.g. 4g")
    spark_executor_memory: str = Field(..., description="Spark executor heap, e.g. 4g")
    spark_shuffle_partitions: int = Field(..., description="spark.sql.shuffle.partitions")
    kafka: KafkaSettings = Field(default_factory=KafkaSettings)
    s3: S3Settings = Field(default_factory=S3Settings)
    redis: RedisSettings = Field(default_factory=RedisSettings)
    generator: GeneratorSettings = Field(default_factory=GeneratorSettings)
    streaming: StreamingSettings = Field(default_factory=StreamingSettings)
    batch: BatchSettings = Field(default_factory=BatchSettings)
    model: ModelSettings = Field(default_factory=ModelSettings)
    feast: FeastSettings = Field(default_factory=FeastSettings)
    benchmark: BenchmarkSettings = Field(default_factory=BenchmarkSettings)


@lru_cache(maxsize=1)
def settings() -> AppSettings:
    return AppSettings()
