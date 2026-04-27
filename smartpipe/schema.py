"""Event and feature schemas — single source of truth for stream + batch."""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal
from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field, StringConstraints

NonEmptyStr = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]
CountryCode = Annotated[str, StringConstraints(pattern=r"^[A-Z]{2}$")]
CurrencyCode = Annotated[str, StringConstraints(pattern=r"^[A-Z]{3}$")]
MccCode = Annotated[str, StringConstraints(pattern=r"^\d{4}$")]


class Transaction(BaseModel):
    """Raw credit-card transaction event published to Kafka."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    txn_id: NonEmptyStr
    user_id: NonEmptyStr
    merchant_id: NonEmptyStr
    amount: Annotated[Decimal, Field(gt=Decimal("0"))]
    currency: CurrencyCode
    ts: datetime
    country: CountryCode
    merchant_country: CountryCode
    mcc: MccCode
    device_id: NonEmptyStr
    is_fraud: bool

    @classmethod
    def utc_now(cls) -> datetime:
        return datetime.now(tz=UTC)


SPARK_SCHEMA_DDL: str = (
    "txn_id STRING NOT NULL, "
    "user_id STRING NOT NULL, "
    "merchant_id STRING NOT NULL, "
    "amount DECIMAL(18,2) NOT NULL, "
    "currency STRING NOT NULL, "
    "ts TIMESTAMP NOT NULL, "
    "country STRING NOT NULL, "
    "merchant_country STRING NOT NULL, "
    "mcc STRING NOT NULL, "
    "device_id STRING NOT NULL, "
    "is_fraud BOOLEAN NOT NULL"
)
"""DDL string used by Spark `from_json(...)` — keep aligned with Transaction."""

FEATURE_COLUMNS: tuple[str, ...] = (
    "user_id",
    "event_ts",
    "txn_count_long",
    "amount_sum_long",
    "amount_mean_long",
    "amount_max_long",
    "country_mismatch",
    "merchant_velocity_long",
    "device_count_long",
    "current_amount",
)
"""Output schema produced by `smartpipe.streaming.features`."""

MODEL_FEATURE_COLUMNS: tuple[str, ...] = (
    "txn_count_long",
    "amount_sum_long",
    "amount_mean_long",
    "amount_max_long",
    "country_mismatch",
    "merchant_velocity_long",
    "device_count_long",
    "current_amount",
)
"""Numeric feature vector consumed by LightGBM training and scoring."""

LABEL_COLUMN: str = "label_is_fraud"
"""Supervised training target: at least one fraudulent transaction in the window."""
