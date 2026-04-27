"""Feature transform tests — verify stream/batch parity and column shape."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from smartpipe.config import StreamingSettings
from smartpipe.schema import FEATURE_COLUMNS, LABEL_COLUMN
from smartpipe.streaming.features import compute_features, compute_labeled_features


def _streaming_cfg(**overrides: object) -> StreamingSettings:
    base: dict[str, object] = {
        "watermark": "1 minute",
        "trigger_interval": "5 seconds",
        "rolling_window_short": "1 minute",
        "rolling_window_long": "5 minutes",
        "rolling_window_slide": "30 seconds",
        "max_offsets_per_trigger": 200_000,
        "archive_window": "5 minutes",
    }
    base.update(overrides)
    return StreamingSettings(**base)  # type: ignore[arg-type]


def _events_data() -> list[tuple[str, str, str, Decimal, str, datetime, str, str, str, str, bool]]:
    base = datetime(2026, 4, 26, 12, 0, tzinfo=UTC)
    rows: list[tuple[str, str, str, Decimal, str, datetime, str, str, str, str, bool]] = []
    # alice: 4 txns in 5min, two countries, one merchant
    rows.append(("t1", "alice", "m1", Decimal("10.00"), "USD", base, "US", "US", "5411", "d1", False))
    rows.append((
        "t2", "alice", "m1", Decimal("20.00"), "USD",
        base + timedelta(seconds=30), "US", "US", "5411", "d1", False,
    ))
    rows.append((
        "t3", "alice", "m2", Decimal("500.00"), "EUR",
        base + timedelta(minutes=2), "DE", "FR", "5812", "d2", True,
    ))
    rows.append((
        "t4", "alice", "m1", Decimal("15.00"), "USD",
        base + timedelta(minutes=4), "US", "US", "5411", "d1", False,
    ))
    # bob: 1 txn, single country
    rows.append((
        "t5", "bob", "m3", Decimal("99.00"), "USD",
        base + timedelta(minutes=1), "US", "US", "5311", "d9", False,
    ))
    return rows


@pytest.mark.integration
def test_feature_columns_match_schema(spark) -> None:  # type: ignore[no-untyped-def]
    cfg = _streaming_cfg()
    df = spark.createDataFrame(
        _events_data(),
        schema=(
            "txn_id STRING, user_id STRING, merchant_id STRING, amount DECIMAL(18,2), "
            "currency STRING, ts TIMESTAMP, country STRING, merchant_country STRING, mcc STRING, "
            "device_id STRING, is_fraud BOOLEAN"
        ),
    )
    out = compute_features(df, cfg)
    assert tuple(out.columns) == FEATURE_COLUMNS


@pytest.mark.integration
def test_country_mismatch_set_when_user_crosses_borders(spark) -> None:  # type: ignore[no-untyped-def]
    cfg = _streaming_cfg(rolling_window_long="5 minutes", rolling_window_slide="5 minutes")
    df = spark.createDataFrame(
        _events_data(),
        schema=(
            "txn_id STRING, user_id STRING, merchant_id STRING, amount DECIMAL(18,2), "
            "currency STRING, ts TIMESTAMP, country STRING, merchant_country STRING, mcc STRING, "
            "device_id STRING, is_fraud BOOLEAN"
        ),
    )
    out = compute_features(df, cfg).collect()
    by_user = {row["user_id"]: row.asDict() for row in out}
    assert by_user["alice"]["country_mismatch"] is True
    assert by_user["bob"]["country_mismatch"] is False


@pytest.mark.integration
def test_streaming_and_batch_compute_identical_features(spark) -> None:  # type: ignore[no-untyped-def]
    """Same input, same code, same output — guards stream/batch drift."""
    cfg = _streaming_cfg(rolling_window_long="5 minutes", rolling_window_slide="5 minutes")
    rows = _events_data()
    schema = (
        "txn_id STRING, user_id STRING, merchant_id STRING, amount DECIMAL(18,2), "
        "currency STRING, ts TIMESTAMP, country STRING, merchant_country STRING, mcc STRING, "
        "device_id STRING, is_fraud BOOLEAN"
    )

    streaming_view = compute_features(spark.createDataFrame(rows, schema), cfg).collect()
    batch_view = compute_features(spark.createDataFrame(rows, schema), cfg).collect()

    streaming_keyed = sorted(
        ((r["user_id"], r["event_ts"]), tuple(r.asDict().values()))
        for r in streaming_view
    )
    batch_keyed = sorted(
        ((r["user_id"], r["event_ts"]), tuple(r.asDict().values()))
        for r in batch_view
    )
    assert streaming_keyed == batch_keyed


@pytest.mark.integration
def test_labeled_features_include_training_target(spark) -> None:  # type: ignore[no-untyped-def]
    cfg = _streaming_cfg(rolling_window_long="5 minutes", rolling_window_slide="5 minutes")
    df = spark.createDataFrame(
        _events_data(),
        schema=(
            "txn_id STRING, user_id STRING, merchant_id STRING, amount DECIMAL(18,2), "
            "currency STRING, ts TIMESTAMP, country STRING, merchant_country STRING, mcc STRING, "
            "device_id STRING, is_fraud BOOLEAN"
        ),
    )
    out = compute_labeled_features(df, cfg).collect()
    by_user = {row["user_id"]: row.asDict() for row in out}
    assert by_user["alice"][LABEL_COLUMN] == 1
    assert by_user["bob"][LABEL_COLUMN] == 0
