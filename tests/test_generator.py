"""Generator unit tests."""

from __future__ import annotations

import json

import pytest

from smartpipe.config import GeneratorSettings
from smartpipe.producer.generator import (
    CURRENCIES_BY_COUNTRY,
    ISO_COUNTRIES,
    MCC_CODES,
    TransactionGenerator,
)


def _cfg(**overrides: object) -> GeneratorSettings:
    base: dict[str, object] = {
        "n_users": 200,
        "n_merchants": 80,
        "n_devices_per_user": 2,
        "fraud_rate": 0.05,
        "seed": 42,
        "amount_lognorm_mu": 3.2,
        "amount_lognorm_sigma": 1.0,
        "fraud_amount_multiplier": 4.5,
        "home_country_prob": 0.92,
    }
    base.update(overrides)
    return GeneratorSettings(**base)  # type: ignore[arg-type]


def test_currencies_cover_all_iso_countries() -> None:
    missing = set(ISO_COUNTRIES) - set(CURRENCIES_BY_COUNTRY)
    assert not missing, f"countries without currency: {missing}"


def test_mcc_codes_are_four_digits() -> None:
    assert all(code.isdigit() and len(code) == 4 for code in MCC_CODES)


def test_batch_shape_and_columns() -> None:
    gen = TransactionGenerator(_cfg())
    df = gen.next_batch(5_000)
    assert len(df) == 5_000
    expected = {
        "txn_id", "user_id", "merchant_id", "amount", "currency", "ts",
        "country", "merchant_country", "mcc", "device_id", "is_fraud",
    }
    assert expected.issubset(df.columns)


def test_fraud_rate_within_tolerance() -> None:
    gen = TransactionGenerator(_cfg(fraud_rate=0.05))
    df = gen.next_batch(50_000)
    rate = df["is_fraud"].mean()
    assert 0.04 < rate < 0.06


def test_fraud_amounts_are_larger_on_average() -> None:
    gen = TransactionGenerator(_cfg(fraud_rate=0.2))
    df = gen.next_batch(20_000)
    fraud_mean = df.loc[df["is_fraud"], "amount"].mean()
    legit_mean = df.loc[~df["is_fraud"], "amount"].mean()
    assert fraud_mean > legit_mean * 2


def test_seeded_runs_are_reproducible() -> None:
    """Wall-clock `ts` is excluded — every other column must match exactly."""
    a = TransactionGenerator(_cfg()).next_batch(1_000).drop(columns=["ts"])
    b = TransactionGenerator(_cfg()).next_batch(1_000).drop(columns=["ts"])
    assert a.equals(b)


def test_unique_txn_ids_within_run() -> None:
    gen = TransactionGenerator(_cfg())
    df = gen.next_batch(10_000)
    df2 = gen.next_batch(10_000)
    ids = set(df["txn_id"]) | set(df2["txn_id"])
    assert len(ids) == 20_000


def test_stream_json_emits_valid_records() -> None:
    gen = TransactionGenerator(_cfg())
    stream = gen.stream_json(batch_size=128)
    for _ in range(256):
        key, value = next(stream)
        record = json.loads(value)
        assert record["user_id"].encode() == key
        assert "amount" in record
        assert "ts" in record


def test_zero_or_negative_population_rejected() -> None:
    with pytest.raises(ValueError, match="positive"):
        TransactionGenerator(_cfg(n_users=0))
