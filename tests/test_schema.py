"""Schema unit tests."""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal

import pytest
from pydantic import ValidationError

from smartpipe.schema import SPARK_SCHEMA_DDL, Transaction


def _txn(**overrides: object) -> Transaction:
    base: dict[str, object] = {
        "txn_id": "t_0000000000000001",
        "user_id": "u_00000001",
        "merchant_id": "m_0000001",
        "amount": Decimal("12.50"),
        "currency": "USD",
        "ts": datetime(2026, 4, 26, 10, 0, tzinfo=UTC),
        "country": "US",
        "merchant_country": "US",
        "mcc": "5411",
        "device_id": "d_00000001_0",
        "is_fraud": False,
    }
    base.update(overrides)
    return Transaction(**base)


def test_valid_transaction_constructs() -> None:
    txn = _txn()
    assert txn.amount == Decimal("12.50")
    assert txn.is_fraud is False


def test_currency_must_be_three_letters() -> None:
    with pytest.raises(ValidationError):
        _txn(currency="USDX")


def test_country_must_be_two_letters() -> None:
    with pytest.raises(ValidationError):
        _txn(country="USA")


def test_mcc_must_be_four_digits() -> None:
    with pytest.raises(ValidationError):
        _txn(mcc="54110")


def test_amount_must_be_positive() -> None:
    with pytest.raises(ValidationError):
        _txn(amount=Decimal("0"))


def test_extra_fields_rejected() -> None:
    with pytest.raises(ValidationError):
        Transaction(  # type: ignore[call-arg]
            txn_id="t_1",
            user_id="u",
            merchant_id="m",
            amount=Decimal("1"),
            currency="USD",
            ts=datetime.now(tz=UTC),
            country="US",
            merchant_country="US",
            mcc="5411",
            device_id="d",
            is_fraud=False,
            unexpected="oops",
        )


def test_spark_schema_ddl_lists_all_fields() -> None:
    field_names = set(Transaction.model_fields.keys())
    for name in field_names:
        assert name in SPARK_SCHEMA_DDL, f"Spark DDL missing field {name}"
