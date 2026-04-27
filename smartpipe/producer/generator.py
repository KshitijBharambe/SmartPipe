"""Synthetic credit-card transaction generator.

Generates events with realistic distributions and an injected fraud rate.
All randomness is seeded for reproducibility — same seed → identical stream.

Vectorized via NumPy so a single process can saturate a Kafka producer.
"""

from __future__ import annotations

import json
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC

import numpy as np
import pandas as pd

from smartpipe.config import GeneratorSettings

ISO_COUNTRIES: tuple[str, ...] = (
    "US", "GB", "DE", "FR", "ES", "IT", "NL", "SE", "PL", "IE",
    "CA", "MX", "BR", "AR", "CO",
    "JP", "KR", "CN", "IN", "SG", "AU", "NZ",
    "ZA", "NG", "EG",
    "AE", "SA",
)

# Subset of ISO 18245 MCC codes spanning common merchant categories.
MCC_CODES: tuple[str, ...] = (
    "5411",  # grocery stores
    "5812",  # eating places / restaurants
    "5813",  # bars
    "5814",  # fast food
    "5912",  # drug stores
    "5942",  # books
    "5999",  # misc retail
    "4111",  # transportation
    "4121",  # taxi
    "4511",  # airlines
    "4722",  # travel agencies
    "5311",  # department stores
    "5651",  # apparel
    "5732",  # electronics
    "5912",  # pharmacies
    "5921",  # alcohol
    "6010",  # cash advance
    "6011",  # ATM
    "7011",  # lodging
    "7372",  # software
    "7995",  # gambling
)

CURRENCIES_BY_COUNTRY: dict[str, str] = {
    "US": "USD", "GB": "GBP", "CA": "CAD", "AU": "AUD", "NZ": "NZD",
    "DE": "EUR", "FR": "EUR", "ES": "EUR", "IT": "EUR", "NL": "EUR",
    "SE": "SEK", "PL": "PLN", "IE": "EUR",
    "MX": "MXN", "BR": "BRL", "AR": "ARS", "CO": "COP",
    "JP": "JPY", "KR": "KRW", "CN": "CNY", "IN": "INR", "SG": "SGD",
    "ZA": "ZAR", "NG": "NGN", "EG": "EGP",
    "AE": "AED", "SA": "SAR",
}


@dataclass(frozen=True, slots=True)
class GeneratorPopulation:
    """Pre-generated populations of users/merchants/devices and home assignments."""

    user_ids: np.ndarray
    merchant_ids: np.ndarray
    device_ids: np.ndarray
    user_home_country_idx: np.ndarray
    user_devices: np.ndarray
    merchant_country_idx: np.ndarray
    merchant_mcc_idx: np.ndarray

    @property
    def n_users(self) -> int:
        return int(self.user_ids.shape[0])


class TransactionGenerator:
    """Vectorized generator. `next_batch(n)` returns a `pandas.DataFrame`."""

    def __init__(self, cfg: GeneratorSettings) -> None:
        if cfg.n_users <= 0 or cfg.n_merchants <= 0:
            raise ValueError("n_users and n_merchants must be positive")
        self._cfg = cfg
        self._rng = np.random.default_rng(cfg.seed)
        self._countries = np.array(ISO_COUNTRIES)
        self._mcc = np.array(MCC_CODES)
        self._currencies_by_country = CURRENCIES_BY_COUNTRY
        self._counter = np.uint64(0)
        self.population = self._build_population()

    def _build_population(self) -> GeneratorPopulation:
        n_users = self._cfg.n_users
        n_merch = self._cfg.n_merchants
        d_per_user = self._cfg.n_devices_per_user

        user_ids = np.array([f"u_{i:08d}" for i in range(n_users)])
        merchant_ids = np.array([f"m_{i:07d}" for i in range(n_merch)])
        device_ids = np.array(
            [f"d_{u:08d}_{d}" for u in range(n_users) for d in range(d_per_user)]
        )

        user_home_country_idx = self._rng.integers(0, len(self._countries), size=n_users)
        merchant_country_idx = self._rng.integers(0, len(self._countries), size=n_merch)
        merchant_mcc_idx = self._rng.integers(0, len(self._mcc), size=n_merch)
        user_devices = np.arange(n_users * d_per_user).reshape(n_users, d_per_user)

        return GeneratorPopulation(
            user_ids=user_ids,
            merchant_ids=merchant_ids,
            device_ids=device_ids,
            user_home_country_idx=user_home_country_idx,
            user_devices=user_devices,
            merchant_country_idx=merchant_country_idx,
            merchant_mcc_idx=merchant_mcc_idx,
        )

    def next_batch(self, n: int) -> pd.DataFrame:
        if n <= 0:
            raise ValueError("batch size must be positive")
        cfg = self._cfg
        pop = self.population

        user_idx = self._rng.integers(0, pop.n_users, size=n)
        merchant_idx = self._rng.integers(0, pop.merchant_ids.shape[0], size=n)
        is_fraud = self._rng.random(n) < cfg.fraud_rate

        # Country: legitimate txns mostly home country; fraud often elsewhere.
        in_home = self._rng.random(n) < cfg.home_country_prob
        in_home = in_home & ~is_fraud  # fraud overrides — likely off-country
        home_country = pop.user_home_country_idx[user_idx]
        merch_country = pop.merchant_country_idx[merchant_idx]
        country_idx = np.where(in_home, home_country, merch_country)

        # Amounts: lognormal baseline; fraud multiplied.
        base_amt = self._rng.lognormal(
            mean=cfg.amount_lognorm_mu, sigma=cfg.amount_lognorm_sigma, size=n
        )
        amount = np.where(is_fraud, base_amt * cfg.fraud_amount_multiplier, base_amt)
        amount = np.maximum(amount, 0.01).round(2)

        # Devices: fraud pulls a random device from the global pool (account takeover).
        own_device_col = self._rng.integers(0, cfg.n_devices_per_user, size=n)
        own_device = pop.user_devices[user_idx, own_device_col]
        rogue_device = self._rng.integers(0, pop.device_ids.shape[0], size=n)
        device_idx = np.where(is_fraud, rogue_device, own_device)

        # Timestamps: monotonically increasing per call (microsecond granularity)
        ts_base = pd.Timestamp.now(tz=UTC).floor("us")
        ts = ts_base + pd.to_timedelta(np.arange(n), unit="us")

        countries = self._countries[country_idx]
        currencies = np.array([self._currencies_by_country[c] for c in countries])
        merchant_country = self._countries[merch_country]
        # mcc reflects merchant; fraud merchants behave the same — pattern is in amount/country
        mcc = self._mcc[pop.merchant_mcc_idx[merchant_idx]]

        start = int(self._counter)
        end = start + n
        self._counter = np.uint64(end)
        txn_ids = np.array([f"t_{i:016d}" for i in range(start, end)])

        return pd.DataFrame(
            {
                "txn_id": txn_ids,
                "user_id": pop.user_ids[user_idx],
                "merchant_id": pop.merchant_ids[merchant_idx],
                "amount": amount,
                "currency": currencies,
                "ts": ts,
                "country": countries,
                "merchant_country": merchant_country,
                "mcc": mcc,
                "device_id": pop.device_ids[device_idx],
                "is_fraud": is_fraud,
            }
        )

    def stream_json(self, batch_size: int) -> Iterator[tuple[bytes, bytes]]:
        """Yield (key, value) tuples ready for kafka.produce.

        key   = user_id encoded utf-8 (drives partitioning by user)
        value = JSON-serialized event (utf-8)
        """
        while True:
            df = self.next_batch(batch_size)
            df["ts"] = df["ts"].dt.strftime("%Y-%m-%dT%H:%M:%S.%f%z")
            df["amount"] = df["amount"].astype(str)
            records = df.to_dict(orient="records")
            for rec in records:
                key = rec["user_id"].encode("utf-8")
                value = json.dumps(rec, separators=(",", ":")).encode("utf-8")
                yield key, value
