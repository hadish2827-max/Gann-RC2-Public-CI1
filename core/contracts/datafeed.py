"""Typed boundary contract for market-data adapters.
This module defines transport-neutral data structures only.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from enum import Enum
import hashlib
import json
import math
from typing import Literal


class DataStatus(str, Enum):
    LIVE = "live"
    STALE = "stale"
    CRITICALLY_STALE = "critically_stale"
    OFFLINE = "offline"


class OHLCVIntegrity(str, Enum):
    VALID = "valid"
    SUSPECT = "suspect"
    INVALID = "invalid"
    UNKNOWN = "unknown"


class VolumeUnit(str, Enum):
    """Explicit volume denomination; RC2 accepts base-asset volume only."""

    BASE_ASSET = "base_asset"
    QUOTE_ASSET = "quote_asset"


DataFeedErrorType = Literal["network", "data"]


@dataclass(frozen=True, slots=True)
class Candle:
    """One candle; timestamp identifies opening time.

    volume=None means per-candle volume was not supplied. It is not zero.
    """

    timestamp: datetime
    open: float
    high: float
    low: float
    close: float
    volume: float | None
    is_complete: bool


def canonical_candle_snapshot_hash(
    candles: tuple[Candle, ...] | list[Candle],
    volume_unit: VolumeUnit | None = None,
) -> str:
    """Provider-neutral identity for normalized OHLCV candle values."""
    if not isinstance(candles, (list, tuple)):
        raise TypeError("candles_must_be_a_list_or_tuple")
    if volume_unit is not None and not isinstance(volume_unit, VolumeUnit):
        raise TypeError("volume_unit_must_be_VolumeUnit_or_None")
    items: list[dict[str, object]] = []
    for index, candle in enumerate(candles):
        if not isinstance(candle, Candle):
            raise TypeError(f"candle_{index}_must_be_Candle")
        timestamp = candle.timestamp
        if (not isinstance(timestamp, datetime) or timestamp.tzinfo is None
                or timestamp.utcoffset() is None):
            raise ValueError(f"candle_{index}_timestamp_must_be_timezone_aware")
        values = (candle.open, candle.high, candle.low, candle.close)
        if any(isinstance(value, bool) or not isinstance(value, (int, float))
               or not math.isfinite(float(value)) for value in values):
            raise ValueError(f"candle_{index}_ohlc_must_be_finite_numbers")
        if candle.volume is not None and (isinstance(candle.volume, bool)
                or not isinstance(candle.volume, (int, float))
                or not math.isfinite(float(candle.volume))):
            raise ValueError(f"candle_{index}_volume_must_be_finite_number_or_none")
        if type(candle.is_complete) is not bool:
            raise ValueError(f"candle_{index}_is_complete_must_be_boolean")
        items.append({
            "timestamp_utc": timestamp.astimezone(timezone.utc).isoformat(timespec="microseconds"),
            "open_hex": float(candle.open).hex(),
            "high_hex": float(candle.high).hex(),
            "low_hex": float(candle.low).hex(),
            "close_hex": float(candle.close).hex(),
            "volume_hex": None if candle.volume is None else float(candle.volume).hex(),
            "is_complete": candle.is_complete,
        })
    payload = {
        "schema_version": "rc2-canonical-candle-snapshot-v1",
        "volume_unit": volume_unit.value if volume_unit is not None else None,
        "candles": items,
    }
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    return "sha256:" + hashlib.sha256(encoded.encode("utf-8")).hexdigest()

@dataclass(frozen=True, slots=True)
class DataFeedResult:
    """Provider-neutral result; market and retrieval timestamps stay separate."""

    candles: tuple[Candle, ...] | None
    status: DataStatus
    last_received_at: datetime | None
    last_candle_close_time: datetime | None
    source: str
    ohlcv_integrity: OHLCVIntegrity
    data_hash: str | None = None
    volume_unit: VolumeUnit | None = None
    error: str | None = None
    error_type: DataFeedErrorType | None = None
    source_data_hash: str | None = None

    def __post_init__(self) -> None:
        """Defensively freeze the nested candle collection."""
        candles = self.candles
        if candles is None:
            if self.source_data_hash is None and self.data_hash is not None:
                object.__setattr__(self, "source_data_hash", self.data_hash)
            object.__setattr__(self, "data_hash", None)
            return
        if not isinstance(candles, (list, tuple)):
            raise TypeError("candles_must_be_a_list_or_tuple_of_Candle")
        snapshot = tuple(candles)
        if any(not isinstance(candle, Candle) for candle in snapshot):
            raise TypeError("candles_must_contain_only_Candle_instances")
        object.__setattr__(self, "candles", snapshot)
        canonical_hash = canonical_candle_snapshot_hash(snapshot, self.volume_unit)
        if self.source_data_hash is None and self.data_hash not in (None, canonical_hash):
            object.__setattr__(self, "source_data_hash", self.data_hash)
        object.__setattr__(self, "data_hash", canonical_hash)
