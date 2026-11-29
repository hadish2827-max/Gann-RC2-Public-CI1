"""Typed boundary contract for market-data adapters.
This module defines transport-neutral data structures only.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from enum import Enum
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


@dataclass(frozen=True, slots=True)
class DataFeedResult:
    """Provider-neutral result; market and retrieval timestamps stay separate."""

    candles: list[Candle] | None
    status: DataStatus
    last_received_at: datetime | None
    last_candle_close_time: datetime | None
    source: str
    ohlcv_integrity: OHLCVIntegrity
    data_hash: str | None = None
    volume_unit: VolumeUnit | None = None
    error: str | None = None
    error_type: DataFeedErrorType | None = None
