"""Strict, transport-neutral normalization of provider candle payloads.

CoinGecko's coin-level OHLC endpoint returns OHLC only. Its Market Chart
total_volumes series is not per-candle volume and must not be inserted into
RC2 Candle.volume. CoinGecko rows therefore normalize to OHLCPoint, not Candle.

Binance Spot klines include base-asset volume and can be normalized to Candle
for validation/reference use only. No HTTP, retry, cache, or freshness policy
lives in this module.
"""
from __future__ import annotations

import math
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Literal

from core.contracts.datafeed import Candle

Timeframe = Literal["4h", "1d"]
_TIMEFRAME_DURATION = {"4h": timedelta(hours=4), "1d": timedelta(days=1)}
_BINANCE_INTERVAL_MS = {"4h": 4 * 60 * 60 * 1000, "1d": 24 * 60 * 60 * 1000}


class ProviderDataError(ValueError):
    """Raised when a provider payload cannot safely represent market data."""


@dataclass(frozen=True, slots=True)
class OHLCPoint:
    """CoinGecko OHLC point without volume; not interchangeable with Candle."""

    timestamp: datetime
    open: float
    high: float
    low: float
    close: float
    is_complete: bool
    provider_close_time_ms: int | None = None


@dataclass(frozen=True, slots=True)
class OHLCDifference:
    """Raw CoinGecko-minus-Binance price differences; no pass threshold implied."""

    timestamp: datetime
    open_difference: float
    high_difference: float
    low_difference: float
    close_difference: float


@dataclass(frozen=True, slots=True)
class ProviderOHLCComparison:
    """Timestamp-aligned comparison without a provider-verification decision."""

    matched: tuple[OHLCDifference, ...]
    coingecko_only: tuple[datetime, ...]
    binance_only: tuple[datetime, ...]


def _utc_now(now: datetime) -> datetime:
    if not isinstance(now, datetime) or now.tzinfo is None or now.utcoffset() is None:
        raise TypeError("now must be a timezone-aware datetime")
    return now.astimezone(timezone.utc)


def _number(value: Any, field: str) -> float:
    if isinstance(value, bool):
        raise ProviderDataError(f"{field} must be numeric, not boolean")
    try:
        result = float(value)
    except (TypeError, ValueError, OverflowError) as exc:
        raise ProviderDataError(f"{field} is not numeric") from exc
    if not math.isfinite(result):
        raise ProviderDataError(f"{field} must be finite")
    return result


def _timestamp_ms(value: Any, field: str) -> int:
    """Parse epoch milliseconds without a float round-trip."""
    if type(value) is int:
        numeric = value
    elif (
        isinstance(value, str)
        and value
        and value.isascii()
        and value.isdigit()
    ):
        numeric = int(value)
    else:
        raise ProviderDataError(
            f"{field} must be supplied as an integer or an ASCII digit string; "
            "floating-point timestamps are rejected to prevent precision loss"
        )
    if numeric < 0:
        raise ProviderDataError(f"{field} must be a non-negative integer millisecond timestamp")
    return numeric


_EPOCH_UTC = datetime(1970, 1, 1, tzinfo=timezone.utc)


def datetime_from_epoch_ms(value: int, field: str = "timestamp") -> datetime:
    """Convert integer epoch milliseconds without dividing through float."""
    if type(value) is not int or value < 0:
        raise ProviderDataError(f"{field} must be a non-negative integer millisecond timestamp")
    seconds, remaining_milliseconds = divmod(value, 1_000)
    try:
        return _EPOCH_UTC + timedelta(
            seconds=seconds, milliseconds=remaining_milliseconds
        )
    except OverflowError as exc:
        raise ProviderDataError(f"{field} is outside the supported datetime range") from exc


def datetime_to_epoch_ms(value: datetime, field: str = "timestamp") -> int:
    """Convert an aware datetime to epoch milliseconds using integer arithmetic."""
    current = _utc_now(value)
    delta = current - _EPOCH_UTC
    return (
        delta.days * 86_400_000
        + delta.seconds * 1_000
        + delta.microseconds // 1_000
    )


def _validate_ohlc(open_: float, high: float, low: float, close: float) -> None:
    if min(open_, high, low, close) <= 0:
        raise ProviderDataError("OHLC prices must be greater than zero")
    if high < max(open_, low, close):
        raise ProviderDataError("high is inconsistent with open, low, or close")
    if low > min(open_, high, close):
        raise ProviderDataError("low is inconsistent with open, high, or close")


def _ensure_ordered_unique(items: list[Any]) -> list[Any]:
    """Collapse adjacent exact duplicates; quarantine conflicting or regressing rows.

    The candle identity is its opening timestamp at the caller's symbol/timeframe
    boundary. Repeated identical OHLCV payloads are idempotent. A different
    payload for the same timestamp is a data conflict and is never auto-selected.
    """
    result: list[Any] = []
    previous = None
    for item in items:
        if previous is not None and item.timestamp < previous.timestamp:
            raise ProviderDataError("candles are not in chronological order")
        if previous is not None and item.timestamp == previous.timestamp:
            if item == previous:
                # Exact duplicate of the immediately preceding candle: keep one.
                continue
            raise ProviderDataError(
                "conflicting candle payloads share the same opening timestamp"
            )
        result.append(item)
        previous = item
    return result


def parse_coingecko_ohlc(
    rows: Sequence[Sequence[Any]], *, timeframe: Timeframe, now: datetime
) -> list[OHLCPoint]:
    """Normalize [close_timestamp_ms, open, high, low, close], without volume."""
    if timeframe not in _TIMEFRAME_DURATION:
        raise ProviderDataError(f"unsupported RC2 timeframe: {timeframe!r}")
    current = _utc_now(now)
    if not isinstance(rows, Sequence) or isinstance(rows, (str, bytes)):
        raise ProviderDataError("CoinGecko OHLC payload must be a sequence")
    duration = _TIMEFRAME_DURATION[timeframe]
    points: list[OHLCPoint] = []
    for index, row in enumerate(rows):
        if not isinstance(row, Sequence) or isinstance(row, (str, bytes)) or len(row) != 5:
            raise ProviderDataError(f"OHLC row {index} must contain exactly five values")
        close_ms = _timestamp_ms(row[0], f"OHLC row {index} close timestamp")
        close_time = datetime_from_epoch_ms(close_ms, f"OHLC row {index} close timestamp")
        open_ = _number(row[1], f"OHLC row {index} open")
        high = _number(row[2], f"OHLC row {index} high")
        low = _number(row[3], f"OHLC row {index} low")
        close = _number(row[4], f"OHLC row {index} close")
        _validate_ohlc(open_, high, low, close)
        points.append(OHLCPoint(
            timestamp=close_time - duration, open=open_, high=high, low=low,
            close=close, is_complete=close_time <= current,
            provider_close_time_ms=close_ms,
        ))
    ordered = _ensure_ordered_unique(points)
    for previous, current_point in zip(ordered, ordered[1:]):
        if current_point.timestamp - previous.timestamp != duration:
            raise ProviderDataError(
                "CoinGecko OHLC timestamps do not match requested timeframe"
            )
    return ordered


def parse_binance_klines(
    rows: Sequence[Sequence[Any]], *, timeframe: Timeframe, now: datetime
) -> list[Candle]:
    """Normalize Binance Spot kline rows; volume is the provider's base volume."""
    if timeframe not in _BINANCE_INTERVAL_MS:
        raise ProviderDataError(f"unsupported RC2 timeframe: {timeframe!r}")
    current_ms = datetime_to_epoch_ms(_utc_now(now), "now")
    expected_duration_ms = _BINANCE_INTERVAL_MS[timeframe]
    if not isinstance(rows, Sequence) or isinstance(rows, (str, bytes)):
        raise ProviderDataError("Binance kline payload must be a sequence")
    candles: list[Candle] = []
    for index, row in enumerate(rows):
        if not isinstance(row, Sequence) or isinstance(row, (str, bytes)) or len(row) != 12:
            raise ProviderDataError(f"Binance kline row {index} must contain exactly 12 fields")
        open_time = _timestamp_ms(row[0], f"kline row {index} open time")
        close_time = _timestamp_ms(row[6], f"kline row {index} close time")
        expected_close_time = open_time + expected_duration_ms - 1
        if not open_time <= close_time <= expected_close_time:
            raise ProviderDataError(
                f"kline row {index} close time is outside the {timeframe} interval"
            )
        open_ = _number(row[1], f"kline row {index} open")
        high = _number(row[2], f"kline row {index} high")
        low = _number(row[3], f"kline row {index} low")
        close = _number(row[4], f"kline row {index} close")
        volume = _number(row[5], f"kline row {index} base volume")
        quote_volume = _number(row[7], f"kline row {index} quote volume")
        raw_trade_count = row[8]
        if type(raw_trade_count) is int:
            trade_count = raw_trade_count
        elif (
            isinstance(raw_trade_count, str)
            and raw_trade_count
            and raw_trade_count.isascii()
            and raw_trade_count.isdigit()
        ):
            trade_count = int(raw_trade_count)
        else:
            raise ProviderDataError(
                f"kline row {index} trade count must be a non-negative integer"
            )
        if trade_count < 0:
            raise ProviderDataError(
                f"kline row {index} trade count must be a non-negative integer"
            )
        taker_buy_base_volume = _number(
            row[9], f"kline row {index} taker-buy base volume"
        )
        taker_buy_quote_volume = _number(
            row[10], f"kline row {index} taker-buy quote volume"
        )
        _validate_ohlc(open_, high, low, close)
        if volume < 0 or quote_volume < 0:
            raise ProviderDataError("base and quote volumes must not be negative")
        if trade_count == 0 and (volume != 0 or quote_volume != 0):
            raise ProviderDataError(
                f"kline row {index} has non-zero volume but zero trades"
            )
        if trade_count > 0 and (volume <= 0 or quote_volume <= 0):
            raise ProviderDataError(
                f"kline row {index} has trades but zero total volume"
            )
        if taker_buy_base_volume < 0 or taker_buy_quote_volume < 0:
            raise ProviderDataError("taker-buy volumes must not be negative")
        # Taker-buy quantities are subsets of the corresponding total volume.
        # A tiny relative tolerance only absorbs float representation noise.
        tolerance = 1e-12
        if taker_buy_base_volume > volume * (1.0 + tolerance) + tolerance:
            raise ProviderDataError(
                f"kline row {index} taker-buy base volume exceeds total base volume"
            )
        if taker_buy_quote_volume > quote_volume * (1.0 + tolerance) + tolerance:
            raise ProviderDataError(
                f"kline row {index} taker-buy quote volume exceeds total quote volume"
            )
        candles.append(Candle(
            timestamp=datetime_from_epoch_ms(open_time, f"kline row {index} open time"),
            open=open_, high=high, low=low, close=close, volume=volume,
            is_complete=current_ms > expected_close_time,
            provider_open_time_ms=open_time,
            provider_close_time_ms=close_time,
        ))
    return _ensure_ordered_unique(candles)


def compare_coingecko_with_binance(
    coingecko_points: Sequence[OHLCPoint], binance_candles: Sequence[Candle]
) -> ProviderOHLCComparison:
    """Return raw OHLC deltas for exact opening-time matches; no tolerance."""
    cg_items = _ensure_ordered_unique(list(coingecko_points))
    bn_items = _ensure_ordered_unique(list(binance_candles))
    cg_by_time = {item.timestamp: item for item in cg_items}
    bn_by_time = {item.timestamp: item for item in bn_items}
    common = sorted(cg_by_time.keys() & bn_by_time.keys())
    matched = tuple(OHLCDifference(
        timestamp=timestamp,
        open_difference=cg_by_time[timestamp].open - bn_by_time[timestamp].open,
        high_difference=cg_by_time[timestamp].high - bn_by_time[timestamp].high,
        low_difference=cg_by_time[timestamp].low - bn_by_time[timestamp].low,
        close_difference=cg_by_time[timestamp].close - bn_by_time[timestamp].close,
    ) for timestamp in common)
    return ProviderOHLCComparison(
        matched=matched,
        coingecko_only=tuple(sorted(cg_by_time.keys() - bn_by_time.keys())),
        binance_only=tuple(sorted(bn_by_time.keys() - cg_by_time.keys())),
    )
