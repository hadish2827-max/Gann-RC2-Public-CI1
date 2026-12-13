"""Isolated, read-only Gate.io Spot adapter for the RC2 canonical candle contract.

Gate.io REST rows are interpreted using the empirically observed eight-field
layout:
[timestamp_seconds, quote_volume, close, high, low, open, base_volume, is_closed].

The final field is mapped to Candle.is_complete only in this adapter. This
module is deliberately not wired into MarketDataRuntime/provider selection.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import hashlib
import json
import math
from collections.abc import Sequence
from typing import Any, Literal

import httpx

from core.contracts.datafeed import (
    Candle, DataFeedResult, DataStatus, OHLCVIntegrity, VolumeUnit,
)

GATEIO_SPOT_API = "https://api.gateio.ws"
GATEIO_CANDLE_PATH = "/api/v4/spot/candlesticks"
SUPPORTED_SYMBOL = "BTC/USDT"
GATEIO_PAIR = "BTC_USDT"
_INTERVALS: dict[str, tuple[str, int, timedelta]] = {
    "4H": ("4h", 4 * 60 * 60, timedelta(hours=4)),
    "1D": ("1d", 24 * 60 * 60, timedelta(days=1)),
}
_MAX_LIMIT = 1000
_MAX_UNIX_TIMESTAMP_SECONDS = 253402300799


class GateIOTransportError(RuntimeError):
    """The public Gate.io endpoint could not be reached."""


class GateIOAPIError(RuntimeError):
    """Gate.io returned a non-success HTTP response."""


@dataclass(frozen=True, slots=True)
class GateIOHistoryResult:
    """Bounded history result; pagination completion is not gap-free coverage."""

    symbol: Literal["BTC/USDT"]
    market: Literal["BTC_USDT"]
    timeframe: Literal["4H", "1D"]
    candles: tuple[Candle, ...]
    retrieved_at: datetime
    pages_fetched: int
    pagination_complete: bool
    volume_unit: Literal[VolumeUnit.BASE_ASSET] = VolumeUnit.BASE_ASSET
    source: Literal["gateio"] = "gateio"


class GateIODataError(ValueError):
    """A Gate.io response cannot safely represent the canonical candle contract."""


def _utc_now(now: datetime) -> datetime:
    if not isinstance(now, datetime) or now.tzinfo is None or now.utcoffset() is None:
        raise TypeError("now must be a timezone-aware datetime")
    return now.astimezone(timezone.utc)


def _number(value: Any, field: str) -> float:
    if isinstance(value, bool):
        raise GateIODataError(f"{field} must be numeric, not boolean")
    try:
        result = float(value)
    except (TypeError, ValueError, OverflowError) as exc:
        raise GateIODataError(f"{field} is not numeric") from exc
    if not math.isfinite(result):
        raise GateIODataError(f"{field} must be finite")
    return result


def _timestamp_seconds(value: Any, field: str) -> int:
    if isinstance(value, bool):
        raise GateIODataError(f"{field} must be an integer Unix-seconds timestamp")
    if isinstance(value, int):
        timestamp = value
    elif isinstance(value, str):
        text = value.strip()
        if not text.isascii() or not text.isdigit() or len(text) > 12:
            raise GateIODataError(f"{field} must be a bounded integer Unix-seconds timestamp")
        timestamp = int(text)
    else:
        raise GateIODataError(f"{field} must be an integer Unix-seconds timestamp")
    if not 0 <= timestamp <= _MAX_UNIX_TIMESTAMP_SECONDS:
        raise GateIODataError(f"{field} is outside the supported Unix-seconds range")
    return timestamp


def _completion_flag(value: Any, field: str) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        normalized = value.strip().lower()
        if normalized == "true":
            return True
        if normalized == "false":
            return False
    raise GateIODataError(f"{field} must be a boolean true/false value")


def _validate_ohlc(open_: float, high: float, low: float, close: float) -> None:
    if min(open_, high, low, close) <= 0:
        raise GateIODataError("OHLC prices must be greater than zero")
    if high < max(open_, low, close):
        raise GateIODataError("high is inconsistent with open, low, or close")
    if low > min(open_, high, close):
        raise GateIODataError("low is inconsistent with open, high, or close")


def parse_gateio_candlesticks(
    rows: Sequence[Sequence[Any]], *, timeframe: str, now: datetime,
) -> list[Candle]:
    """Normalize Gate.io's observed eight-field Spot candle layout.

    Gate.io timestamps identify candle opening time. Field 6 is base-asset
    volume; field 1 is quote turnover and is intentionally not used as volume.
    Field 7 is the empirically accepted completion flag.
    """
    if timeframe not in _INTERVALS:
        raise GateIODataError("GateIODataAdapter supports only 4H and 1D")
    _utc_now(now)  # Validate the caller's clock even though the exchange flag is authoritative.
    _, interval_seconds, _duration = _INTERVALS[timeframe]
    if not isinstance(rows, Sequence) or isinstance(rows, (str, bytes)):
        raise GateIODataError("Gate.io candle payload must be a sequence")

    candles: list[Candle] = []
    previous_timestamp: datetime | None = None
    for index, row in enumerate(rows):
        if not isinstance(row, Sequence) or isinstance(row, (str, bytes)) or len(row) != 8:
            raise GateIODataError(f"Gate.io candle row {index} must contain exactly 8 fields")

        open_seconds = _timestamp_seconds(row[0], f"row {index} timestamp")
        if open_seconds % interval_seconds:
            raise GateIODataError(f"row {index} timestamp is not aligned to {timeframe}")
        try:
            timestamp = datetime.fromtimestamp(open_seconds, tz=timezone.utc)
        except (OverflowError, OSError, ValueError) as exc:
            raise GateIODataError(f"row {index} timestamp is outside the supported datetime range") from exc

        # Field 1 is quote turnover; validate it but never assign it to Candle.volume.
        quote_turnover = _number(row[1], f"row {index} quote turnover")
        close = _number(row[2], f"row {index} close")
        high = _number(row[3], f"row {index} high")
        low = _number(row[4], f"row {index} low")
        open_ = _number(row[5], f"row {index} open")
        base_volume = _number(row[6], f"row {index} base volume")
        is_complete = _completion_flag(row[7], f"row {index} completion flag")

        if quote_turnover < 0 or base_volume < 0:
            raise GateIODataError("Gate.io quote turnover and base volume must not be negative")
        _validate_ohlc(open_, high, low, close)
        if previous_timestamp is not None:
            if timestamp == previous_timestamp:
                raise GateIODataError("duplicate candle opening timestamp")
            if timestamp < previous_timestamp:
                raise GateIODataError("candles are not in chronological order")
        candles.append(Candle(
            timestamp=timestamp, open=open_, high=high, low=low,
            close=close, volume=base_volume, is_complete=is_complete,
        ))
        previous_timestamp = timestamp
    return candles


class GateIODataAdapter:
    """Read-only Gate.io Spot adapter, isolated from RC2 runtime selection."""

    source = "gateio"
    market = GATEIO_PAIR

    def __init__(
        self, *, timeout: float = 10.0,
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        if (isinstance(timeout, bool) or not isinstance(timeout, (int, float))
                or not math.isfinite(timeout) or timeout <= 0):
            raise ValueError("timeout must be a finite positive number of seconds")
        self._client = httpx.Client(
            base_url=GATEIO_SPOT_API, timeout=float(timeout),
            transport=transport, follow_redirects=False,
        )

    def close(self) -> None:
        self._client.close()

    def __enter__(self) -> "GateIODataAdapter":
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        self.close()

    @staticmethod
    def _validate_market(symbol: str, timeframe: str) -> None:
        if symbol != SUPPORTED_SYMBOL:
            raise ValueError("GateIODataAdapter only supports BTC/USDT")
        if timeframe not in _INTERVALS:
            raise ValueError("GateIODataAdapter only supports 4H and 1D")

    def _get_rows(self, params: dict[str, Any]) -> tuple[list[Any], datetime]:
        try:
            response = self._client.get(GATEIO_CANDLE_PATH, params=params)
        except httpx.HTTPError as exc:
            raise GateIOTransportError(f"Gate.io request failed: {exc}") from exc
        if response.status_code != 200:
            raise GateIOAPIError(f"Gate.io HTTP {response.status_code}")
        try:
            payload = response.json()
        except ValueError as exc:
            raise GateIODataError("Gate.io returned invalid JSON") from exc
        if not isinstance(payload, list):
            raise GateIODataError("Gate.io candle response must be a JSON array")
        return payload, datetime.now(timezone.utc)

    def fetch(self, symbol: str, timeframe: str, *, now: datetime | None = None) -> DataFeedResult:
        """Fetch recent candles and return completed candles only."""
        self._validate_market(symbol, timeframe)
        current = _utc_now(now or datetime.now(timezone.utc))
        interval, _, duration = _INTERVALS[timeframe]
        try:
            rows, received_at = self._get_rows({
                "currency_pair": GATEIO_PAIR, "interval": interval, "limit": _MAX_LIMIT,
            })
            parsed = parse_gateio_candlesticks(rows, timeframe=timeframe, now=current)
        except GateIOTransportError as exc:
            return self._error_feed(current, str(exc), "network")
        except GateIOAPIError as exc:
            status = int(str(exc).rsplit(" ", 1)[-1])
            kind = "network" if status in {408, 425, 429} or status >= 500 else "data"
            return self._error_feed(current, str(exc), kind)
        except (GateIODataError, ValueError) as exc:
            return self._error_feed(current, str(exc), "data")

        completed = [item for item in parsed if item.is_complete]
        if not completed:
            return self._error_feed(current, "Gate.io returned no completed candles.", "data")
        last_close = completed[-1].timestamp + duration
        # Provisional status only. Shared DataFeedService owns freshness policy.
        status = DataStatus.LIVE

        canonical = [
            [item.timestamp.isoformat(), item.open, item.high, item.low,
             item.close, item.volume, item.is_complete]
            for item in completed
        ]
        data_hash = hashlib.sha256(
            json.dumps(canonical, separators=(",", ":"), ensure_ascii=True).encode("utf-8")
        ).hexdigest()
        return DataFeedResult(
            candles=completed, status=status, last_received_at=received_at,
            last_candle_close_time=last_close, source=self.source,
            ohlcv_integrity=OHLCVIntegrity.VALID, data_hash=data_hash,
            volume_unit=VolumeUnit.BASE_ASSET, error=None, error_type=None,
        )

    def _error_feed(
        self, received_at: datetime, message: str, error_type: Literal["network", "data"],
    ) -> DataFeedResult:
        return DataFeedResult(
            candles=None, status=DataStatus.OFFLINE, last_received_at=received_at,
            last_candle_close_time=None, source=self.source,
            ohlcv_integrity=OHLCVIntegrity.UNKNOWN, volume_unit=None,
            error=message, error_type=error_type,
        )

    def fetch_history(
        self, symbol: str, timeframe: str, *,
        start_time: int, end_time: int, max_pages: int = 10,
        now: datetime | None = None,
    ) -> GateIOHistoryResult:
        """Fetch a bounded range using Gate.io from/to windows.

        Requests are split into windows of at most 1000 expected intervals.
        Empty windows are retained as gaps; no candles are synthesized.
        """
        self._validate_market(symbol, timeframe)
        if any(isinstance(v, bool) or not isinstance(v, int) or v < 0
               for v in (start_time, end_time)):
            raise ValueError("start_time and end_time must be non-negative integer Unix seconds")
        interval, interval_seconds, duration = _INTERVALS[timeframe]
        if start_time > end_time:
            raise ValueError("start_time must not be later than end_time")
        if start_time % interval_seconds or end_time % interval_seconds:
            raise ValueError("history bounds must align to the requested timeframe")
        if isinstance(max_pages, bool) or not isinstance(max_pages, int) or not 1 <= max_pages <= 100:
            raise ValueError("max_pages must be an integer between 1 and 100")
        current = _utc_now(now or datetime.now(timezone.utc))
        collected: list[Candle] = []
        pages = 0
        cursor = start_time
        pagination_complete = False
        retrieved_at = current

        while cursor <= end_time and pages < max_pages:
            window_end = min(end_time, cursor + (1000 - 1) * interval_seconds)
            rows, retrieved_at = self._get_rows({
                "currency_pair": GATEIO_PAIR, "interval": interval,
                "from": cursor, "to": window_end,
            })
            page = parse_gateio_candlesticks(rows, timeframe=timeframe, now=current)
            pages += 1
            if len(page) > 1000:
                raise GateIODataError("Gate.io returned more than 1000 candles for one history window")
            for candle in page:
                if candle.timestamp.timestamp() < cursor or candle.timestamp.timestamp() > window_end:
                    raise GateIODataError("Gate.io returned a candle outside the requested history window")
                if collected and candle.timestamp <= collected[-1].timestamp:
                    raise GateIODataError("duplicate or out-of-order candle across history windows")
                collected.append(candle)
            cursor = window_end + interval_seconds
        pagination_complete = cursor > end_time
        completed = tuple(c for c in collected if c.is_complete)
        return GateIOHistoryResult(
            symbol=SUPPORTED_SYMBOL, market=GATEIO_PAIR, timeframe=timeframe,
            candles=completed, retrieved_at=retrieved_at, pages_fetched=pages,
            pagination_complete=pagination_complete,
        )
