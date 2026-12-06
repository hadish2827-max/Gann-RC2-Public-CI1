"""Strict historical CSV import adapter for RC2 BTC/USDT candles.

Supports the 12-column Binance Spot kline CSV layout (headerless or with the
exact documented header). This adapter reads local files only: it performs no
network requests and never presents imported history as a live feed.
"""
from __future__ import annotations

import csv
from datetime import datetime, timedelta, timezone
import hashlib
import io
from pathlib import Path

from core.contracts.datafeed import (
    DataFeedResult,
    DataStatus,
    OHLCVIntegrity,
    VolumeUnit,
)
from adapters.market_data import ProviderDataError, parse_binance_klines


BINANCE_SPOT_KLINE_COLUMNS = (
    "open_time", "open", "high", "low", "close", "volume", "close_time",
    "quote_asset_volume", "number_of_trades", "taker_buy_base_asset_volume",
    "taker_buy_quote_asset_volume", "ignore",
)
_INTERVAL_MS = {"4H": 4 * 60 * 60 * 1000, "1D": 24 * 60 * 60 * 1000}
_INTERVAL_DURATION = {"4H": timedelta(hours=4), "1D": timedelta(days=1)}
_MICROSECOND_START_MS = 1_735_689_600_000  # 2025-01-01T00:00:00Z


class CSVImportError(ValueError):
    """Raised internally when a CSV file cannot represent RC2 market data."""


def _timestamp_to_ms(value: str, field: str) -> int:
    """Convert Binance Spot epoch milliseconds or microseconds to milliseconds.

    Binance's public Spot archive changed to microsecond timestamps from
    2025-01-01. Unit is inferred by decimal digit count; seconds and ambiguous
    formats are rejected.
    """
    token = value.strip()
    if not token.isdigit():
        raise CSVImportError(f"{field} must be an unsigned epoch timestamp.")
    if len(token) == 13:
        return int(token)
    if len(token) == 16:
        return int(token) // 1000
    raise CSVImportError(
        f"{field} must use 13-digit milliseconds or 16-digit microseconds."
    )


def _normalise_rows(text: str) -> list[list[str]]:
    reader = csv.reader(io.StringIO(text, newline=""))
    rows = [
        [cell.strip() for cell in row]
        for row in reader
        if row and any(cell.strip() for cell in row)
    ]
    if rows and tuple(cell.lower() for cell in rows[0]) == BINANCE_SPOT_KLINE_COLUMNS:
        rows = rows[1:]
    if not rows:
        raise CSVImportError("CSV contains no candle rows.")
    return rows


class CSVDataAdapter:
    """Load a local Binance Spot BTCUSDT 4h/1d kline CSV as offline history.

    The reference_market value is explicit provenance supplied by the caller.
    It defaults to unavailable; a CSV file's contents alone do not prove origin.
    """

    source = "csv"

    def __init__(
        self,
        path: str | Path,
        *,
        reference_market: str = "unavailable",
    ) -> None:
        if reference_market not in {"binance", "unavailable"}:
            raise ValueError("reference_market must be 'binance' or 'unavailable'.")
        self.path = Path(path)
        self.reference_market = reference_market

    def fetch(self, symbol: str, timeframe: str) -> DataFeedResult:
        """Satisfy the provider protocol while always reporting imported data offline."""
        return self.load(symbol, timeframe, now=datetime.now(timezone.utc))

    def load(
        self,
        symbol: str,
        timeframe: str,
        *,
        now: datetime,
    ) -> DataFeedResult:
        """Read, validate, and normalize the configured CSV file."""
        if not isinstance(now, datetime) or now.tzinfo is None or now.utcoffset() is None:
            raise TypeError("now must be a timezone-aware datetime")
        current = now.astimezone(timezone.utc)

        if symbol != "BTC/USDT":
            return self._error_feed(
                current, "CSVDataAdapter only supports BTC/USDT.", None
            )
        if timeframe not in _INTERVAL_MS:
            return self._error_feed(
                current, "CSVDataAdapter only supports 4H and 1D.", None
            )

        try:
            raw = self.path.read_bytes()
        except OSError as exc:
            return self._error_feed(
                current, f"Unable to read CSV file: {exc.__class__.__name__}.", None
            )

        digest = hashlib.sha256(raw).hexdigest()
        try:
            text = raw.decode("utf-8-sig")
            source_rows = _normalise_rows(text)
            normalized: list[list[str | int]] = []
            interval_ms = _INTERVAL_MS[timeframe]

            for row_number, row in enumerate(source_rows, start=1):
                if len(row) != 12:
                    raise CSVImportError(
                        f"Row {row_number} must contain exactly 12 Binance Spot kline fields."
                    )
                open_token = row[0].strip()
                close_token = row[6].strip()
                if len(open_token) != len(close_token):
                    raise CSVImportError(
                        f"Row {row_number} open_time and close_time use different timestamp units."
                    )
                if not open_token.isascii() or not close_token.isascii():
                    raise CSVImportError(
                        f"Row {row_number} timestamps must use ASCII digits."
                    )
                open_ms = _timestamp_to_ms(open_token, f"row {row_number} open_time")
                close_ms = _timestamp_to_ms(close_token, f"row {row_number} close_time")
                expected_digits = 16 if open_ms >= _MICROSECOND_START_MS else 13
                if len(open_token) != expected_digits:
                    raise CSVImportError(
                        f"Row {row_number} timestamp unit does not match Binance Spot's 2025-01-01 unit change."
                    )
                if expected_digits == 16:
                    # Binance Spot microsecond close_time is the final
                    # microsecond of the candle (..999999), unlike open_time.
                    if int(open_token) % 1000 != 0:
                        raise CSVImportError(
                            f"Row {row_number} microsecond open_time must be millisecond-aligned."
                        )
                    if int(close_token) % 1000 != 999:
                        raise CSVImportError(
                            f"Row {row_number} microsecond close_time must end at the final microsecond."
                        )
                if open_ms % interval_ms != 0:
                    raise CSVImportError(
                        f"Row {row_number} open_time is not aligned to UTC {timeframe}."
                    )
                normalized.append([
                    open_ms, row[1], row[2], row[3], row[4], row[5],
                    close_ms, row[7], row[8], row[9], row[10], row[11],
                ])

            candles = parse_binance_klines(
                normalized, timeframe=timeframe.lower(), now=current
            )
            # A public archive may include the currently forming kline. Keep
            # every validated completed candle, but never let an incomplete
            # tail invalidate the usable historical prefix or move its close
            # timestamp into the future.
            candles = [candle for candle in candles if candle.is_complete]
            if not candles:
                raise CSVImportError("CSV contains no completed candles.")

            last_close = candles[-1].timestamp + _INTERVAL_DURATION[timeframe]
            return DataFeedResult(
                candles=candles,
                status=DataStatus.OFFLINE,
                last_received_at=current,
                last_candle_close_time=last_close,
                source=self.source,
                ohlcv_integrity=OHLCVIntegrity.VALID,
                source_data_hash=digest,
                volume_unit=VolumeUnit.BASE_ASSET,
                error=None,
                error_type=None,
            )
        except (UnicodeDecodeError, csv.Error, CSVImportError, ProviderDataError) as exc:
            return self._error_feed(current, str(exc), digest)

    def _error_feed(
        self,
        received_at: datetime,
        message: str,
        source_data_hash: str | None,
    ) -> DataFeedResult:
        return DataFeedResult(
            candles=None,
            status=DataStatus.OFFLINE,
            last_received_at=received_at,
            last_candle_close_time=None,
            source=self.source,
            ohlcv_integrity=OHLCVIntegrity.UNKNOWN,
            source_data_hash=source_data_hash,
            volume_unit=None,
            error=message,
            error_type="data",
        )
