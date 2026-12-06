"""Binance Spot BTCUSDT live and reference adapter for RC2.

The fetch() interface returns the primary DataFeedResult. fetch_reference()
remains available for controlled cross-provider diagnostics. Both use public
Binance Spot klines and base-asset BTC volume (field 5).
"""
from __future__ import annotations

import hashlib
import json
import re
import threading
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Literal

import httpx

from adapters.market_data import (
    ProviderDataError,
    datetime_to_epoch_ms,
    parse_binance_klines,
)
from core.contracts.datafeed import (
    Candle,
    DataFeedResult,
    DataStatus,
    OHLCVIntegrity,
    ProviderResponseProvenance,
    VolumeUnit,
    ReceiptTimeAttestation,
)
from services.trusted_receipt_time import (
    TrustedReceiptTimeAnchor,
    TrustedReceiptTimeError,
    project_trusted_receipt_time,
)


BINANCE_SPOT_API = "https://api.binance.com"
BINANCE_KLINES_PATH = "/api/v3/klines"
_SUPPORTED_MARKET = "BTC/USDT"
_INTERVALS: dict[str, tuple[str, int]] = {
    "4H": ("4h", 4 * 60 * 60 * 1000),
    "1D": ("1d", 24 * 60 * 60 * 1000),
}
_MAX_LIMIT = 1000


class BinanceTransportError(RuntimeError):
    """The public Binance endpoint could not be reached."""


class BinanceAPIError(RuntimeError):
    """Binance returned a non-success HTTP response, retaining response identity."""

    def __init__(
        self, message: str, *,
        provenance: ProviderResponseProvenance | None = None,
        receipt_time_attestation: ReceiptTimeAttestation | None = None,
    ) -> None:
        super().__init__(message)
        self.provenance = provenance
        self.receipt_time_attestation = receipt_time_attestation


class BinanceTrustedTimeError(RuntimeError):
    """A provider response could not be assigned a valid trusted receipt time."""

    def __init__(
        self, message: str, *,
        provenance: ProviderResponseProvenance,
    ) -> None:
        super().__init__(message)
        self.provenance = provenance


class BinanceResponseDataError(ProviderDataError):
    """A successful HTTP response contained unusable market-data content."""

    def __init__(
        self, message: str, *,
        provenance: ProviderResponseProvenance,
    ) -> None:
        super().__init__(message)
        self.provenance = provenance


@dataclass(frozen=True, slots=True)
class BinanceReferenceResult:
    """A page of normalized candles used by the live feed wrapper or diagnostics."""

    symbol: Literal["BTC/USDT"]
    market: Literal["BTCUSDT"]
    timeframe: Literal["4H", "1D"]
    candles: tuple[Candle, ...]
    retrieved_at: datetime
    volume_unit: Literal[VolumeUnit.BASE_ASSET] = VolumeUnit.BASE_ASSET
    source: Literal["binance"] = "binance"
    reference_only: Literal[True] = True
    provenance: ProviderResponseProvenance | None = None
    receipt_time_attestation: ReceiptTimeAttestation | None = None


@dataclass(frozen=True, slots=True)
class BinanceHistoryResult:
    """Explicitly bounded multi-page history result."""

    symbol: Literal["BTC/USDT"]
    market: Literal["BTCUSDT"]
    timeframe: Literal["4H", "1D"]
    candles: tuple[Candle, ...]
    retrieved_at: datetime
    pages_fetched: int
    pagination_complete: bool
    volume_unit: Literal[VolumeUnit.BASE_ASSET] = VolumeUnit.BASE_ASSET
    source: Literal["binance"] = "binance"
    page_provenance: tuple[ProviderResponseProvenance, ...] = ()


class BinanceDataAdapter:
    """Primary live BTCUSDT Spot feed adapter for RC2.

    Public klines use base-asset BTC volume (field 5). The live fetch() path
    retrieves one page (up to 1000 candles); fetch_history() is a separate,
    explicitly bounded pagination interface. Offline fallback and cache
    policy belong to MarketDataService.
    """

    source = "binance"
    market = "BTCUSDT"

    def __init__(self, *, timeout: float = 10.0,
                 transport: httpx.BaseTransport | None = None,
                 monotonic_ns=time.monotonic_ns) -> None:
        if isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or timeout <= 0:
            raise ValueError("timeout must be a positive number of seconds")
        self._client = httpx.Client(
            base_url=BINANCE_SPOT_API,
            timeout=float(timeout),
            transport=transport,
            follow_redirects=False,
        )
        self._request_lock = threading.Lock()
        self._blocked_by_418 = False
        self._monotonic_ns = monotonic_ns
        self._receipt_time_anchor: TrustedReceiptTimeAnchor | None = None

    def set_receipt_time_anchor(
        self, anchor: TrustedReceiptTimeAnchor | None
    ) -> None:
        """Set the one-request trusted-time anchor under the transport lock."""
        if anchor is not None and not isinstance(anchor, TrustedReceiptTimeAnchor):
            raise TypeError("anchor must be TrustedReceiptTimeAnchor or None")
        with self._request_lock:
            self._receipt_time_anchor = anchor

    @property
    def blocked_by_418(self) -> bool:
        """Whether Binance returned HTTP 418 and requests remain manually blocked."""
        return self._blocked_by_418

    def clear_418_block_after_manual_review(self, *, confirmed: bool) -> None:
        """Clear the 418 circuit breaker only after an explicit human confirmation."""
        if confirmed is not True:
            raise ValueError("Manual confirmation is required to clear an HTTP 418 block.")
        with self._request_lock:
            self._blocked_by_418 = False

    def close(self) -> None:
        self._client.close()

    def __enter__(self) -> "BinanceDataAdapter":
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        self.close()

    @staticmethod
    def _validate_timestamp(value: int | None, field: str) -> None:
        if value is not None and (
            isinstance(value, bool) or not isinstance(value, int) or value < 0
        ):
            raise ValueError(f"{field} must be a non-negative integer millisecond timestamp")

    def fetch(self, symbol: str, timeframe: str, *, now: datetime | None = None) -> DataFeedResult:
        """Return a normalized live-feed result or a classified provider error."""
        current = now or datetime.now(timezone.utc)
        if not isinstance(current, datetime) or current.tzinfo is None or current.utcoffset() is None:
            raise TypeError("now must be a timezone-aware datetime")
        current = current.astimezone(timezone.utc)
        try:
            reference = self.fetch_reference(
                symbol, timeframe, now=current,
                use_runtime_receipt_time=now is None,
            )
        except BinanceTrustedTimeError as exc:
            return self._error_feed(
                None, str(exc), "data", provenance=exc.provenance,
            )
        except BinanceTransportError as exc:
            # No HTTP response was received, so there is no provider receipt
            # timestamp. Do not substitute request time or the local host clock.
            return self._error_feed(None, str(exc), "network")
        except BinanceAPIError as exc:
            match = re.search(r"HTTP (\d{3})", str(exc))
            status_code = int(match.group(1)) if match else 0
            error_type = (
                "network"
                if status_code in {408, 425, 429} or status_code >= 500
                else "data"
            )
            received_at = (
                exc.receipt_time_attestation.received_at_utc
                if exc.receipt_time_attestation is not None
                else exc.provenance.response_received_at
                if exc.provenance is not None
                else current if now is not None else datetime.now(timezone.utc)
            )
            return self._error_feed(
                received_at, str(exc), error_type, provenance=exc.provenance,
                receipt_time_attestation=exc.receipt_time_attestation,
            )
        except (ProviderDataError, ValueError) as exc:
            provenance = getattr(exc, "provenance", None)
            received_at = (
                provenance.response_received_at
                if provenance is not None
                else current if now is not None else datetime.now(timezone.utc)
            )
            return self._error_feed(
                received_at, str(exc), "data", provenance=provenance,
            )

        duration = timedelta(hours=4) if timeframe == "4H" else timedelta(days=1)
        # Strategy/cache feeds contain completed candles only. In particular,
        # an open current kline must not move last_candle_close_time into the future.
        candles = [candle for candle in reference.candles if candle.is_complete]
        # Keep market-data freshness and retrieval time distinct. The
        # The request-start host-clock observation is kept in provenance.
        # When a trusted anchor is supplied, the response-boundary monotonic
        # tick determines candle completion and last_received_at.
        received_at = reference.retrieved_at
        if not candles:
            return self._error_feed(received_at, "Binance returned no completed candles.", "data")

        last_close = candles[-1].timestamp + duration
        age = received_at - last_close
        stale_after = timedelta(hours=8) if timeframe == "4H" else timedelta(hours=24)
        critical_after = timedelta(hours=16) if timeframe == "4H" else timedelta(hours=48)
        if age < stale_after:
            status = DataStatus.LIVE
        elif age <= critical_after:
            status = DataStatus.STALE
        else:
            status = DataStatus.CRITICALLY_STALE

        source_data_hash = reference.provenance.response_sha256 if reference.provenance else None
        return DataFeedResult(
            candles=candles,
            status=status,
            last_received_at=received_at,
            last_candle_close_time=last_close,
            source=self.source,
            ohlcv_integrity=OHLCVIntegrity.VALID,
            source_data_hash=source_data_hash,
            volume_unit=VolumeUnit.BASE_ASSET,
            error=None,
            error_type=None,
            provenance=reference.provenance,
            receipt_time_attestation=reference.receipt_time_attestation,
        )

    def _error_feed(
        self, received_at: datetime | None, message: str, error_type: Literal["network", "data"],
        *, provenance: ProviderResponseProvenance | None = None,
        receipt_time_attestation: ReceiptTimeAttestation | None = None,
    ) -> DataFeedResult:
        return DataFeedResult(
            candles=None,
            status=DataStatus.OFFLINE,
            last_received_at=received_at,
            last_candle_close_time=None,
            source=self.source,
            ohlcv_integrity=OHLCVIntegrity.UNKNOWN,
            volume_unit=None,
            error=message,
            error_type=error_type,
            provenance=provenance,
            receipt_time_attestation=receipt_time_attestation,
        )


    def fetch_history(
        self,
        symbol: str,
        timeframe: str,
        *,
        start_time_ms: int,
        end_time_ms: int,
        limit: int = _MAX_LIMIT,
        max_pages: int = 10,
        now: datetime | None = None,
    ) -> BinanceHistoryResult:
        """Fetch a bounded historical range across at most max_pages pages.

        Page cursors advance by one interval after the previous final open
        timestamp. Real gaps are preserved; no retries or gap synthesis occur.
        """
        if symbol != _SUPPORTED_MARKET:
            raise ValueError("BinanceDataAdapter only supports BTC/USDT.")
        if timeframe not in _INTERVALS:
            raise ValueError("BinanceDataAdapter only supports 4H and 1D.")
        self._validate_timestamp(start_time_ms, "start_time_ms")
        self._validate_timestamp(end_time_ms, "end_time_ms")
        if start_time_ms > end_time_ms:
            raise ValueError("start_time_ms must not be later than end_time_ms")
        if isinstance(limit, bool) or not isinstance(limit, int) or not 1 <= limit <= _MAX_LIMIT:
            raise ValueError("limit must be an integer between 1 and 1000")
        if isinstance(max_pages, bool) or not isinstance(max_pages, int) or not 1 <= max_pages <= 100:
            raise ValueError("max_pages must be an integer between 1 and 100")
        if now is not None and (
            not isinstance(now, datetime) or now.tzinfo is None or now.utcoffset() is None
        ):
            raise TypeError("now must be a timezone-aware datetime")

        current = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
        # A future end bound cannot be declared complete: later candles have
        # not yet had an opportunity to exist at the time of this request.
        end_time_is_future = end_time_ms > datetime_to_epoch_ms(current, "now")
        _, interval_ms = _INTERVALS[timeframe]
        cursor = start_time_ms
        collected: list[Candle] = []
        seen_open_times: set[datetime] = set()
        pages_fetched = 0
        page_provenance: list[ProviderResponseProvenance] = []
        pagination_complete = False

        while pages_fetched < max_pages and cursor <= end_time_ms:
            page = self.fetch_reference(
                symbol, timeframe, start_time_ms=cursor,
                end_time_ms=end_time_ms, limit=limit, now=current,
                use_runtime_receipt_time=now is None,
            )
            pages_fetched += 1
            if page.provenance is not None:
                page_provenance.append(page.provenance)
            if not page.candles:
                pagination_complete = not end_time_is_future
                break

            page_items = list(page.candles)
            for candle in page_items:
                if candle.timestamp in seen_open_times:
                    raise ProviderDataError(
                        "duplicate candle opening timestamp across Binance pages"
                    )
                seen_open_times.add(candle.timestamp)
                collected.append(candle)

            last_open_ms = datetime_to_epoch_ms(page_items[-1].timestamp, "last candle opening time")
            if last_open_ms >= end_time_ms:
                pagination_complete = not end_time_is_future
                break

            next_cursor = last_open_ms + interval_ms
            if next_cursor <= cursor:
                raise ProviderDataError("Binance pagination made no forward progress")
            if next_cursor > end_time_ms:
                pagination_complete = not end_time_is_future
                break
            cursor = next_cursor

        return BinanceHistoryResult(
            symbol="BTC/USDT", market="BTCUSDT", timeframe=timeframe,
            candles=tuple(collected),
            retrieved_at=current if now is not None else datetime.now(timezone.utc),
            pages_fetched=pages_fetched, pagination_complete=pagination_complete,
            page_provenance=tuple(page_provenance),
        )

    def fetch_reference(
        self,
        symbol: str,
        timeframe: str,
        *,
        start_time_ms: int | None = None,
        end_time_ms: int | None = None,
        limit: int = _MAX_LIMIT,
        now: datetime | None = None,
        use_runtime_receipt_time: bool = False,
    ) -> BinanceReferenceResult:
        """Fetch one page; start/end filters apply to candle opening timestamps."""
        if symbol != _SUPPORTED_MARKET:
            raise ValueError("BinanceDataAdapter only supports BTC/USDT.")
        if timeframe not in _INTERVALS:
            raise ValueError("BinanceDataAdapter only supports 4H and 1D.")
        self._validate_timestamp(start_time_ms, "start_time_ms")
        self._validate_timestamp(end_time_ms, "end_time_ms")
        if start_time_ms is not None and end_time_ms is not None and start_time_ms > end_time_ms:
            raise ValueError("start_time_ms must not be later than end_time_ms")
        if isinstance(limit, bool) or not isinstance(limit, int) or not 1 <= limit <= _MAX_LIMIT:
            raise ValueError("limit must be an integer between 1 and 1000")
        if now is not None and (
            not isinstance(now, datetime) or now.tzinfo is None or now.utcoffset() is None
        ):
            raise TypeError("now must be a timezone-aware datetime")

        interval, interval_ms = _INTERVALS[timeframe]
        params: dict[str, str | int] = {
            "symbol": self.market,
            "interval": interval,
            "limit": limit,
        }
        if start_time_ms is not None:
            params["startTime"] = start_time_ms
        if end_time_ms is not None:
            params["endTime"] = end_time_ms

        # Serialize requests at the adapter boundary. In particular, after a
        # 418 response no concurrent or subsequent request may slip through.
        request_id = uuid.uuid4().hex
        receipt_time_attestation = None
        with self._request_lock:
            if self._blocked_by_418:
                raise BinanceAPIError(
                    "Binance Spot HTTP 418 circuit breaker is active; "
                    "manual review is required before requests resume."
                )
            request_started_at = (
                datetime.now(timezone.utc)
                if use_runtime_receipt_time or now is None
                else now.astimezone(timezone.utc)
            )
            try:
                response = self._client.get(BINANCE_KLINES_PATH, params=params)
                # Capture the monotonic tick immediately at the transport
                # response boundary; it is the only input to trusted projection.
                response_monotonic_ns = self._monotonic_ns()
                host_response_received_at = (
                    datetime.now(timezone.utc)
                    if use_runtime_receipt_time or now is None
                    else now.astimezone(timezone.utc)
                )
            except httpx.RequestError as exc:
                raise BinanceTransportError(
                    f"Binance Spot request failed: {exc.__class__.__name__}"
                ) from exc
            if response.status_code == 418:
                self._blocked_by_418 = True
            provenance = ProviderResponseProvenance(
                request_id=request_id,
                endpoint=f"GET {BINANCE_KLINES_PATH}",
                contract_id="binance-spot-klines-v1",
                request_started_at=request_started_at,
                response_received_at=host_response_received_at,
                response_sha256=hashlib.sha256(response.content).hexdigest(),
                http_status_code=response.status_code,
                http_age=response.headers.get("Age"),
                http_etag=response.headers.get("ETag"),
                http_date=response.headers.get("Date"),
            )
            anchor = self._receipt_time_anchor
            if anchor is not None:
                try:
                    trusted_receipt = project_trusted_receipt_time(
                        anchor,
                        receipt_monotonic_ns=response_monotonic_ns,
                        session_id=anchor.session_id,
                    )
                except (TrustedReceiptTimeError, TypeError, ValueError) as exc:
                    raise BinanceTrustedTimeError(
                        f"trusted_receipt_time_projection_rejected:{exc}",
                        provenance=provenance,
                    ) from exc
                uncertainty_microseconds = (
                    (trusted_receipt.uncertainty.days * 86400
                     + trusted_receipt.uncertainty.seconds) * 1_000_000
                    + trusted_receipt.uncertainty.microseconds
                )
                receipt_time_attestation = ReceiptTimeAttestation(
                    received_at_utc=trusted_receipt.received_at_utc,
                    receipt_monotonic_ns=trusted_receipt.receipt_monotonic_ns,
                    session_id=trusted_receipt.session_id,
                    reference_id=trusted_receipt.reference_id,
                    measurement_id=trusted_receipt.measurement_id,
                    uncertainty_microseconds=uncertainty_microseconds,
                )
            if not response.is_success:
                detail = response.text[:500]
                raise BinanceAPIError(
                    f"Binance Spot returned HTTP {response.status_code}: {detail}",
                    provenance=provenance,
                    receipt_time_attestation=receipt_time_attestation,
                )
        try:
            try:
                rows = response.json()
            except ValueError as exc:
                raise ProviderDataError("Binance response is not valid JSON") from exc
            if not isinstance(rows, list):
                raise ProviderDataError("Binance kline response must be a JSON array")
            if len(rows) > limit:
                raise ProviderDataError("Binance returned more rows than the requested limit")

            retrieved_at = (
                receipt_time_attestation.received_at_utc
                if receipt_time_attestation is not None else host_response_received_at
            )
            candles = parse_binance_klines(rows, timeframe=interval, now=retrieved_at)
            for candle in candles:
                open_ms = datetime_to_epoch_ms(candle.timestamp, "candle opening time")
                if open_ms % interval_ms:
                    raise ProviderDataError(
                        f"Binance candle opening time is not aligned to UTC {timeframe}"
                    )
                if start_time_ms is not None and open_ms < start_time_ms:
                    raise ProviderDataError("Binance returned a candle before start_time_ms")
                if end_time_ms is not None and open_ms > end_time_ms:
                    raise ProviderDataError("Binance returned a candle after end_time_ms")
        except ProviderDataError as exc:
            raise BinanceResponseDataError(
                str(exc), provenance=provenance,
            ) from exc
        return BinanceReferenceResult(
            symbol="BTC/USDT",
            market="BTCUSDT",
            timeframe=timeframe,
            candles=tuple(candles),
            retrieved_at=retrieved_at,
            provenance=provenance,
            receipt_time_attestation=receipt_time_attestation,
        )
