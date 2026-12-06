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
    # Raw provider epoch-millisecond fields, when the endpoint supplies them.
    # These are evidence fields; timestamp remains the normalized candle open.
    provider_open_time_ms: int | None = None
    provider_close_time_ms: int | None = None


def canonical_candle_snapshot_hash(
    candles: tuple[Candle, ...] | list[Candle],
    volume_unit: VolumeUnit | None = None,
) -> str:
    """Provider-neutral identity for normalized market candles.

    Raw provider timestamps and transport/file bytes are excluded. Equivalent
    normalized OHLCV snapshots hash identically across CSV and Binance inputs.
    """
    if not isinstance(candles, (list, tuple)):
        raise TypeError("candles_must_be_a_list_or_tuple")
    if volume_unit is not None and not isinstance(volume_unit, VolumeUnit):
        raise TypeError("volume_unit_must_be_VolumeUnit_or_None")
    canonical_candles: list[dict[str, object]] = []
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
        canonical_candles.append({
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
        "candles": canonical_candles,
    }
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    return "sha256:" + hashlib.sha256(encoded.encode("utf-8")).hexdigest()


@dataclass(frozen=True, slots=True)
class ProviderResponseProvenance:
    """Auditable identity and transport metadata for one provider HTTP response."""

    request_id: str
    endpoint: str
    contract_id: str
    request_started_at: datetime
    response_received_at: datetime
    response_sha256: str
    http_status_code: int
    http_age: str | None = None
    http_etag: str | None = None
    http_date: str | None = None


@dataclass(frozen=True, slots=True)
class ReceiptTimeAttestation:
    """Trusted receipt-time evidence for one live provider response.

    This process-session evidence is intentionally not restored from the
    offline cache after restart.
    """

    received_at_utc: datetime
    receipt_monotonic_ns: int
    session_id: str
    reference_id: str
    measurement_id: str
    uncertainty_microseconds: int


@dataclass(frozen=True, slots=True)
class DataFeedResult:
    """Provider-neutral result; market and retrieval timestamps stay separate."""

    candles: tuple[Candle, ...] | None
    status: DataStatus
    last_received_at: datetime | None
    last_candle_close_time: datetime | None
    source: str
    ohlcv_integrity: OHLCVIntegrity
    # Canonical hash of normalized Candle values; independent of source encoding.
    data_hash: str | None = None
    volume_unit: VolumeUnit | None = None
    error: str | None = None
    error_type: DataFeedErrorType | None = None
    provenance: ProviderResponseProvenance | None = None
    # Service-level ingestion outcome; intentionally not part of the durable cache payload.
    ingestion_disposition: str | None = None
    candle_event_ids: tuple[str | None, ...] = ()
    candle_event_emission: tuple[bool, ...] = ()
    candle_event_outbox_enqueued: tuple[bool, ...] = ()
    receipt_time_attestation: ReceiptTimeAttestation | None = None
    # Raw CSV/provider-response identity; distinct from normalized data_hash.
    source_data_hash: str | None = None

    def __post_init__(self) -> None:
        """Freeze the candle snapshot at the contract boundary.

        A frozen dataclass does not make a nested list immutable. Copy accepted
        list/tuple inputs into a tuple so callers cannot mutate candle contents
        after the data hash and downstream evidence have been established.
        Candle itself is frozen, so the resulting snapshot is deeply immutable
        for this contract's current value types.
        """
        candles = self.candles
        if candles is None:
            # A missing snapshot has no canonical market-data identity. A
            # supplied legacy digest remains available for audit and diagnostics.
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
        # Keep malformed snapshots representable so the independent
        # data-quality layer can report precise blockers. Such snapshots do
        # not receive a canonical identity and therefore cannot be admitted
        # to provenance-bound analysis, caching, or execution.
        try:
            canonical_hash = canonical_candle_snapshot_hash(snapshot, self.volume_unit)
        except (ValueError, OverflowError):
            canonical_hash = None
        # Older adapters used data_hash for the raw transport/file digest.
        # Migrate that legacy value only when it is not already the canonical
        # identity of this snapshot. In particular, preserve an explicit
        # source_data_hash=None when restoring a valid v3 cache record.
        if (
            self.source_data_hash is None
            and self.data_hash is not None
            and self.data_hash != canonical_hash
        ):
            object.__setattr__(self, "source_data_hash", self.data_hash)
        object.__setattr__(self, "data_hash", canonical_hash)
