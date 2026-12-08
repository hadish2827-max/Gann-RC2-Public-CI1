"""Atomic, provenance-scoped persistence for the last valid DataFeed snapshot.

The cache is deliberately storage-only: it does not fetch providers, decide
freshness, or grant execution permission. A loaded snapshot is always OFFLINE.
"""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import errno
import hashlib
import json
import logging
import math
import os
import re
import stat
from pathlib import Path
import tempfile
import time
from typing import Any, Iterator

from core.contracts.datafeed import (
    Candle,
    DataFeedResult,
    DataStatus,
    OHLCVIntegrity,
    ProviderResponseProvenance,
    VolumeUnit,
    canonical_candle_snapshot_hash,
)
from core.data_quality.volume import VolumeAvailability, assess_volume


CACHE_FORMAT_VERSION = 3
LEGACY_CACHE_FORMAT_VERSION = 2
logger = logging.getLogger(__name__)


class CacheError(Exception):
    """Base class for cache persistence failures."""


class CacheIOError(CacheError):
    """Raised when cache storage cannot be read or written due to an I/O error."""


class CacheCorruptionError(CacheError):
    """Raised when a cache record is malformed or fails its checksum."""


class CacheWriteRejectedError(CacheError):
    """Raised when a snapshot is not eligible to replace the last valid one."""


def _acquire_windows_byte_lock(descriptor: int, msvcrt_module: Any) -> None:
    """Wait indefinitely for the one-byte Windows lock instead of LK_LOCK's retry cap."""
    while True:
        os.lseek(descriptor, 0, os.SEEK_SET)
        try:
            msvcrt_module.locking(descriptor, msvcrt_module.LK_NBLCK, 1)
            return
        except OSError as exc:
            # The CRT reports an occupied byte range as EACCES on supported
            # Windows Python builds. Other errors are real lock failures.
            if exc.errno not in {errno.EACCES, errno.EDEADLK} and getattr(exc, "winerror", None) != 33:
                raise
            time.sleep(0.05)


@contextmanager
def _exclusive_file_lock(lock_path: Path) -> Iterator[None]:
    """Serialize writers across threads and processes on POSIX and Windows."""
    if lock_path.is_symlink():
        raise CacheError("Cache lock path must not be a symlink.")
    flags = os.O_CREAT | os.O_RDWR
    if hasattr(os, "O_NOFOLLOW"):
        flags |= os.O_NOFOLLOW
    try:
        descriptor = os.open(lock_path, flags, 0o600)
    except OSError as exc:
        logger.exception("Cache lock open failed: path=%s", lock_path)
        raise CacheIOError(
            f"Unable to open cache lock file at {lock_path}: {exc.__class__.__name__}: {exc}."
        ) from exc

    try:
        if not stat.S_ISREG(os.fstat(descriptor).st_mode):
            raise CacheError("Cache lock must be a regular file.")
        if os.name == "nt":
            import msvcrt

            if os.fstat(descriptor).st_size == 0:
                os.write(descriptor, b"\0")
                os.fsync(descriptor)
            _acquire_windows_byte_lock(descriptor, msvcrt)
            try:
                yield
            finally:
                os.lseek(descriptor, 0, os.SEEK_SET)
                msvcrt.locking(descriptor, msvcrt.LK_UNLCK, 1)
        else:
            import fcntl

            fcntl.flock(descriptor, fcntl.LOCK_EX)
            try:
                yield
            finally:
                fcntl.flock(descriptor, fcntl.LOCK_UN)
    finally:
        os.close(descriptor)


def _fsync_directory(directory: Path) -> None:
    """Persist the rename metadata where directory fsync is supported."""
    if os.name != "posix":
        return
    flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)
    descriptor = os.open(directory, flags)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


@dataclass(frozen=True, slots=True)
class CacheKey:
    """Full market identity; different providers/markets never share a cache."""

    provider: str
    reference_market: str
    symbol: str
    timeframe: str

    def __post_init__(self) -> None:
        for name in ("provider", "reference_market", "symbol", "timeframe"):
            value = getattr(self, name)
            if not isinstance(value, str) or not value or value != value.strip():
                raise ValueError(f"{name} must be a non-empty trimmed string")


class JsonFileDataFeedCache:
    """JSON cache with checksum verification and atomic same-directory replace."""

    def __init__(self, directory: str | Path) -> None:
        self.directory = Path(directory)

    def save(self, key: CacheKey, feed: DataFeedResult) -> None:
        # Lazy import avoids a module cycle: the coordinator reuses this module's lock primitive.
        from storage.provider_store_transaction import ProviderStoreTransaction
        with ProviderStoreTransaction(self.directory.parent).acquire():
            self._save_under_transaction(key, feed)

    def _save_under_transaction(self, key: CacheKey, feed: DataFeedResult) -> None:
        payload = self._serialize_feed(key, feed)
        self._ensure_directory()
        target = self._path_for(key)
        lock_path = self.directory / f".{target.stem}.lock"

        # The comparison and replace must be one critical section. Otherwise
        # two writers can both observe an old snapshot and the slower, older
        # writer can overwrite a newer one after its comparison has passed.
        with _exclusive_file_lock(lock_path):
            if target.is_symlink():
                raise CacheCorruptionError("Cache payload path must not be a symlink.")
            if target.exists():
                existing = self._read_payload(key)
                existing_close = _parse_datetime(
                    existing["feed"]["last_candle_close_time"],
                    "last_candle_close_time",
                )
                incoming_close = _parse_datetime(
                    payload["feed"]["last_candle_close_time"],
                    "last_candle_close_time",
                )
                existing_feed = existing["feed"]
                incoming_feed = payload["feed"]
                if incoming_close < existing_close:
                    raise CacheWriteRejectedError(
                        "An older candle snapshot cannot replace a newer cache."
                    )

                # Completed historical candles are immutable at this boundary.
                # Provider corrections or timestamp shifts require explicit
                # reconciliation/versioning; never silently overwrite the cache.
                existing_by_time = {
                    item["timestamp"]: item for item in existing_feed["candles"]
                }
                incoming_by_time = {
                    item["timestamp"]: item for item in incoming_feed["candles"]
                }
                core_fields = (
                    "open", "high", "low", "close", "volume", "is_complete",
                )

                # A row that disappears at its old timestamp and reappears
                # with identical market values at a different timestamp is
                # evidence of a possible historical timestamp shift. It is
                # ambiguous with a naturally repeated OHLCV candle, so fail
                # closed and require explicit reconciliation rather than
                # silently rewriting the last-valid snapshot.
                removed_candles = [
                    item for timestamp, item in existing_by_time.items()
                    if timestamp not in incoming_by_time
                ]
                added_candles = [
                    item for timestamp, item in incoming_by_time.items()
                    if timestamp not in existing_by_time
                ]
                removed_signatures = {
                    tuple(item.get(field) for field in core_fields)
                    for item in removed_candles
                }
                if any(
                    tuple(item.get(field) for field in core_fields) in removed_signatures
                    for item in added_candles
                ):
                    raise CacheWriteRejectedError(
                        "A historical candle appears at a different timestamp; "
                        "historical timestamp reconciliation is required."
                    )

                for incoming_candle in incoming_feed["candles"]:
                    previous_candle = existing_by_time.get(incoming_candle["timestamp"])
                    if previous_candle is None:
                        continue
                    if any(
                        previous_candle.get(field) != incoming_candle.get(field)
                        for field in core_fields
                    ):
                        raise CacheWriteRejectedError(
                            "A previously cached completed candle changed; "
                            "historical data reconciliation is required."
                        )
                    # Legacy snapshots may lack raw provider timestamp fields.
                    # Unknown values may be enriched once; known values may
                    # never be changed or discarded silently.
                    for raw_field in (
                        "provider_open_time_ms", "provider_close_time_ms",
                    ):
                        previous_raw = previous_candle.get(raw_field)
                        incoming_raw = incoming_candle.get(raw_field)
                        if previous_raw is not None and previous_raw != incoming_raw:
                            raise CacheWriteRejectedError(
                                f"A previously cached {raw_field} changed."
                            )

                if (
                    incoming_close == existing_close
                    and incoming_feed["data_hash"] != existing_feed["data_hash"]
                ):
                    old_items = existing_feed["candles"]
                    new_items = incoming_feed["candles"]
                    raw_only_enrichment = len(old_items) == len(new_items)
                    if raw_only_enrichment:
                        raw_fields = (
                            "provider_open_time_ms", "provider_close_time_ms",
                        )
                        core_fields = (
                            "timestamp", "open", "high", "low", "close",
                            "volume", "is_complete",
                        )
                        for old_item, new_item in zip(old_items, new_items):
                            if any(
                                old_item.get(field) != new_item.get(field)
                                for field in core_fields
                            ):
                                raw_only_enrichment = False
                                break
                            if any(
                                old_item.get(field) is not None
                                and old_item.get(field) != new_item.get(field)
                                for field in raw_fields
                            ):
                                raw_only_enrichment = False
                                break
                            if not any(
                                old_item.get(field) is None and new_item.get(field) is not None
                                for field in raw_fields
                            ):
                                raw_only_enrichment = False
                                break
                    if not raw_only_enrichment:
                        raise CacheWriteRejectedError(
                            "The same market close time has a different data hash; "
                            "conflicting duplicate payload requires reconciliation."
                        )

            envelope = {
                "format_version": CACHE_FORMAT_VERSION,
                "key": _key_dict(key),
                "payload": payload,
                "sha256": _checksum(payload),
            }
            encoded = json.dumps(
                envelope, sort_keys=True, separators=(",", ":"), ensure_ascii=False
            ).encode("utf-8")

            temp_name: str | None = None
            try:
                try:
                    with tempfile.NamedTemporaryFile(
                        mode="wb", dir=self.directory, prefix=".datafeed-", suffix=".tmp",
                        delete=False,
                    ) as temporary:
                        temp_name = temporary.name
                        temporary.write(encoded)
                        temporary.flush()
                        os.fsync(temporary.fileno())
                    os.replace(temp_name, target)
                    temp_name = None
                    _fsync_directory(self.directory)
                except OSError as exc:
                    logger.exception(
                        "Cache write failed: operation=atomic_replace path=%s", target
                    )
                    raise CacheIOError(
                        f"Unable to persist cache file at {target}: {exc.__class__.__name__}: {exc}."
                    ) from exc
            finally:
                if temp_name is not None:
                    try:
                        os.unlink(temp_name)
                    except FileNotFoundError:
                        pass
                    except OSError:
                        logger.exception("Cache temporary-file cleanup failed: path=%s", temp_name)

    def _ensure_directory(self) -> None:
        try:
            self.directory.mkdir(parents=True, exist_ok=True)
        except OSError as exc:
            logger.exception("Cache directory creation failed: path=%s", self.directory)
            raise CacheIOError(
                f"Unable to create cache directory at {self.directory}: {exc.__class__.__name__}: {exc}."
            ) from exc
        if self.directory.is_symlink() or not self.directory.is_dir():
            raise CacheError("Cache directory must be a real directory, not a symlink.")

    def load(self, key: CacheKey) -> DataFeedResult | None:
        # Lazy import avoids the coordinator/cache lock-module cycle.
        from storage.provider_store_transaction import ProviderStoreTransaction
        with ProviderStoreTransaction(self.directory.parent).acquire():
            return self._load_under_transaction(key)

    def _load_under_transaction(self, key: CacheKey) -> DataFeedResult | None:
        if not self.directory.exists() and not self.directory.is_symlink():
            return None
        if self.directory.is_symlink() or not self.directory.is_dir():
            raise CacheCorruptionError("Cache directory must be a real directory, not a symlink.")
        path = self._path_for(key)
        if path.is_symlink():
            raise CacheCorruptionError("Cache payload path must not be a symlink.")
        if not path.exists():
            return None

        payload = self._read_payload(key)
        feed_data = payload["feed"]
        candles = [
            Candle(
                timestamp=_parse_datetime(item["timestamp"], "candle.timestamp"),
                open=item["open"],
                high=item["high"],
                low=item["low"],
                close=item["close"],
                volume=item["volume"],
                is_complete=item["is_complete"],
                provider_open_time_ms=item.get("provider_open_time_ms"),
                provider_close_time_ms=item.get("provider_close_time_ms"),
            )
            for item in feed_data["candles"]
        ]
        return DataFeedResult(
            candles=candles,
            status=DataStatus.OFFLINE,
            last_received_at=_parse_optional_datetime(
                feed_data["last_received_at"], "last_received_at"
            ),
            last_candle_close_time=_parse_optional_datetime(
                feed_data["last_candle_close_time"], "last_candle_close_time"
            ),
            source=feed_data["source"],
            ohlcv_integrity=OHLCVIntegrity(feed_data["ohlcv_integrity"]),
            data_hash=feed_data["data_hash"],
            source_data_hash=feed_data.get("source_data_hash"),
            volume_unit=VolumeUnit(feed_data["volume_unit"]),
            provenance=_deserialize_provenance(feed_data.get("provenance")),
            error="Cached snapshot; live provider status has not been established.",
            error_type=None,
        )

    def _serialize_feed(self, key: CacheKey, feed: DataFeedResult) -> dict[str, Any]:
        if feed.source != key.provider:
            raise CacheWriteRejectedError("Feed source does not match cache provider.")
        if feed.status is not DataStatus.LIVE:
            raise CacheWriteRejectedError(
                "Only a LIVE provider snapshot can replace the last-valid cache."
            )
        if feed.ohlcv_integrity is not OHLCVIntegrity.VALID:
            raise CacheWriteRejectedError("Only valid OHLCV data can be cached.")
        volume_assessment = assess_volume(feed.candles, feed.volume_unit)
        if volume_assessment.availability is not VolumeAvailability.COMPLETE:
            raise CacheWriteRejectedError(
                "Only complete base-asset volume data can be cached."
            )
        if feed.error is not None or feed.error_type is not None:
            raise CacheWriteRejectedError("Errored feed results cannot be cached.")
        if not isinstance(feed.candles, tuple) or not feed.candles:
            raise CacheWriteRejectedError("A non-empty candle list is required.")
        if feed.last_received_at is None or feed.last_candle_close_time is None:
            raise CacheWriteRejectedError("Both source timestamps are required.")
        if feed.data_hash != canonical_candle_snapshot_hash(feed.candles, feed.volume_unit):
            raise CacheWriteRejectedError("Feed data_hash does not match its normalized candle snapshot.")
        if feed.source_data_hash is not None and (
            not isinstance(feed.source_data_hash, str)
            or re.fullmatch(r"(?:sha256:)?[0-9a-f]{64}", feed.source_data_hash) is None
        ):
            raise CacheWriteRejectedError("Feed source_data_hash must be a SHA-256 hex digest or None.")

        _require_aware(feed.last_received_at, "last_received_at")
        _require_aware(feed.last_candle_close_time, "last_candle_close_time")
        timeframe_duration = {
            "4H": timedelta(hours=4),
            "1D": timedelta(days=1),
        }.get(key.timeframe)
        if timeframe_duration is None:
            raise CacheWriteRejectedError("Cache timeframe must be 4H or 1D.")

        serialized_candles: list[dict[str, Any]] = []
        previous_timestamp: datetime | None = None
        for candle in feed.candles:
            if not candle.is_complete:
                raise CacheWriteRejectedError("Incomplete candles cannot be cached.")
            _validate_candle(candle)
            if candle.provider_open_time_ms is not None:
                epoch = datetime(1970, 1, 1, tzinfo=timezone.utc)
                delta = candle.timestamp.astimezone(timezone.utc) - epoch
                normalized_open_ms = (
                    delta.days * 86_400_000
                    + delta.seconds * 1_000
                    + delta.microseconds // 1_000
                )
                if candle.provider_open_time_ms != normalized_open_ms:
                    raise CacheWriteRejectedError(
                        "Raw provider open time disagrees with normalized candle timestamp."
                    )
            if (
                candle.provider_open_time_ms is not None
                and candle.provider_close_time_ms is not None
            ):
                duration_ms = int(timeframe_duration.total_seconds() * 1_000)
                if not (
                    candle.provider_open_time_ms
                    <= candle.provider_close_time_ms
                    <= candle.provider_open_time_ms + duration_ms - 1
                ):
                    raise CacheWriteRejectedError(
                        "Raw provider close time is outside its candle interval."
                    )
            if previous_timestamp is not None and candle.timestamp <= previous_timestamp:
                raise CacheWriteRejectedError(
                    "Candle timestamps must be strictly increasing and unique."
                )
            previous_timestamp = candle.timestamp
            serialized_candles.append({
                "timestamp": candle.timestamp.isoformat(),
                "open": candle.open,
                "high": candle.high,
                "low": candle.low,
                "close": candle.close,
                "volume": candle.volume,
                "is_complete": candle.is_complete,
                "provider_open_time_ms": candle.provider_open_time_ms,
                "provider_close_time_ms": candle.provider_close_time_ms,
            })

        final_candle_close = feed.candles[-1].timestamp.astimezone(timezone.utc) + timeframe_duration
        declared_candle_close = feed.last_candle_close_time.astimezone(timezone.utc)
        if final_candle_close != declared_candle_close:
            raise CacheWriteRejectedError(
                "last_candle_close_time must equal the final candle opening time plus timeframe duration."
            )
        if feed.last_received_at.astimezone(timezone.utc) < final_candle_close:
            raise CacheWriteRejectedError(
                "last_received_at cannot precede the final market candle close."
            )

        if feed.provenance is not None and not isinstance(
            feed.provenance, ProviderResponseProvenance
        ):
            raise CacheWriteRejectedError("Provider response provenance has an invalid type.")
        serialized_provenance = _serialize_provenance(feed.provenance)
        if feed.source == "binance" and feed.provenance is not None:
            if feed.source_data_hash != feed.provenance.response_sha256:
                raise CacheWriteRejectedError("Binance source_data_hash must match response provenance.")
        if serialized_provenance is not None:
            try:
                _validate_provenance_payload(serialized_provenance)
            except CacheCorruptionError as exc:
                raise CacheWriteRejectedError(
                    "Provider response provenance is invalid."
                ) from exc

        return {
            "key": _key_dict(key),
            "feed": {
                "candles": serialized_candles,
                "last_received_at": feed.last_received_at.isoformat(),
                "last_candle_close_time": feed.last_candle_close_time.isoformat(),
                "source": feed.source,
                "ohlcv_integrity": feed.ohlcv_integrity.value,
                "data_hash": feed.data_hash,
                "source_data_hash": feed.source_data_hash,
                "volume_unit": feed.volume_unit.value,
                "provenance": serialized_provenance,
            },
        }

    def _read_payload(self, key: CacheKey) -> dict[str, Any]:
        path = self._path_for(key)
        if path.is_symlink():
            raise CacheCorruptionError("Cache payload path must not be a symlink.")
        try:
            raw_text = path.read_text(encoding="utf-8")
        except OSError as exc:
            logger.exception("Cache read failed: operation=read path=%s", path)
            raise CacheIOError(
                f"Unable to read cache file at {path}: {exc.__class__.__name__}: {exc}."
            ) from exc
        try:
            envelope = json.loads(raw_text)
        except (UnicodeError, json.JSONDecodeError) as exc:
            raise CacheCorruptionError("Cache file cannot be decoded as valid JSON.") from exc

        if not isinstance(envelope, dict):
            raise CacheCorruptionError("Cache envelope must be an object.")
        format_version = envelope.get("format_version")
        if format_version not in (LEGACY_CACHE_FORMAT_VERSION, CACHE_FORMAT_VERSION):
            raise CacheCorruptionError("Unsupported cache format version.")
        if envelope.get("key") != _key_dict(key):
            raise CacheCorruptionError("Cache key does not match requested market.")
        payload = envelope.get("payload")
        if not isinstance(payload, dict) or envelope.get("sha256") != _checksum(payload):
            raise CacheCorruptionError("Cache payload checksum mismatch.")
        if payload.get("key") != _key_dict(key):
            raise CacheCorruptionError("Payload market identity mismatch.")
        _validate_payload_shape(payload, format_version=format_version)
        if format_version == LEGACY_CACHE_FORMAT_VERSION:
            legacy_feed = dict(payload["feed"])
            legacy_candles = tuple(
                Candle(
                    timestamp=_parse_datetime(item["timestamp"], "candle.timestamp"),
                    open=item["open"], high=item["high"], low=item["low"],
                    close=item["close"], volume=item["volume"],
                    is_complete=item["is_complete"],
                )
                for item in legacy_feed["candles"]
            )
            legacy_feed["source_data_hash"] = legacy_feed["data_hash"]
            legacy_feed["data_hash"] = canonical_candle_snapshot_hash(legacy_candles, VolumeUnit(legacy_feed["volume_unit"]))
            payload = {**payload, "feed": legacy_feed}
        return payload

    def _path_for(self, key: CacheKey) -> Path:
        identity = json.dumps(_key_dict(key), sort_keys=True, separators=(",", ":"))
        digest = hashlib.sha256(identity.encode("utf-8")).hexdigest()
        return self.directory / f"{digest}.json"


def _serialize_provenance(
    provenance: ProviderResponseProvenance | None,
) -> dict[str, Any] | None:
    if provenance is None:
        return None
    return {
        "request_id": provenance.request_id,
        "endpoint": provenance.endpoint,
        "contract_id": provenance.contract_id,
        "request_started_at": provenance.request_started_at.isoformat(),
        "response_received_at": provenance.response_received_at.isoformat(),
        "response_sha256": provenance.response_sha256,
        "http_status_code": provenance.http_status_code,
        "http_age": provenance.http_age,
        "http_etag": provenance.http_etag,
        "http_date": provenance.http_date,
    }


def _deserialize_provenance(value: Any) -> ProviderResponseProvenance | None:
    if value is None:
        return None
    if not isinstance(value, dict):
        raise CacheCorruptionError("Cached provider provenance must be an object.")
    expected = {
        "request_id", "endpoint", "contract_id", "request_started_at",
        "response_received_at", "response_sha256", "http_status_code",
        "http_age", "http_etag", "http_date",
    }
    if set(value) != expected:
        raise CacheCorruptionError("Cached provider provenance has an invalid shape.")
    _validate_provenance_payload(value)
    return ProviderResponseProvenance(
        request_id=value["request_id"],
        endpoint=value["endpoint"],
        contract_id=value["contract_id"],
        request_started_at=_parse_datetime(
            value["request_started_at"], "provenance.request_started_at"
        ),
        response_received_at=_parse_datetime(
            value["response_received_at"], "provenance.response_received_at"
        ),
        response_sha256=value["response_sha256"],
        http_status_code=value["http_status_code"],
        http_age=value["http_age"],
        http_etag=value["http_etag"],
        http_date=value["http_date"],
    )


def _validate_provenance_payload(value: dict[str, Any]) -> None:
    import re
    import uuid

    for field in ("request_id", "endpoint", "contract_id"):
        item = value.get(field)
        if not isinstance(item, str) or not item or item != item.strip():
            raise CacheCorruptionError(f"Cached provenance {field} is invalid.")
        if len(item) > 512 or any(ord(char) < 32 or ord(char) == 127 for char in item):
            raise CacheCorruptionError(f"Cached provenance {field} is invalid.")
    try:
        uuid.UUID(value["request_id"])
    except (ValueError, AttributeError) as exc:
        raise CacheCorruptionError("Cached provenance request_id is invalid.") from exc

    started = _parse_datetime(
        value.get("request_started_at"), "provenance.request_started_at"
    )
    received = _parse_datetime(
        value.get("response_received_at"), "provenance.response_received_at"
    )
    if received < started:
        raise CacheCorruptionError(
            "Cached provenance response_received_at precedes request_started_at."
        )

    digest = value.get("response_sha256")
    if not isinstance(digest, str) or re.fullmatch(r"[0-9a-f]{64}", digest) is None:
        raise CacheCorruptionError("Cached provenance response_sha256 is invalid.")
    status = value.get("http_status_code")
    if isinstance(status, bool) or not isinstance(status, int) or not 100 <= status <= 599:
        raise CacheCorruptionError("Cached provenance HTTP status is invalid.")

    for field in ("http_age", "http_etag", "http_date"):
        item = value.get(field)
        if item is not None and (
            not isinstance(item, str)
            or len(item) > 1024
            or any(ord(char) < 32 or ord(char) == 127 for char in item)
        ):
            raise CacheCorruptionError(f"Cached provenance {field} is invalid.")


def _key_dict(key: CacheKey) -> dict[str, str]:
    return {
        "provider": key.provider,
        "reference_market": key.reference_market,
        "symbol": key.symbol,
        "timeframe": key.timeframe,
    }


def _checksum(payload: dict[str, Any]) -> str:
    canonical = json.dumps(
        payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    ).encode("utf-8")
    return hashlib.sha256(canonical).hexdigest()


def _require_aware(value: datetime, name: str) -> None:
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise CacheWriteRejectedError(f"{name} must be timezone-aware.")


def _parse_datetime(value: Any, name: str) -> datetime:
    if not isinstance(value, str):
        raise CacheCorruptionError(f"{name} must be an ISO datetime string.")
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as exc:
        raise CacheCorruptionError(f"{name} is not a valid ISO datetime.") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise CacheCorruptionError(f"{name} must include a timezone.")
    return parsed


def _parse_optional_datetime(value: Any, name: str) -> datetime | None:
    return None if value is None else _parse_datetime(value, name)


def _validate_candle(candle: Candle) -> None:
    for raw_field in ("provider_open_time_ms", "provider_close_time_ms"):
        raw_value = getattr(candle, raw_field)
        if raw_value is not None and (type(raw_value) is not int or raw_value < 0):
            raise CacheWriteRejectedError(f"{raw_field} must be a non-negative integer or None.")
    if not isinstance(candle.timestamp, datetime):
        raise CacheWriteRejectedError("Candle timestamp must be a datetime.")
    _require_aware(candle.timestamp, "candle.timestamp")
    values = (candle.open, candle.high, candle.low, candle.close, candle.volume)
    if any(isinstance(value, bool) or not isinstance(value, (int, float)) for value in values):
        raise CacheWriteRejectedError("OHLCV values must be numeric.")
    if not all(math.isfinite(float(value)) for value in values):
        raise CacheWriteRejectedError("OHLCV values must be finite.")
    if min(candle.open, candle.high, candle.low, candle.close) <= 0 or candle.volume < 0:
        raise CacheWriteRejectedError("Prices must be positive and volume non-negative.")
    if candle.high < max(candle.open, candle.close, candle.low):
        raise CacheWriteRejectedError("Candle high is inconsistent.")
    if candle.low > min(candle.open, candle.close, candle.high):
        raise CacheWriteRejectedError("Candle low is inconsistent.")


def _validate_payload_shape(payload: dict[str, Any], *, format_version: int) -> None:
    feed = payload.get("feed")
    if not isinstance(feed, dict):
        raise CacheCorruptionError("Cached feed payload must be an object.")
    required = {
        "candles", "last_received_at", "last_candle_close_time",
        "source", "ohlcv_integrity", "data_hash", "volume_unit",
    }
    if format_version == CACHE_FORMAT_VERSION:
        required = required | {"source_data_hash"}
    allowed = (required, required | {"provenance"})
    if set(feed) not in allowed or not isinstance(feed["candles"], list) or not feed["candles"]:
        raise CacheCorruptionError("Cached feed payload has an invalid shape.")
    if format_version == LEGACY_CACHE_FORMAT_VERSION and feed["data_hash"] is not None and (
        not isinstance(feed["data_hash"], str)
        or re.fullmatch(r"(?:sha256:)?[0-9a-f]{64}", feed["data_hash"]) is None
    ):
        raise CacheCorruptionError("Legacy cached source data hash is invalid.")
    if "provenance" in feed:
        provenance = feed["provenance"]
        if provenance is not None:
            if not isinstance(provenance, dict):
                raise CacheCorruptionError("Cached provider provenance must be an object.")
            expected_provenance = {
                "request_id", "endpoint", "contract_id", "request_started_at",
                "response_received_at", "response_sha256", "http_status_code",
                "http_age", "http_etag", "http_date",
            }
            if set(provenance) != expected_provenance:
                raise CacheCorruptionError("Cached provider provenance has an invalid shape.")
            _validate_provenance_payload(provenance)
    if not isinstance(feed["source"], str) or not feed["source"]:
        raise CacheCorruptionError("Cached source is invalid.")
    try:
        integrity = OHLCVIntegrity(feed["ohlcv_integrity"])
    except (TypeError, ValueError) as exc:
        raise CacheCorruptionError("Cached OHLCV integrity is invalid.") from exc
    if integrity is not OHLCVIntegrity.VALID:
        raise CacheCorruptionError("Cached OHLCV integrity is not valid.")
    try:
        volume_unit = VolumeUnit(feed["volume_unit"])
    except (TypeError, ValueError) as exc:
        raise CacheCorruptionError("Cached volume unit is invalid.") from exc
    if volume_unit is not VolumeUnit.BASE_ASSET:
        raise CacheCorruptionError("Cached volume unit is not base asset.")
    received_at = _parse_datetime(feed["last_received_at"], "last_received_at")
    declared_close = _parse_datetime(feed["last_candle_close_time"], "last_candle_close_time")
    key = payload.get("key")
    timeframe_duration = {
        "4H": timedelta(hours=4),
        "1D": timedelta(days=1),
    }.get(key.get("timeframe") if isinstance(key, dict) else None)
    if timeframe_duration is None:
        raise CacheCorruptionError("Cached timeframe is invalid.")
    previous: datetime | None = None
    for item in feed["candles"]:
        legacy_candle_fields = {
            "timestamp", "open", "high", "low", "close", "volume", "is_complete"
        }
        raw_timestamp_fields = {
            "provider_open_time_ms", "provider_close_time_ms"
        }
        if not isinstance(item, dict) or set(item) not in (
            legacy_candle_fields, legacy_candle_fields | raw_timestamp_fields
        ):
            raise CacheCorruptionError("Cached candle has an invalid shape.")
        for raw_field in raw_timestamp_fields:
            if raw_field in item and item[raw_field] is not None and (
                type(item[raw_field]) is not int or item[raw_field] < 0
            ):
                raise CacheCorruptionError(f"Cached {raw_field} is invalid.")
        timestamp = _parse_datetime(item["timestamp"], "candle.timestamp")
        raw_open = item.get("provider_open_time_ms")
        raw_close = item.get("provider_close_time_ms")
        if raw_open is not None:
            epoch = datetime(1970, 1, 1, tzinfo=timezone.utc)
            delta = timestamp.astimezone(timezone.utc) - epoch
            if delta.microseconds % 1_000:
                raise CacheCorruptionError(
                    "Cached candle timestamp exceeds raw provider millisecond precision."
                )
            normalized_open_ms = (
                delta.days * 86_400_000
                + delta.seconds * 1_000
                + delta.microseconds // 1_000
            )
            if raw_open != normalized_open_ms:
                raise CacheCorruptionError(
                    "Cached raw provider open time disagrees with normalized candle timestamp."
                )
        if raw_open is not None and raw_close is not None:
            duration_ms = int(timeframe_duration.total_seconds() * 1_000)
            if not raw_open <= raw_close <= raw_open + duration_ms - 1:
                raise CacheCorruptionError("Cached raw provider close time is outside its candle interval.")
        if previous is not None and timestamp <= previous:
            raise CacheCorruptionError("Cached candle timestamps are not strictly increasing.")
        previous = timestamp
        if item["is_complete"] is not True:
            raise CacheCorruptionError("Cached candle is not complete.")
        try:
            candle = Candle(
                timestamp=timestamp,
                open=item["open"], high=item["high"], low=item["low"],
                close=item["close"], volume=item["volume"],
                is_complete=item["is_complete"],
            )
            _validate_candle(candle)
        except (TypeError, ValueError, CacheWriteRejectedError) as exc:
            raise CacheCorruptionError("Cached candle failed OHLCV validation.") from exc
    final_open = _parse_datetime(feed["candles"][-1]["timestamp"], "final candle timestamp")
    final_close = final_open.astimezone(timezone.utc) + timeframe_duration
    if final_close != declared_close.astimezone(timezone.utc):
        raise CacheCorruptionError(
            "Cached last_candle_close_time is inconsistent with the final candle and timeframe."
        )
    if received_at.astimezone(timezone.utc) < final_close:
        raise CacheCorruptionError("Cached provider receipt time precedes the final candle close.")
    if format_version == CACHE_FORMAT_VERSION:
        source_hash = feed["source_data_hash"]
        if source_hash is not None and (
            not isinstance(source_hash, str)
            or re.fullmatch(r"(?:sha256:)?[0-9a-f]{64}", source_hash) is None
        ):
            raise CacheCorruptionError("Cached source_data_hash is invalid.")
        if feed["source"] == "binance" and feed.get("provenance") is not None:
            if source_hash != feed["provenance"]["response_sha256"]:
                raise CacheCorruptionError("Cached Binance source hash disagrees with response provenance.")
        normalized_candles = tuple(
            Candle(
                timestamp=_parse_datetime(item["timestamp"], "candle.timestamp"),
                open=item["open"], high=item["high"], low=item["low"],
                close=item["close"], volume=item["volume"],
                is_complete=item["is_complete"],
            )
            for item in feed["candles"]
        )
        expected_hash = canonical_candle_snapshot_hash(normalized_candles, volume_unit)
        if feed["data_hash"] != expected_hash:
            raise CacheCorruptionError("Cached canonical candle snapshot hash mismatch.")
