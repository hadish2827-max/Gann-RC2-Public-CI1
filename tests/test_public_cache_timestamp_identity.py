from datetime import datetime, timedelta, timezone

import pytest

from core.contracts.datafeed import (
    Candle,
    DataFeedResult,
    DataStatus,
    OHLCVIntegrity,
    VolumeUnit,
)
from storage.datafeed_cache import (
    CacheKey,
    CacheWriteRejectedError,
    JsonFileDataFeedCache,
)


NOW = datetime(2026, 11, 25, 12, 0, tzinfo=timezone.utc)
KEY = CacheKey("binance", "BTC/USDT", "BTC/USDT", "4H")
FOUR_HOURS = timedelta(hours=4)


def _candle(open_time: datetime, close: float) -> Candle:
    return Candle(
        timestamp=open_time,
        open=close - 100,
        high=close + 100,
        low=close - 200,
        close=close,
        volume=1.0,
        is_complete=True,
    )


def _feed(candles: list[Candle]) -> DataFeedResult:
    return DataFeedResult(
        candles=candles,
        status=DataStatus.LIVE,
        last_received_at=NOW,
        last_candle_close_time=candles[-1].timestamp + FOUR_HOURS,
        source="binance",
        ohlcv_integrity=OHLCVIntegrity.VALID,
        volume_unit=VolumeUnit.BASE_ASSET,
    )


def test_cache_rejects_historical_timestamp_shift_when_snapshot_advances(tmp_path):
    cache = JsonFileDataFeedCache(tmp_path)
    day = datetime(2026, 11, 24, tzinfo=timezone.utc)

    original = _feed([
        _candle(day, 90_500.0),
        _candle(day + FOUR_HOURS, 91_000.0),
    ])
    cache.save(KEY, original)

    # The first historical candle has moved forward by two intervals.
    # The old 00:00 row disappears; 04:00 is unchanged; 08:00 now carries
    # the old 00:00 OHLCV; and a new 12:00 candle advances the snapshot close.
    revised = _feed([
        _candle(day + FOUR_HOURS, 91_000.0),
        _candle(day + 2 * FOUR_HOURS, 90_500.0),
        _candle(day + 3 * FOUR_HOURS, 92_000.0),
    ])

    with pytest.raises(CacheWriteRejectedError, match="historical|timestamp|snapshot"):
        cache.save(KEY, revised)


def test_cache_rejection_preserves_last_valid_snapshot_after_timestamp_shift(tmp_path):
    cache = JsonFileDataFeedCache(tmp_path)
    day = datetime(2026, 11, 24, tzinfo=timezone.utc)
    original = _feed([
        _candle(day, 90_500.0),
        _candle(day + FOUR_HOURS, 91_000.0),
    ])
    cache.save(KEY, original)

    revised = _feed([
        _candle(day + FOUR_HOURS, 91_000.0),
        _candle(day + 2 * FOUR_HOURS, 90_500.0),
        _candle(day + 3 * FOUR_HOURS, 92_000.0),
    ])
    with pytest.raises(CacheWriteRejectedError, match="historical timestamp"):
        cache.save(KEY, revised)

    preserved = cache.load(KEY)
    assert preserved is not None
    assert preserved.status is DataStatus.OFFLINE
    assert [candle.timestamp for candle in preserved.candles] == [
        day, day + FOUR_HOURS,
    ]
    assert [candle.close for candle in preserved.candles] == [90_500.0, 91_000.0]


def test_cache_accepts_append_only_snapshot_without_historical_rewrites(tmp_path):
    cache = JsonFileDataFeedCache(tmp_path)
    day = datetime(2026, 11, 24, tzinfo=timezone.utc)
    original = _feed([
        _candle(day, 90_500.0),
        _candle(day + FOUR_HOURS, 91_000.0),
    ])
    cache.save(KEY, original)

    appended = _feed([
        _candle(day, 90_500.0),
        _candle(day + FOUR_HOURS, 91_000.0),
        _candle(day + 2 * FOUR_HOURS, 92_000.0),
    ])
    cache.save(KEY, appended)

    stored = cache.load(KEY)
    assert stored is not None
    assert [candle.timestamp for candle in stored.candles] == [
        day, day + FOUR_HOURS, day + 2 * FOUR_HOURS,
    ]
