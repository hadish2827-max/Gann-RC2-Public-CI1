from dataclasses import replace
from datetime import datetime, timedelta, timezone

import pytest

from core.contracts.datafeed import (
    Candle, DataFeedResult, DataStatus, OHLCVIntegrity, VolumeUnit,
    canonical_candle_snapshot_hash,
)


UTC = timezone.utc


def candle(*, timestamp=None, close=105.0, volume=12.5):
    return Candle(
        timestamp=timestamp or datetime(2026, 1, 1, tzinfo=UTC),
        open=100.0, high=110.0, low=90.0, close=close,
        volume=volume, is_complete=True,
    )


def test_timezone_offsets_are_normalized_to_utc():
    utc_value = candle()
    offset_value = candle(timestamp=datetime(2026, 1, 1, 2, tzinfo=timezone(timedelta(hours=2))))

    assert canonical_candle_snapshot_hash((utc_value,)) == canonical_candle_snapshot_hash((offset_value,))


def test_market_value_changes_snapshot_hash():
    assert canonical_candle_snapshot_hash((candle(),)) != canonical_candle_snapshot_hash((candle(close=106.0),))


def test_none_volume_is_distinct_from_zero():
    assert canonical_candle_snapshot_hash((candle(volume=None),)) != canonical_candle_snapshot_hash((candle(volume=0.0),))


def test_hash_is_order_sensitive():
    first = candle()
    second = candle(timestamp=datetime(2026, 1, 2, tzinfo=UTC))

    assert canonical_candle_snapshot_hash((first, second)) != canonical_candle_snapshot_hash((second, first))


def test_datafeed_result_derives_canonical_hash_and_preserves_source_digest():
    item = candle()
    result = DataFeedResult(
        candles=[item], status=DataStatus.OFFLINE,
        last_received_at=datetime(2026, 1, 2, tzinfo=UTC),
        last_candle_close_time=datetime(2026, 1, 2, tzinfo=UTC),
        source="csv", ohlcv_integrity=OHLCVIntegrity.VALID,
        data_hash="raw-file-sha256",
    )

    assert result.data_hash == canonical_candle_snapshot_hash((item,))
    assert result.source_data_hash == "raw-file-sha256"


def test_datafeed_result_recomputes_hash_when_snapshot_changes():
    original = DataFeedResult(
        candles=[candle()], status=DataStatus.OFFLINE,
        last_received_at=None, last_candle_close_time=None,
        source="fixture", ohlcv_integrity=OHLCVIntegrity.UNKNOWN,
    )
    revised = replace(original, candles=[candle(close=106.0)])

    assert original.data_hash != revised.data_hash


@pytest.mark.parametrize("value", [True, float("nan"), float("inf")])
def test_hash_rejects_boolean_and_non_finite_prices(value):
    with pytest.raises(ValueError):
        canonical_candle_snapshot_hash((replace(candle(), close=value),))


def test_volume_denomination_is_part_of_snapshot_identity():
    candles = (candle(),)
    base_hash = canonical_candle_snapshot_hash(candles, VolumeUnit.BASE_ASSET)
    quote_hash = canonical_candle_snapshot_hash(candles, VolumeUnit.QUOTE_ASSET)

    assert base_hash != quote_hash


def test_datafeed_result_hash_binds_its_volume_unit():
    common = {
        "candles": [candle()],
        "status": DataStatus.OFFLINE,
        "last_received_at": datetime(2026, 1, 2, tzinfo=UTC),
        "last_candle_close_time": datetime(2026, 1, 2, tzinfo=UTC),
        "source": "fixture",
        "ohlcv_integrity": OHLCVIntegrity.VALID,
    }
    base_feed = DataFeedResult(**common, volume_unit=VolumeUnit.BASE_ASSET)
    quote_feed = DataFeedResult(**common, volume_unit=VolumeUnit.QUOTE_ASSET)

    assert base_feed.data_hash != quote_feed.data_hash
