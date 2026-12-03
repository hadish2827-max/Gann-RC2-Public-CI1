from dataclasses import FrozenInstanceError
from datetime import datetime, timezone

import pytest

from core.contracts.datafeed import (
    Candle,
    DataFeedResult,
    DataStatus,
    OHLCVIntegrity,
)


UTC = timezone.utc


def candle(day=1):
    return Candle(
        timestamp=datetime(2026, 1, day, tzinfo=UTC),
        open=100.0,
        high=110.0,
        low=90.0,
        close=105.0,
        volume=12.5,
        is_complete=True,
    )


def feed(candles):
    return DataFeedResult(
        candles=candles,
        status=DataStatus.OFFLINE,
        last_received_at=datetime(2026, 1, 3, tzinfo=UTC),
        last_candle_close_time=datetime(2026, 1, 2, tzinfo=UTC),
        source="unit-test",
        ohlcv_integrity=OHLCVIntegrity.VALID,
        data_hash="sha256:" + "a" * 64,
    )


def test_list_input_is_copied_into_immutable_tuple():
    source = [candle()]
    result = feed(source)
    source.append(candle(2))

    assert isinstance(result.candles, tuple)
    assert len(result.candles) == 1


def test_tuple_input_cannot_be_extended():
    result = feed((candle(),))

    with pytest.raises(AttributeError):
        result.candles.append(candle(2))


def test_candle_values_are_frozen():
    result = feed([candle()])

    with pytest.raises(FrozenInstanceError):
        result.candles[0].close = 1.0


@pytest.mark.parametrize("value", ["invalid", b"invalid", 42])
def test_rejects_non_collection_candle_input(value):
    with pytest.raises(TypeError, match="candles_must_be_a_list_or_tuple"):
        feed(value)


def test_rejects_non_candle_members():
    with pytest.raises(TypeError, match="candles_must_contain_only_Candle"):
        feed([candle(), object()])


def test_none_remains_valid_for_error_feed():
    assert feed(None).candles is None
