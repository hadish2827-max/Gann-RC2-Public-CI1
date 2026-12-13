from datetime import datetime, timezone

import httpx
import pytest

from adapters.gateio_spot import (
    GateIODataAdapter, GateIODataError, parse_gateio_candlesticks,
)
from core.contracts.datafeed import DataStatus, VolumeUnit

# Captured Gate.io BTC_USDT 4h row. Layout:
# [t, quote turnover, close, high, low, open, base volume, is_closed]
OPEN = 1796932800
NOW_BEFORE = datetime(2026, 12, 10, 23, 59, 53, tzinfo=timezone.utc)
NOW_AFTER = datetime(2026, 12, 11, 0, 0, 10, tzinfo=timezone.utc)
CAPTURED_OPEN_ROW = [
    str(OPEN), "120067885.62033370", "46899.7", "47662.5",
    "46693.9", "47494.1", "2539.52013100", "false",
]
CAPTURED_FINAL_ROW = [
    str(OPEN), "120088146.97502190", "46921.3", "47662.5",
    "46693.9", "47494.1", "2539.95211500", "true",
]
FOUR_HOURS = 4 * 60 * 60
CAPTURED_WS_FINAL = {
    "t": "1796932800", "c": "46921.3", "h": "47662.5",
    "l": "46693.9", "o": "47494.1", "v": "120088146.9750219",
    "a": "2539.952115", "w": True,
}


def _row(open_seconds, *, complete=True, close="46921.3"):
    return [
        str(open_seconds), "120088146.97502190", close, "47662.5",
        "46693.9", "47494.1", "2539.95211500",
        "true" if complete else "false",
    ]


def test_captured_gateio_row_maps_base_volume_not_quote_turnover():
    candle = parse_gateio_candlesticks(
        [CAPTURED_FINAL_ROW], timeframe="4H", now=NOW_AFTER,
    )[0]
    assert candle.timestamp == datetime(2026, 12, 10, 20, 0, tzinfo=timezone.utc)
    assert candle.open == 47494.1
    assert candle.high == 47662.5
    assert candle.low == 46693.9
    assert candle.close == 46921.3
    assert candle.volume == 2539.952115
    assert candle.is_complete is True
    # Compare the canonical candle with the matching final WebSocket update.
    assert candle.timestamp.timestamp() == int(CAPTURED_WS_FINAL["t"])
    assert candle.open == float(CAPTURED_WS_FINAL["o"])
    assert candle.high == float(CAPTURED_WS_FINAL["h"])
    assert candle.low == float(CAPTURED_WS_FINAL["l"])
    assert candle.close == float(CAPTURED_WS_FINAL["c"])
    assert candle.volume == float(CAPTURED_WS_FINAL["a"])
    assert candle.is_complete is CAPTURED_WS_FINAL["w"]


def test_gateio_completion_flag_transitions_false_before_to_true_after_boundary():
    before = parse_gateio_candlesticks(
        [CAPTURED_OPEN_ROW], timeframe="4H", now=NOW_BEFORE,
    )[0]
    after = parse_gateio_candlesticks(
        [CAPTURED_FINAL_ROW], timeframe="4H", now=NOW_AFTER,
    )[0]
    assert before.is_complete is False
    assert after.is_complete is True
    assert before.timestamp == after.timestamp
    assert before.open == after.open
    assert before.high == after.high
    assert before.low == after.low
    assert after.close == 46921.3
    assert after.volume == 2539.952115


def test_gateio_does_not_infer_completion_from_wall_clock_when_flag_false():
    old_open = OPEN - FOUR_HOURS
    row = _row(old_open, complete=False)
    candle = parse_gateio_candlesticks(
        [row], timeframe="4H", now=NOW_AFTER,
    )[0]
    assert candle.is_complete is False


def test_gateio_honors_exchange_completion_flag_at_observed_boundary():
    observed_ws_completion = datetime(
        2026, 12, 10, 23, 59, 59, 772678, tzinfo=timezone.utc,
    )
    candle = parse_gateio_candlesticks(
        [CAPTURED_FINAL_ROW], timeframe="4H", now=observed_ws_completion,
    )[0]
    assert candle.is_complete is True


@pytest.mark.parametrize("timeframe", ["4H", "1D"])
def test_gateio_accepts_locked_timeframes(timeframe):
    interval = FOUR_HOURS if timeframe == "4H" else 24 * 60 * 60
    open_seconds = OPEN if timeframe == "4H" else OPEN - OPEN % interval
    candle = parse_gateio_candlesticks(
        [_row(open_seconds, complete=True)], timeframe=timeframe,
        now=datetime.fromtimestamp(open_seconds + interval + 10, tz=timezone.utc),
    )[0]
    assert candle.is_complete is True


@pytest.mark.parametrize("row", [
    [OPEN, 1, 2, 3, 1, 2, 1],  # seven-field ambiguity
    [OPEN, 1, 2, 3, 1, 2, 1, "yes"],
    [OPEN, 1, 2, 3, 1, 2, -1, True],
    [OPEN, 1, 2, 3, 1, 2, 1, 1],
])
def test_gateio_rejects_ambiguous_or_invalid_rows(row):
    with pytest.raises(GateIODataError):
        parse_gateio_candlesticks([row], timeframe="4H", now=NOW_AFTER)


def test_gateio_rejects_bad_ohlc_and_non_aligned_timestamp():
    bad_ohlc = [str(OPEN), "10", "47000", "46000", "46600", "47494", "2", "true"]
    with pytest.raises(GateIODataError, match="high"):
        parse_gateio_candlesticks([bad_ohlc], timeframe="4H", now=NOW_AFTER)
    with pytest.raises(GateIODataError, match="aligned"):
        parse_gateio_candlesticks([_row(OPEN + 1)], timeframe="4H", now=NOW_AFTER)


def test_gateio_rejects_duplicates_and_out_of_order_rows():
    with pytest.raises(GateIODataError, match="duplicate"):
        parse_gateio_candlesticks(
            [_row(OPEN), _row(OPEN)], timeframe="4H", now=NOW_AFTER,
        )
    later_now = datetime(2026, 12, 11, 8, 0, 10, tzinfo=timezone.utc)
    with pytest.raises(GateIODataError, match="chronological"):
        parse_gateio_candlesticks(
            [_row(OPEN + FOUR_HOURS), _row(OPEN)],
            timeframe="4H", now=later_now,
        )


def test_gateio_fetch_returns_completed_candles_and_base_volume():
    def handler(request):
        assert request.url.path.endswith("/spot/candlesticks")
        assert request.url.params["currency_pair"] == "BTC_USDT"
        assert request.url.params["interval"] == "4h"
        return httpx.Response(200, json=[CAPTURED_FINAL_ROW])

    with GateIODataAdapter(transport=httpx.MockTransport(handler)) as adapter:
        feed = adapter.fetch("BTC/USDT", "4H", now=NOW_AFTER)

    assert feed.source == "gateio"
    assert feed.status is DataStatus.LIVE
    assert feed.volume_unit is VolumeUnit.BASE_ASSET
    assert feed.last_candle_close_time == datetime(2026, 12, 11, 0, 0, tzinfo=timezone.utc)
    assert feed.candles[0].volume == 2539.952115
    assert feed.candles[0].is_complete is True
    assert feed.data_hash


def test_gateio_fetch_does_not_promote_incomplete_rest_candle():
    def handler(request):
        return httpx.Response(200, json=[CAPTURED_OPEN_ROW])

    with GateIODataAdapter(transport=httpx.MockTransport(handler)) as adapter:
        feed = adapter.fetch("BTC/USDT", "4H", now=NOW_BEFORE)

    assert feed.status is DataStatus.OFFLINE
    assert feed.candles is None
    assert feed.error_type == "data"


def test_gateio_fetch_classifies_transport_and_rate_limit_errors():
    def offline(request):
        raise httpx.ConnectTimeout("simulated outage")

    with GateIODataAdapter(transport=httpx.MockTransport(offline)) as adapter:
        feed = adapter.fetch("BTC/USDT", "4H", now=NOW_AFTER)
    assert feed.status is DataStatus.OFFLINE
    assert feed.error_type == "network"

    def limited(request):
        return httpx.Response(429, json={"label": "TOO_MANY_REQUESTS"})

    with GateIODataAdapter(transport=httpx.MockTransport(limited)) as adapter:
        feed = adapter.fetch("BTC/USDT", "4H", now=NOW_AFTER)
    assert feed.error_type == "network"


def test_gateio_fetch_rejects_wrong_market_and_timeframe():
    with GateIODataAdapter(transport=httpx.MockTransport(
        lambda request: httpx.Response(200, json=[])
    )) as adapter:
        with pytest.raises(ValueError, match="BTC/USDT"):
            adapter.fetch("ETH/USDT", "4H", now=NOW_AFTER)
        with pytest.raises(ValueError, match="4H and 1D"):
            adapter.fetch("BTC/USDT", "1H", now=NOW_AFTER)


def test_gateio_history_uses_bounded_from_to_windows_without_limit():
    second = OPEN + FOUR_HOURS
    requested = []

    def handler(request):
        requested.append(dict(request.url.params))
        return httpx.Response(200, json=[
            _row(OPEN, complete=True),
            _row(second, complete=True),
        ])

    history_now = datetime(2026, 12, 11, 4, 0, 10, tzinfo=timezone.utc)
    with GateIODataAdapter(transport=httpx.MockTransport(handler)) as adapter:
        history = adapter.fetch_history(
            "BTC/USDT", "4H", start_time=OPEN, end_time=second,
            now=history_now,
        )

    assert history.pagination_complete is True
    assert history.pages_fetched == 1
    assert [int(c.timestamp.timestamp()) for c in history.candles] == [OPEN, second]
    assert requested[0]["from"] == str(OPEN)
    assert requested[0]["to"] == str(second)
    assert "limit" not in requested[0]


def test_gateio_history_marks_truncation_when_page_budget_is_exhausted():
    start = OPEN
    end = OPEN + 1001 * FOUR_HOURS

    def handler(request):
        return httpx.Response(200, json=[_row(start, complete=True)])

    with GateIODataAdapter(transport=httpx.MockTransport(handler)) as adapter:
        history = adapter.fetch_history(
            "BTC/USDT", "4H", start_time=start, end_time=end,
            max_pages=1, now=NOW_AFTER,
        )
    assert history.pagination_complete is False


@pytest.mark.parametrize("timestamp", ["9999999999999", "1e9", "1.5", -1, 1.0])
def test_gateio_rejects_unsupported_timestamp_encodings(timestamp):
    row = _row(OPEN)
    row[0] = timestamp
    with pytest.raises(GateIODataError):
        parse_gateio_candlesticks([row], timeframe="4H", now=NOW_AFTER)


def test_gateio_history_advances_windows_without_filling_missing_candles():
    start = OPEN
    end = OPEN + 1000 * FOUR_HOURS
    requested = []

    def handler(request):
        params = dict(request.url.params)
        requested.append(params)
        if int(params["from"]) == start:
            return httpx.Response(200, json=[_row(start, complete=True)])
        return httpx.Response(200, json=[_row(end, complete=True)])

    history_now = datetime.fromtimestamp(end + FOUR_HOURS + 10, tz=timezone.utc)
    with GateIODataAdapter(transport=httpx.MockTransport(handler)) as adapter:
        history = adapter.fetch_history(
            "BTC/USDT", "4H", start_time=start, end_time=end,
            max_pages=2, now=history_now,
        )

    assert history.pagination_complete is True
    assert history.pages_fetched == 2
    assert len(requested) == 2
    assert int(requested[0]["to"]) == start + 999 * FOUR_HOURS
    assert int(requested[1]["from"]) == start + 1000 * FOUR_HOURS
    # The adapter does not invent the 999 missing candles between the two pages.
    assert [int(item.timestamp.timestamp()) for item in history.candles] == [start, end]
