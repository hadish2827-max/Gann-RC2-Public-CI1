from datetime import datetime, timezone

import httpx
import pytest

from adapters.binance_reference import BinanceDataAdapter


NOW = datetime(2026, 11, 25, 12, 0, tzinfo=timezone.utc)
START_MS = int(datetime(2026, 11, 20, tzinfo=timezone.utc).timestamp() * 1000)
END_MS = START_MS + 2 * 24 * 60 * 60 * 1000


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("start_time_ms", True),
        ("end_time_ms", False),
    ],
)
def test_fetch_history_rejects_boolean_timestamp_bounds(field, value):
    adapter = BinanceDataAdapter(
        transport=httpx.MockTransport(
            lambda request: httpx.Response(200, json=[])
        )
    )
    bounds = {
        "start_time_ms": START_MS,
        "end_time_ms": END_MS,
    }
    bounds[field] = value

    try:
        with pytest.raises(ValueError, match=field):
            adapter.fetch_history(
                "BTC/USDT",
                "1D",
                **bounds,
                now=NOW,
            )
    finally:
        adapter.close()


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("limit", True),
        ("max_pages", False),
    ],
)
def test_fetch_history_rejects_boolean_pagination_controls(field, value):
    requests = []
    adapter = BinanceDataAdapter(
        transport=httpx.MockTransport(
            lambda request: (requests.append(request), httpx.Response(200, json=[]))[1]
        )
    )
    options = {
        "start_time_ms": START_MS,
        "end_time_ms": END_MS,
        "limit": 10,
        "max_pages": 2,
        "now": NOW,
    }
    options[field] = value

    try:
        with pytest.raises(ValueError, match=field):
            adapter.fetch_history("BTC/USDT", "1D", **options)
        assert requests == []
    finally:
        adapter.close()


def test_fetch_history_rejects_reversed_timestamp_bounds_before_network_io():
    requests = []
    adapter = BinanceDataAdapter(
        transport=httpx.MockTransport(
            lambda request: (requests.append(request), httpx.Response(200, json=[]))[1]
        )
    )
    try:
        with pytest.raises(ValueError, match="must not be later"):
            adapter.fetch_history(
                "BTC/USDT",
                "1D",
                start_time_ms=END_MS,
                end_time_ms=START_MS,
                now=NOW,
            )
        assert requests == []
    finally:
        adapter.close()


def test_fetch_history_rejects_naive_clock_before_network_io():
    requests = []
    adapter = BinanceDataAdapter(
        transport=httpx.MockTransport(
            lambda request: (requests.append(request), httpx.Response(200, json=[]))[1]
        )
    )
    try:
        with pytest.raises(TypeError, match="timezone-aware"):
            adapter.fetch_history(
                "BTC/USDT",
                "1D",
                start_time_ms=START_MS,
                end_time_ms=END_MS,
                now=datetime(2026, 11, 25, 12, 0),
            )
        assert requests == []
    finally:
        adapter.close()
