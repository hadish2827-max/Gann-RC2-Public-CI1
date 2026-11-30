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
