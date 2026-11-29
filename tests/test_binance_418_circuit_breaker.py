from datetime import datetime, timezone

import httpx
import pytest

from adapters.binance_reference import BinanceDataAdapter
from core.contracts.datafeed import DataStatus


NOW = datetime(2026, 11, 29, 12, 0, tzinfo=timezone.utc)


def test_http_418_blocks_all_subsequent_requests_until_manual_review():
    calls = []

    def handler(request):
        calls.append(request)
        return httpx.Response(
            418,
            json={"code": -1003, "msg": "IP banned"},
            request=request,
        )

    adapter = BinanceDataAdapter(transport=httpx.MockTransport(handler))
    try:
        first = adapter.fetch("BTC/USDT", "4H", now=NOW)
        assert first.status is DataStatus.OFFLINE
        assert first.error_type == "data"
        assert adapter.blocked_by_418 is True

        second = adapter.fetch("BTC/USDT", "4H", now=NOW)
        assert second.status is DataStatus.OFFLINE
        assert "manual review" in second.error
        assert len(calls) == 1
    finally:
        adapter.close()


def test_http_418_block_requires_explicit_manual_confirmation():
    calls = []

    def handler(request):
        calls.append(request)
        return httpx.Response(418, json={"msg": "IP banned"}, request=request)

    adapter = BinanceDataAdapter(transport=httpx.MockTransport(handler))
    try:
        adapter.fetch("BTC/USDT", "1D", now=NOW)
        with pytest.raises(ValueError, match="Manual confirmation"):
            adapter.clear_418_block_after_manual_review(confirmed=False)
        assert adapter.blocked_by_418 is True

        adapter.clear_418_block_after_manual_review(confirmed=True)
        assert adapter.blocked_by_418 is False
        assert len(calls) == 1
    finally:
        adapter.close()
