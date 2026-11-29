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


def test_http_418_serialization_blocks_concurrent_request_from_slipping_through():
    from threading import Event, Thread

    first_request_entered = Event()
    release_first_response = Event()
    second_started = Event()
    calls = []
    results = {}

    def handler(request):
        calls.append(request)
        first_request_entered.set()
        assert release_first_response.wait(timeout=5)
        return httpx.Response(
            418,
            json={"code": -1003, "msg": "IP banned"},
            request=request,
        )

    adapter = BinanceDataAdapter(transport=httpx.MockTransport(handler))
    try:
        def first_request():
            results["first"] = adapter.fetch("BTC/USDT", "4H", now=NOW)

        def second_request():
            second_started.set()
            results["second"] = adapter.fetch("BTC/USDT", "4H", now=NOW)

        first = Thread(target=first_request)
        second = Thread(target=second_request)
        first.start()
        assert first_request_entered.wait(timeout=5)
        second.start()
        assert second_started.wait(timeout=5)
        release_first_response.set()
        first.join(timeout=5)
        second.join(timeout=5)

        assert not first.is_alive()
        assert not second.is_alive()
        assert len(calls) == 1
        assert results["first"].status is DataStatus.OFFLINE
        assert results["second"].status is DataStatus.OFFLINE
        assert "manual review" in results["second"].error
        assert adapter.blocked_by_418 is True
    finally:
        release_first_response.set()
        adapter.close()
