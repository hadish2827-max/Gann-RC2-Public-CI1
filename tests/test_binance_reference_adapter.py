import hashlib
import time
from threading import Event, Lock, Thread
from datetime import datetime, timedelta, timezone

import httpx
import pytest

from adapters.binance_reference import (
    BINANCE_KLINES_PATH,
    BinanceAPIError,
    BinanceDataAdapter,
    BinanceReferenceResult,
    BinanceTransportError,
)
from adapters.market_data import (
    ProviderDataError,
    datetime_from_epoch_ms,
    parse_binance_klines,
)
from core.contracts.datafeed import (
    DataFeedResult, DataStatus, VolumeUnit, canonical_candle_snapshot_hash,
)
from services.trusted_receipt_time import TrustedReceiptTimeAnchor


NOW = datetime(2026, 11, 25, 12, 0, tzinfo=timezone.utc)
DAY_MS = 24 * 60 * 60 * 1000
FOUR_HOURS_MS = 4 * 60 * 60 * 1000
OPEN_MS = int(datetime(2026, 11, 24, tzinfo=timezone.utc).timestamp() * 1000)


def row(open_ms=OPEN_MS, interval_ms=DAY_MS, *, base_volume="1.25",
        quote_volume="112500", close_time=None):
    return [
        open_ms, "90000", "92000", "89000", "91000", base_volume,
        open_ms + interval_ms - 1 if close_time is None else close_time,
        quote_volume, 100, "0.6", "54000", "0",
    ]


def make_adapter(payload, *, status=200):
    requests = []

    def handler(request):
        requests.append(request)
        if payload is None:
            return httpx.Response(status, content=b"null")
        return httpx.Response(status, json=payload)

    adapter = BinanceDataAdapter(transport=httpx.MockTransport(handler))
    return adapter, requests


def test_fetches_public_btcusdt_klines_and_uses_base_asset_volume():
    adapter, requests = make_adapter([row()])
    try:
        result = adapter.fetch_reference("BTC/USDT", "1D", now=NOW)
    finally:
        adapter.close()

    assert isinstance(result, BinanceReferenceResult)
    assert not isinstance(result, DataFeedResult)
    assert result.source == "binance"
    assert result.market == "BTCUSDT"
    assert result.symbol == "BTC/USDT"
    assert result.timeframe == "1D"
    assert result.volume_unit is VolumeUnit.BASE_ASSET
    assert result.candles[0].volume == 1.25
    assert result.retrieved_at == NOW
    assert requests[0].url.path == BINANCE_KLINES_PATH
    assert dict(requests[0].url.params) == {
        "symbol": "BTCUSDT", "interval": "1d", "limit": "1000"
    }


def test_passes_explicit_time_range_and_page_limit():
    adapter, requests = make_adapter([])
    try:
        result = adapter.fetch_reference(
            "BTC/USDT", "4H", start_time_ms=OPEN_MS,
            end_time_ms=OPEN_MS + FOUR_HOURS_MS, limit=25, now=NOW,
        )
    finally:
        adapter.close()

    assert result.candles == ()
    assert dict(requests[0].url.params) == {
        "symbol": "BTCUSDT", "interval": "4h", "limit": "25",
        "startTime": str(OPEN_MS),
        "endTime": str(OPEN_MS + FOUR_HOURS_MS),
    }


@pytest.mark.parametrize(
    ("symbol", "timeframe", "message"),
    [
        ("ETH/USDT", "1D", "only supports BTC/USDT"),
        ("BTC/USDT", "1H", "only supports 4H and 1D"),
    ],
)
def test_rejects_market_or_timeframe_outside_rc2(symbol, timeframe, message):
    adapter, _ = make_adapter([])
    try:
        with pytest.raises(ValueError, match=message):
            adapter.fetch_reference(symbol, timeframe, now=NOW)
    finally:
        adapter.close()


@pytest.mark.parametrize("limit", [0, 1001, True, 1.5, "10"])
def test_rejects_invalid_page_limit(limit):
    adapter, _ = make_adapter([])
    try:
        with pytest.raises(ValueError, match="between 1 and 1000"):
            adapter.fetch_reference("BTC/USDT", "1D", limit=limit, now=NOW)
    finally:
        adapter.close()


@pytest.mark.parametrize("value", [-1, True, 1.5, "123"])
def test_rejects_invalid_timestamp_filters(value):
    adapter, _ = make_adapter([])
    try:
        with pytest.raises(ValueError, match="non-negative integer"):
            adapter.fetch_reference(
                "BTC/USDT", "1D", start_time_ms=value, now=NOW
            )
    finally:
        adapter.close()


def test_rejects_reversed_time_range():
    adapter, _ = make_adapter([])
    try:
        with pytest.raises(ValueError, match="must not be later"):
            adapter.fetch_reference(
                "BTC/USDT", "1D", start_time_ms=2, end_time_ms=1, now=NOW
            )
    finally:
        adapter.close()


def test_rejects_naive_clock():
    adapter, _ = make_adapter([])
    try:
        with pytest.raises(TypeError, match="timezone-aware"):
            adapter.fetch_reference(
                "BTC/USDT", "1D", now=datetime(2026, 11, 25)
            )
    finally:
        adapter.close()


def test_network_failure_is_distinct_from_invalid_market_data():
    def handler(request):
        raise httpx.ConnectTimeout("timed out")

    adapter = BinanceDataAdapter(transport=httpx.MockTransport(handler))
    try:
        with pytest.raises(BinanceTransportError, match="ConnectTimeout"):
            adapter.fetch_reference("BTC/USDT", "1D", now=NOW)
    finally:
        adapter.close()


def test_transport_failure_has_no_provider_receipt_timestamp():
    def handler(request):
        raise httpx.ConnectTimeout("timed out")

    adapter = BinanceDataAdapter(transport=httpx.MockTransport(handler))
    try:
        result = adapter.fetch("BTC/USDT", "1D", now=NOW)
    finally:
        adapter.close()

    assert result.status is DataStatus.OFFLINE
    assert result.error_type == "network"
    assert result.last_received_at is None
    assert result.provenance is None
    assert result.receipt_time_attestation is None


def test_http_error_is_reported_as_api_error():
    adapter, _ = make_adapter({"code": -1003, "msg": "Too many requests"}, status=429)
    try:
        with pytest.raises(BinanceAPIError, match="HTTP 429"):
            adapter.fetch_reference("BTC/USDT", "1D", now=NOW)
    finally:
        adapter.close()


def test_http_418_blocks_requests_until_explicit_manual_review():
    requests = []
    def handler(request):
        requests.append(request)
        if len(requests) == 1:
            return httpx.Response(418, json={"code": -1003, "msg": "IP banned"})
        return httpx.Response(200, json=[row()])

    adapter = BinanceDataAdapter(transport=httpx.MockTransport(handler))
    try:
        first = adapter.fetch("BTC/USDT", "1D", now=NOW)
        assert first.status is DataStatus.OFFLINE
        assert first.error_type == "data"
        assert adapter.blocked_by_418 is True

        second = adapter.fetch("BTC/USDT", "1D", now=NOW)
        assert second.status is DataStatus.OFFLINE
        assert second.error_type == "data"
        assert len(requests) == 1

        with pytest.raises(ValueError, match="Manual confirmation"):
            adapter.clear_418_block_after_manual_review(confirmed=False)
        adapter.clear_418_block_after_manual_review(confirmed=True)
        assert adapter.blocked_by_418 is False

        recovered = adapter.fetch("BTC/USDT", "1D", now=NOW)
        assert recovered.status is DataStatus.LIVE
        assert recovered.error is None
        assert recovered.data_hash == canonical_candle_snapshot_hash(recovered.candles, recovered.volume_unit)
        assert recovered.data_hash.startswith("sha256:")
        assert recovered.source_data_hash == recovered.provenance.response_sha256
        assert len(requests) == 2
    finally:
        adapter.close()


@pytest.mark.parametrize("payload", [{"unexpected": "object"}, "bad", None])
def test_rejects_non_array_payload(payload):
    adapter, _ = make_adapter(payload)
    try:
        with pytest.raises(ProviderDataError, match="JSON array"):
            adapter.fetch_reference("BTC/USDT", "1D", now=NOW)
    finally:
        adapter.close()


def test_rejects_invalid_json():
    def handler(request):
        return httpx.Response(200, content=b"{not-json")

    adapter = BinanceDataAdapter(transport=httpx.MockTransport(handler))
    try:
        with pytest.raises(ProviderDataError, match="valid JSON"):
            adapter.fetch_reference("BTC/USDT", "1D", now=NOW)
    finally:
        adapter.close()


def test_rejects_more_rows_than_requested():
    adapter, _ = make_adapter([row(), row(OPEN_MS + DAY_MS)])
    try:
        with pytest.raises(ProviderDataError, match="more rows"):
            adapter.fetch_reference("BTC/USDT", "1D", limit=1, now=NOW)
    finally:
        adapter.close()


@pytest.mark.parametrize(
    ("timeframe", "interval_ms"),
    [("4H", FOUR_HOURS_MS), ("1D", DAY_MS)],
)
def test_rejects_unaligned_candle_open_time_for_each_supported_timeframe(
    timeframe, interval_ms
):
    aligned_open = OPEN_MS if timeframe == "1D" else (
        int(datetime(2026, 11, 24, 4, 0, tzinfo=timezone.utc).timestamp() * 1000)
    )
    adapter, _ = make_adapter([row(aligned_open + 1, interval_ms)])
    try:
        with pytest.raises(ProviderDataError, match="not aligned"):
            adapter.fetch_reference("BTC/USDT", timeframe, now=NOW)
    finally:
        adapter.close()


def test_rejects_candles_outside_requested_range():
    adapter, _ = make_adapter([row()])
    try:
        with pytest.raises(ProviderDataError, match="before start_time_ms"):
            adapter.fetch_reference(
                "BTC/USDT", "1D", start_time_ms=OPEN_MS + 1, now=NOW
            )
    finally:
        adapter.close()


def test_keeps_binance_reference_result_out_of_execution_feed_contract():
    adapter, _ = make_adapter([row()])
    try:
        result = adapter.fetch_reference("BTC/USDT", "1D", now=NOW)
    finally:
        adapter.close()

    assert not hasattr(result, "status")
    assert not hasattr(result, "last_candle_close_time")
    assert not hasattr(result, "provider_verified")
    assert not hasattr(result, "error_type")
    assert isinstance(result.candles, tuple)


def test_historical_shortened_close_time_remains_valid():
    open_ms = int(datetime(2018, 2, 8, tzinfo=timezone.utc).timestamp() * 1000)
    adapter, _ = make_adapter([
        row(open_ms, FOUR_HOURS_MS, close_time=open_ms + 28 * 60 * 1000)
    ])
    try:
        result = adapter.fetch_reference("BTC/USDT", "4H", now=NOW)
    finally:
        adapter.close()

    assert result.candles[0].is_complete is True
    assert result.candles[0].volume == 1.25


def test_adapter_uses_injected_transport_without_real_network():
    adapter, requests = make_adapter([])
    try:
        adapter.fetch_reference("BTC/USDT", "1D", now=NOW)
    finally:
        adapter.close()
    assert len(requests) == 1


def test_fetch_history_records_retrieval_time_after_pagination():
    before = datetime.now(timezone.utc)
    aligned_day = before.replace(hour=0, minute=0, second=0, microsecond=0)
    open_ms = int((aligned_day - timedelta(days=1)).timestamp() * 1000)
    adapter, _ = make_adapter([row(open_ms)])
    try:
        history = adapter.fetch_history(
            "BTC/USDT", "1D", start_time_ms=open_ms,
            end_time_ms=open_ms,
        )
    finally:
        adapter.close()
    after = datetime.now(timezone.utc)

    assert before <= history.retrieved_at <= after


def test_fetch_history_walks_multiple_pages_without_duplicates():
    first_open = int(datetime(2026, 11, 20, tzinfo=timezone.utc).timestamp() * 1000)
    opens = [first_open + index * DAY_MS for index in range(4)]
    requests = []

    def handler(request):
        requests.append(request)
        cursor = int(request.url.params["startTime"])
        page_rows = [row(value) for value in opens if value >= cursor][:2]
        return httpx.Response(200, json=page_rows)

    adapter = BinanceDataAdapter(transport=httpx.MockTransport(handler))
    try:
        result = adapter.fetch_history(
            "BTC/USDT", "1D", start_time_ms=opens[0],
            end_time_ms=opens[-1], limit=2, max_pages=3, now=NOW,
        )
    finally:
        adapter.close()

    assert result.pages_fetched == 2
    assert result.pagination_complete is True
    assert [int(item.timestamp.timestamp() * 1000) for item in result.candles] == opens
    assert len({item.timestamp for item in result.candles}) == 4
    assert [int(request.url.params["startTime"]) for request in requests] == [
        opens[0], opens[2]
    ]


def test_fetch_history_preserves_gaps_without_synthesizing_candles():
    first_open = int(datetime(2026, 11, 20, tzinfo=timezone.utc).timestamp() * 1000)
    opens = [first_open, first_open + 2 * DAY_MS, first_open + 3 * DAY_MS]

    def handler(request):
        cursor = int(request.url.params["startTime"])
        return httpx.Response(
            200, json=[row(value) for value in opens if value >= cursor][:2]
        )

    adapter = BinanceDataAdapter(transport=httpx.MockTransport(handler))
    try:
        result = adapter.fetch_history(
            "BTC/USDT", "1D", start_time_ms=opens[0],
            end_time_ms=opens[-1], limit=2, max_pages=3, now=NOW,
        )
    finally:
        adapter.close()

    assert len(result.candles) == 3
    assert (result.candles[1].timestamp - result.candles[0].timestamp).days == 2


def test_fetch_history_reports_truncation_at_max_pages():
    first_open = int(datetime(2026, 11, 20, tzinfo=timezone.utc).timestamp() * 1000)
    opens = [first_open + index * DAY_MS for index in range(5)]
    requests = []

    def handler(request):
        requests.append(request)
        cursor = int(request.url.params["startTime"])
        return httpx.Response(
            200, json=[row(value) for value in opens if value >= cursor][:2]
        )

    adapter = BinanceDataAdapter(transport=httpx.MockTransport(handler))
    try:
        result = adapter.fetch_history(
            "BTC/USDT", "1D", start_time_ms=opens[0],
            end_time_ms=opens[-1], limit=2, max_pages=2, now=NOW,
        )
    finally:
        adapter.close()

    assert result.pages_fetched == 2
    assert result.pagination_complete is False
    assert len(result.candles) == 4
    assert len(requests) == 2


def test_fetch_history_rejects_server_page_that_repeats_previous_timestamp():
    first_open = int(datetime(2026, 11, 20, tzinfo=timezone.utc).timestamp() * 1000)
    calls = 0

    def handler(request):
        nonlocal calls
        calls += 1
        if calls == 1:
            return httpx.Response(200, json=[row(first_open), row(first_open + DAY_MS)])
        return httpx.Response(
            200, json=[row(first_open + DAY_MS), row(first_open + 2 * DAY_MS)]
        )

    adapter = BinanceDataAdapter(transport=httpx.MockTransport(handler))
    try:
        with pytest.raises(ProviderDataError, match="before start_time_ms"):
            adapter.fetch_history(
                "BTC/USDT", "1D", start_time_ms=first_open,
                end_time_ms=first_open + 3 * DAY_MS, limit=2,
                max_pages=3, now=NOW,
            )
    finally:
        adapter.close()


def test_fetch_history_does_not_mark_future_end_complete_on_short_page():
    first_open = int(datetime(2026, 11, 20, tzinfo=timezone.utc).timestamp() * 1000)
    requests = []

    def handler(request):
        requests.append(request)
        if len(requests) == 1:
            return httpx.Response(200, json=[row(first_open)])
        return httpx.Response(200, json=[])

    adapter = BinanceDataAdapter(transport=httpx.MockTransport(handler))
    try:
        result = adapter.fetch_history(
            "BTC/USDT", "1D", start_time_ms=first_open,
            end_time_ms=first_open + 10 * DAY_MS, limit=2, max_pages=5, now=NOW,
        )
        assert result.pagination_complete is False
        assert result.pages_fetched == 2
        assert len(result.candles) == 1
        with pytest.raises(ValueError, match="max_pages"):
            adapter.fetch_history(
                "BTC/USDT", "1D", start_time_ms=first_open,
                end_time_ms=first_open + DAY_MS, max_pages=0, now=NOW,
            )
    finally:
        adapter.close()
    assert len(requests) == 2


def test_fetch_history_continues_after_short_page_for_past_end_bound():
    first_open = int(datetime(2026, 11, 20, tzinfo=timezone.utc).timestamp() * 1000)
    opens = [first_open + index * DAY_MS for index in range(3)]
    requests = []
    later_now = datetime(2026, 12, 5, 12, 0, tzinfo=timezone.utc)

    def handler(request):
        requests.append(request)
        cursor = int(request.url.params["startTime"])
        available = [row(value) for value in opens if value >= cursor]
        return httpx.Response(200, json=available[:1])

    adapter = BinanceDataAdapter(transport=httpx.MockTransport(handler))
    try:
        result = adapter.fetch_history(
            "BTC/USDT", "1D", start_time_ms=opens[0],
            end_time_ms=opens[-1], limit=2, max_pages=5, now=later_now,
        )
    finally:
        adapter.close()

    assert result.pagination_complete is True
    assert result.pages_fetched == 3
    assert len(result.candles) == 3
    assert len(requests) == 3


def test_fetch_history_marks_aligned_range_complete_when_next_candle_is_after_end():
    first_open = int(datetime(2026, 11, 20, tzinfo=timezone.utc).timestamp() * 1000)
    adapter, requests = make_adapter([row(first_open)])
    try:
        result = adapter.fetch_history(
            "BTC/USDT", "1D", start_time_ms=first_open,
            end_time_ms=first_open + DAY_MS - 1, limit=1, max_pages=3, now=NOW,
        )
    finally:
        adapter.close()
    assert result.pagination_complete is True
    assert result.pages_fetched == 1
    assert len(result.candles) == 1
    assert len(requests) == 1

def test_future_dated_candle_is_not_exposed_by_completed_market_feed():
    future_open = OPEN_MS + 2 * DAY_MS
    adapter, _ = make_adapter([row(), row(future_open)])
    try:
        result = adapter.fetch("BTC/USDT", "1D", now=NOW)
    finally:
        adapter.close()

    # This is a fail-closed boundary, not a future-timestamp quarantine policy:
    # the future row remains incomplete and cannot enter the completed feed.
    assert result.status is DataStatus.LIVE
    assert result.candles is not None
    assert [candle.timestamp for candle in result.candles] == [
        datetime(2026, 11, 24, 0, 0, tzinfo=timezone.utc)
    ]
    assert result.last_candle_close_time == datetime(
        2026, 11, 25, 0, 0, tzinfo=timezone.utc
    )



def test_epoch_millisecond_conversion_preserves_millisecond_component():
    value = 1_800_000_000_123
    converted = datetime_from_epoch_ms(value)
    assert converted.microsecond == 123_000
    delta = converted - datetime(1970, 1, 1, tzinfo=timezone.utc)
    round_trip = (
        delta.days * 86_400_000
        + delta.seconds * 1_000
        + delta.microseconds // 1_000
    )
    assert round_trip == value


@pytest.mark.parametrize("raw_timestamp", [1.0, True, "2026-11-24T00:00:00Z", ""])
def test_kline_parser_rejects_ambiguous_or_non_integer_epoch_timestamps(raw_timestamp):
    payload = row()
    payload[0] = raw_timestamp
    with pytest.raises(ProviderDataError, match="integer|ASCII digit"):
        parse_binance_klines([payload], timeframe="1d", now=NOW)


def test_kline_parser_rejects_epoch_timestamp_outside_datetime_range():
    payload = row(10**20)
    with pytest.raises(ProviderDataError, match="supported datetime range"):
        parse_binance_klines([payload], timeframe="1d", now=NOW)


def test_kline_parser_collapses_exact_duplicate_candles_but_rejects_conflicts():
    identical = parse_binance_klines(
        [row(), row()], timeframe="1d", now=NOW
    )
    assert len(identical) == 1

    conflicting = row(base_volume="2.5")
    with pytest.raises(ProviderDataError, match="conflicting candle payloads"):
        parse_binance_klines(
            [row(), conflicting], timeframe="1d", now=NOW
        )


@pytest.mark.parametrize(
    "close_time",
    [OPEN_MS - 1, OPEN_MS + DAY_MS],
)
def test_kline_parser_rejects_close_time_outside_inclusive_interval(close_time):
    with pytest.raises(ProviderDataError, match="outside the 1d interval"):
        parse_binance_klines(
            [row(close_time=close_time)], timeframe="1d", now=NOW
        )



def test_reference_response_carries_request_provenance_and_raw_body_hash():
    raw_body = httpx.Response(200, json=[row()]).content
    def handler(request):
        return httpx.Response(
            200, content=raw_body,
            headers={"Content-Type": "application/json", "Age": "3", "ETag": '"abc123"',
                     "Date": "Wed, 25 Nov 2026 12:00:00 GMT"},
        )

    adapter = BinanceDataAdapter(transport=httpx.MockTransport(handler))
    try:
        result = adapter.fetch_reference("BTC/USDT", "1D", now=NOW)
    finally:
        adapter.close()

    provenance = result.provenance
    assert provenance is not None
    assert provenance.request_id
    assert len(provenance.request_id) == 32
    assert provenance.endpoint == f"GET {BINANCE_KLINES_PATH}"
    assert provenance.contract_id == "binance-spot-klines-v1"
    assert provenance.request_started_at == NOW
    assert provenance.response_received_at == NOW
    assert provenance.response_sha256 == hashlib.sha256(raw_body).hexdigest()
    assert provenance.http_status_code == 200
    assert provenance.http_age == "3"
    assert provenance.http_etag == '"abc123"'
    assert provenance.http_date == "Wed, 25 Nov 2026 12:00:00 GMT"


def test_each_history_page_retains_its_own_request_provenance():
    first_open = int(datetime(2026, 11, 20, tzinfo=timezone.utc).timestamp() * 1000)
    opens = [first_open + index * DAY_MS for index in range(3)]
    def handler(request):
        cursor = int(request.url.params["startTime"])
        page_rows = [row(value) for value in opens if value >= cursor][:2]
        return httpx.Response(200, json=page_rows)

    adapter = BinanceDataAdapter(transport=httpx.MockTransport(handler))
    try:
        result = adapter.fetch_history(
            "BTC/USDT", "1D", start_time_ms=opens[0],
            end_time_ms=opens[-1], limit=2, max_pages=3, now=NOW,
        )
    finally:
        adapter.close()

    assert result.pages_fetched == 2
    assert len(result.page_provenance) == 2
    assert len({item.request_id for item in result.page_provenance}) == 2
    assert all(item.response_sha256 for item in result.page_provenance)


def test_live_feed_exposes_same_provenance_as_reference_response():
    adapter, _ = make_adapter([row()])
    try:
        result = adapter.fetch("BTC/USDT", "1D", now=NOW)
    finally:
        adapter.close()

    assert result.provenance is not None
    assert result.provenance.response_sha256
    assert result.last_received_at == result.provenance.response_received_at



def test_runtime_provenance_records_response_time_after_request_start():
    def handler(request):
        time.sleep(0.02)
        return httpx.Response(200, json=[row()])

    adapter = BinanceDataAdapter(transport=httpx.MockTransport(handler))
    try:
        result = adapter.fetch("BTC/USDT", "1D")
    finally:
        adapter.close()

    assert result.provenance is not None
    assert result.provenance.response_received_at > result.provenance.request_started_at
    assert result.last_received_at == result.provenance.response_received_at



def test_http_429_error_feed_retains_response_provenance():
    body = b'{"code":-1003,"msg":"Too many requests"}'
    def handler(request):
        return httpx.Response(
            429, content=body,
            headers={
                "Age": "1",
                "ETag": '"limited"',
                "Date": "Wed, 25 Nov 2026 12:00:00 GMT",
            },
        )

    adapter = BinanceDataAdapter(transport=httpx.MockTransport(handler))
    try:
        result = adapter.fetch("BTC/USDT", "1D", now=NOW)
    finally:
        adapter.close()

    assert result.status is DataStatus.OFFLINE
    assert result.provenance is not None
    assert result.provenance.http_status_code == 429
    assert result.provenance.response_sha256 == hashlib.sha256(body).hexdigest()
    assert result.provenance.http_age == "1"
    assert result.provenance.http_etag == '"limited"'


def test_http_418_error_feed_retains_response_provenance():
    body = b'{"code":-1003,"msg":"IP banned"}'
    adapter = BinanceDataAdapter(
        transport=httpx.MockTransport(
            lambda request: httpx.Response(418, content=body)
        )
    )
    try:
        result = adapter.fetch("BTC/USDT", "1D", now=NOW)
    finally:
        adapter.close()

    assert result.status is DataStatus.OFFLINE
    assert result.provenance is not None
    assert result.provenance.http_status_code == 418
    assert result.provenance.response_sha256 == hashlib.sha256(body).hexdigest()



def test_invalid_success_response_retains_http_provenance():
    body = b"{not-json"
    adapter = BinanceDataAdapter(
        transport=httpx.MockTransport(
            lambda request: httpx.Response(200, content=body)
        )
    )
    try:
        result = adapter.fetch("BTC/USDT", "1D", now=NOW)
    finally:
        adapter.close()

    assert result.status is DataStatus.OFFLINE
    assert result.provenance is not None
    assert result.provenance.http_status_code == 200
    assert result.provenance.response_sha256 == hashlib.sha256(body).hexdigest()
    assert "valid JSON" in result.error



def test_runtime_history_records_each_page_request_start_independently():
    first_open = int(datetime(2026, 11, 20, tzinfo=timezone.utc).timestamp() * 1000)
    opens = [first_open + index * DAY_MS for index in range(3)]

    def handler(request):
        time.sleep(0.02)
        cursor = int(request.url.params["startTime"])
        return httpx.Response(200, json=[row(value) for value in opens if value >= cursor][:2])

    adapter = BinanceDataAdapter(transport=httpx.MockTransport(handler))
    try:
        result = adapter.fetch_history(
            "BTC/USDT", "1D", start_time_ms=opens[0],
            end_time_ms=opens[-1], limit=2, max_pages=3,
        )
    finally:
        adapter.close()

    assert result.pages_fetched == 2
    assert len(result.page_provenance) == 2
    first, second = result.page_provenance
    assert second.request_started_at > first.request_started_at
    assert first.response_received_at > first.request_started_at
    assert second.response_received_at > second.request_started_at


def test_http_418_circuit_breaker_blocks_concurrent_waiting_request():
    first_request_entered = Event()
    release_first_request = Event()
    requests = []

    class ObservedLock:
        def __init__(self):
            self._lock = Lock()
            self._counter_lock = Lock()
            self._attempts = 0
            self.second_attempt = Event()

        def __enter__(self):
            with self._counter_lock:
                self._attempts += 1
                if self._attempts == 2:
                    self.second_attempt.set()
            self._lock.acquire()
            return self

        def __exit__(self, exc_type, exc, traceback):
            self._lock.release()

    def handler(request):
        requests.append(request)
        first_request_entered.set()
        assert release_first_request.wait(timeout=2)
        return httpx.Response(418, json={"code": -1003, "msg": "IP banned"})

    adapter = BinanceDataAdapter(transport=httpx.MockTransport(handler))
    observed_lock = ObservedLock()
    adapter._request_lock = observed_lock
    results = []
    errors = []

    def fetch():
        try:
            results.append(adapter.fetch("BTC/USDT", "1D", now=NOW))
        except Exception as exc:  # surfaced below as a test failure
            errors.append(exc)

    first = Thread(target=fetch)
    second = Thread(target=fetch)
    try:
        first.start()
        assert first_request_entered.wait(timeout=2)
        second.start()
        # The second caller has reached the lock and is blocked behind request 1.
        assert observed_lock.second_attempt.wait(timeout=2)
        release_first_request.set()
        first.join(timeout=2)
        second.join(timeout=2)

        assert not first.is_alive()
        assert not second.is_alive()
        assert errors == []
        assert len(requests) == 1
        assert len(results) == 2
        assert all(result.status is DataStatus.OFFLINE for result in results)
        assert all(result.error_type == "data" for result in results)
        assert adapter.blocked_by_418 is True
    finally:
        release_first_request.set()
        first.join(timeout=2)
        second.join(timeout=2)
        adapter.close()


@pytest.mark.parametrize(
    ("field_index", "value", "message"),
    [
        (7, "-1", "volumes must not be negative"),
        (7, "nan", "must be finite"),
        (7, "not-a-number", "is not numeric"),
        (8, -1, "trade count must be a non-negative integer"),
        (8, 1.5, "trade count must be a non-negative integer"),
        (8, True, "trade count must be a non-negative integer"),
        (9, "-0.1", "taker-buy volumes must not be negative"),
        (10, "-1", "taker-buy volumes must not be negative"),
        (9, "1.2501", "taker-buy base volume exceeds total base volume"),
        (10, "112500.1", "taker-buy quote volume exceeds total quote volume"),
    ],
)
def test_rejects_binance_kline_semantic_field_drift(field_index, value, message):
    payload = row()
    payload[field_index] = value

    with pytest.raises(ProviderDataError, match=message):
        parse_binance_klines([payload], timeframe="1d", now=NOW)


def test_accepts_zero_trade_candle_with_zero_volume_fields():
    payload = row(base_volume="0", quote_volume="0")
    payload[8] = 0
    payload[9] = "0"
    payload[10] = "0"

    candles = parse_binance_klines([payload], timeframe="1d", now=NOW)

    assert len(candles) == 1
    assert candles[0].volume == 0


@pytest.mark.parametrize(
    ("trade_count", "base_volume", "quote_volume", "message"),
    [
        (0, "1.25", "112500", "non-zero volume but zero trades"),
        (100, "0", "0", "trades but zero total volume"),
        (100, "1.25", "0", "trades but zero total volume"),
    ],
)
def test_rejects_trade_count_and_total_volume_inconsistency(
    trade_count, base_volume, quote_volume, message
):
    payload = row(base_volume=base_volume, quote_volume=quote_volume)
    payload[8] = trade_count

    with pytest.raises(ProviderDataError, match=message):
        parse_binance_klines([payload], timeframe="1d", now=NOW)


def test_accepts_ascii_integer_string_trade_count_from_csv_rows():
    payload = row()
    payload[8] = "100"

    candles = parse_binance_klines([payload], timeframe="1d", now=NOW)

    assert len(candles) == 1
    assert candles[0].volume == 1.25


def test_http_error_uses_trusted_receipt_attestation_when_anchor_is_active():
    from datetime import timedelta

    ticks = iter([1_000_000_000])
    anchor_time = datetime(2026, 12, 2, 12, 0, tzinfo=timezone.utc)
    anchor = TrustedReceiptTimeAnchor(
        trusted_utc_at_anchor=anchor_time,
        monotonic_anchor_ns=900_000_000,
        session_id="session-http-error",
        reference_id="https-date-quorum:test-a,test-b",
        measurement_id="sha256:" + "c" * 64,
        uncertainty=timedelta(milliseconds=12),
        valid_until_monotonic_ns=2_000_000_000,
    )
    adapter = BinanceDataAdapter(
        transport=httpx.MockTransport(
            lambda request: httpx.Response(429, json={"code": -1003, "msg": "Too many requests"})
        ),
        monotonic_ns=lambda: next(ticks),
    )
    adapter.set_receipt_time_anchor(anchor)
    try:
        result = adapter.fetch("BTC/USDT", "1D")
    finally:
        adapter.set_receipt_time_anchor(None)
        adapter.close()

    assert result.status is DataStatus.OFFLINE
    assert result.error_type == "network"
    assert result.last_received_at == anchor_time + timedelta(milliseconds=100)
    assert result.receipt_time_attestation is not None
    assert result.receipt_time_attestation.session_id == anchor.session_id
    assert result.provenance is not None
    assert result.provenance.response_received_at != result.last_received_at


def test_runtime_fetch_uses_trusted_receipt_anchor_and_preserves_host_clock_provenance():
    from datetime import timedelta

    ticks = iter([1_000_000_000])
    anchor_time = datetime(2026, 12, 2, 12, 0, tzinfo=timezone.utc)
    anchor = TrustedReceiptTimeAnchor(
        trusted_utc_at_anchor=anchor_time,
        monotonic_anchor_ns=900_000_000,
        session_id="session-rc2-test",
        reference_id="https-date-quorum:test-a,test-b",
        measurement_id="sha256:" + "a" * 64,
        uncertainty=timedelta(milliseconds=12),
        valid_until_monotonic_ns=2_000_000_000,
    )
    adapter = BinanceDataAdapter(
        transport=httpx.MockTransport(lambda request: httpx.Response(200, json=[row()])),
        monotonic_ns=lambda: next(ticks),
    )
    adapter.set_receipt_time_anchor(anchor)
    try:
        result = adapter.fetch("BTC/USDT", "1D")
    finally:
        adapter.set_receipt_time_anchor(None)
        adapter.close()

    assert result.receipt_time_attestation is not None
    assert result.last_received_at == anchor_time + timedelta(milliseconds=100)
    assert result.receipt_time_attestation.receipt_monotonic_ns == 1_000_000_000
    assert result.receipt_time_attestation.session_id == anchor.session_id
    assert result.receipt_time_attestation.uncertainty_microseconds == 12_000
    assert result.provenance.response_received_at != result.last_received_at
    assert result.provenance.response_received_at.tzinfo is not None


def test_runtime_fetch_fails_closed_when_trusted_receipt_anchor_is_expired():
    ticks = iter([2_000_000_001])
    anchor = TrustedReceiptTimeAnchor(
        trusted_utc_at_anchor=datetime(2026, 12, 2, 12, 0, tzinfo=timezone.utc),
        monotonic_anchor_ns=1_000_000_000,
        session_id="session-expired",
        reference_id="https-date-quorum:test-a,test-b",
        measurement_id="sha256:" + "b" * 64,
        uncertainty=timedelta(milliseconds=10),
        valid_until_monotonic_ns=2_000_000_000,
    )
    adapter = BinanceDataAdapter(
        transport=httpx.MockTransport(lambda request: httpx.Response(200, json=[row()])),
        monotonic_ns=lambda: next(ticks),
    )
    adapter.set_receipt_time_anchor(anchor)
    try:
        result = adapter.fetch("BTC/USDT", "1D")
    finally:
        adapter.close()

    assert result.status is DataStatus.OFFLINE
    assert result.candles is None
    assert result.last_received_at is None
    assert result.receipt_time_attestation is None
    assert "trusted_receipt_time_projection_rejected" in result.error
