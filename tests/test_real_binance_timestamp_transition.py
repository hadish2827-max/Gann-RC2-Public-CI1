"""Verify Binance Spot's public archive timestamp-unit transition with real files.

This network test downloads one pre-transition and one post-transition monthly
BTCUSDT daily archive, verifies each official SHA-256 sidecar, and imports both
through the public CSV adapter. It contains no private strategy or RC2 rules.
"""
from __future__ import annotations

import hashlib
import io
import re
import time
import urllib.error
import urllib.request
import zipfile
from datetime import datetime, timezone

import pytest

from adapters.csv_data import CSVDataAdapter
from core.contracts.datafeed import DataStatus, OHLCVIntegrity, VolumeUnit


CASES = (
    {
        "month": "2024-12",
        "url": (
            "https://data.binance.vision/data/spot/monthly/klines/"
            "BTCUSDT/1d/BTCUSDT-1d-2024-12.zip"
        ),
        "filename": "BTCUSDT-1d-2024-12.csv",
        "expected_rows": 31,
        "timestamp_digits": 13,
        "timeframe": "1D",
    },
    {
        "month": "2025-01",
        "url": (
            "https://data.binance.vision/data/spot/monthly/klines/"
            "BTCUSDT/1d/BTCUSDT-1d-2025-01.zip"
        ),
        "filename": "BTCUSDT-1d-2025-01.csv",
        "expected_rows": 31,
        "timestamp_digits": 16,
        "timeframe": "1D",
    },
    {
        "month": "2024-12",
        "url": (
            "https://data.binance.vision/data/spot/monthly/klines/"
            "BTCUSDT/4h/BTCUSDT-4h-2024-12.zip"
        ),
        "filename": "BTCUSDT-4h-2024-12.csv",
        "expected_rows": 186,
        "timestamp_digits": 13,
        "timeframe": "4H",
    },
    {
        "month": "2025-01",
        "url": (
            "https://data.binance.vision/data/spot/monthly/klines/"
            "BTCUSDT/4h/BTCUSDT-4h-2025-01.zip"
        ),
        "filename": "BTCUSDT-4h-2025-01.csv",
        "expected_rows": 186,
        "timestamp_digits": 16,
        "timeframe": "4H",
    },
)
NOW = datetime(2026, 12, 1, 12, 0, tzinfo=timezone.utc)


def download(url: str) -> bytes:
    last_error: Exception | None = None
    for attempt in range(3):
        try:
            request = urllib.request.Request(
                url, headers={"User-Agent": "Public-Binance-Archive-CI"}
            )
            with urllib.request.urlopen(request, timeout=60) as response:
                return response.read()
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            last_error = exc
            if attempt < 2:
                time.sleep(2 ** attempt)
    raise AssertionError(f"Unable to download {url}: {last_error}")


@pytest.mark.parametrize("case", CASES, ids=lambda item: item["month"])
def test_real_archive_checksum_timestamp_unit_and_csv_import(case, tmp_path):
    archive_bytes = download(case["url"])
    checksum_text = download(case["url"] + ".CHECKSUM").decode("ascii").strip()
    match = re.search(r"(?i)\b([0-9a-f]{64})\b", checksum_text)
    assert match, f"Unrecognized official CHECKSUM content: {checksum_text!r}"
    assert hashlib.sha256(archive_bytes).hexdigest() == match.group(1).lower()

    with zipfile.ZipFile(io.BytesIO(archive_bytes)) as archive:
        members = [name for name in archive.namelist() if name.endswith(".csv")]
        assert members == [case["filename"]]
        csv_bytes = archive.read(members[0])

    rows = [line.split(b",") for line in csv_bytes.splitlines() if line.strip()]
    assert len(rows) == case["expected_rows"]
    assert all(len(row) == 12 for row in rows)
    assert {len(row[0]) for row in rows} == {case["timestamp_digits"]}
    assert {len(row[6]) for row in rows} == {case["timestamp_digits"]}

    csv_path = tmp_path / case["filename"]
    csv_path.write_bytes(csv_bytes)
    feed = CSVDataAdapter(
        csv_path, reference_market="binance"
    ).load("BTC/USDT", case["timeframe"], now=NOW)

    assert feed.error is None, feed.error
    assert feed.candles is not None
    assert len(feed.candles) == case["expected_rows"]
    assert feed.status is DataStatus.OFFLINE
    assert feed.ohlcv_integrity is OHLCVIntegrity.VALID
    assert feed.volume_unit is VolumeUnit.BASE_ASSET
    assert all(candle.is_complete for candle in feed.candles)
    assert feed.candles[0].timestamp.year == int(case["month"][:4])
    assert feed.candles[0].timestamp.month == int(case["month"][5:])
