"""Repeatable integration validation against the exact Binance Spot archives uploaded for RC2.

The CI job downloads the public archives, verifies the official SHA-256 sidecars,
pins the archive and extracted CSV bytes to the reviewed upload, then imports the
CSV through CSVDataAdapter. This test is intentionally run in a separate network
job rather than the ordinary offline unit-test suite.
"""
from __future__ import annotations

import csv
import hashlib
import io
import re
import time
import urllib.error
import urllib.request
import zipfile
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

import pytest

from adapters.csv_data import CSVDataAdapter
from core.contracts.datafeed import DataStatus, OHLCVIntegrity, VolumeUnit


ARCHIVES = {
    "4H": {
        "url": "https://data.binance.vision/data/spot/monthly/klines/BTCUSDT/4h/BTCUSDT-4h-2026-10.zip",
        "filename": "BTCUSDT-4h-2026-10.zip",
        "csv_filename": "BTCUSDT-4h-2026-10.csv",
        "zip_sha256": "5db9ba6b00d5c602f45d7a4d86aa624f16e8144b9bf792695f6ff920abf34076",
        "csv_sha256": "ce221883a83fa704eaeda1d05a4b022ee34659054725b3653c18c0ab9e566c13",
        "expected_rows": 186,
        "timeframe": "4H",
    },
    "1D": {
        "url": "https://data.binance.vision/data/spot/monthly/klines/BTCUSDT/1d/BTCUSDT-1d-2026-10.zip",
        "filename": "BTCUSDT-1d-2026-10.zip",
        "csv_filename": "BTCUSDT-1d-2026-10.csv",
        "zip_sha256": "be8a089a8c5902915ed13abdf7a5ce78f7cc4c4b8e0ed0c0b489f7bcf6eb08e8",
        "csv_sha256": "f7346b4b5ac84a575796e14b8ccf5bab40c69ecfa277b866a0645e1b66b4f8b5",
        "expected_rows": 31,
        "timeframe": "1D",
    },
}

NOW = datetime.now(timezone.utc)


def _download(url: str) -> bytes:
    last_error: Exception | None = None
    for attempt in range(3):
        try:
            request = urllib.request.Request(
                url, headers={"User-Agent": "Gann-Dynamic-Crypto-Analyzer-RC2-CI"}
            )
            with urllib.request.urlopen(request, timeout=45) as response:
                return response.read()
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            last_error = exc
            if attempt < 2:
                time.sleep(2 ** attempt)
    raise AssertionError(f"Unable to download {url}: {last_error}")


def _sha256(content: bytes) -> str:
    return hashlib.sha256(content).hexdigest()


@pytest.fixture(scope="module")
def real_archive_feeds(tmp_path_factory):
    root = tmp_path_factory.mktemp("binance-real-spot-archives")
    feeds = {}
    raw_rows = {}
    for label, spec in ARCHIVES.items():
        archive_url = spec["url"]
        archive_bytes = _download(archive_url)
        assert _sha256(archive_bytes) == spec["zip_sha256"], (
            f"{spec['filename']} differs from the exact archive uploaded for review"
        )

        checksum_bytes = _download(archive_url + ".CHECKSUM")
        checksum_text = checksum_bytes.decode("ascii").strip()
        match = re.search(r"(?i)\b([0-9a-f]{64})\b", checksum_text)
        assert match, f"Unrecognized Binance CHECKSUM content: {checksum_text!r}"
        assert match.group(1).lower() == _sha256(archive_bytes), (
            f"Official CHECKSUM mismatch for {spec['filename']}"
        )

        with zipfile.ZipFile(io.BytesIO(archive_bytes)) as archive:
            csv_members = [name for name in archive.namelist() if name.endswith(".csv")]
            assert csv_members == [spec["csv_filename"]]
            csv_bytes = archive.read(csv_members[0])
        assert _sha256(csv_bytes) == spec["csv_sha256"], (
            f"Extracted CSV differs from the uploaded {label} dataset"
        )

        raw_rows[label] = list(csv.reader(io.StringIO(csv_bytes.decode("utf-8"))))
        csv_path = root / spec["csv_filename"]
        csv_path.write_bytes(csv_bytes)
        adapter = CSVDataAdapter(csv_path, reference_market="binance")
        feed = adapter.load("BTC/USDT", spec["timeframe"], now=NOW)
        assert feed.error is None, feed.error
        assert feed.candles is not None
        feeds[label] = feed
    feeds["_raw_rows"] = raw_rows
    return feeds


@pytest.mark.parametrize("label", ["4H", "1D"])
def test_uploaded_binance_archive_imports_through_csv_adapter(real_archive_feeds, label):
    feed = real_archive_feeds[label]
    expected = ARCHIVES[label]

    assert len(feed.candles) == expected["expected_rows"]
    assert feed.source == "csv"
    assert feed.status is DataStatus.OFFLINE
    assert feed.ohlcv_integrity is OHLCVIntegrity.VALID
    assert feed.volume_unit is VolumeUnit.BASE_ASSET
    assert feed.error is None
    assert feed.data_hash == expected["csv_sha256"]
    assert all(candle.is_complete for candle in feed.candles)
    assert all(candle.volume is not None and candle.volume > 0 for candle in feed.candles)

    expected_start = datetime(2026, 10, 1, tzinfo=timezone.utc)
    assert feed.candles[0].timestamp == expected_start
    assert feed.candles[-1].timestamp == (
        datetime(2026, 10, 31, 20, tzinfo=timezone.utc)
        if label == "4H"
        else datetime(2026, 10, 31, tzinfo=timezone.utc)
    )


def test_real_daily_ohlcv_matches_six_real_four_hour_candles(real_archive_feeds):
    four_hour = real_archive_feeds["4H"].candles
    daily = real_archive_feeds["1D"].candles
    assert four_hour is not None and daily is not None

    by_day = {}
    for candle in four_hour:
        by_day.setdefault(candle.timestamp.date(), []).append(candle)

    assert len(daily) == 31
    for day_candle in daily:
        intraday = by_day[day_candle.timestamp.date()]
        assert len(intraday) == 6
        assert day_candle.open == intraday[0].open
        assert day_candle.high == max(item.high for item in intraday)
        assert day_candle.low == min(item.low for item in intraday)
        assert day_candle.close == intraday[-1].close
        assert day_candle.volume == pytest.approx(
            sum(item.volume for item in intraday), rel=1e-12, abs=1e-8
        )



def test_real_daily_quote_volume_trades_and_taker_buys_match_six_four_hour_rows(real_archive_feeds):
    raw = real_archive_feeds["_raw_rows"]
    four_hour_rows = raw["4H"]
    daily_rows = raw["1D"]

    def utc_day(row):
        token = row[0]
        open_ms = int(token) // (1000 if len(token) == 16 else 1)
        return datetime.fromtimestamp(open_ms / 1000, tz=timezone.utc).date()

    intraday_by_day = {}
    for row in four_hour_rows:
        intraday_by_day.setdefault(utc_day(row), []).append(row)
    daily_by_day = {utc_day(row): row for row in daily_rows}

    assert len(daily_by_day) == 31
    for day, daily in daily_by_day.items():
        intraday = intraday_by_day[day]
        assert len(intraday) == 6

        # Binance columns: OHLCV at 1..5, quote volume 7, trades 8,
        # taker-buy base volume 9, and taker-buy quote volume 10.
        for column in (1, 4):
            assert Decimal(daily[column]) == Decimal(intraday[0 if column == 1 else -1][column])
        assert Decimal(daily[2]) == max(Decimal(row[2]) for row in intraday)
        assert Decimal(daily[3]) == min(Decimal(row[3]) for row in intraday)
        for column in (5, 7, 9, 10):
            daily_total = Decimal(daily[column])
            intraday_total = sum(
                (Decimal(row[column]) for row in intraday), Decimal("0")
            )
            tolerance = max(Decimal("1e-8"), abs(daily_total) * Decimal("1e-12"))
            assert abs(daily_total - intraday_total) <= tolerance
        assert int(daily[8]) == sum(int(row[8]) for row in intraday)
