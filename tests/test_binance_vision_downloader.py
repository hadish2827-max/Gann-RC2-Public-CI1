from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import io
from pathlib import Path
import zipfile

import pytest

from scripts import download_binance_vision_history as downloader


def _monthly_csv(interval: str, month: str) -> bytes:
    year, mon = downloader.parse_month(month)
    from calendar import monthrange
    from datetime import timedelta

    start = datetime(year, mon, 1, tzinfo=timezone.utc)
    interval_ms = downloader.INTERVALS[interval]
    rows = []
    count = monthrange(year, mon)[1] * (6 if interval == "4h" else 1)
    digits = downloader.expected_timestamp_digits(month)
    for index in range(count):
        opened = start + timedelta(milliseconds=index * interval_ms)
        open_ms = int(opened.timestamp() * 1000)
        close_ms = open_ms + interval_ms - 1
        factor = 1000 if digits == 16 else 1
        values = [
            str(open_ms * factor), "100", "101", "99", "100.5", "2",
            str(close_ms * factor), "200", "10", "1", "100", "0",
        ]
        rows.append(",".join(values))
    return ("\n".join(rows) + "\n").encode("utf-8")


def _zip_bytes(filename: str, csv_bytes: bytes) -> bytes:
    stream = io.BytesIO()
    with zipfile.ZipFile(stream, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr(filename, csv_bytes)
    return stream.getvalue()


def test_month_range_and_last_complete_month_are_utc_deterministic():
    assert downloader.month_range("2024-11", "2025-02") == [
        "2024-11", "2024-12", "2025-01", "2025-02"
    ]
    assert downloader.last_complete_month(
        datetime(2026, 1, 1, 0, 0, tzinfo=timezone.utc)
    ) == "2025-12"


@pytest.mark.parametrize(
    ("month", "digits"),
    [("2024-12", 13), ("2025-01", 16)],
)
def test_validate_full_month_across_timestamp_unit_transition(month, digits):
    result = downloader.validate_csv(_monthly_csv("1d", month), "1d", month)
    assert result["rows"] == (31 if month == "2024-12" else 31)
    assert result["timestamp_digits"] == digits


def test_validate_csv_rejects_missing_candle():
    csv_bytes = _monthly_csv("1d", "2025-02")
    rows = csv_bytes.splitlines()
    with pytest.raises(downloader.ArchiveError, match="expected 28 rows"):
        downloader.validate_csv(b"\n".join(rows[:-1]) + b"\n", "1d", "2025-02")


def test_validate_csv_rejects_duplicate_or_gap():
    rows = _monthly_csv("1d", "2025-02").splitlines()
    rows[5] = rows[4]
    with pytest.raises(downloader.ArchiveError, match="duplicate, out of order, or leaves"):
        downloader.validate_csv(b"\n".join(rows) + b"\n", "1d", "2025-02")


def test_download_month_preserves_archive_checksum_and_csv(monkeypatch, tmp_path):
    month = "2025-02"
    symbol = "BTCUSDT"
    interval = "1d"
    _, _, csv_name = downloader.archive_urls(symbol, interval, month)
    csv_bytes = _monthly_csv(interval, month)
    archive_bytes = _zip_bytes(csv_name, csv_bytes)
    digest = hashlib.sha256(archive_bytes).hexdigest()
    checksum = f"{digest}  {symbol}-{interval}-{month}.zip\n".encode("ascii")
    responses = iter([archive_bytes, checksum])
    monkeypatch.setattr(downloader, "_download", lambda _url: next(responses))

    result = downloader.download_month(tmp_path, symbol, interval, month)

    assert result["status"] == "downloaded_verified"
    assert result["rows"] == 28
    assert (tmp_path / "archives/BTCUSDT/1d/BTCUSDT-1d-2025-02.zip").read_bytes() == archive_bytes
    assert (tmp_path / "archives/BTCUSDT/1d/BTCUSDT-1d-2025-02.zip.CHECKSUM").read_bytes() == checksum
    assert (tmp_path / "csv/BTCUSDT/1d/BTCUSDT-1d-2025-02.csv").read_bytes() == csv_bytes


def test_download_month_records_prelisting_404_without_fabricating_data(monkeypatch, tmp_path):
    def missing(_url):
        raise FileNotFoundError("not listed")

    monkeypatch.setattr(downloader, "_download", missing)
    result = downloader.download_month(tmp_path, "BTCUSDT", "1d", "2017-01")
    assert result["status"] == "unavailable_404"
    assert not (tmp_path / "csv").exists()


def test_checksum_mismatch_is_rejected():
    with pytest.raises(downloader.ArchiveError, match="SHA-256 mismatch"):
        downloader.verify_checksum(b"archive", "0" * 64)


def test_archive_url_is_limited_to_spot_monthly_klines():
    url, checksum, filename = downloader.archive_urls("BTCUSDT", "4h", "2024-12")
    assert url.endswith("/BTCUSDT/4h/BTCUSDT-4h-2024-12.zip")
    assert checksum == url + ".CHECKSUM"
    assert filename == "BTCUSDT-4h-2024-12.csv"



def test_validate_csv_rejects_invalid_ohlc_relationship():
    rows = _monthly_csv("1d", "2025-02").decode("utf-8").splitlines()
    fields = rows[0].split(",")
    fields[2] = "98"  # high below open, low and close
    rows[0] = ",".join(fields)
    with pytest.raises(downloader.ArchiveError, match="OHLC relationships"):
        downloader.validate_csv(("\n".join(rows) + "\n").encode(), "1d", "2025-02")


def test_validate_full_four_hour_month():
    result = downloader.validate_csv(_monthly_csv("4h", "2025-02"), "4h", "2025-02")
    assert result["rows"] == 168
    assert result["interval_ms"] == 14_400_000
