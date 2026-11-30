"""Download and verify monthly Binance Spot Vision kline archives.

This is a public-data utility. It preserves the original ZIPs, official
CHECKSUM sidecars, extracted CSVs, and a machine-readable manifest. HTTP 404
is recorded as an unavailable/pre-listing month; other failures stop the run.
"""
from __future__ import annotations

import argparse
from calendar import monthrange
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
import hashlib
import io
import json
from pathlib import Path
import re
import time
import urllib.error
import urllib.request
import zipfile

COLUMNS = 12
INTERVALS = {"4h": 4 * 60 * 60 * 1000, "1d": 24 * 60 * 60 * 1000}
MICROSECOND_START = datetime(2025, 1, 1, tzinfo=timezone.utc)
CHECKSUM_RE = re.compile(r"(?i)\b([0-9a-f]{64})\b")


class ArchiveError(ValueError):
    """Raised when an archive, checksum, or CSV violates the public contract."""


def parse_month(value: str) -> tuple[int, int]:
    match = re.fullmatch(r"(\d{4})-(\d{2})", value)
    if not match:
        raise argparse.ArgumentTypeError("month must use YYYY-MM")
    year, month = map(int, match.groups())
    if not 1 <= month <= 12:
        raise argparse.ArgumentTypeError("month must be between 01 and 12")
    return year, month


def month_range(start: str, end: str) -> list[str]:
    sy, sm = parse_month(start)
    ey, em = parse_month(end)
    if (sy, sm) > (ey, em):
        raise ValueError("start month must not be after end month")
    result = []
    year, month = sy, sm
    while (year, month) <= (ey, em):
        result.append(f"{year:04d}-{month:02d}")
        month += 1
        if month == 13:
            year += 1
            month = 1
    return result


def last_complete_month(now: datetime | None = None) -> str:
    current = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    year, month = current.year, current.month - 1
    if month == 0:
        year, month = year - 1, 12
    return f"{year:04d}-{month:02d}"


def archive_urls(symbol: str, interval: str, month: str) -> tuple[str, str, str]:
    if not re.fullmatch(r"[A-Z0-9]{5,20}", symbol):
        raise ValueError("symbol must contain uppercase letters and digits")
    if interval not in INTERVALS:
        raise ValueError(f"unsupported interval: {interval}")
    parse_month(month)
    stem = f"{symbol}-{interval}-{month}"
    base = f"https://data.binance.vision/data/spot/monthly/klines/{symbol}/{interval}/{stem}"
    return base + ".zip", base + ".zip.CHECKSUM", stem + ".csv"


def expected_timestamp_digits(month: str) -> int:
    return 16 if month >= "2025-01" else 13


def verify_checksum(archive_bytes: bytes, checksum_text: str) -> str:
    match = CHECKSUM_RE.search(checksum_text)
    if not match:
        raise ArchiveError("official CHECKSUM sidecar has no SHA-256 digest")
    actual = hashlib.sha256(archive_bytes).hexdigest()
    expected = match.group(1).lower()
    if actual != expected:
        raise ArchiveError(f"archive SHA-256 mismatch: expected {expected}, got {actual}")
    return actual


def validate_csv(csv_bytes: bytes, interval: str, month: str) -> dict[str, int | str]:
    if interval not in INTERVALS:
        raise ArchiveError(f"unsupported interval: {interval}")
    try:
        text = csv_bytes.decode("utf-8-sig")
    except UnicodeDecodeError as exc:
        raise ArchiveError("CSV is not valid UTF-8") from exc
    rows = [line.split(",") for line in text.splitlines() if line.strip()]
    if not rows:
        raise ArchiveError("CSV contains no rows")
    if any(len(row) != COLUMNS for row in rows):
        raise ArchiveError("every Binance Spot kline row must contain 12 columns")

    digits = expected_timestamp_digits(month)
    interval_ms = INTERVALS[interval]
    year, mon = parse_month(month)
    days = monthrange(year, mon)[1]
    expected_rows = days * (6 if interval == "4h" else 1)
    if len(rows) != expected_rows:
        raise ArchiveError(f"expected {expected_rows} rows for {month} {interval}, got {len(rows)}")

    month_start = datetime(year, mon, 1, tzinfo=timezone.utc)
    expected_first_open = int(month_start.timestamp() * 1000)
    previous_open = None
    for number, row in enumerate(rows, start=1):
        open_token, close_token = row[0], row[6]
        if not open_token.isdigit() or not close_token.isdigit():
            raise ArchiveError(f"row {number} timestamps must be unsigned integers")
        if len(open_token) != digits or len(close_token) != digits:
            raise ArchiveError(f"row {number} timestamp precision does not match {month}")
        divisor = 1000 if digits == 16 else 1
        open_ms = int(open_token) // divisor
        close_ms = int(close_token) // divisor
        if open_ms % interval_ms:
            raise ArchiveError(f"row {number} open timestamp is not UTC interval-aligned")
        if close_ms != open_ms + interval_ms - 1:
            raise ArchiveError(f"row {number} close timestamp does not match interval")
        if number == 1 and open_ms != expected_first_open:
            raise ArchiveError("first candle does not begin at 00:00 UTC on the first day of the month")
        if previous_open is not None and open_ms != previous_open + interval_ms:
            raise ArchiveError(f"row {number} is duplicate, out of order, or leaves a candle gap")

        try:
            opened, high, low, closed, volume = (Decimal(row[index]) for index in range(1, 6))
            quote_volume = Decimal(row[7])
            trades = int(row[8])
            taker_base = Decimal(row[9])
            taker_quote = Decimal(row[10])
        except (InvalidOperation, ValueError) as exc:
            raise ArchiveError(f"row {number} contains a malformed numeric field") from exc
        numeric = (opened, high, low, closed, volume, quote_volume, taker_base, taker_quote)
        if not all(value.is_finite() for value in numeric):
            raise ArchiveError(f"row {number} contains a non-finite numeric field")
        if high < max(opened, low, closed) or low > min(opened, high, closed):
            raise ArchiveError(f"row {number} has inconsistent OHLC relationships")
        if min(volume, quote_volume, taker_base, taker_quote) < 0 or trades < 0:
            raise ArchiveError(f"row {number} has negative volume or trade count")
        previous_open = open_ms

    expected_last_open = expected_first_open + (expected_rows - 1) * interval_ms
    if previous_open != expected_last_open:
        raise ArchiveError("last candle does not end at the expected monthly interval boundary")

    return {"rows": len(rows), "timestamp_digits": digits, "interval_ms": interval_ms}


def _download(url: str, attempts: int = 3) -> bytes:
    last_error: Exception | None = None
    for attempt in range(attempts):
        try:
            request = urllib.request.Request(url, headers={"User-Agent": "Gann-RC2-Public-Archive-Tool"})
            with urllib.request.urlopen(request, timeout=60) as response:
                return response.read()
        except urllib.error.HTTPError as exc:
            if exc.code == 404:
                raise FileNotFoundError(url) from exc
            last_error = exc
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            last_error = exc
        if attempt + 1 < attempts:
            time.sleep(2 ** attempt)
    raise RuntimeError(f"download failed after {attempts} attempts: {url}: {last_error}")


def _atomic_write(path: Path, content: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + ".part")
    temporary.write_bytes(content)
    temporary.replace(path)


def download_month(root: Path, symbol: str, interval: str, month: str) -> dict:
    zip_url, checksum_url, csv_name = archive_urls(symbol, interval, month)
    relative = Path("archives") / symbol / interval
    zip_path = root / relative / f"{symbol}-{interval}-{month}.zip"
    checksum_path = root / relative / f"{symbol}-{interval}-{month}.zip.CHECKSUM"
    csv_path = root / "csv" / symbol / interval / csv_name
    try:
        archive_bytes = _download(zip_url)
    except FileNotFoundError:
        return {"symbol": symbol, "interval": interval, "month": month, "status": "unavailable_404"}

    checksum_bytes = _download(checksum_url)
    try:
        checksum_text = checksum_bytes.decode("ascii")
    except UnicodeDecodeError as exc:
        raise ArchiveError(f"non-ASCII checksum sidecar for {zip_url}") from exc
    archive_hash = verify_checksum(archive_bytes, checksum_text)

    try:
        with zipfile.ZipFile(io.BytesIO(archive_bytes)) as archive:
            members = [name for name in archive.namelist() if name.endswith(".csv")]
            if members != [csv_name]:
                raise ArchiveError(f"expected exactly {csv_name} in archive, got {members}")
            csv_bytes = archive.read(members[0])
    except zipfile.BadZipFile as exc:
        raise ArchiveError(f"invalid ZIP archive: {zip_url}") from exc

    quality = validate_csv(csv_bytes, interval, month)
    _atomic_write(zip_path, archive_bytes)
    _atomic_write(checksum_path, checksum_bytes)
    _atomic_write(csv_path, csv_bytes)
    return {
        "symbol": symbol,
        "interval": interval,
        "month": month,
        "status": "downloaded_verified",
        "archive_sha256": archive_hash,
        "csv_sha256": hashlib.sha256(csv_bytes).hexdigest(),
        "csv_path": str(csv_path),
        **quality,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--symbols", nargs="+", default=["BTCUSDT"])
    parser.add_argument("--intervals", nargs="+", choices=sorted(INTERVALS), default=["4h", "1d"])
    parser.add_argument("--start-month", default="2021-01")
    parser.add_argument("--end-month", help="last month to fetch; defaults to last complete UTC month")
    parser.add_argument("--output-dir", type=Path, default=Path("binance-vision-history"))
    args = parser.parse_args(argv)

    end_month = args.end_month or last_complete_month()
    months = month_range(args.start_month, end_month)
    root = args.output_dir
    manifest_path = root / "manifest.json"
    manifest = {
        "source": "Binance Spot Vision monthly klines",
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "start_month": args.start_month,
        "end_month": end_month,
        "symbols": args.symbols,
        "intervals": args.intervals,
        "timestamp_unit_rule": "milliseconds before 2025-01; microseconds from 2025-01",
        "records": [],
    }

    for symbol in args.symbols:
        for interval in args.intervals:
            for month in months:
                record = download_month(root, symbol, interval, month)
                manifest["records"].append(record)
                print(f"{symbol} {interval} {month}: {record['status']}")
                manifest_path.parent.mkdir(parents=True, exist_ok=True)
                _atomic_write(
                    manifest_path,
                    json.dumps(manifest, indent=2, sort_keys=True).encode("utf-8"),
                )
    print(f"Manifest: {manifest_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
