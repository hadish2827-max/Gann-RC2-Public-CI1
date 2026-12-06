from datetime import datetime, timedelta, timezone
import hashlib

import pytest

from adapters.csv_data import BINANCE_SPOT_KLINE_COLUMNS, CSVDataAdapter
from core.contracts.datafeed import DataStatus, OHLCVIntegrity, VolumeUnit, canonical_candle_snapshot_hash


NOW = datetime(2026, 11, 25, 12, 0, tzinfo=timezone.utc)
HOUR_MS = 60 * 60 * 1000
FOUR_HOURS_MS = 4 * HOUR_MS
DAY_MS = 24 * HOUR_MS


def _row(open_time: int, interval_ms: int, *, microseconds: bool = False,
         close_time: int | None = None, volume: str = "12.5") -> list[str]:
    multiplier = 1000 if microseconds else 1
    close = open_time + interval_ms - 1 if close_time is None else close_time
    close_raw = (open_time + interval_ms) * multiplier - 1 if microseconds and close_time is None else close * multiplier
    return [
        str(open_time * multiplier),
        "90000", "92000", "89000", "91000", volume,
        str(close_raw), "1130000", "1000", "6.2", "560000", "0",
    ]


def _csv(rows: list[list[str]], *, header: bool = False) -> str:
    lines = [",".join(BINANCE_SPOT_KLINE_COLUMNS)] if header else []
    lines.extend(",".join(row) for row in rows)
    return "\n".join(lines) + "\n"


def test_imports_headerless_binance_spot_4h_csv_as_offline_base_volume(tmp_path):
    start = int(datetime(2024, 12, 31, 8, 0, tzinfo=timezone.utc).timestamp() * 1000)
    raw = _csv([
        _row(start, FOUR_HOURS_MS),
        _row(start + FOUR_HOURS_MS, FOUR_HOURS_MS),
    ]).encode()
    path = tmp_path / "BTCUSDT-4h-2024-12.csv"
    path.write_bytes(raw)

    adapter = CSVDataAdapter(path, reference_market="binance")
    feed = adapter.load("BTC/USDT", "4H", now=NOW)

    assert feed.error is None
    assert feed.source == "csv"
    assert adapter.reference_market == "binance"
    assert feed.status is DataStatus.OFFLINE
    assert feed.ohlcv_integrity is OHLCVIntegrity.VALID
    assert feed.volume_unit is VolumeUnit.BASE_ASSET
    assert len(feed.candles) == 2
    assert feed.candles[0].volume == 12.5
    assert feed.last_candle_close_time == feed.candles[-1].timestamp + timedelta(hours=4)
    assert feed.source_data_hash == hashlib.sha256(raw).hexdigest()
    assert feed.data_hash == canonical_candle_snapshot_hash(feed.candles, feed.volume_unit)


def test_import_accepts_exact_header_and_daily_microsecond_timestamps(tmp_path):
    start = int(datetime(2025, 1, 1, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)
    path = tmp_path / "BTCUSDT-1d-2025-01.csv"
    path.write_text(_csv([_row(start, DAY_MS, microseconds=True)], header=True))

    feed = CSVDataAdapter(path).load("BTC/USDT", "1D", now=NOW)

    assert feed.error is None
    assert len(feed.candles) == 1
    assert feed.candles[0].timestamp == datetime(2025, 1, 1, tzinfo=timezone.utc)
    assert feed.candles[0].volume == 12.5
    assert feed.status is DataStatus.OFFLINE


def test_import_preserves_gaps_without_synthesizing_zero_volume_candles(tmp_path):
    start = int(datetime(2024, 1, 1, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)
    path = tmp_path / "BTCUSDT-4h-gap.csv"
    path.write_text(_csv([
        _row(start, FOUR_HOURS_MS),
        _row(start + 2 * FOUR_HOURS_MS, FOUR_HOURS_MS),
    ]))

    feed = CSVDataAdapter(path).load("BTC/USDT", "4H", now=NOW)

    assert feed.error is None
    assert len(feed.candles) == 2
    assert feed.candles[0].volume == 12.5
    assert feed.candles[1].volume == 12.5
    assert feed.candles[1].timestamp - feed.candles[0].timestamp == timedelta(hours=8)



def test_import_discards_incomplete_tail_and_keeps_completed_history(tmp_path):
    previous_open = int(datetime(2026, 11, 25, 4, 0, tzinfo=timezone.utc).timestamp() * 1000)
    current_open = int(datetime(2026, 11, 25, 12, 0, tzinfo=timezone.utc).timestamp() * 1000)
    path = tmp_path / "current-tail.csv"
    path.write_text(_csv([
        _row(previous_open, FOUR_HOURS_MS, microseconds=True),
        _row(current_open, FOUR_HOURS_MS, microseconds=True),
    ]))

    feed = CSVDataAdapter(path, reference_market="binance").load(
        "BTC/USDT", "4H", now=NOW
    )

    assert feed.error is None
    assert len(feed.candles) == 1
    assert feed.candles[0].timestamp == datetime(2026, 11, 25, 4, 0, tzinfo=timezone.utc)
    assert all(candle.is_complete for candle in feed.candles)
    assert feed.last_candle_close_time == datetime(2026, 11, 25, 8, 0, tzinfo=timezone.utc)
    assert feed.status is DataStatus.OFFLINE


def test_import_rejects_file_with_no_completed_candles(tmp_path):
    current_open = int(datetime(2026, 11, 25, 12, 0, tzinfo=timezone.utc).timestamp() * 1000)
    path = tmp_path / "only-incomplete.csv"
    path.write_text(_csv([
        _row(current_open, FOUR_HOURS_MS, microseconds=True),
    ]))

    feed = CSVDataAdapter(path).load("BTC/USDT", "4H", now=NOW)

    assert feed.candles is None
    assert feed.last_candle_close_time is None
    assert feed.ohlcv_integrity is OHLCVIntegrity.UNKNOWN
    assert feed.error_type == "data"
    assert "no completed candles" in feed.error


@pytest.mark.parametrize(
    ("symbol", "timeframe", "message"),
    [
        ("ETH/USDT", "4H", "only supports BTC/USDT"),
        ("BTC/USDT", "1H", "only supports 4H and 1D"),
    ],
)
def test_import_rejects_out_of_scope_market_or_timeframe(
    tmp_path, symbol, timeframe, message
):
    path = tmp_path / "sample.csv"
    path.write_text(_csv([_row(1704067200000, DAY_MS)]))

    feed = CSVDataAdapter(path).load(symbol, timeframe, now=NOW)

    assert feed.candles is None
    assert feed.ohlcv_integrity is OHLCVIntegrity.UNKNOWN
    assert feed.error_type == "data"
    assert message in feed.error


def test_import_rejects_bad_column_count_and_missing_volume(tmp_path):
    path = tmp_path / "bad.csv"
    path.write_text("1704067200000,90000,92000,89000,91000\n")
    feed = CSVDataAdapter(path).load("BTC/USDT", "1D", now=NOW)
    assert feed.candles is None
    assert "exactly 12" in feed.error

    start = 1704067200000
    path.write_text(_csv([_row(start, DAY_MS, volume="")]))
    feed = CSVDataAdapter(path).load("BTC/USDT", "1D", now=NOW)
    assert feed.candles is None
    assert feed.ohlcv_integrity is OHLCVIntegrity.UNKNOWN


def test_import_rejects_timestamp_unit_mismatch_and_unaligned_open_time(tmp_path):
    start = 1704067200000
    row = _row(start, DAY_MS)
    row[6] = str((start + DAY_MS - 1) * 1000)
    path = tmp_path / "mixed-units.csv"
    path.write_text(_csv([row]))
    feed = CSVDataAdapter(path).load("BTC/USDT", "1D", now=NOW)
    assert feed.candles is None
    assert "different timestamp units" in feed.error

    path.write_text(_csv([_row(start + 1, DAY_MS)]))
    feed = CSVDataAdapter(path).load("BTC/USDT", "1D", now=NOW)
    assert feed.candles is None
    assert "not aligned" in feed.error


def test_import_collapses_exact_duplicates_and_rejects_conflicts_or_regressions(tmp_path):
    start = 1704067200000
    path = tmp_path / "duplicate.csv"
    path.write_text(_csv([
        _row(start, DAY_MS),
        _row(start, DAY_MS),
    ]))
    feed = CSVDataAdapter(path).load("BTC/USDT", "1D", now=NOW)
    assert feed.error is None
    assert feed.candles is not None
    assert len(feed.candles) == 1

    path.write_text(_csv([
        _row(start, DAY_MS),
        _row(start, DAY_MS, volume="13.0"),
    ]))
    feed = CSVDataAdapter(path).load("BTC/USDT", "1D", now=NOW)
    assert feed.candles is None
    assert "conflicting candle payloads" in feed.error

    path.write_text(_csv([
        _row(start + DAY_MS, DAY_MS),
        _row(start, DAY_MS),
    ]))
    feed = CSVDataAdapter(path).load("BTC/USDT", "1D", now=NOW)
    assert feed.candles is None
    assert "chronological" in feed.error


def test_import_preserves_historical_early_close_time(tmp_path):
    open_ms = 1518048000000
    early_close_ms = 1518049694788
    path = tmp_path / "historical-early-close.csv"
    path.write_text(_csv([
        _row(open_ms, FOUR_HOURS_MS, close_time=early_close_ms),
    ]))

    feed = CSVDataAdapter(path).load("BTC/USDT", "4H", now=NOW)

    assert feed.error is None
    assert feed.candles[0].is_complete is True
    assert feed.candles[0].timestamp == datetime(2018, 2, 8, tzinfo=timezone.utc)


def test_reference_market_is_not_assumed_and_invalid_value_is_rejected(tmp_path):
    path = tmp_path / "sample.csv"
    path.write_text(_csv([_row(1704067200000, DAY_MS)]))

    adapter = CSVDataAdapter(path)
    assert adapter.reference_market == "unavailable"
    with pytest.raises(ValueError, match="reference_market"):
        CSVDataAdapter(path, reference_market="coingecko")


def test_missing_file_returns_data_error_not_live_or_network_status(tmp_path):
    feed = CSVDataAdapter(tmp_path / "missing.csv").fetch("BTC/USDT", "1D")
    assert feed.status is DataStatus.OFFLINE
    assert feed.source == "csv"
    assert feed.error_type == "data"
    assert feed.candles is None


def test_timestamp_unit_switch_is_enforced_at_2025_boundary(tmp_path):
    start_2025 = int(datetime(2025, 1, 1, tzinfo=timezone.utc).timestamp() * 1000)
    path = tmp_path / "wrong-unit-2025.csv"
    path.write_text(_csv([_row(start_2025, DAY_MS)]))
    feed = CSVDataAdapter(path).load("BTC/USDT", "1D", now=NOW)
    assert feed.candles is None
    assert "2025-01-01 unit change" in feed.error

    path.write_text(_csv([_row(start_2025, DAY_MS, microseconds=True)]))
    feed = CSVDataAdapter(path).load("BTC/USDT", "1D", now=NOW)
    assert feed.error is None
    assert feed.candles[0].timestamp == datetime(2025, 1, 1, tzinfo=timezone.utc)


def test_one_file_can_cross_2025_timestamp_unit_boundary(tmp_path):
    last_2024_open = int(datetime(2024, 12, 31, 20, 0, tzinfo=timezone.utc).timestamp() * 1000)
    first_2025_open = int(datetime(2025, 1, 1, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)
    path = tmp_path / "cross-year.csv"
    path.write_text(_csv([
        _row(last_2024_open, FOUR_HOURS_MS),
        _row(first_2025_open, FOUR_HOURS_MS, microseconds=True),
    ]))

    feed = CSVDataAdapter(path).load("BTC/USDT", "4H", now=NOW)

    assert feed.error is None
    assert len(feed.candles) == 2
    assert feed.candles[0].timestamp == datetime(2024, 12, 31, 20, 0, tzinfo=timezone.utc)
    assert feed.candles[1].timestamp == datetime(2025, 1, 1, 0, 0, tzinfo=timezone.utc)


def test_import_rejects_microsecond_close_time_not_at_final_microsecond(tmp_path):
    start = int(datetime(2025, 1, 1, tzinfo=timezone.utc).timestamp() * 1000)
    row = _row(start, DAY_MS, microseconds=True)
    row[6] = str(int(row[6]) - 1)
    path = tmp_path / "bad-microsecond-close.csv"
    path.write_text(_csv([row]))

    feed = CSVDataAdapter(path).load("BTC/USDT", "1D", now=NOW)

    assert feed.candles is None
    assert "final microsecond" in feed.error


def test_import_rejects_non_ascii_timestamp_digits(tmp_path):
    start = int(datetime(2025, 1, 1, tzinfo=timezone.utc).timestamp() * 1000)
    row = _row(start, DAY_MS, microseconds=True)
    row[0] = row[0].translate(str.maketrans("0123456789", "٠١٢٣٤٥٦٧٨٩"))
    path = tmp_path / "unicode-timestamp.csv"
    path.write_text(_csv([row]), encoding="utf-8")

    feed = CSVDataAdapter(path).load("BTC/USDT", "1D", now=NOW)

    assert feed.candles is None
    assert "ASCII digits" in feed.error
