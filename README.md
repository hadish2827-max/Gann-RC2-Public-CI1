# Gann RC2 Public CI

A deliberately narrow public mirror for reproducible validation of selected market-data transport, parsing, and historical CSV-import components.

## Scope

- Binance Spot BTCUSDT kline parsing and reference-adapter boundary tests
- Integer timestamp conversion and validation
- Candle ordering, duplicate/conflict handling, and pagination behavior
- Deterministic offline tests for Binance and CSV adapters on Linux and Windows
- HTTP 418 circuit-breaker tests proving that requests remain blocked until explicit manual review
- A separate historical-data integration job that downloads pinned public Binance Vision archives, verifies SHA-256 checksums, and imports the CSV files

## Explicit exclusions

This repository does not contain the private project history, internal design documents, pending-decision records, strategy implementation, signal generation, trading execution, credentials, or live API smoke tests. The private RC2 repository remains the source of truth. The archive job reads static historical files; it does not call the live market API. The 418 tests use mocked HTTP responses only.

## Run offline tests locally

```bash
python -m pip install -r requirements-ci.txt
python -m pytest -q tests/test_binance_reference_adapter.py tests/test_csv_data_adapter.py tests/test_binance_418_circuit_breaker.py tests/test_public_timestamp_validation.py tests/test_binance_vision_downloader.py
```

## Run historical archive validation locally

```bash
python -m pytest -q tests/test_real_binance_csv_archives.py
```


## Download a multi-year public Spot archive

The standard-library downloader preserves the original ZIPs and official `.CHECKSUM` sidecars, verifies SHA-256, validates monthly candle continuity and OHLCV fields, extracts the original 12-column CSV, and writes `manifest.json`. It uses monthly files only; a 404 is recorded as an unavailable/pre-listing month and is never replaced with fabricated candles. Other download or integrity failures stop the run.

On Windows (PowerShell or Command Prompt), from the repository root:

```powershell
python scripts/download_binance_vision_history.py --symbols BTCUSDT --intervals 4h 1d --start-month 2021-01 --output-dir binance-vision-history
```

The end month defaults to the last fully completed UTC month. The script keeps the ZIP archives under `archives/`, extracted files under `csv/`, and a machine-readable manifest at the output root. Binance Spot archive timestamps are milliseconds before 2025-01 and microseconds from 2025-01; the downloader checks that transition explicitly.

The downloader only prepares and verifies public historical files. It does not run a trading strategy, backtest, or make claims about signal performance.
