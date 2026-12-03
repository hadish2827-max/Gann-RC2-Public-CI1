# Gann RC2 Public CI

A deliberately narrow public mirror for reproducible validation of selected market-data transport, parsing, and historical CSV-import components.

## Scope

- Binance Spot BTCUSDT kline parsing and reference-adapter boundary tests
- Provider-neutral canonical candle snapshot hashing and immutable datafeed snapshots
- Integer timestamp conversion and validation
- Candle ordering, duplicate/conflict handling, and pagination behavior
- Deterministic offline tests for Binance and CSV adapters on Linux and Windows
- HTTP 418 circuit-breaker tests proving that requests remain blocked until explicit manual review
- A separate historical-data integration job that downloads pinned public Binance Vision archives, verifies SHA-256 checksums, and imports the CSV files

## Explicit exclusions

This repository does not contain the private project history, internal design documents, pending-decision records, strategy implementation, signal generation, trading execution, credentials, or live API smoke tests. Only generic, non-sensitive data contracts and regression tests are mirrored here; the private RC2 repository remains the source of truth. The archive job reads static historical files; it does not call the live market API. The 418 tests use mocked HTTP responses only.

## Run offline tests locally

```bash
python -m pip install -r requirements-ci.txt
python -m pytest -q tests/test_binance_reference_adapter.py tests/test_csv_data_adapter.py tests/test_binance_418_circuit_breaker.py tests/test_public_timestamp_validation.py tests/test_datafeed_immutability.py tests/test_canonical_candle_snapshot_hash.py
```

## Run historical archive validation locally

```bash
python -m pytest -q tests/test_real_binance_csv_archives.py
```
