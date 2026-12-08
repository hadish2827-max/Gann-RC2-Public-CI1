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
python -m pytest -q tests/test_binance_reference_adapter.py tests/test_csv_data_adapter.py tests/test_binance_418_circuit_breaker.py
```

## Run historical archive validation locally

```bash
python -m pytest -q tests/test_real_binance_csv_archives.py
```


## Current public validation snapshot — 2026-12-06

The public mirror now contains a sanitized synchronization of the current RC2 market-data adapter, CSV parser, transport-neutral candle contract, trusted receipt-time projection, and immutable cache boundary. It contains no strategy, signal publication, execution, account data, credentials, or private continuity documents.

The archive-import assertion distinguishes the two hash domains:
- `data_hash`: canonical identity of normalized candles.
- `source_data_hash`: SHA-256 of the exact imported CSV bytes.

Scenario 134 is fixed and merged to public `main` via PR #4 (merge commit `c6c792110436d69c083ac260aa4a35c0867a65d3`). Suspicious historical timestamp shifts are rejected before replacing the last-valid cache. The strict XFAIL has been removed. The guard is deliberately conservative because identical OHLCV values can naturally recur; ambiguous matches require explicit reconciliation. This does not yet provide a versioned historical-correction store.

Final PR-head validation run #57:
- Linux / Python 3.11: 104 passed
- Windows / Python 3.11: 104 passed
- Real Binance historical CSV import: 3 passed
- No XFAILs in either offline adapter job.

Post-merge public `main` validation run #58:
- Linux / Python 3.11: 104 passed
- Windows / Python 3.11: 104 passed
- Real Binance historical CSV import: 3 passed
- All three jobs completed successfully.

Latest completed public `main` code-validation run before this README refresh: [run #58](https://github.com/hadish2827-max/Gann-RC2-Public-CI1/actions/runs/48129947845)
- Linux / Python 3.11: 104 passed
- Windows / Python 3.11: 104 passed
- Real Binance historical CSV import: 3 passed

Run #54's Scenario 134 XFAIL is resolved by the merged change.

The real-archive job downloads public Binance Vision archives, verifies official checksums and pinned CSV bytes, and imports them as OFFLINE data. It does not call the live market API.
