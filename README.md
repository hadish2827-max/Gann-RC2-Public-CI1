# Gann RC2 Public CI

A deliberately narrow public mirror for deterministic, offline CI checks of selected market-data transport and parsing components.

## Scope

- Binance Spot BTCUSDT kline parsing and reference-adapter boundary tests
- Integer timestamp conversion and validation
- Candle ordering, duplicate/conflict handling, and pagination behavior
- Mock HTTP transport only; tests do not call live market APIs

## Explicit exclusions

This repository does not contain the private project history, internal design documents, pending-decision records, strategy implementation, signal generation, trading execution, credentials, or live API smoke tests. The private RC2 repository remains the source of truth.

## Run locally

```bash
python -m pip install -r requirements-ci.txt
python -m pytest -q tests/test_binance_reference_adapter.py
```
