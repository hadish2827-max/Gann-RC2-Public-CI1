# Public CI Test Boundary

Status: policy draft for the sanitized public mirror.
Date: 2026-12-14.

## Purpose

Use this repository for inexpensive, deterministic checks of code that is already intentionally public and contains no private RC2 strategy, signal, risk, execution, or account logic. Public CI is a development aid; it is not evidence that the private RC2 application is integrated or validated.

## Allowed public checks

Only add tests when both the implementation and its fixtures are safe to publish.

- Python syntax compilation and import smoke tests for sanitized modules.
- Formatting, lint, type checks, packaging metadata, and dependency-lock consistency.
- Pure deterministic tests for timestamp parsing, UTC normalization, integer/overflow bounds, candle ordering, duplicate detection, and interval-grid arithmetic.
- Mocked HTTP tests for status handling, retry/backoff bounds, pagination parameters, malformed payloads, and fail-closed behavior.
- Static CSV parsing and checksum verification using public historical archives.
- Generic contract tests for immutable snapshots, canonical serialization, and hash reproducibility, provided the tested contract contains no private schema or trading semantics.
- Cross-platform Linux/Windows checks for the same sanitized code.

Prefer mocked transport and pinned static fixtures. Any test that downloads public archives must be a separate, explicitly named integration job; it must not be described as an offline test.

## Private-only checks — never copy here

- RC2 strategy rules, Gann parameters/calibration, indicator thresholds, signal scoring, trade plans, risk sizing, portfolio limits, or backtest acceptance gates.
- Private signal schemas, trade identifiers, journal contents, user/account data, exchange credentials, tokens, private URLs, or repository metadata.
- Operational provider-approval decisions, production authority, trusted-clock session state, receipt attestations, audit-ledger contents, or app execution gates.
- Any test whose expected result reveals private strategy behavior or confidential design decisions.
- Live exchange smoke tests, authenticated requests, order placement, or anything requiring secrets.

## Test classification

| Class | Examples | Public CI |
|---|---|---|
| P0 — generic/static | syntax, imports, lint, lock consistency | Allowed |
| P1 — deterministic public contracts | timestamp conversion, parsing, pagination, hash stability | Allowed after sanitization |
| P2 — public-data integration | pinned public archive download/import/checksum | Separate opt-in job |
| P3 — private RC2 integration | runtime composition, trusted time, provider authority, cache/session coupling | Private only |
| P4 — strategy and execution | indicators, Gann, signal, risk, paper-trading gates | Private only |
| P5 — environment/failure evidence | Windows drive failure, disk exhaustion, thermal limits, process-kill recovery | Private/local only |

## Reporting rules

1. A green public workflow validates only the public files and tests executed by that workflow.
2. Do not copy private source or private expected values merely to increase public test coverage.
3. Do not call a public mirror run a private RC2 test, integration test, or release gate.
4. Keep test names and reports explicit about whether data is mocked, static historical, or live.
5. Keep live provider authority disabled unless the separate private evidence and approval gates are satisfied.
6. If a test cannot be sanitized without disclosing private behavior, leave it in the private repository.

## Current migration rule

The public mirror currently focuses on sanitized Binance historical/archive and parser validation. That legacy/public dataset may continue to be used for deterministic parser and archive checks, but it does not establish Gate.io production readiness and must not be used as an automatic live-data fallback in private RC2.
