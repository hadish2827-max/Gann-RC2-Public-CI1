"""Session-bound projection of trusted UTC to provider receipt monotonic ticks.

This module never reads the host wall clock and never changes market timestamps.
A projection is admissible only while its originating trusted-time measurements
remain within the explicitly configured measurement-age limit.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone


class TrustedReceiptTimeError(RuntimeError):
    """Raised when a trusted receipt-time projection cannot be established."""


def _aware_utc(value: datetime, field: str) -> datetime:
    if (
        not isinstance(value, datetime)
        or value.tzinfo is None
        or value.utcoffset() is None
    ):
        raise ValueError(f"{field}_must_be_timezone_aware")
    return value.astimezone(timezone.utc)


def _non_negative_int(value: int, field: str) -> None:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(f"{field}_must_be_non_negative_integer")


@dataclass(frozen=True, slots=True)
class TrustedReceiptTimeAnchor:
    """Immutable trusted UTC/monotonic pair issued from one valid time decision."""

    trusted_utc_at_anchor: datetime
    monotonic_anchor_ns: int
    session_id: str
    reference_id: str
    measurement_id: str
    uncertainty: timedelta
    valid_until_monotonic_ns: int

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            "trusted_utc_at_anchor",
            _aware_utc(self.trusted_utc_at_anchor, "trusted_utc_at_anchor"),
        )
        _non_negative_int(self.monotonic_anchor_ns, "monotonic_anchor_ns")
        _non_negative_int(self.valid_until_monotonic_ns, "valid_until_monotonic_ns")
        if self.valid_until_monotonic_ns < self.monotonic_anchor_ns:
            raise ValueError("anchor_expiry_precedes_anchor")
        for field in ("session_id", "reference_id", "measurement_id"):
            value = getattr(self, field)
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{field}_must_be_non_empty")
        if not isinstance(self.uncertainty, timedelta) or self.uncertainty < timedelta(0):
            raise ValueError("uncertainty_must_be_non_negative_timedelta")


@dataclass(frozen=True, slots=True)
class TrustedReceiptTime:
    """Trusted receipt timestamp plus the evidence needed to audit its origin."""

    received_at_utc: datetime
    receipt_monotonic_ns: int
    session_id: str
    reference_id: str
    measurement_id: str
    uncertainty: timedelta


def project_trusted_receipt_time(
    anchor: TrustedReceiptTimeAnchor,
    *,
    receipt_monotonic_ns: int,
    session_id: str,
) -> TrustedReceiptTime:
    """Project an observed receipt tick from a still-valid trusted-time anchor.

    The caller must capture receipt_monotonic_ns at the transport response
    boundary. Host wall-clock values are deliberately not accepted as input.
    """
    if not isinstance(anchor, TrustedReceiptTimeAnchor):
        raise TypeError("anchor_must_be_TrustedReceiptTimeAnchor")
    _non_negative_int(receipt_monotonic_ns, "receipt_monotonic_ns")
    if not isinstance(session_id, str) or not session_id.strip():
        raise ValueError("session_id_must_be_non_empty")
    if session_id != anchor.session_id:
        raise TrustedReceiptTimeError("trusted_receipt_time_session_mismatch")
    if receipt_monotonic_ns < anchor.monotonic_anchor_ns:
        raise TrustedReceiptTimeError("receipt_monotonic_tick_precedes_anchor")
    if receipt_monotonic_ns > anchor.valid_until_monotonic_ns:
        raise TrustedReceiptTimeError("trusted_time_anchor_expired")
    elapsed_ns = receipt_monotonic_ns - anchor.monotonic_anchor_ns
    received_at = anchor.trusted_utc_at_anchor + timedelta(microseconds=elapsed_ns // 1000)
    return TrustedReceiptTime(
        received_at_utc=received_at,
        receipt_monotonic_ns=receipt_monotonic_ns,
        session_id=anchor.session_id,
        reference_id=anchor.reference_id,
        measurement_id=anchor.measurement_id,
        uncertainty=anchor.uncertainty,
    )
