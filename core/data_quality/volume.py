"""Explicit volume availability checks for analysis and execution boundaries."""
from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from enum import Enum
import math
from numbers import Real

from core.contracts.datafeed import Candle, VolumeUnit


class VolumeAvailability(str, Enum):
    COMPLETE = "complete"
    MISSING = "missing"
    PARTIAL = "partial"
    INVALID = "invalid"
    UNIT_MISMATCH = "unit_mismatch"


@dataclass(frozen=True, slots=True)
class VolumeAssessment:
    availability: VolumeAvailability
    candle_count: int
    available_count: int
    reason: str | None = None


def assess_volume(
    candles: Sequence[Candle] | None,
    volume_unit: VolumeUnit | None,
) -> VolumeAssessment:
    """Classify volume without inventing values or silently changing units.

    A genuine numeric zero is present data. A missing value is represented only
    by None. RC2 accepts base-asset volume; quote-asset volume is not converted.
    """
    if candles is None or len(candles) == 0:
        return VolumeAssessment(VolumeAvailability.MISSING, 0, 0, "no_candles")

    values = [candle.volume for candle in candles]
    present = [value for value in values if value is not None]
    if not present:
        return VolumeAssessment(
            VolumeAvailability.MISSING, len(values), 0, "per_candle_volume_missing"
        )

    for value in present:
        if isinstance(value, bool) or not isinstance(value, Real):
            return VolumeAssessment(
                VolumeAvailability.INVALID, len(values), len(present),
                "volume_must_be_numeric",
            )
        try:
            valid = math.isfinite(float(value)) and float(value) >= 0
        except OverflowError:
            valid = False
        if not valid:
            return VolumeAssessment(
                VolumeAvailability.INVALID, len(values), len(present),
                "volume_must_be_finite_and_non_negative",
            )

    if len(present) != len(values):
        return VolumeAssessment(
            VolumeAvailability.PARTIAL, len(values), len(present),
            "some_candles_have_no_volume",
        )

    if volume_unit is not VolumeUnit.BASE_ASSET:
        return VolumeAssessment(
            VolumeAvailability.UNIT_MISMATCH, len(values), len(present),
            "rc2_requires_base_asset_volume",
        )

    return VolumeAssessment(VolumeAvailability.COMPLETE, len(values), len(present))
