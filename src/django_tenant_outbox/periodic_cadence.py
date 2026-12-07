"""Declarative periodic schedule algebra for deduplicated outbox admission.

A recurring schedule has two orthogonal axes:

1. ``HashPeriod``: which time bucket the deterministic request hash keys on.
2. ``DueWindow``: whether every tick is admissible, or only ticks at or after
   an hour-of-day offset.

Crossing those two axes keeps two similar-sounding schedules from being
confused:

- :meth:`PeriodicCadence.hourly_from_offset` uses ``HashPeriod.HOUR`` with
  ``DueWindow.OFFSET_THRESHOLD`` and admits once per hour from ``hour_offset``
  through the end of the UTC day.
- :meth:`PeriodicCadence.daily_at_hour` uses ``HashPeriod.DAY`` with
  ``DueWindow.OFFSET_THRESHOLD`` and collapses every tick at or after
  ``hour_offset`` onto one admission per UTC day.
- :meth:`PeriodicCadence.weekly_at` uses ``HashPeriod.WEEK`` with
  ``DueWindow.OFFSET_THRESHOLD`` and collapses every admissible tick in the
  matching ISO week onto one admission.
- :meth:`PeriodicCadence.fixed_bucket` tiles each 86,400-second day into exact
  fixed-width buckets, refusing widths that do not evenly divide a day.
"""

from __future__ import annotations

import enum
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from django_tenant_outbox.contracts import (
    canonical_request_hash,
    validate_task_name,
    validate_tenant_id,
)

SECONDS_PER_HOUR = 3_600
SECONDS_PER_DAY = 86_400
SECONDS_PER_WEEK = 7 * SECONDS_PER_DAY


class HashPeriod(enum.Enum):
    """Time bucket granularity keyed into a periodic request hash."""

    BUCKET = "bucket"
    HOUR = "hour"
    DAY = "day"
    WEEK = "week"

    @property
    def fixed_seconds(self) -> int | None:
        """Return the implied period width in seconds, or ``None`` for ``BUCKET``."""

        if self is HashPeriod.HOUR:
            return SECONDS_PER_HOUR
        if self is HashPeriod.DAY:
            return SECONDS_PER_DAY
        if self is HashPeriod.WEEK:
            return SECONDS_PER_WEEK
        return None


class DueWindow(enum.Enum):
    """Whether a tick is always admissible or gated by an hour offset."""

    ALWAYS = "always"
    OFFSET_THRESHOLD = "offset_threshold"


def _require_aware(at: datetime) -> None:
    if not isinstance(at, datetime) or at.tzinfo is None or at.tzinfo.utcoffset(at) is None:
        raise ValueError("PeriodicCadence requires a timezone-aware datetime")


@dataclass(frozen=True, slots=True)
class PeriodicCadence:
    """Validated cadence shape producing ``is_due`` gates and ``period_key`` hashes.

    Prefer the named constructors (:meth:`fixed_bucket`, :meth:`daily`,
    :meth:`hourly_from_offset`, :meth:`daily_at_hour`, :meth:`weekly_at`) over
    assembling raw fields directly.
    """

    hash_period: HashPeriod
    due_window: DueWindow = DueWindow.ALWAYS
    hour_offset: int | None = None
    day_of_week: int | None = None
    bucket_seconds: int | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.hash_period, HashPeriod):
            raise TypeError("PeriodicCadence.hash_period must be a HashPeriod")
        if not isinstance(self.due_window, DueWindow):
            raise TypeError("PeriodicCadence.due_window must be a DueWindow")

        implied = self.hash_period.fixed_seconds
        if implied is None:
            if (
                not isinstance(self.bucket_seconds, int)
                or isinstance(self.bucket_seconds, bool)
                or self.bucket_seconds <= 0
            ):
                raise ValueError(
                    "PeriodicCadence(hash_period=HashPeriod.BUCKET) requires a positive "
                    "integer bucket_seconds"
                )
            if SECONDS_PER_DAY % self.bucket_seconds != 0:
                raise ValueError(
                    "bucket_seconds must evenly divide 86400 seconds so "
                    "admissions_per_period is an exact integer"
                )
            if self.due_window is DueWindow.OFFSET_THRESHOLD:
                raise ValueError(
                    "DueWindow.OFFSET_THRESHOLD requires HashPeriod.HOUR, "
                    "HashPeriod.DAY, or HashPeriod.WEEK"
                )
        else:
            if self.bucket_seconds is not None:
                raise ValueError(
                    f"bucket_seconds is implied by hash_period={self.hash_period.value!r} "
                    f"({implied}s) and must not be set explicitly"
                )
            object.__setattr__(self, "bucket_seconds", implied)

        if self.due_window is DueWindow.OFFSET_THRESHOLD:
            if (
                not isinstance(self.hour_offset, int)
                or isinstance(self.hour_offset, bool)
                or not (0 <= self.hour_offset <= 23)
            ):
                raise ValueError(
                    "DueWindow.OFFSET_THRESHOLD requires an integer hour_offset in 0..23"
                )
        elif self.hour_offset is not None:
            raise ValueError("hour_offset is only valid with DueWindow.OFFSET_THRESHOLD")

        if self.hash_period is HashPeriod.WEEK:
            if self.due_window is not DueWindow.OFFSET_THRESHOLD:
                raise ValueError("HashPeriod.WEEK requires DueWindow.OFFSET_THRESHOLD")
            if (
                not isinstance(self.day_of_week, int)
                or isinstance(self.day_of_week, bool)
                or not (1 <= self.day_of_week <= 7)
            ):
                raise ValueError(
                    "HashPeriod.WEEK requires an ISO weekday integer day_of_week in 1..7 "
                    "(Monday=1 .. Sunday=7)"
                )
        elif self.day_of_week is not None:
            raise ValueError("day_of_week is only valid with HashPeriod.WEEK")

    @classmethod
    def fixed_bucket(cls, bucket_seconds: int) -> PeriodicCadence:
        """Tile every 24-hour day into exact fixed-width buckets with no offset gate."""

        return cls(
            hash_period=HashPeriod.BUCKET,
            due_window=DueWindow.ALWAYS,
            bucket_seconds=bucket_seconds,
        )

    @classmethod
    def daily(cls) -> PeriodicCadence:
        """Admit once per calendar date with no hour-offset gate."""

        return cls(hash_period=HashPeriod.DAY, due_window=DueWindow.ALWAYS)

    @classmethod
    def hourly_from_offset(cls, hour_offset: int) -> PeriodicCadence:
        """Admit once per hour starting at ``hour_offset`` through hour 23."""

        return cls(
            hash_period=HashPeriod.HOUR,
            due_window=DueWindow.OFFSET_THRESHOLD,
            hour_offset=hour_offset,
        )

    @classmethod
    def daily_at_hour(cls, hour_offset: int) -> PeriodicCadence:
        """Admit once per day at or after ``hour_offset``, resilient to missed ticks."""

        return cls(
            hash_period=HashPeriod.DAY,
            due_window=DueWindow.OFFSET_THRESHOLD,
            hour_offset=hour_offset,
        )

    @classmethod
    def weekly_at(cls, day_of_week: int, hour_offset: int) -> PeriodicCadence:
        """Admit once per ISO week on ``day_of_week`` (1..7) at or after ``hour_offset``."""

        return cls(
            hash_period=HashPeriod.WEEK,
            due_window=DueWindow.OFFSET_THRESHOLD,
            hour_offset=hour_offset,
            day_of_week=day_of_week,
        )

    @property
    def admissions_per_period(self) -> int:
        """Return exact admissions per period derived directly from the cadence fields."""

        assert self.bucket_seconds is not None
        if self.due_window is DueWindow.ALWAYS:
            return SECONDS_PER_DAY // self.bucket_seconds
        if self.hash_period is HashPeriod.HOUR:
            assert self.hour_offset is not None
            return 24 - self.hour_offset
        return 1

    def is_due(self, at: datetime) -> bool:
        """Return whether ``at`` falls inside the admissible due window."""

        _require_aware(at)
        if self.due_window is DueWindow.ALWAYS:
            return True
        assert self.hour_offset is not None
        if self.hash_period is HashPeriod.WEEK:
            assert self.day_of_week is not None
            return at.isoweekday() == self.day_of_week and at.hour >= self.hour_offset
        return at.hour >= self.hour_offset

    def bucket_ordinal(self, at: datetime) -> int:
        """Return the epoch-bucket ordinal for ``HashPeriod.BUCKET`` cadences."""

        if self.hash_period is not HashPeriod.BUCKET:
            raise ValueError("bucket_ordinal is only defined for HashPeriod.BUCKET")
        _require_aware(at)
        assert self.bucket_seconds is not None
        return int(at.timestamp()) // self.bucket_seconds

    def period_key(self, at: datetime) -> str:
        """Return the deterministic period identifier for ``at``."""

        _require_aware(at)
        if self.hash_period is HashPeriod.HOUR:
            return at.strftime("%Y-%m-%dT%H")
        if self.hash_period is HashPeriod.DAY:
            return at.date().isoformat()
        if self.hash_period is HashPeriod.WEEK:
            iso = at.isocalendar()
            return f"{iso.year}-W{iso.week:02d}"
        return str(self.bucket_ordinal(at))

    def build_request_hash(
        self,
        *,
        family: str,
        tenant_id: object,
        at: datetime,
        extra: Mapping[str, Any] | None = None,
    ) -> str:
        """Collapse all duplicate ticks inside one period onto one SHA-256 request hash."""

        normalized_family = validate_task_name(family)
        normalized_tenant = validate_tenant_id(tenant_id)
        key_payload: dict[str, Any] = {
            "family": normalized_family,
            "tenant_id": normalized_tenant,
            "hash_period": self.hash_period.value,
            "period_key": self.period_key(at),
        }
        if extra:
            key_payload["extra"] = dict(extra)
        return canonical_request_hash(key_payload)


def assert_payload_invariant(
    payload_fn: Callable[[datetime], Mapping[str, Any]],
    *,
    sample_ats: Iterable[datetime],
) -> None:
    """Verify a schedule payload stays constant across instants in the same period.

    Only the request hash may encode bucket identity. A payload that varies with
    wall-clock time causes same-period replays to trigger
    :class:`~django_tenant_outbox.enqueue.RequestHashCollisionError`.
    """

    samples = list(sample_ats)
    if len(samples) < 2:
        raise ValueError("assert_payload_invariant requires at least two sample instants")
    baseline_at = samples[0]
    baseline = payload_fn(baseline_at)
    for at in samples[1:]:
        candidate = payload_fn(at)
        if candidate != baseline:
            raise ValueError(
                f"payload varies across ticks: payload_fn({baseline_at!r}) == {baseline!r} "
                f"but payload_fn({at!r}) == {candidate!r}. Keep bucket identity in "
                "request_hash only."
            )
