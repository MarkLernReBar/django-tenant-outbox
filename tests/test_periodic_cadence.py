"""Tests for PeriodicCadence schedule algebra and request-hash collapse."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from django_tenant_outbox.periodic_cadence import (
    DueWindow,
    HashPeriod,
    PeriodicCadence,
    assert_payload_invariant,
)

UTC = UTC


class TestPeriodicCadenceValidation:
    def test_fixed_bucket_enforces_exact_day_divisors(self) -> None:
        cadence = PeriodicCadence.fixed_bucket(900)
        assert cadence.admissions_per_period == 96
        assert cadence.bucket_seconds == 900

        with pytest.raises(ValueError, match="86400"):
            PeriodicCadence.fixed_bucket(700)
        with pytest.raises(ValueError, match="positive integer"):
            PeriodicCadence.fixed_bucket(0)
        with pytest.raises(ValueError, match="positive integer"):
            PeriodicCadence.fixed_bucket(True)  # type: ignore[arg-type]

    def test_rejects_contradictory_field_combinations(self) -> None:
        with pytest.raises(ValueError, match="implied"):
            PeriodicCadence(hash_period=HashPeriod.HOUR, bucket_seconds=3600)
        with pytest.raises(ValueError, match="OFFSET_THRESHOLD"):
            PeriodicCadence(
                hash_period=HashPeriod.BUCKET,
                due_window=DueWindow.OFFSET_THRESHOLD,
                bucket_seconds=900,
                hour_offset=3,
            )
        with pytest.raises(ValueError, match="0..23"):
            PeriodicCadence.daily_at_hour(24)
        with pytest.raises(ValueError, match="hour_offset"):
            PeriodicCadence(hash_period=HashPeriod.DAY, hour_offset=3)
        with pytest.raises(ValueError, match="OFFSET_THRESHOLD"):
            PeriodicCadence(hash_period=HashPeriod.WEEK, day_of_week=1)
        with pytest.raises(ValueError, match="1..7"):
            PeriodicCadence.weekly_at(0, 6)
        with pytest.raises(ValueError, match="day_of_week"):
            PeriodicCadence(hash_period=HashPeriod.DAY, day_of_week=1)


class TestPeriodicCadenceBehavior:
    def test_hourly_from_offset_vs_daily_at_hour_collapse_differently(self) -> None:
        hourly = PeriodicCadence.hourly_from_offset(3)
        daily = PeriodicCadence.daily_at_hour(3)

        assert hourly.admissions_per_period == 21
        assert daily.admissions_per_period == 1

        early = datetime(2026, 6, 15, 2, 59, tzinfo=UTC)
        h3 = datetime(2026, 6, 15, 3, 5, tzinfo=UTC)
        h3_later = datetime(2026, 6, 15, 3, 45, tzinfo=UTC)
        h4 = datetime(2026, 6, 15, 4, 0, tzinfo=UTC)

        assert not hourly.is_due(early)
        assert not daily.is_due(early)
        assert hourly.is_due(h3) and hourly.is_due(h4)
        assert daily.is_due(h3) and daily.is_due(h4)

        # Hourly collapses ticks within hour 3, but admits a new hash at hour 4.
        assert hourly.build_request_hash(
            family="billing.sync", tenant_id="t1", at=h3
        ) == hourly.build_request_hash(
            family="billing.sync", tenant_id="t1", at=h3_later
        )
        assert hourly.build_request_hash(
            family="billing.sync", tenant_id="t1", at=h3
        ) != hourly.build_request_hash(
            family="billing.sync", tenant_id="t1", at=h4
        )

        # Daily collapses hour 3 and hour 4 onto the exact same request hash.
        assert daily.build_request_hash(
            family="billing.sync", tenant_id="t1", at=h3
        ) == daily.build_request_hash(
            family="billing.sync", tenant_id="t1", at=h4
        )

    def test_weekly_at_collapses_iso_week_and_checks_weekday(self) -> None:
        weekly = PeriodicCadence.weekly_at(day_of_week=3, hour_offset=9)  # Wednesday >= 09:00
        assert weekly.admissions_per_period == 1

        tue = datetime(2026, 6, 16, 10, 0, tzinfo=UTC)
        wed_before = datetime(2026, 6, 17, 8, 59, tzinfo=UTC)
        wed_at = datetime(2026, 6, 17, 9, 0, tzinfo=UTC)
        wed_late = datetime(2026, 6, 17, 22, 30, tzinfo=UTC)
        next_wed = wed_at + timedelta(days=7)

        assert not weekly.is_due(tue)
        assert not weekly.is_due(wed_before)
        assert weekly.is_due(wed_at)
        assert weekly.is_due(wed_late)

        assert weekly.period_key(wed_at) == weekly.period_key(wed_late)
        assert weekly.period_key(wed_at) != weekly.period_key(next_wed)
        assert weekly.build_request_hash(
            family="reports.weekly", tenant_id="t1", at=wed_at
        ) == weekly.build_request_hash(
            family="reports.weekly", tenant_id="t1", at=wed_late
        )

    def test_fixed_bucket_produces_exact_admissions_across_24h(self) -> None:
        cadence = PeriodicCadence.fixed_bucket(1800)  # 30 minutes => 48 buckets/day
        start = datetime(2026, 6, 15, 0, 0, tzinfo=UTC)
        keys = {
            cadence.build_request_hash(
                family="metrics.rollup",
                tenant_id="tenant-a",
                at=start + timedelta(minutes=m),
            )
            for m in range(0, 24 * 60, 5)
        }
        assert len(keys) == cadence.admissions_per_period == 48

    def test_rejects_naive_datetime(self) -> None:
        cadence = PeriodicCadence.daily()
        naive = datetime(2026, 6, 15, 12, 0)
        with pytest.raises(ValueError, match="timezone-aware"):
            cadence.is_due(naive)
        with pytest.raises(ValueError, match="timezone-aware"):
            cadence.period_key(naive)

    def test_assert_payload_invariant_catches_time_varying_payloads(self) -> None:
        t1 = datetime(2026, 6, 15, 9, 0, tzinfo=UTC)
        t2 = datetime(2026, 6, 15, 9, 15, tzinfo=UTC)

        assert_payload_invariant(lambda _at: {"tenant": "t1"}, sample_ats=[t1, t2])

        with pytest.raises(ValueError, match="payload varies across ticks"):
            assert_payload_invariant(
                lambda at: {"tenant": "t1", "ts": at.isoformat()},
                sample_ats=[t1, t2],
            )
        with pytest.raises(ValueError, match="at least two"):
            assert_payload_invariant(lambda _at: {}, sample_ats=[t1])
