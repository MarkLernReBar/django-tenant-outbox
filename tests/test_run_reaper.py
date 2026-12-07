"""Tests for dual-horizon run lease/reaper engine and self-verifying RLS fence."""

from __future__ import annotations

import uuid
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta

import pytest
from django.db import transaction

from django_tenant_outbox.contracts import (
    BoundEffectAuthority,
    WorkLane,
    WorkStatus,
    canonical_request_hash,
)
from django_tenant_outbox.enqueue import enqueue_work
from django_tenant_outbox.models import OutboxEntry
from django_tenant_outbox.run_reaper import (
    DualHorizonPolicy,
    FenceProbeResult,
    RunRecord,
    reap_stale_runs,
    reap_stale_runs_for_tenant,
    verify_rls_fence,
)

UTC = UTC


class InMemoryRunStore:
    def __init__(
        self,
        runs: list[RunRecord],
        *,
        failing_run_ids: set[str] | None = None,
    ) -> None:
        self.runs = list(runs)
        self.failing_run_ids = set(failing_run_ids or set())
        self.terminalized: list[tuple[str, str]] = []

    def list_running_runs(
        self,
        *,
        tenant_id: str,
        using: str,
        limit: int,
    ) -> Sequence[RunRecord]:
        return [r for r in self.runs if r.tenant_id == tenant_id][:limit]

    def terminalize_run(
        self,
        *,
        run: RunRecord,
        reason: str,
        now: datetime,
        using: str,
    ) -> int:
        if run.run_id in self.failing_run_ids:
            raise RuntimeError("simulated settle failure")
        self.terminalized.append((run.run_id, reason))
        return 2


class TestDualHorizonPolicy:
    def test_capacity_and_reap_horizons_stay_distinct_and_track_lane_tuning(self) -> None:
        policy = DualHorizonPolicy(
            configured_capacity_lease_seconds=300,  # clamped to 900s floor
            lane_lease_bounds={
                WorkLane.DEFAULT: (600, 1_800),
                WorkLane.HEAVY: (36_000, 18_000),  # 54,000s > 43,200s floor
            },
        )
        assert policy.capacity_lease_seconds == 900
        assert policy.reap_after_seconds == 54_000

        now = datetime(2026, 6, 15, 20, 0, tzinfo=UTC)
        # Lapsed for capacity (2h old), NOT yet reapable (< 15h reap horizon).
        mid_run = RunRecord(
            run_id="r-mid",
            tenant_id="t1",
            run_key="sync",
            created_at=now - timedelta(hours=2),
            lease_expires_at=now - timedelta(hours=1),
        )
        assert not policy.is_lease_live(mid_run, now=now)
        assert policy.is_lease_lapsed(mid_run, now=now)
        assert not policy.is_reapable(mid_run, now=now)

        # Legacy NULL-lease orphan past reap horizon IS reapable (no SQL NULL trap).
        orphan = RunRecord(
            run_id="r-orphan",
            tenant_id="t1",
            run_key="sync",
            created_at=now - timedelta(hours=16),
            lease_expires_at=None,
        )
        assert policy.is_lease_lapsed(orphan, now=now)
        assert policy.is_reapable(orphan, now=now)


@pytest.mark.django_db
class TestRunReaperAndRlsFence:
    def test_verify_rls_fence_refuses_blind_postgres_connection(self, tenant_id: str) -> None:
        # Active RLS with unset GUC => refused (blind fence).
        guc_bound, reason = verify_rls_fence(
            tenant_id=tenant_id,
            probe=lambda **_: FenceProbeResult(bound_tenant_id=None, rls_active=True),
        )
        assert guc_bound is False
        assert "row-level security is active" in reason

        # Active RLS with matching GUC => accepted.
        guc_bound_ok, reason_ok = verify_rls_fence(
            tenant_id=tenant_id,
            probe=lambda **_: FenceProbeResult(bound_tenant_id=tenant_id, rls_active=True),
        )
        assert guc_bound_ok is True
        assert reason_ok == ""

        # Inactive RLS (e.g. BYPASSRLS) => accepted even with GUC unset, guc_bound=False.
        guc_bypass, reason_bypass = verify_rls_fence(
            tenant_id=tenant_id,
            probe=lambda **_: FenceProbeResult(bound_tenant_id=None, rls_active=False),
        )
        assert guc_bypass is False
        assert reason_bypass == ""

    def test_reaper_refuses_pass_when_rls_fence_is_blind(self, tenant_id: str) -> None:
        now = datetime(2026, 6, 15, 20, 0, tzinfo=UTC)
        stale_run = RunRecord(
            run_id=str(uuid.uuid4()),
            tenant_id=tenant_id,
            run_key="sync",
            created_at=now - timedelta(hours=20),
            lease_expires_at=now - timedelta(hours=19),
        )
        store = InMemoryRunStore([stale_run])

        report = reap_stale_runs_for_tenant(
            tenant_id=tenant_id,
            run_store=store,
            apply=True,
            fence_probe=lambda **_: FenceProbeResult(bound_tenant_id=None, rls_active=True),
            now=now,
        )

        assert report.tenant_bound is False
        assert report.tenant_bind_error
        assert report.scanned == 0
        assert report.reaped == 0
        assert store.terminalized == []

    def test_reaper_holds_back_runs_owning_live_outbox_rows_and_isolates_failures(
        self, tenant_id: str
    ) -> None:
        now = datetime(2026, 6, 15, 20, 0, tzinfo=UTC)
        pinned_run_id = uuid.uuid4()
        failing_run_id = uuid.uuid4()
        clean_run_id = uuid.uuid4()

        # Enqueue a real RETRY_PENDING outbox row bound to pinned_run_id (no lease held).
        req_hash = canonical_request_hash({"run": str(pinned_run_id)})
        authority = BoundEffectAuthority(
            kind="run_stage",
            authority_id=pinned_run_id,
            authority_version=1,
            action_key="stage.exec",
            action_version=1,
            request_hash=req_hash,
        )
        with transaction.atomic():
            entry = enqueue_work(
                tenant_id=tenant_id,
                task_name="stage.exec",
                request_hash=req_hash,
                authority_ref=authority,
            )
        OutboxEntry.objects.filter(pk=entry.pk).update(status=WorkStatus.RETRY_PENDING)

        runs = [
            RunRecord(
                run_id=str(pinned_run_id),
                tenant_id=tenant_id,
                run_key="pipeline",
                created_at=now - timedelta(hours=24),
                lease_expires_at=now - timedelta(hours=23),
            ),
            RunRecord(
                run_id=str(failing_run_id),
                tenant_id=tenant_id,
                run_key="pipeline",
                created_at=now - timedelta(hours=22),
                lease_expires_at=now - timedelta(hours=21),
            ),
            RunRecord(
                run_id=str(clean_run_id),
                tenant_id=tenant_id,
                run_key="pipeline",
                created_at=now - timedelta(hours=20),
                lease_expires_at=now - timedelta(hours=19),
            ),
        ]
        store = InMemoryRunStore(runs, failing_run_ids={str(failing_run_id)})

        # Dry-run first: zero mutations.
        dry_report = reap_stale_runs_for_tenant(
            tenant_id=tenant_id,
            run_store=store,
            apply=False,
            now=now,
        )
        assert dry_report.scanned == 3
        assert len(dry_report.held_back) == 1
        assert dry_report.reaped == 0
        assert store.terminalized == []

        # Apply pass: pinned held back, failing isolated, clean reaped.
        aggregate = reap_stale_runs(
            tenant_ids=[tenant_id],
            run_store=store,
            apply=True,
            now=now,
        )
        assert aggregate["scanned"] == 3
        assert aggregate["held_back_count"] == 1
        assert aggregate["settle_failed_count"] == 1
        assert aggregate["reaped"] == 1
        assert aggregate["steps_terminalized"] == 2
        assert aggregate["tenant_bind_failures"] == 0
        assert store.terminalized == [(str(clean_run_id), "lease_expired")]
