"""Tests for tenant-hash sharded fan-out, advisory locks, and TenantScopeConflict."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from django_tenant_outbox.contracts import WorkLane, canonical_request_hash
from django_tenant_outbox.dlq_reconciler import ReadyEnvelope
from django_tenant_outbox.fanout import (
    DueRowAdmission,
    TenantScopeConflict,
    admit_due_rows_for_tenant,
    bind_tenant_scope_or_conflict,
    derive_advisory_lock_key,
    partition_tenants_by_shard,
    select_tenants_for_shard,
    tenant_shard_index,
)
from django_tenant_outbox.models import OutboxEntry

UTC = UTC


class TestTenantShardingAndLockKeys:
    def test_shard_partition_is_exhaustive_disjoint_and_deterministic(self) -> None:
        tenants = [{"tenant_id": f"tenant-{i}"} for i in range(40)]
        partitions = partition_tenants_by_shard(tenants, shard_count=4)
        assert set(partitions) == {0, 1, 2, 3}
        seen = [item["tenant_id"] for bucket in partitions.values() for item in bucket]
        assert len(seen) == 40
        assert len(set(seen)) == 40

        for idx in range(4):
            selected = select_tenants_for_shard(tenants, shard_index=idx, shard_count=4)
            assert selected == partitions[idx]

        # Recomputing yields identical indices.
        for item in tenants:
            assert tenant_shard_index(item["tenant_id"], shard_count=4) == tenant_shard_index(
                item["tenant_id"], shard_count=4
            )

    def test_advisory_lock_key_is_signed_64bit_and_namespace_isolated(self) -> None:
        k1 = derive_advisory_lock_key("tenant-a")
        k2 = derive_advisory_lock_key("tenant-a")
        k3 = derive_advisory_lock_key("tenant-b")
        k4 = derive_advisory_lock_key("tenant-a", namespace="other-ns")

        assert k1 == k2
        assert k1 != k3
        assert k1 != k4
        assert -(2**63) <= k1 < 2**63


@pytest.mark.django_db
class TestFanoutAdmission:
    def test_scope_conflict_raises_explicit_error_instead_of_silent_zero_rows(
        self, tenant_id: str, other_tenant_id: str
    ) -> None:
        now = datetime(2026, 6, 15, 12, 0, tzinfo=UTC)

        with pytest.raises(TenantScopeConflict) as exc_none:
            bind_tenant_scope_or_conflict(
                tenant_id=tenant_id,
                using="default",
                scope_binder=lambda *, tenant_id, using: None,
            )
        assert exc_none.value.tenant_id == tenant_id

        with pytest.raises(TenantScopeConflict):
            admit_due_rows_for_tenant(
                tenant_id=tenant_id,
                due_rows=lambda _tid, _using: [],
                scope_binder=lambda *, tenant_id, using: (other_tenant_id, now),
            )

    def test_admit_due_rows_fan_in_dedup_capacity_and_advisory_lock(
        self, tenant_id: str
    ) -> None:
        now = datetime(2026, 6, 15, 12, 0, tzinfo=UTC)
        locks_taken: list[tuple[str, int]] = []
        published: list[tuple[ReadyEnvelope, str | None]] = []
        hints: list[tuple[str, WorkLane, datetime]] = []

        due_1 = DueRowAdmission(
            task_name="sync.contacts",
            lane=WorkLane.DEFAULT,
            payload={"batch": 1},
            available_at=now - timedelta(seconds=5),
            request_hash=canonical_request_hash({"batch": 1}),
        )
        due_2 = DueRowAdmission(
            task_name="sync.contacts",
            lane=WorkLane.DEFAULT,
            payload={"batch": 2},
            available_at=now,
            request_hash=canonical_request_hash({"batch": 2}),
        )
        delayed_late = DueRowAdmission(
            task_name="sync.digest",
            lane=WorkLane.EMAIL,
            payload={"batch": 3},
            available_at=now + timedelta(minutes=20),
            request_hash=canonical_request_hash({"batch": 3}),
        )
        delayed_early = DueRowAdmission(
            task_name="sync.digest",
            lane=WorkLane.EMAIL,
            payload={"batch": 4},
            available_at=now + timedelta(minutes=5),
            request_hash=canonical_request_hash({"batch": 4}),
        )
        denied_over_cap = DueRowAdmission(
            task_name="sync.extra",
            lane=WorkLane.BULK,
            payload={"batch": 5},
            available_at=now,
            request_hash=canonical_request_hash({"batch": 5}),
        )

        result = admit_due_rows_for_tenant(
            tenant_id=tenant_id,
            due_rows=lambda _tid, _using: [
                due_1,
                due_2,
                due_1,  # duplicate inside same pass
                delayed_late,
                delayed_early,
                denied_over_cap,
            ],
            scope_binder=lambda *, tenant_id, using: (tenant_id, now),
            lock_executor=lambda *, using, lock_key: locks_taken.append((using, lock_key)),
            ready_publisher=lambda env, db_reference=None: published.append((env, db_reference)),
            schedule_hinter=lambda *, tenant_id, lane, available_at: hints.append(
                (tenant_id, lane, available_at)
            ),
            db_reference="db-ref-1",
            max_pending_per_tenant=4,
            clock=lambda: now,
        )

        assert result.admitted == 4
        assert result.duplicate == 1
        assert result.capacity_denied == 1
        # Two due-now rows on DEFAULT fan in to ONE ready envelope.
        assert result.immediate_published == 1
        expected_env = ReadyEnvelope(tenant_id=tenant_id, lane=WorkLane.DEFAULT)
        assert published == [(expected_env, "db-ref-1")]
        # Two delayed rows on EMAIL fan in to ONE hint carrying the earliest timestamp.
        assert result.hinted == 1
        assert hints == [(tenant_id, WorkLane.EMAIL, now + timedelta(minutes=5))]
        assert locks_taken == [("default", derive_advisory_lock_key(tenant_id))]
        assert OutboxEntry.objects.filter(tenant_id=tenant_id).count() == 4

    def test_skips_unregistered_tenant_without_acquiring_lock(self, tenant_id: str) -> None:
        now = datetime(2026, 6, 15, 12, 0, tzinfo=UTC)
        locks_taken: list[int] = []
        result = admit_due_rows_for_tenant(
            tenant_id=tenant_id,
            due_rows=lambda _tid, _using: (_ for _ in ()).throw(AssertionError("must not run")),
            scope_binder=lambda *, tenant_id, using: (tenant_id, now),
            tenant_registered=lambda _tid, _using: False,
            lock_executor=lambda *, using, lock_key: locks_taken.append(lock_key),
        )
        assert result.skipped_unregistered is True
        assert result.admitted == 0
        assert locks_taken == []

    def test_rejects_interactive_lane_in_scheduled_fanout(self, tenant_id: str) -> None:
        now = datetime(2026, 6, 15, 12, 0, tzinfo=UTC)
        bad = DueRowAdmission(
            task_name="ui.ping",
            lane=WorkLane.INTERACTIVE,
            payload={},
            available_at=now,
            request_hash=canonical_request_hash({"interactive": True}),
        )
        with pytest.raises(ValueError, match="interactive"):
            admit_due_rows_for_tenant(
                tenant_id=tenant_id,
                due_rows=lambda _tid, _using: [bad],
            )
