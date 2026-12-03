from __future__ import annotations

import uuid
from datetime import timedelta

import pytest
from django.db import transaction
from django.utils import timezone

from django_tenant_outbox.contracts import MAX_ATTEMPTS, canonical_request_hash
from django_tenant_outbox.effect_once import derive_idempotency_key, record_receipt, reserve_effect
from django_tenant_outbox.enqueue import enqueue_work
from django_tenant_outbox.models import OutboxEntry
from django_tenant_outbox.sweep import (
    MAX_SWEEP_LIMIT,
    claim_due_entries,
    mark_attempt_failed,
    reconcile_dead_letters,
    recover_expired_leases,
    sweep_tenants,
)

pytestmark = pytest.mark.django_db


def _enqueue_batch(tenant_id: str, count: int, *, offset: int = 0, available_at=None):
    entries = []
    with transaction.atomic():
        for index in range(count):
            entries.append(
                enqueue_work(
                    tenant_id=tenant_id,
                    task_name="send_email",
                    request_hash=canonical_request_hash({"n": offset + index}),
                    available_at=available_at,
                )
            )
    return entries


def test_claim_is_bounded_and_tenant_scoped(tenant_id: str, other_tenant_id: str) -> None:
    _enqueue_batch(tenant_id, 5)
    _enqueue_batch(other_tenant_id, 4)

    first = claim_due_entries(tenant_id=tenant_id, limit=3)
    assert len(first) == 3
    assert all(row.status == "running" for row in first)
    assert all(row.lease_expires_at is not None for row in first)

    second = claim_due_entries(tenant_id=tenant_id, limit=3)
    assert len(second) == 2

    assert claim_due_entries(tenant_id=tenant_id, limit=3) == []

    # The other tenant's work is untouched.
    assert (
        OutboxEntry.objects.filter(tenant_id=other_tenant_id, status="pending").count() == 4
    )


def test_claim_ignores_work_that_is_not_yet_due(tenant_id: str) -> None:
    future = timezone.now() + timedelta(hours=1)
    _enqueue_batch(tenant_id, 2, available_at=future)
    assert claim_due_entries(tenant_id=tenant_id, limit=10) == []


def test_claim_enforces_the_bound(tenant_id: str) -> None:
    with pytest.raises(ValueError):
        claim_due_entries(tenant_id=tenant_id, limit=0)
    with pytest.raises(ValueError):
        claim_due_entries(tenant_id=tenant_id, limit=MAX_SWEEP_LIMIT + 1)
    with pytest.raises(ValueError):
        claim_due_entries(tenant_id=tenant_id, limit=10, lease_seconds=0)


def test_expired_leases_retry_then_poison(tenant_id: str) -> None:
    (entry,) = _enqueue_batch(tenant_id, 1)
    now = timezone.now()
    recovered = 0

    for _ in range(MAX_ATTEMPTS):
        claimed = claim_due_entries(tenant_id=tenant_id, limit=1, lease_seconds=1, now=now)
        assert len(claimed) == 1
        now = now + timedelta(seconds=10)
        result = recover_expired_leases(tenant_id=tenant_id, limit=1, now=now)
        assert result.scanned == 1
        recovered += result.retried

    entry.refresh_from_db()
    assert entry.status == "poisoned"
    assert entry.attempt_count == MAX_ATTEMPTS
    assert entry.safe_error_code == "lease_expired"
    assert recovered == MAX_ATTEMPTS - 1


def test_mark_attempt_failed_rearms_below_the_ceiling(tenant_id: str) -> None:
    (entry,) = _enqueue_batch(tenant_id, 1)
    claim_due_entries(tenant_id=tenant_id, limit=1)
    status = mark_attempt_failed(outbox_ref=entry.id, safe_error_code="provider_timeout")
    assert status == "retry_pending"
    entry.refresh_from_db()
    assert entry.attempt_count == 1
    assert entry.safe_error_code == "provider_timeout"


def test_sweep_tenants_is_bounded_and_fair(
    tenant_id: str, other_tenant_id: str
) -> None:
    _enqueue_batch(tenant_id, 12)
    _enqueue_batch(other_tenant_id, 3, offset=1000)

    report = sweep_tenants(
        tenant_ids=[tenant_id, other_tenant_id],
        max_total=10,
        per_tenant_batch=2,
    )

    assert report.claimed == 10
    assert report.exhausted is False
    # The small tenant is not starved by the large one, and drains completely.
    assert report.per_tenant[other_tenant_id] == 3
    assert report.per_tenant[tenant_id] == 7
    assert report.rounds >= 2


def test_sweep_tenants_marks_exhaustion_when_everything_is_drained(
    tenant_id: str, other_tenant_id: str
) -> None:
    _enqueue_batch(tenant_id, 2)
    _enqueue_batch(other_tenant_id, 1, offset=1000)

    report = sweep_tenants(
        tenant_ids=[tenant_id, other_tenant_id],
        max_total=50,
        per_tenant_batch=5,
    )

    assert report.claimed == 3
    assert report.exhausted is True
    assert report.per_tenant == {tenant_id: 2, other_tenant_id: 1}


def test_sweep_tenants_requires_at_least_one_tenant() -> None:
    with pytest.raises(ValueError):
        sweep_tenants(tenant_ids=[], max_total=10)


def test_reconcile_closes_only_rows_with_a_confirmed_receipt(tenant_id: str) -> None:
    completed_at = timezone.now()
    with transaction.atomic():
        settled = enqueue_work(
            tenant_id=tenant_id,
            task_name="send_email",
            request_hash=canonical_request_hash({"n": 1}),
        )
        unsettled = enqueue_work(
            tenant_id=tenant_id,
            task_name="send_email",
            request_hash=canonical_request_hash({"n": 2}),
        )
    OutboxEntry.objects.filter(pk__in=[settled.pk, unsettled.pk]).update(
        status="poisoned",
        attempt_count=MAX_ATTEMPTS,
        completed_at=completed_at,
    )

    # The provider actually landed for `settled`; its receipt proves it.
    _, reservation = reserve_effect(
        tenant_id=tenant_id,
        effect_kind="send_email",
        outbox_ref=settled.id,
    )
    record_receipt(reservation=reservation, receipt={"provider_id": "p-1"})

    report = reconcile_dead_letters(tenant_id=tenant_id)

    assert report.scanned == 2
    assert report.reconciled == 1
    assert report.remaining == 1
    settled.refresh_from_db()
    unsettled.refresh_from_db()
    assert settled.status == "done"
    assert unsettled.status == "poisoned"


def test_reconcile_uses_the_row_own_reference_for_the_key(tenant_id: str) -> None:
    with transaction.atomic():
        entry = enqueue_work(
            tenant_id=tenant_id,
            task_name="send_email",
            request_hash=canonical_request_hash({"n": 1}),
        )
    OutboxEntry.objects.filter(pk=entry.pk).update(
        status="poisoned", attempt_count=MAX_ATTEMPTS, completed_at=timezone.now()
    )
    _, reservation = reserve_effect(
        tenant_id=tenant_id, effect_kind="send_email", outbox_ref=entry.id
    )
    assert reservation.idempotency_key == derive_idempotency_key(entry.id)
    # A receipt under a *different* reference must not close this row.
    other_ref = uuid.uuid4()
    _, other_reservation = reserve_effect(
        tenant_id=tenant_id, effect_kind="send_email", outbox_ref=other_ref
    )
    record_receipt(reservation=other_reservation, receipt={"provider_id": "p-9"})

    report = reconcile_dead_letters(tenant_id=tenant_id)
    assert report.reconciled == 0
    entry.refresh_from_db()
    assert entry.status == "poisoned"
