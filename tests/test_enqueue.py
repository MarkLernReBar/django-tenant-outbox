from __future__ import annotations

import uuid

import pytest
from django.db import transaction

from django_tenant_outbox.contracts import canonical_request_hash
from django_tenant_outbox.enqueue import (
    EnqueueOutsideTransactionError,
    InvalidRequestHashError,
    RequestHashCollisionError,
    enqueue_work,
)
from django_tenant_outbox.models import ImmutableAdmissionError, OutboxEntry

pytestmark = pytest.mark.django_db


def _hash(n: int) -> str:
    return canonical_request_hash({"task": "send_email", "n": n})


@pytest.mark.django_db(transaction=True)
def test_enqueue_requires_an_explicit_transaction(tenant_id: str) -> None:
    # transaction=True gives a real (unwrapped) connection, so no ambient atomic
    # block is present and the guard is observable.
    with pytest.raises(EnqueueOutsideTransactionError):
        enqueue_work(
            tenant_id=tenant_id,
            task_name="send_email",
            request_hash=_hash(1),
        )


def test_enqueue_rolls_back_with_the_caller_transaction(tenant_id: str) -> None:
    class Boom(RuntimeError):
        pass

    with pytest.raises(Boom):
        with transaction.atomic():
            enqueue_work(
                tenant_id=tenant_id,
                task_name="send_email",
                request_hash=_hash(1),
                payload={"to": "a@example.com"},
            )
            raise Boom

    assert OutboxEntry.objects.filter(tenant_id=tenant_id).count() == 0


def test_enqueue_commits_with_the_caller_transaction(tenant_id: str) -> None:
    with transaction.atomic():
        entry = enqueue_work(
            tenant_id=tenant_id,
            task_name="send_email",
            request_hash=_hash(1),
            payload={"to": "a@example.com"},
        )
    stored = OutboxEntry.objects.get(pk=entry.pk)
    assert stored.tenant_id == tenant_id
    assert stored.status == "pending"
    assert stored.payload == {"to": "a@example.com"}


def test_enqueue_is_idempotent_by_request_hash(tenant_id: str) -> None:
    with transaction.atomic():
        first = enqueue_work(
            tenant_id=tenant_id,
            task_name="send_email",
            request_hash=_hash(1),
            payload={"to": "a@example.com"},
        )
        again = enqueue_work(
            tenant_id=tenant_id,
            task_name="send_email",
            request_hash=_hash(1),
            payload={"to": "a@example.com"},
        )
    assert first.pk == again.pk
    assert OutboxEntry.objects.filter(tenant_id=tenant_id).count() == 1


def test_enqueue_rejects_a_hash_collision(tenant_id: str) -> None:
    with transaction.atomic():
        enqueue_work(
            tenant_id=tenant_id,
            task_name="send_email",
            request_hash=_hash(1),
            payload={"to": "a@example.com"},
        )
        with pytest.raises(RequestHashCollisionError):
            enqueue_work(
                tenant_id=tenant_id,
                task_name="send_email",
                request_hash=_hash(1),
                payload={"to": "someone-else@example.com"},
            )


def test_enqueue_rejects_a_malformed_request_hash(tenant_id: str) -> None:
    with pytest.raises(InvalidRequestHashError):
        with transaction.atomic():
            enqueue_work(
                tenant_id=tenant_id,
                task_name="send_email",
                request_hash="not-a-hash",
            )


def test_admitted_fields_cannot_be_bulk_rewritten(tenant_id: str) -> None:
    with transaction.atomic():
        entry = enqueue_work(
            tenant_id=tenant_id,
            task_name="send_email",
            request_hash=_hash(1),
        )
    with pytest.raises(ImmutableAdmissionError):
        OutboxEntry.objects.filter(pk=entry.pk).update(payload={"to": "tampered"})
    # Lifecycle columns remain writable.
    assert OutboxEntry.objects.filter(pk=entry.pk).update(
        status="released", released_at=None
    ) == 1


def test_two_tenants_may_share_a_request_hash(tenant_id: str, other_tenant_id: str) -> None:
    with transaction.atomic():
        a = enqueue_work(
            tenant_id=tenant_id,
            task_name="send_email",
            request_hash=_hash(1),
        )
        b = enqueue_work(
            tenant_id=other_tenant_id,
            task_name="send_email",
            request_hash=_hash(1),
        )
    assert a.pk != b.pk
    assert uuid.UUID(str(a.id))
