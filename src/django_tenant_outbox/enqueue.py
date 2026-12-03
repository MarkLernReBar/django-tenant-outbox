"""Atomic admission of outbox work.

The single property this module exists to guarantee: **the outbox row commits
with the domain write that caused it, or neither commits at all.** A caller
must already be inside ``transaction.atomic(using=...)``; if the caller's
transaction rolls back, the outbox row rolls back with it. That is what makes
the outbox transactional rather than merely asynchronous.

Admission is idempotent on ``(tenant_id, request_hash)``. Re-admitting the same
request returns the existing row; re-admitting a *different* request under a
hash already in use raises rather than silently aliasing two intentions.
"""

from __future__ import annotations

import json
from datetime import datetime

from django.db import IntegrityError, connections, transaction
from django.utils import timezone

from django_tenant_outbox.contracts import (
    BoundEffectAuthority,
    WorkLane,
    canonical_json,
    validate_request_hash,
    validate_task_name,
    validate_tenant_id,
)
from django_tenant_outbox.models import OutboxEntry

ORG_REQUEST_UNIQUE_CONSTRAINT = "dto_outbox_unique_tenant_request"


class EnqueueError(ValueError):
    """Base class for admission refusals."""


class EnqueueOutsideTransactionError(EnqueueError):
    """``enqueue_work`` was called without the caller's owning transaction."""


class InvalidRequestHashError(EnqueueError):
    pass


class RequestHashCollisionError(EnqueueError):
    """A request hash already identifies different admitted work."""


def _normalized_payload(payload: object) -> dict:
    if not isinstance(payload, dict):
        raise TypeError("payload must be a JSON object")
    return json.loads(canonical_json(payload))


def _normalized_priority(priority: object) -> int:
    if isinstance(priority, bool) or not isinstance(priority, int):
        raise TypeError("priority must be an integer")
    if not -(2**31) <= priority < 2**31:
        raise ValueError("priority is outside the signed 32-bit range")
    return priority


def _normalized_authority_ref(
    authority_ref: BoundEffectAuthority | dict | None,
    *,
    request_hash: str,
) -> dict | None:
    if authority_ref is None:
        return None
    if isinstance(authority_ref, BoundEffectAuthority):
        payload = authority_ref.to_payload()
    elif isinstance(authority_ref, dict):
        payload = BoundEffectAuthority.from_payload(authority_ref).to_payload()
    else:
        raise TypeError(
            "authority_ref must be a BoundEffectAuthority, a mapping, or None"
        )
    if payload["request_hash"] != request_hash:
        raise InvalidRequestHashError(
            "bound effect authority request_hash must match the outbox request_hash"
        )
    return payload


def _existing_or_collision(existing: OutboxEntry | None, *, admitted: dict) -> OutboxEntry | None:
    if existing is None:
        return None
    mismatches = [
        field
        for field in (
            "tenant_id",
            "task_name",
            "lane",
            "payload",
            "subject",
            "authority_ref",
            "request_hash",
            "priority",
            "idempotency_key",
        )
        if getattr(existing, field) != admitted[field]
    ]
    if mismatches:
        raise RequestHashCollisionError(
            "request_hash already identifies different admitted work: " + ", ".join(mismatches)
        )
    return existing


def enqueue_work(
    *,
    tenant_id: object,
    task_name: str,
    request_hash: str,
    payload: dict | None = None,
    lane: WorkLane | str = WorkLane.DEFAULT,
    subject: str = "",
    available_at: datetime | None = None,
    priority: int = 0,
    idempotency_key: str | None = None,
    authority_ref: BoundEffectAuthority | dict | None = None,
    using: str = "default",
) -> OutboxEntry:
    """Admit one unit of work inside the caller's transaction.

    ``tenant_id`` is an opaque string (or UUID); it is normalized, never
    dereferenced. The function does not publish a message or execute the work.
    """

    if not isinstance(using, str) or not using.strip():
        raise ValueError("using must name a database alias")
    connection = connections[using]
    if not connection.in_atomic_block:
        raise EnqueueOutsideTransactionError(
            f"enqueue_work requires an explicit transaction.atomic(using={using!r}) caller"
        )

    normalized_tenant_id = validate_tenant_id(tenant_id)
    normalized_task_name = validate_task_name(task_name)
    try:
        normalized_lane = WorkLane(lane).value
    except (TypeError, ValueError) as exc:
        raise ValueError(f"unsupported work lane: {lane!r}") from exc
    if not isinstance(subject, str):
        raise TypeError("subject must be a string")
    normalized_payload = _normalized_payload(payload if payload is not None else {})
    normalized_priority = _normalized_priority(priority)
    try:
        normalized_hash = validate_request_hash(request_hash)
    except (TypeError, ValueError) as exc:
        raise InvalidRequestHashError(str(exc)) from exc
    normalized_authority_ref = _normalized_authority_ref(
        authority_ref, request_hash=normalized_hash
    )
    normalized_idempotency_key = idempotency_key or normalized_hash
    if not isinstance(normalized_idempotency_key, str) or len(normalized_idempotency_key) > 255:
        raise ValueError("idempotency_key must be a string of at most 255 characters")
    if available_at is None:
        available_at = timezone.now()
    if not isinstance(available_at, datetime) or timezone.is_naive(available_at):
        raise ValueError("available_at must be a timezone-aware datetime")

    admitted = {
        "tenant_id": normalized_tenant_id,
        "task_name": normalized_task_name,
        "lane": normalized_lane,
        "payload": normalized_payload,
        "subject": subject,
        "authority_ref": normalized_authority_ref,
        "request_hash": normalized_hash,
        "priority": normalized_priority,
        "idempotency_key": normalized_idempotency_key,
    }

    existing = (
        OutboxEntry.objects.using(using)
        .filter(tenant_id=normalized_tenant_id, request_hash=normalized_hash)
        .first()
    )
    matched = _existing_or_collision(existing, admitted=admitted)
    if matched is not None:
        return matched

    entry = OutboxEntry(
        tenant_id=normalized_tenant_id,
        task_name=normalized_task_name,
        lane=normalized_lane,
        payload=normalized_payload,
        subject=subject,
        authority_ref=normalized_authority_ref,
        request_hash=normalized_hash,
        priority=normalized_priority,
        idempotency_key=normalized_idempotency_key,
        available_at=available_at,
    )
    try:
        # A savepoint keeps an IntegrityError from poisoning the caller's
        # transaction; the row may have been admitted concurrently.
        with transaction.atomic(using=using):
            entry.save(using=using)
    except IntegrityError as exc:
        if ORG_REQUEST_UNIQUE_CONSTRAINT not in str(exc):
            raise
        existing = (
            OutboxEntry.objects.using(using)
            .filter(tenant_id=normalized_tenant_id, request_hash=normalized_hash)
            .first()
        )
        matched = _existing_or_collision(existing, admitted=admitted)
        if matched is None:
            raise
        return matched
    return entry
