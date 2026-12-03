"""Bounded, tenant-fair claiming, lease recovery, and DLQ reconciliation.

Three jobs, deliberately separate:

:func:`claim_due_entries`
    Bounded claim of due work for **one** tenant inside one transaction. The
    row lock is ``SELECT ... FOR UPDATE SKIP LOCKED`` on capable backends, so
    concurrent sweepers split the work instead of fighting over it; on backends
    without it (SQLite) Django treats it as a no-op and correctness still holds
    because the claim is a single conditional update per row.

:func:`sweep_tenants`
    Fair drain across many tenants. Round-robin, one bounded batch per tenant
    per round, so a tenant with a large backlog cannot starve tenants behind it.

:func:`reconcile_dead_letters`
    DLQ reconciliation. A poisoned row whose external effect is *provably*
    complete -- a confirmed receipt keyed by the row's own outbox reference --
    is closed as done rather than replayed. Everything else stays poisoned for
    an operator.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from uuid import UUID

from django.db import connections, transaction
from django.utils import timezone

from django_tenant_outbox.contracts import (
    CLAIMABLE_STATUSES,
    DEFAULT_LEASE_SECONDS,
    MAX_ATTEMPTS,
    WorkStatus,
    validate_safe_error_code,
    validate_tenant_id,
)
from django_tenant_outbox.effect_once import derive_idempotency_key, get_receipt
from django_tenant_outbox.models import OutboxEntry

MAX_SWEEP_LIMIT = 1000
LEASE_EXPIRED = "lease_expired"


@dataclass(frozen=True, slots=True)
class LeaseRecoveryResult:
    """Outcome of one bounded lease-recovery pass for one tenant."""

    scanned: int = 0
    retried: int = 0
    poisoned: int = 0


@dataclass(frozen=True, slots=True)
class TenantSweepReport:
    """Outcome of one fair, bounded drain across several tenants."""

    claimed: int = 0
    rounds: int = 0
    exhausted: bool = True
    per_tenant: dict[str, int] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class DeadLetterReconcileReport:
    """Outcome of one DLQ reconciliation pass."""

    scanned: int = 0
    reconciled: int = 0
    remaining: int = 0


def _validate_limit(limit: object, *, ceiling: int = MAX_SWEEP_LIMIT) -> int:
    if isinstance(limit, bool) or not isinstance(limit, int) or not 1 <= limit <= ceiling:
        raise ValueError(f"limit must be an integer between 1 and {ceiling}")
    return limit


def _validate_lease_seconds(lease_seconds: object) -> int:
    if isinstance(lease_seconds, bool) or not isinstance(lease_seconds, int) or lease_seconds <= 0:
        raise ValueError("lease_seconds must be a positive integer")
    return lease_seconds


def _claim_queryset(using: str):
    queryset = OutboxEntry.objects.using(using)
    # ``select_for_update`` is a no-op on backends that lack it (SQLite), where
    # Django's SQLite backend reports ``has_select_for_update = False``. Apply
    # it only where the feature exists so we never emit unsupported SQL.
    if connections[using].features.has_select_for_update:
        queryset = queryset.select_for_update(skip_locked=True)
    return queryset


def claim_due_entries(
    *,
    tenant_id: object,
    using: str = "default",
    limit: int = 100,
    lease_seconds: int = DEFAULT_LEASE_SECONDS,
    now: datetime | None = None,
) -> list[OutboxEntry]:
    """Claim up to ``limit`` due rows for one tenant and mark them running.

    Every selection and mutation carries the tenant id, so a caller cannot claim
    another tenant's work by passing the wrong ticket.
    """

    if not isinstance(using, str) or not using.strip():
        raise ValueError("using must name a database alias")
    normalized_tenant_id = validate_tenant_id(tenant_id)
    normalized_limit = _validate_limit(limit)
    normalized_lease = _validate_lease_seconds(lease_seconds)
    claimed_at = now or timezone.now()

    with transaction.atomic(using=using):
        rows = list(
            _claim_queryset(using)
            .filter(
                tenant_id=normalized_tenant_id,
                status__in=CLAIMABLE_STATUSES,
                available_at__lte=claimed_at,
            )
            .order_by("available_at", "created_at", "id")[:normalized_limit]
        )
        touched: list[OutboxEntry] = []
        for row in rows:
            row.status = WorkStatus.RUNNING
            row.started_at = claimed_at
            row.lease_expires_at = claimed_at + timedelta(seconds=normalized_lease)
            row.released_at = None
            row.save(
                using=using,
                update_fields=[
                    "status",
                    "started_at",
                    "lease_expires_at",
                    "released_at",
                    "updated_at",
                ],
            )
            touched.append(row)
    return touched


def recover_expired_leases(
    *,
    tenant_id: object,
    using: str = "default",
    limit: int = 100,
    now: datetime | None = None,
) -> LeaseRecoveryResult:
    """Re-arm or poison a bounded batch of tenant rows with expired leases."""

    if not isinstance(using, str) or not using.strip():
        raise ValueError("using must name a database alias")
    normalized_tenant_id = validate_tenant_id(tenant_id)
    normalized_limit = _validate_limit(limit)
    recovered_at = now or timezone.now()

    scanned = retried = poisoned = 0
    with transaction.atomic(using=using):
        rows = list(
            _claim_queryset(using)
            .filter(
                tenant_id=normalized_tenant_id,
                status=WorkStatus.RUNNING,
                lease_expires_at__lte=recovered_at,
            )
            .order_by("lease_expires_at", "created_at", "id")[:normalized_limit]
        )
        for row in rows:
            scanned += 1
            next_attempt = min(row.attempt_count + 1, MAX_ATTEMPTS)
            row.attempt_count = next_attempt
            row.safe_error_code = LEASE_EXPIRED
            row.released_at = None
            row.started_at = None
            row.lease_expires_at = None
            if next_attempt < MAX_ATTEMPTS:
                row.status = WorkStatus.RETRY_PENDING
                row.available_at = recovered_at
                row.save(
                    using=using,
                    update_fields=[
                        "status",
                        "attempt_count",
                        "safe_error_code",
                        "available_at",
                        "released_at",
                        "started_at",
                        "lease_expires_at",
                        "updated_at",
                    ],
                )
                retried += 1
            else:
                row.status = WorkStatus.POISONED
                row.completed_at = recovered_at
                row.save(
                    using=using,
                    update_fields=[
                        "status",
                        "attempt_count",
                        "safe_error_code",
                        "released_at",
                        "started_at",
                        "lease_expires_at",
                        "completed_at",
                        "updated_at",
                    ],
                )
                poisoned += 1
    return LeaseRecoveryResult(scanned=scanned, retried=retried, poisoned=poisoned)


def sweep_tenants(
    *,
    tenant_ids: Iterable[object],
    using: str = "default",
    max_total: int = 100,
    per_tenant_batch: int = 10,
    lease_seconds: int = DEFAULT_LEASE_SECONDS,
    now: datetime | None = None,
) -> TenantSweepReport:
    """Claim due work across tenants round-robin, bounded by ``max_total``.

    Fairness is the loop shape, not a quota: each round visits every tenant that
    still has work and claims at most ``per_tenant_batch`` rows, so no tenant can
    take a second turn before every other tenant has had its first.
    """

    if not isinstance(using, str) or not using.strip():
        raise ValueError("using must name a database alias")
    normalized_total = _validate_limit(max_total)
    normalized_batch = _validate_limit(per_tenant_batch, ceiling=normalized_total)
    normalized_lease = _validate_lease_seconds(lease_seconds)

    ordered: list[str] = []
    for candidate in tenant_ids:
        normalized = validate_tenant_id(candidate)
        if normalized not in ordered:
            ordered.append(normalized)
    if not ordered:
        raise ValueError("tenant_ids must contain at least one tenant")

    claimed_at = now or timezone.now()
    per_tenant = {tenant: 0 for tenant in ordered}
    claimed = 0
    rounds = 0
    active = list(ordered)

    while active and claimed < normalized_total:
        rounds += 1
        next_active: list[str] = []
        progressed = False
        for tenant in active:
            if claimed >= normalized_total:
                next_active.append(tenant)
                continue
            batch = min(normalized_batch, normalized_total - claimed)
            rows = claim_due_entries(
                tenant_id=tenant,
                using=using,
                limit=batch,
                lease_seconds=normalized_lease,
                now=claimed_at,
            )
            if rows:
                progressed = True
                per_tenant[tenant] += len(rows)
                claimed += len(rows)
                if len(rows) == batch:
                    next_active.append(tenant)
            # A tenant that returned fewer rows than requested is drained for
            # this pass and drops out of the rotation.
        if not progressed:
            active = next_active
            break
        active = next_active

    return TenantSweepReport(
        claimed=claimed,
        rounds=rounds,
        exhausted=not active,
        per_tenant=per_tenant,
    )


def mark_done(
    *,
    outbox_ref: UUID | str,
    using: str = "default",
    now: datetime | None = None,
) -> int:
    """Close one claimed row as done. Returns the number of rows updated."""

    completed_at = now or timezone.now()
    return _fenced_completion_update(
        outbox_ref=outbox_ref,
        using=using,
        status=WorkStatus.DONE,
        safe_error_code="",
        completed_at=completed_at,
    )


def mark_attempt_failed(
    *,
    outbox_ref: UUID | str,
    safe_error_code: str,
    using: str = "default",
    retry_available_at: datetime | None = None,
    now: datetime | None = None,
) -> str:
    """Record a failed attempt: re-arm below the ceiling, else poison.

    Returns the resulting status value. This is the single place in the package
    that decides retry-vs-poison for worker-reported failures, mirroring the
    decision :func:`recover_expired_leases` makes for abandoned leases.
    """

    code = validate_safe_error_code(safe_error_code)
    if not code:
        raise ValueError("safe_error_code must not be blank")
    failed_at = now or timezone.now()
    with transaction.atomic(using=using):
        row = OutboxEntry.objects.using(using).get(pk=UUID(str(outbox_ref)))
        next_attempt = min(row.attempt_count + 1, MAX_ATTEMPTS)
        row.attempt_count = next_attempt
        row.safe_error_code = code
        row.released_at = None
        row.started_at = None
        row.lease_expires_at = None
        if next_attempt < MAX_ATTEMPTS:
            row.status = WorkStatus.RETRY_PENDING
            row.available_at = retry_available_at or failed_at
            row.save(
                using=using,
                update_fields=[
                    "status",
                    "attempt_count",
                    "safe_error_code",
                    "available_at",
                    "released_at",
                    "started_at",
                    "lease_expires_at",
                    "updated_at",
                ],
            )
            return row.status
        row.status = WorkStatus.POISONED
        row.completed_at = failed_at
        row.save(
            using=using,
            update_fields=[
                "status",
                "attempt_count",
                "safe_error_code",
                "released_at",
                "started_at",
                "lease_expires_at",
                "completed_at",
                "updated_at",
            ],
        )
        return row.status


def _fenced_completion_update(
    *,
    outbox_ref: UUID | str,
    using: str,
    status: str,
    safe_error_code: str,
    completed_at: datetime,
) -> int:
    return (
        OutboxEntry.objects.using(using)
        .filter(pk=UUID(str(outbox_ref)))
        .update(
            status=status,
            safe_error_code=safe_error_code,
            released_at=None,
            started_at=None,
            lease_expires_at=None,
            completed_at=completed_at,
            updated_at=completed_at,
        )
    )


def reconcile_dead_letters(
    *,
    using: str = "default",
    tenant_id: object | None = None,
    limit: int = 100,
    now: datetime | None = None,
) -> DeadLetterReconcileReport:
    """Close poisoned rows whose external effect is provably complete.

    The receipt lookup keys on ``(tenant_id, task_name, derive_idempotency_key(row.id))``
    -- the same derivation :func:`deliver_effect_once` uses, with ``task_name``
    standing in for the effect kind. A row with no such receipt is left
    poisoned; this function never invents a completion.
    """

    if not isinstance(using, str) or not using.strip():
        raise ValueError("using must name a database alias")
    normalized_limit = _validate_limit(limit)
    reconciled_at = now or timezone.now()

    queryset = OutboxEntry.objects.using(using).filter(status=WorkStatus.POISONED)
    if tenant_id is not None:
        queryset = queryset.filter(tenant_id=validate_tenant_id(tenant_id))
    rows = list(queryset.order_by("completed_at", "created_at", "id")[:normalized_limit])

    reconciled = 0
    for row in rows:
        key = derive_idempotency_key(row.id)
        receipt = get_receipt(
            tenant_id=row.tenant_id,
            effect_kind=row.task_name,
            idempotency_key=key,
            using=using,
        )
        if receipt is None:
            continue
        reconciled += (
            OutboxEntry.objects.using(using)
            .filter(pk=row.pk, status=WorkStatus.POISONED)
            .update(
                status=WorkStatus.DONE,
                safe_error_code="",
                completed_at=reconciled_at,
                updated_at=reconciled_at,
            )
        )
    return DeadLetterReconcileReport(
        scanned=len(rows),
        reconciled=reconciled,
        remaining=len(rows) - reconciled,
    )
