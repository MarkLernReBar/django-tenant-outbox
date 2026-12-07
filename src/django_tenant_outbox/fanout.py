"""Tenant-hash sharded schedule fan-out with advisory locking and explicit scope conflict.

Key invariants:

1. **Deterministic sharding**: :func:`tenant_shard_index` hashes tenant IDs
   with SHA-256 instead of Python's per-process salted ``hash()``, so every
   worker process and backstop job agrees on shard ownership.
2. **Advisory-lock serialization without row locks**:
   :func:`derive_advisory_lock_key` derives a signed 64-bit PostgreSQL
   ``pg_advisory_xact_lock`` key from ``(namespace, tenant_id)`` so concurrent
   fan-out calls serialize per tenant without locking a shared control-plane
   row that may not exist on a dedicated tenant database.
3. **Fail-closed tenant scope**: :func:`bind_tenant_scope_or_conflict` raises
   :class:`TenantScopeConflict` whenever a connection already carries a
   different tenant's RLS scope rather than silently proceeding into zero-row
   fail-closed reads.
4. **Post-commit fan-in**: ready envelopes and delayed-schedule hints are
   deduplicated per lane and emitted only after the admission transaction
   commits and the advisory lock releases.
"""

from __future__ import annotations

import hashlib
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Protocol

from django.db import connections, transaction
from django.utils import timezone

from django_tenant_outbox.contracts import (
    BoundEffectAuthority,
    WorkLane,
    WorkStatus,
    validate_tenant_id,
)
from django_tenant_outbox.dlq_reconciler import ReadyEnvelope, ReadyEnvelopePublisher
from django_tenant_outbox.enqueue import enqueue_work
from django_tenant_outbox.models import OutboxEntry

DEFAULT_ADVISORY_LOCK_NAMESPACE = "django-tenant-outbox-fanout"


class TenantScopeConflict(RuntimeError):
    """Raised when a connection is already bound to a different tenant's RLS scope."""

    def __init__(self, *, tenant_id: str, using: str) -> None:
        self.tenant_id = tenant_id
        self.using = using
        super().__init__(
            f"database {using!r} already carries a different tenant scope; "
            f"refusing to run tenant-scoped work for tenant {tenant_id!r}"
        )


class PendingCapacityExceeded(RuntimeError):
    """Raised when a tenant exceeds its configured pending outbox row cap."""

    def __init__(self, *, tenant_id: str, pending_count: int, max_pending: int) -> None:
        self.tenant_id = tenant_id
        self.pending_count = pending_count
        self.max_pending = max_pending
        super().__init__(
            f"tenant {tenant_id!r} reached pending capacity ({pending_count}/{max_pending})"
        )


@dataclass(frozen=True, slots=True)
class DueRowAdmission:
    """One scheduled unit of work ready to admit into the tenant outbox."""

    task_name: str
    lane: WorkLane
    payload: dict[str, Any]
    available_at: datetime
    request_hash: str
    subject: str = ""
    priority: int = 0
    idempotency_key: str | None = None
    authority_ref: BoundEffectAuthority | dict[str, Any] | None = None


@dataclass(frozen=True, slots=True)
class FanoutAdmissionResult:
    """Outcome of one per-tenant schedule fan-out pass."""

    tenant_id: str
    admitted: int = 0
    duplicate: int = 0
    capacity_denied: int = 0
    immediate_published: int = 0
    hinted: int = 0
    skipped_unregistered: bool = False


class TenantScopeBinder(Protocol):
    """Port binding a transaction-local RLS scope and returning ``(bound_tenant, db_now)``."""

    def __call__(self, *, tenant_id: str, using: str) -> tuple[str, datetime] | None: ...


class AdvisoryLockExecutor(Protocol):
    """Optional hook invoked with ``(using, lock_key)`` when acquiring a fan-out lock."""

    def __call__(self, *, using: str, lock_key: int) -> None: ...


class ScheduleHinter(Protocol):
    """Port recording a delayed due-schedule wakeup hint for one tenant lane."""

    def __call__(self, *, tenant_id: str, lane: WorkLane, available_at: datetime) -> None: ...


def derive_advisory_lock_key(
    tenant_id: object,
    *,
    namespace: str = DEFAULT_ADVISORY_LOCK_NAMESPACE,
) -> int:
    """Derive a deterministic signed 64-bit PostgreSQL advisory lock key."""

    normalized_tenant = validate_tenant_id(tenant_id)
    if not isinstance(namespace, str) or not namespace.strip():
        raise ValueError("namespace must not be blank")
    digest = hashlib.sha256(f"{namespace.strip()}:{normalized_tenant}".encode()).digest()
    return int.from_bytes(digest[:8], byteorder="big", signed=True)


def acquire_fanout_advisory_lock(
    *,
    tenant_id: object,
    using: str = "default",
    namespace: str = DEFAULT_ADVISORY_LOCK_NAMESPACE,
    lock_executor: AdvisoryLockExecutor | None = None,
) -> int:
    """Acquire a transaction-scoped advisory lock for ``tenant_id`` and return its key."""

    if not isinstance(using, str) or not using.strip():
        raise ValueError("using must name a database alias")
    lock_key = derive_advisory_lock_key(tenant_id, namespace=namespace)
    if lock_executor is not None:
        lock_executor(using=using, lock_key=lock_key)
        return lock_key
    connection = connections[using]
    if connection.vendor == "postgresql":
        with connection.cursor() as cursor:
            cursor.execute("SELECT pg_advisory_xact_lock(%s)", [lock_key])
    return lock_key


def bind_tenant_scope_or_conflict(
    *,
    tenant_id: object,
    using: str,
    scope_binder: TenantScopeBinder,
) -> datetime:
    """Establish tenant RLS scope for the open transaction or fail closed by name.

    Raises :class:`TenantScopeConflict` if ``scope_binder`` returns ``None`` or
    a mismatched tenant ID so downstream queries can never observe silent
    zero-row RLS reads.
    """

    normalized_tenant = validate_tenant_id(tenant_id)
    scope = scope_binder(tenant_id=normalized_tenant, using=using)
    if scope is None:
        raise TenantScopeConflict(tenant_id=normalized_tenant, using=using)
    bound_tenant, database_now = scope
    if str(bound_tenant) != normalized_tenant:
        raise TenantScopeConflict(tenant_id=normalized_tenant, using=using)
    return database_now


def tenant_shard_index(tenant_id: object, *, shard_count: int) -> int:
    """Return a deterministic shard index in ``[0, shard_count)`` using SHA-256."""

    if isinstance(shard_count, bool) or not isinstance(shard_count, int) or shard_count <= 0:
        raise ValueError("shard_count must be a positive integer")
    normalized_tenant = validate_tenant_id(tenant_id)
    digest = hashlib.sha256(normalized_tenant.encode("utf-8")).digest()
    return int.from_bytes(digest[:8], "big") % shard_count


def _extract_tenant_id(tenant_ref: Any) -> str:
    if isinstance(tenant_ref, Mapping):
        raw = tenant_ref.get("tenant_id", tenant_ref.get("id"))
        if raw is None:
            raise ValueError("tenant_ref mapping must contain 'tenant_id' or 'id'")
        return validate_tenant_id(raw)
    return validate_tenant_id(tenant_ref)


def select_tenants_for_shard(
    tenant_refs: Iterable[Any],
    *,
    shard_index: int,
    shard_count: int,
) -> list[Any]:
    """Filter ``tenant_refs`` down to entries assigned to ``shard_index``."""

    if isinstance(shard_count, bool) or not isinstance(shard_count, int) or shard_count <= 0:
        raise ValueError("shard_count must be a positive integer")
    if (
        isinstance(shard_index, bool)
        or not isinstance(shard_index, int)
        or not 0 <= shard_index < shard_count
    ):
        raise ValueError("shard_index must be an integer in [0, shard_count)")
    return [
        ref
        for ref in tenant_refs
        if tenant_shard_index(_extract_tenant_id(ref), shard_count=shard_count) == shard_index
    ]


def partition_tenants_by_shard(
    tenant_refs: Iterable[Any],
    *,
    shard_count: int,
) -> dict[int, list[Any]]:
    """Partition ``tenant_refs`` across every shard index in ``0..shard_count-1``."""

    if isinstance(shard_count, bool) or not isinstance(shard_count, int) or shard_count <= 0:
        raise ValueError("shard_count must be a positive integer")
    buckets: dict[int, list[Any]] = {idx: [] for idx in range(shard_count)}
    for ref in tenant_refs:
        idx = tenant_shard_index(_extract_tenant_id(ref), shard_count=shard_count)
        buckets[idx].append(ref)
    return buckets


def admit_due_rows_for_tenant(
    *,
    tenant_id: object,
    due_rows: Callable[[str, str], Iterable[DueRowAdmission]],
    using: str = "default",
    scope_binder: TenantScopeBinder | None = None,
    tenant_registered: Callable[[str, str], bool] | None = None,
    lock_executor: AdvisoryLockExecutor | None = None,
    ready_publisher: ReadyEnvelopePublisher | None = None,
    schedule_hinter: ScheduleHinter | None = None,
    db_reference: str | None = None,
    max_pending_per_tenant: int | None = None,
    clock: Callable[[], datetime] = timezone.now,
) -> FanoutAdmissionResult:
    """Admit all due scheduled rows for one tenant inside one serialized transaction.

    If ``tenant_registered`` is provided, it runs inside its own bound
    transaction before acquiring the admission advisory lock so unregistered
    tenants skip without blocking sibling work. Capacity denials isolate to a
    per-row savepoint so they never roll back previously admitted rows. Ready
    envelopes and delayed-schedule hints fan in per lane after commit.
    """

    if not isinstance(using, str) or not using.strip():
        raise ValueError("using must name a database alias")
    if max_pending_per_tenant is not None and (
        isinstance(max_pending_per_tenant, bool)
        or not isinstance(max_pending_per_tenant, int)
        or max_pending_per_tenant < 0
    ):
        raise ValueError("max_pending_per_tenant must be a non-negative integer")

    normalized_tenant = validate_tenant_id(tenant_id)

    if tenant_registered is not None:
        with transaction.atomic(using=using):
            if scope_binder is not None:
                bind_tenant_scope_or_conflict(
                    tenant_id=normalized_tenant,
                    using=using,
                    scope_binder=scope_binder,
                )
            if not tenant_registered(normalized_tenant, using):
                return FanoutAdmissionResult(
                    tenant_id=normalized_tenant,
                    skipped_unregistered=True,
                )

    admitted = 0
    duplicate = 0
    capacity_denied = 0
    due_now_lanes: set[WorkLane] = set()
    delayed_lane_earliest: dict[WorkLane, datetime] = {}

    with transaction.atomic(using=using):
        if scope_binder is not None:
            bind_tenant_scope_or_conflict(
                tenant_id=normalized_tenant,
                using=using,
                scope_binder=scope_binder,
            )
        acquire_fanout_advisory_lock(
            tenant_id=normalized_tenant,
            using=using,
            lock_executor=lock_executor,
        )
        for candidate in due_rows(normalized_tenant, using):
            if not isinstance(candidate, DueRowAdmission):
                raise TypeError("due_rows must yield DueRowAdmission values")
            lane_enum = WorkLane(candidate.lane)
            if lane_enum == WorkLane.INTERACTIVE:
                raise ValueError(
                    "admit_due_rows_for_tenant does not support the interactive lane; "
                    "interactive work bypasses scheduled fan-out"
                )
            existed = (
                OutboxEntry.objects.using(using)
                .filter(tenant_id=normalized_tenant, request_hash=candidate.request_hash)
                .exists()
            )
            try:
                with transaction.atomic(using=using):
                    if not existed and max_pending_per_tenant is not None:
                        pending_count = (
                            OutboxEntry.objects.using(using)
                            .filter(
                                tenant_id=normalized_tenant,
                                status__in=(WorkStatus.PENDING, WorkStatus.RETRY_PENDING),
                            )
                            .count()
                        )
                        if pending_count >= max_pending_per_tenant:
                            raise PendingCapacityExceeded(
                                tenant_id=normalized_tenant,
                                pending_count=pending_count,
                                max_pending=max_pending_per_tenant,
                            )
                    row = enqueue_work(
                        tenant_id=normalized_tenant,
                        task_name=candidate.task_name,
                        lane=lane_enum,
                        payload=candidate.payload,
                        subject=candidate.subject,
                        available_at=candidate.available_at,
                        request_hash=candidate.request_hash,
                        priority=candidate.priority,
                        idempotency_key=candidate.idempotency_key,
                        authority_ref=candidate.authority_ref,
                        using=using,
                    )
            except PendingCapacityExceeded:
                capacity_denied += 1
                continue

            if existed:
                duplicate += 1
            else:
                admitted += 1

            if row.available_at <= clock():
                due_now_lanes.add(lane_enum)
            else:
                current_earliest = delayed_lane_earliest.get(lane_enum)
                if current_earliest is None or row.available_at < current_earliest:
                    delayed_lane_earliest[lane_enum] = row.available_at

    immediate_published = 0
    if ready_publisher is not None:
        for lane in sorted(due_now_lanes, key=lambda item: item.value):
            ready_publisher(
                ReadyEnvelope(tenant_id=normalized_tenant, lane=lane),
                db_reference=db_reference,
            )
            immediate_published += 1

    hinted = 0
    if schedule_hinter is not None:
        for lane, available_at in sorted(
            delayed_lane_earliest.items(),
            key=lambda pair: pair[0].value,
        ):
            schedule_hinter(
                tenant_id=normalized_tenant,
                lane=lane,
                available_at=available_at,
            )
            hinted += 1

    return FanoutAdmissionResult(
        tenant_id=normalized_tenant,
        admitted=admitted,
        duplicate=duplicate,
        capacity_denied=capacity_denied,
        immediate_published=immediate_published,
        hinted=hinted,
    )
