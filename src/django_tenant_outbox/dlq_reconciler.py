"""Raw broker DLQ reconciler separating expired-lease recovery from live-lease rearm.

Dead-lettered broker messages carry original task metadata rather than a
reconciliation task name, so consuming a DLQ with a business worker would
re-execute side effects blindly. This module reads raw queue messages through a
small ``BrokerQueueClient`` protocol and reconciles each message against the
durable :class:`~django_tenant_outbox.models.OutboxEntry` row:

- Dead ready envelopes (messages with no ``outbox_ref``) are validated through
  :class:`ReadyEnvelope` and re-published. Envelopes targeting
  :attr:`WorkLane.INTERACTIVE` are rejected by design and logged at ``ERROR``
  so upstream publisher bugs remain loud while the poison message is deleted.
- Dead tickets (messages carrying ``outbox_ref``) reconcile against row state:
  - ``RELEASED`` rows with an expired lease reset to ``PENDING``.
  - ``RUNNING`` rows with an expired lease recover through
    :func:`recover_expired_running_row`, which increments ``attempt_count`` and
    transitions to ``RETRY_PENDING`` or ``POISONED`` without requiring a live
    lease.
  - ``RUNNING`` rows whose lease is still live are left untouched (``noop``) so
    the reconciler never steals in-flight work.
  - Live in-task retries must use :func:`fenced_live_lease_rearm`, which
    requires a currently valid lease and raises :class:`OutboxFenceLostError`
    when the lease has already lapsed.
- Unresolvable DLQs (missing queue or IAM ``AccessDenied``) are skipped cleanly
  with ``skipped=DLQ_NOT_PROVISIONED`` and deduplicated to one ``WARNING`` per
  physical queue name per process.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from dataclasses import asdict, dataclass
from datetime import datetime
from typing import Any, Protocol
from uuid import UUID

from django.db import connections, transaction
from django.utils import timezone

from django_tenant_outbox.contracts import (
    MAX_ATTEMPTS,
    WorkLane,
    WorkStatus,
    validate_safe_error_code,
    validate_tenant_id,
)
from django_tenant_outbox.models import OutboxEntry
from django_tenant_outbox.sweep import LEASE_EXPIRED

logger = logging.getLogger(__name__)

DATABASE_ALIAS = "default"

DLQ_NOT_PROVISIONED = "dlq_not_provisioned"

OUTBOX_REF_HEADER = "outbox_ref"
TENANT_ID_HEADER = "tenant_id"
TASK_NAME_HEADER = "task_name"
LANE_HEADER = "lane"

UNPROVISIONED_QUEUE_ERROR_CODES = frozenset(
    {
        "AWS.SimpleQueueService.NonExistentQueue",
        "QueueDoesNotExist",
        "NonExistentQueue",
        "AccessDenied",
        "AccessDeniedException",
    }
)

DEFAULT_MAX_MESSAGES_PER_CALL = 10
DEFAULT_MAX_BATCHES_PER_TICK = 100

TERMINAL_STATUSES = frozenset(
    {WorkStatus.DONE, WorkStatus.POISONED, WorkStatus.CANCELLED}
)

#: Resolved physical queue names already warned about in this process.
#: Keyed on the physical queue name rather than the logical ``dlq_key`` so a
#: prefix or target-name change warns fresh.
_UNPROVISIONED_WARNED: set[str] = set()


def clear_unprovisioned_warnings() -> None:
    """Reset the per-process unprovisioned-queue warning dedup set."""

    _UNPROVISIONED_WARNED.clear()


class QueueResolutionError(RuntimeError):
    """Raised by a queue client when a physical queue URL cannot be resolved."""

    def __init__(self, error_code: str, message: str = "") -> None:
        self.error_code = error_code
        super().__init__(message or error_code)


class OutboxFenceLostError(RuntimeError):
    """Raised when a live-lease rearm runs after the row's lease has expired."""


@dataclass(frozen=True, slots=True)
class ReadyEnvelope:
    """Wakeup envelope notifying a worker that a tenant lane has due work.

    ``WorkLane.INTERACTIVE`` is rejected by construction because interactive
    work publishes directly on commit instead of going through ready envelopes.
    """

    tenant_id: str
    lane: WorkLane

    def __post_init__(self) -> None:
        normalized_tenant = validate_tenant_id(self.tenant_id)
        try:
            normalized_lane = WorkLane(self.lane)
        except (TypeError, ValueError) as exc:
            raise ValueError(f"unsupported work lane: {self.lane!r}") from exc
        if normalized_lane == WorkLane.INTERACTIVE:
            raise ValueError("interactive work does not use ready envelopes")
        object.__setattr__(self, "tenant_id", normalized_tenant)
        object.__setattr__(self, "lane", normalized_lane)


@dataclass(frozen=True, slots=True)
class TenantDbBinding:
    """Resolved database alias and optional opaque routing reference for a tenant."""

    using: str
    db_reference: str | None = None


@dataclass(frozen=True, slots=True)
class DlqReconcileResult:
    """Structured outcome of one bounded DLQ reconciliation pass."""

    dlq_key: str
    scanned: int = 0
    requeued: int = 0
    reset_to_pending: int = 0
    rearmed: int = 0
    poisoned: int = 0
    noop: int = 0
    deferred: int = 0
    skipped: str | None = None
    skipped_error_code: str | None = None

    def to_dict(self) -> dict[str, object]:
        return asdict(self)


class BrokerQueueClient(Protocol):
    """Minimal raw queue client protocol matching boto3 SQS method shapes."""

    def get_queue_url(self, *, QueueName: str) -> Mapping[str, Any]: ...

    def receive_message(
        self,
        *,
        QueueUrl: str,
        MaxNumberOfMessages: int,
        MessageAttributeNames: list[str],
    ) -> Mapping[str, Any]: ...

    def delete_message(self, *, QueueUrl: str, ReceiptHandle: str) -> Any: ...

    def get_queue_attributes(
        self,
        *,
        QueueUrl: str,
        AttributeNames: list[str],
    ) -> Mapping[str, Any]: ...


class ReadyEnvelopePublisher(Protocol):
    """Port for re-publishing recovered ready envelopes onto the ready queue."""

    def __call__(
        self,
        envelope: ReadyEnvelope,
        *,
        db_reference: str | None = None,
    ) -> None: ...


class TenantDbResolver(Protocol):
    """Optional port resolving a tenant's owning database alias and reference."""

    def __call__(self, tenant_id: str) -> TenantDbBinding | None: ...


class ScopeBinder(Protocol):
    """Optional port establishing tenant scope and returning ``(bound_tenant, db_now)``."""

    def __call__(self, *, tenant_id: str, using: str) -> tuple[str, datetime] | None: ...


class DlqMetricSink(Protocol):
    """Optional best-effort observability sink for DLQ reconciliation outcomes."""

    def record_outcome(
        self,
        *,
        dlq_key: str,
        tenant_id: str,
        lane: str,
        outcome: str,
        observed_at: datetime,
    ) -> None: ...

    def record_skipped(
        self,
        *,
        dlq_key: str,
        queue_name: str,
        reason: str,
        observed_at: datetime,
    ) -> None: ...


def _extract_error_code(exc: Exception) -> str | None:
    if isinstance(exc, QueueResolutionError):
        return exc.error_code
    response = getattr(exc, "response", None)
    if isinstance(response, Mapping):
        error = response.get("Error")
        if isinstance(error, Mapping):
            code = error.get("Code")
            if isinstance(code, str) and code:
                return code
    return None


def _message_attribute_value(message: Mapping[str, Any], name: str) -> str | None:
    attributes = message.get("MessageAttributes")
    if not isinstance(attributes, Mapping):
        return None
    entry = attributes.get(name)
    if not isinstance(entry, Mapping):
        return None
    value = entry.get("StringValue")
    return str(value) if value is not None else None


def _lock_queryset(using: str) -> Any:
    queryset = OutboxEntry.objects.using(using)
    if connections[using].features.has_select_for_update:
        queryset = queryset.select_for_update(skip_locked=True)
    return queryset


def _log_unprovisioned_dlq(*, dlq_key: str, queue_name: str, code: str) -> None:
    message = (
        "dlq reconciler skipped %s: queue %r could not be resolved (%s); "
        "nothing was reconciled this tick."
    )
    if queue_name in _UNPROVISIONED_WARNED:
        logger.debug(message, dlq_key, queue_name, code)
        return
    _UNPROVISIONED_WARNED.add(queue_name)
    logger.warning(message, dlq_key, queue_name, code)


def _only_lane_policy_rejected(*, tenant_id: str, lane_text: str) -> bool:
    if lane_text != WorkLane.INTERACTIVE.value:
        return False
    try:
        ReadyEnvelope(tenant_id=tenant_id, lane=WorkLane.DEFAULT)
    except (TypeError, ValueError):
        return False
    return True


def _log_rejected_ready_envelope(*, tenant_id: str, lane_text: str) -> None:
    if _only_lane_policy_rejected(tenant_id=tenant_id, lane_text=lane_text):
        logger.error(
            "dlq reconciler deleted a well-formed dead ready envelope targeting "
            "the interactive lane; interactive work publishes directly on commit "
            "and must never emit ready envelopes."
        )
        return
    logger.warning(
        "dlq reconciler discarded a malformed dead ready envelope (lane=%r).",
        lane_text,
    )


def recover_released_row(row: OutboxEntry, *, using: str = DATABASE_ALIAS) -> OutboxEntry:
    """Reset a ``RELEASED`` row whose lease has expired back to ``PENDING``."""

    row.status = WorkStatus.PENDING
    row.released_at = None
    row.lease_expires_at = None
    row.save(
        using=using,
        update_fields=["status", "released_at", "lease_expires_at", "updated_at"],
    )
    return row


def recover_expired_running_row(
    row: OutboxEntry,
    *,
    using: str = DATABASE_ALIAS,
    database_now: datetime | None = None,
    safe_error_code: str = LEASE_EXPIRED,
) -> str:
    """Recover an expired ``RUNNING`` row without requiring a currently valid lease.

    Used by out-of-band recovery paths (the DLQ reconciler and lease sweeper)
    after confirming ``lease_expires_at <= database_now``. Increments
    ``attempt_count`` and transitions to ``RETRY_PENDING`` below
    :data:`MAX_ATTEMPTS`, or ``POISONED`` once the attempt ceiling is reached.
    Returns ``"rearmed"`` or ``"poisoned"``.
    """

    recovered_at = database_now or timezone.now()
    code = validate_safe_error_code(safe_error_code) or LEASE_EXPIRED
    next_attempt = min(row.attempt_count + 1, MAX_ATTEMPTS)
    row.attempt_count = next_attempt
    row.safe_error_code = code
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
        return "rearmed"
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
    return "poisoned"


def fenced_live_lease_rearm(
    *,
    outbox_ref: UUID | str,
    tenant_id: object,
    safe_error_code: str,
    retry_available_at: datetime | None = None,
    now: datetime | None = None,
    using: str = DATABASE_ALIAS,
) -> str:
    """Re-arm a ``RUNNING`` row from inside a live worker, fenced on an active lease.

    Unlike :func:`recover_expired_running_row`, this requires a currently valid
    lease (``lease_expires_at > now``). Calling it after lease expiry raises
    :class:`OutboxFenceLostError` so a stalled worker cannot overwrite a
    concurrent recovery or claim.
    """

    normalized_tenant = validate_tenant_id(tenant_id)
    code = validate_safe_error_code(safe_error_code)
    if not code:
        raise ValueError("safe_error_code must not be blank")
    retried_at = now or timezone.now()
    ref_uuid = UUID(str(outbox_ref))

    with transaction.atomic(using=using):
        row = (
            _lock_queryset(using)
            .filter(pk=ref_uuid, tenant_id=normalized_tenant)
            .first()
        )
        if row is None:
            raise OutboxFenceLostError(f"outbox entry {ref_uuid} not found for tenant")
        if row.status != WorkStatus.RUNNING:
            raise OutboxFenceLostError(
                f"outbox entry {ref_uuid} is in status {row.status!r}, not running"
            )
        if row.lease_expires_at is None or row.lease_expires_at <= retried_at:
            raise OutboxFenceLostError(
                f"outbox entry {ref_uuid} lease already expired at {row.lease_expires_at!r}"
            )

        next_attempt = min(row.attempt_count + 1, MAX_ATTEMPTS)
        row.attempt_count = next_attempt
        row.safe_error_code = code
        row.released_at = None
        row.started_at = None
        row.lease_expires_at = None
        if next_attempt < MAX_ATTEMPTS:
            row.status = WorkStatus.RETRY_PENDING
            row.available_at = retry_available_at or retried_at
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
            return WorkStatus.RETRY_PENDING.value
        row.status = WorkStatus.POISONED
        row.completed_at = retried_at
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
        return WorkStatus.POISONED.value


def _emit_outcome_best_effort(
    *,
    sink: DlqMetricSink | None,
    dlq_key: str,
    tenant_id: str,
    lane: str,
    outcome: str,
    observed_at: datetime,
) -> None:
    if sink is None:
        return
    try:
        sink.record_outcome(
            dlq_key=dlq_key,
            tenant_id=tenant_id,
            lane=lane,
            outcome=outcome,
            observed_at=observed_at,
        )
    except Exception:
        logger.warning("dlq reconciler metric emission failed", exc_info=True)


def _emit_skipped_best_effort(
    *,
    sink: DlqMetricSink | None,
    dlq_key: str,
    queue_name: str,
    reason: str,
    observed_at: datetime,
) -> None:
    if sink is None:
        return
    try:
        sink.record_skipped(
            dlq_key=dlq_key,
            queue_name=queue_name,
            reason=reason,
            observed_at=observed_at,
        )
    except Exception:
        logger.warning("dlq reconciler skip metric emission failed", exc_info=True)


def _reconcile_dead_ticket(
    *,
    tenant_id: str,
    task_name: str,
    outbox_ref: str,
    using: str,
    tenant_resolver: TenantDbResolver | None,
    scope_binder: ScopeBinder | None,
    now: datetime | None,
) -> tuple[str, str | None]:
    try:
        normalized_tenant = validate_tenant_id(tenant_id)
        ref_uuid = UUID(outbox_ref)
    except (TypeError, ValueError):
        logger.warning("dlq reconciler discarded a dead ticket with an unparseable identifier")
        return "noop", None

    target_using = using
    if tenant_resolver is not None:
        binding = tenant_resolver(normalized_tenant)
        if binding is None:
            logger.warning(
                "dlq reconciler could not bind database for tenant %s; deferring ticket %s",
                normalized_tenant,
                outbox_ref,
            )
            return "deferred", None
        target_using = binding.using

    with transaction.atomic(using=target_using):
        if scope_binder is not None:
            scope = scope_binder(tenant_id=normalized_tenant, using=target_using)
            if scope is None:
                return "noop", None
            bound_tenant, database_now = scope
            if bound_tenant != normalized_tenant:
                return "noop", None
        else:
            database_now = now or timezone.now()

        row = (
            _lock_queryset(target_using)
            .filter(pk=ref_uuid, tenant_id=normalized_tenant, task_name=task_name)
            .first()
        )
        if row is None:
            logger.warning(
                "dlq reconciler found no outbox row for dead ticket outbox_ref=%s",
                outbox_ref,
            )
            return "noop", None

        lane = str(row.lane)
        if row.status in TERMINAL_STATUSES:
            return "noop", lane
        if row.status in (WorkStatus.PENDING, WorkStatus.RETRY_PENDING):
            return "noop", lane
        if row.status == WorkStatus.RELEASED:
            if row.lease_expires_at is None or row.lease_expires_at > database_now:
                return "noop", lane
            recover_released_row(row, using=target_using)
            return "reset_to_pending", lane
        if row.status == WorkStatus.RUNNING:
            if row.lease_expires_at is None or row.lease_expires_at > database_now:
                return "noop", lane
            outcome = recover_expired_running_row(
                row,
                using=target_using,
                database_now=database_now,
            )
            return outcome, lane
        return "noop", lane


def _reconcile_one_message(
    *,
    dlq_key: str,
    message: Mapping[str, Any],
    ready_publisher: ReadyEnvelopePublisher | None,
    using: str,
    tenant_resolver: TenantDbResolver | None,
    scope_binder: ScopeBinder | None,
    metric_sink: DlqMetricSink | None,
    now: datetime | None,
) -> str:
    observed_at = now or timezone.now()
    outbox_ref = _message_attribute_value(message, OUTBOX_REF_HEADER)
    tenant_id = _message_attribute_value(message, TENANT_ID_HEADER)

    if outbox_ref is None:
        lane_text = _message_attribute_value(message, LANE_HEADER)
        if tenant_id is None or lane_text is None:
            logger.warning("dlq reconciler discarded an unparseable dead ready envelope")
            return "noop"
        try:
            envelope = ReadyEnvelope(tenant_id=tenant_id, lane=WorkLane(lane_text))
        except ValueError:
            _log_rejected_ready_envelope(tenant_id=tenant_id, lane_text=lane_text)
            return "noop"
        if ready_publisher is None:
            raise ValueError(
                "ready_publisher is required to reconcile dead ready envelopes"
            )
        db_reference: str | None = None
        if tenant_resolver is not None:
            binding = tenant_resolver(envelope.tenant_id)
            if binding is not None:
                db_reference = binding.db_reference
        ready_publisher(envelope, db_reference=db_reference)
        _emit_outcome_best_effort(
            sink=metric_sink,
            dlq_key=dlq_key,
            tenant_id=envelope.tenant_id,
            lane=envelope.lane.value,
            outcome="requeued",
            observed_at=observed_at,
        )
        return "requeued"

    task_name = _message_attribute_value(message, TASK_NAME_HEADER)
    if tenant_id is None or task_name is None:
        logger.warning("dlq reconciler discarded a dead ticket missing tenant or task headers")
        return "noop"

    outcome, lane = _reconcile_dead_ticket(
        tenant_id=tenant_id,
        task_name=task_name,
        outbox_ref=outbox_ref,
        using=using,
        tenant_resolver=tenant_resolver,
        scope_binder=scope_binder,
        now=now,
    )
    if lane is not None:
        _emit_outcome_best_effort(
            sink=metric_sink,
            dlq_key=dlq_key,
            tenant_id=tenant_id,
            lane=lane,
            outcome=outcome,
            observed_at=observed_at,
        )
    return outcome


def reconcile_dlq(
    *,
    dlq_key: str,
    queue_name: str,
    queue_client: BrokerQueueClient,
    ready_publisher: ReadyEnvelopePublisher | None = None,
    using: str = DATABASE_ALIAS,
    queue_name_prefix: str = "",
    max_messages: int = DEFAULT_MAX_MESSAGES_PER_CALL,
    max_batches: int = DEFAULT_MAX_BATCHES_PER_TICK,
    tenant_resolver: TenantDbResolver | None = None,
    scope_binder: ScopeBinder | None = None,
    metric_sink: DlqMetricSink | None = None,
    now: datetime | None = None,
) -> DlqReconcileResult:
    """Reconcile one broker DLQ in bounded batches.

    Queue URL resolution failures matching :data:`UNPROVISIONED_QUEUE_ERROR_CODES`
    return a skipped result with ``skipped=DLQ_NOT_PROVISIONED`` and deduplicated
    per-queue warning logs. Once the queue URL resolves, all transport errors
    propagate.
    """

    if not dlq_key or not dlq_key.strip():
        raise ValueError("dlq_key must not be blank")
    if not queue_name or not queue_name.strip():
        raise ValueError("queue_name must not be blank")
    if isinstance(max_messages, bool) or not isinstance(max_messages, int) or max_messages <= 0:
        raise ValueError("max_messages must be a positive integer")
    if isinstance(max_batches, bool) or not isinstance(max_batches, int) or max_batches <= 0:
        raise ValueError("max_batches must be a positive integer")

    physical_queue_name = f"{queue_name_prefix}{queue_name}"
    observed_at = now or timezone.now()
    try:
        queue_url = str(queue_client.get_queue_url(QueueName=physical_queue_name)["QueueUrl"])
    except Exception as error:
        code = _extract_error_code(error)
        if code is None or code not in UNPROVISIONED_QUEUE_ERROR_CODES:
            raise
        _log_unprovisioned_dlq(
            dlq_key=dlq_key,
            queue_name=physical_queue_name,
            code=code,
        )
        _emit_skipped_best_effort(
            sink=metric_sink,
            dlq_key=dlq_key,
            queue_name=physical_queue_name,
            reason=code,
            observed_at=observed_at,
        )
        return DlqReconcileResult(
            dlq_key=dlq_key,
            skipped=DLQ_NOT_PROVISIONED,
            skipped_error_code=code,
        )

    scanned = 0
    counters = {
        "requeued": 0,
        "reset_to_pending": 0,
        "rearmed": 0,
        "poisoned": 0,
        "noop": 0,
        "deferred": 0,
    }
    hit_batch_bound = True
    for _ in range(max_batches):
        response = queue_client.receive_message(
            QueueUrl=queue_url,
            MaxNumberOfMessages=max_messages,
            MessageAttributeNames=["All"],
        )
        messages = response.get("Messages") or []
        if not messages:
            hit_batch_bound = False
            break
        for message in messages:
            scanned += 1
            outcome = _reconcile_one_message(
                dlq_key=dlq_key,
                message=message,
                ready_publisher=ready_publisher,
                using=using,
                tenant_resolver=tenant_resolver,
                scope_binder=scope_binder,
                metric_sink=metric_sink,
                now=now,
            )
            counters[outcome] = counters.get(outcome, 0) + 1
            # Transient tenant-bind failures leave the message on the DLQ so
            # the broker redelivers it after the visibility timeout lapses.
            if outcome != "deferred":
                queue_client.delete_message(
                    QueueUrl=queue_url,
                    ReceiptHandle=str(message["ReceiptHandle"]),
                )

    if hit_batch_bound:
        try:
            attributes = queue_client.get_queue_attributes(
                QueueUrl=queue_url,
                AttributeNames=["ApproximateNumberOfMessages"],
            )
            remaining = attributes.get("Attributes", {}).get(
                "ApproximateNumberOfMessages",
                "unknown",
            )
        except Exception:
            remaining = "unknown"
        logger.warning(
            "dlq reconciler hit its bounded %s batches for %s with ~%s messages remaining",
            max_batches,
            dlq_key,
            remaining,
        )

    return DlqReconcileResult(
        dlq_key=dlq_key,
        scanned=scanned,
        requeued=counters["requeued"],
        reset_to_pending=counters["reset_to_pending"],
        rearmed=counters["rearmed"],
        poisoned=counters["poisoned"],
        noop=counters["noop"],
        deferred=counters["deferred"],
    )


def reconcile_all_dlqs(
    *,
    dlq_profiles: Mapping[str, str],
    queue_client: BrokerQueueClient,
    ready_publisher: ReadyEnvelopePublisher | None = None,
    using: str = DATABASE_ALIAS,
    queue_name_prefix: str = "",
    max_messages: int = DEFAULT_MAX_MESSAGES_PER_CALL,
    max_batches: int = DEFAULT_MAX_BATCHES_PER_TICK,
    tenant_resolver: TenantDbResolver | None = None,
    scope_binder: ScopeBinder | None = None,
    metric_sink: DlqMetricSink | None = None,
    now: datetime | None = None,
) -> dict[str, DlqReconcileResult]:
    """Reconcile every configured DLQ profile in order."""

    return {
        dlq_key: reconcile_dlq(
            dlq_key=dlq_key,
            queue_name=queue_name,
            queue_client=queue_client,
            ready_publisher=ready_publisher,
            using=using,
            queue_name_prefix=queue_name_prefix,
            max_messages=max_messages,
            max_batches=max_batches,
            tenant_resolver=tenant_resolver,
            scope_binder=scope_binder,
            metric_sink=metric_sink,
            now=now,
        )
        for dlq_key, queue_name in dlq_profiles.items()
    }
