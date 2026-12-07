"""django-tenant-outbox: a multi-tenant transactional outbox for Django.

The package is three capabilities that are usually conflated:

1. **Atomic admission** -- :func:`~django_tenant_outbox.enqueue.enqueue_work`
   writes the outbox row inside the caller's transaction.
2. **Policy-decoupled pre-effect authority** -- policy owners register validators
   and finalizers against an opaque authority kind;
   :func:`~django_tenant_outbox.authority.validate_pre_effect_authority` runs the
   right one at delivery time without the infrastructure importing domain models.
3. **Two-phase effect-once** -- :func:`~django_tenant_outbox.effect_once.reserve_effect`
   and :func:`~django_tenant_outbox.effect_once.record_receipt` separate the
   reservation from the confirmed provider receipt, so a reservation without a
   receipt is reconciled rather than treated as success.

See ``docs/architecture.md`` for the lifecycle and state transitions.

Import shape
------------
Contracts and the authority registry are imported eagerly because they do not
define models and are safe to import before Django's app registry is ready.
Everything that touches the database (models, enqueue, effect-once, sweep) is
resolved lazily on first attribute access, so ``import django_tenant_outbox``
never trips ``AppRegistryNotReady`` during app loading::

    from django_tenant_outbox import enqueue_work, deliver_effect_once

Both forms work equally well::

    from django_tenant_outbox.enqueue import enqueue_work
"""

from __future__ import annotations

import importlib
from typing import TYPE_CHECKING, Any

from django_tenant_outbox.authority import (
    AuthorityDenied,
    AuthorityEffectOutcome,
    AuthorityError,
    DuplicateAuthorityFinalizer,
    DuplicateAuthorityValidator,
    InvalidAuthorityBinding,
    MissingAuthorityFinalizer,
    MissingAuthorityValidator,
    clear_authority_registry,
    finalize_post_effect_authority,
    has_post_effect_authority_finalizer,
    has_pre_effect_authority_validator,
    register_post_effect_authority_finalizer,
    register_pre_effect_authority_validator,
    require_post_effect_authority_finalizer,
    validate_pre_effect_authority,
)
from django_tenant_outbox.contracts import (
    CLAIMABLE_STATUSES,
    DEFAULT_LEASE_SECONDS,
    MAX_ATTEMPTS,
    BoundEffectAuthority,
    ClaimedWork,
    EffectState,
    JsonValue,
    PreEffectAuthorityContext,
    WorkLane,
    WorkStatus,
    canonical_json,
    canonical_request_hash,
    validate_authority_payload,
    validate_request_hash,
    validate_task_name,
    validate_tenant_id,
)
from django_tenant_outbox.periodic_cadence import (
    SECONDS_PER_DAY,
    SECONDS_PER_HOUR,
    SECONDS_PER_WEEK,
    DueWindow,
    HashPeriod,
    PeriodicCadence,
    assert_payload_invariant,
)

__version__ = "0.1.0"

#: Lazily-resolved public names mapped to the module that defines them. Kept out
#: of the eager import block so app loading never imports a Django model.
_LAZY_EXPORTS: dict[str, str] = {
    "EffectReceipt": "django_tenant_outbox.models",
    "EffectReservation": "django_tenant_outbox.models",
    "ImmutableAdmissionError": "django_tenant_outbox.models",
    "OutboxEntry": "django_tenant_outbox.models",
    "EffectOnceError": "django_tenant_outbox.effect_once",
    "MissingProviderReceipt": "django_tenant_outbox.effect_once",
    "ReceiptReconciliationConflict": "django_tenant_outbox.effect_once",
    "ReservationStateError": "django_tenant_outbox.effect_once",
    "deliver_effect_once": "django_tenant_outbox.effect_once",
    "derive_idempotency_key": "django_tenant_outbox.effect_once",
    "get_receipt": "django_tenant_outbox.effect_once",
    "record_receipt": "django_tenant_outbox.effect_once",
    "reserve_effect": "django_tenant_outbox.effect_once",
    "EnqueueError": "django_tenant_outbox.enqueue",
    "EnqueueOutsideTransactionError": "django_tenant_outbox.enqueue",
    "InvalidRequestHashError": "django_tenant_outbox.enqueue",
    "RequestHashCollisionError": "django_tenant_outbox.enqueue",
    "enqueue_work": "django_tenant_outbox.enqueue",
    "LeaseRecoveryResult": "django_tenant_outbox.sweep",
    "TenantSweepReport": "django_tenant_outbox.sweep",
    "DeadLetterReconcileReport": "django_tenant_outbox.sweep",
    "claim_due_entries": "django_tenant_outbox.sweep",
    "mark_attempt_failed": "django_tenant_outbox.sweep",
    "mark_done": "django_tenant_outbox.sweep",
    "reconcile_dead_letters": "django_tenant_outbox.sweep",
    "recover_expired_leases": "django_tenant_outbox.sweep",
    "sweep_tenants": "django_tenant_outbox.sweep",
    "DLQ_NOT_PROVISIONED": "django_tenant_outbox.dlq_reconciler",
    "DlqReconcileResult": "django_tenant_outbox.dlq_reconciler",
    "OutboxFenceLostError": "django_tenant_outbox.dlq_reconciler",
    "QueueResolutionError": "django_tenant_outbox.dlq_reconciler",
    "ReadyEnvelope": "django_tenant_outbox.dlq_reconciler",
    "TenantDbBinding": "django_tenant_outbox.dlq_reconciler",
    "clear_unprovisioned_warnings": "django_tenant_outbox.dlq_reconciler",
    "fenced_live_lease_rearm": "django_tenant_outbox.dlq_reconciler",
    "reconcile_all_dlqs": "django_tenant_outbox.dlq_reconciler",
    "reconcile_dlq": "django_tenant_outbox.dlq_reconciler",
    "recover_expired_running_row": "django_tenant_outbox.dlq_reconciler",
    "recover_released_row": "django_tenant_outbox.dlq_reconciler",
    "DueRowAdmission": "django_tenant_outbox.fanout",
    "FanoutAdmissionResult": "django_tenant_outbox.fanout",
    "PendingCapacityExceeded": "django_tenant_outbox.fanout",
    "TenantScopeConflict": "django_tenant_outbox.fanout",
    "acquire_fanout_advisory_lock": "django_tenant_outbox.fanout",
    "admit_due_rows_for_tenant": "django_tenant_outbox.fanout",
    "bind_tenant_scope_or_conflict": "django_tenant_outbox.fanout",
    "derive_advisory_lock_key": "django_tenant_outbox.fanout",
    "partition_tenants_by_shard": "django_tenant_outbox.fanout",
    "select_tenants_for_shard": "django_tenant_outbox.fanout",
    "tenant_shard_index": "django_tenant_outbox.fanout",
    "DualHorizonPolicy": "django_tenant_outbox.run_reaper",
    "FenceProbeResult": "django_tenant_outbox.run_reaper",
    "ReapReport": "django_tenant_outbox.run_reaper",
    "RunRecord": "django_tenant_outbox.run_reaper",
    "TenantScopeRefusedError": "django_tenant_outbox.run_reaper",
    "reap_stale_runs": "django_tenant_outbox.run_reaper",
    "reap_stale_runs_for_tenant": "django_tenant_outbox.run_reaper",
    "verify_rls_fence": "django_tenant_outbox.run_reaper",
}


def __getattr__(name: str) -> Any:
    module_name = _LAZY_EXPORTS.get(name)
    if module_name is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    value = getattr(importlib.import_module(module_name), name)
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    return sorted(set(globals()) | set(_LAZY_EXPORTS))


if TYPE_CHECKING:  # pragma: no cover - type-checker only
    from django_tenant_outbox.dlq_reconciler import (  # noqa: F401
        DLQ_NOT_PROVISIONED,
        DlqReconcileResult,
        OutboxFenceLostError,
        QueueResolutionError,
        ReadyEnvelope,
        TenantDbBinding,
        clear_unprovisioned_warnings,
        fenced_live_lease_rearm,
        reconcile_all_dlqs,
        reconcile_dlq,
        recover_expired_running_row,
        recover_released_row,
    )
    from django_tenant_outbox.effect_once import (  # noqa: F401
        EffectOnceError,
        MissingProviderReceipt,
        ReceiptReconciliationConflict,
        ReservationStateError,
        deliver_effect_once,
        derive_idempotency_key,
        get_receipt,
        record_receipt,
        reserve_effect,
    )
    from django_tenant_outbox.enqueue import (  # noqa: F401
        EnqueueError,
        EnqueueOutsideTransactionError,
        InvalidRequestHashError,
        RequestHashCollisionError,
        enqueue_work,
    )
    from django_tenant_outbox.fanout import (  # noqa: F401
        DueRowAdmission,
        FanoutAdmissionResult,
        PendingCapacityExceeded,
        TenantScopeConflict,
        acquire_fanout_advisory_lock,
        admit_due_rows_for_tenant,
        bind_tenant_scope_or_conflict,
        derive_advisory_lock_key,
        partition_tenants_by_shard,
        select_tenants_for_shard,
        tenant_shard_index,
    )
    from django_tenant_outbox.models import (  # noqa: F401
        EffectReceipt,
        EffectReservation,
        ImmutableAdmissionError,
        OutboxEntry,
    )
    from django_tenant_outbox.run_reaper import (  # noqa: F401
        DualHorizonPolicy,
        FenceProbeResult,
        ReapReport,
        RunRecord,
        TenantScopeRefusedError,
        reap_stale_runs,
        reap_stale_runs_for_tenant,
        verify_rls_fence,
    )
    from django_tenant_outbox.sweep import (  # noqa: F401
        DeadLetterReconcileReport,
        LeaseRecoveryResult,
        TenantSweepReport,
        claim_due_entries,
        mark_attempt_failed,
        mark_done,
        reconcile_dead_letters,
        recover_expired_leases,
        sweep_tenants,
    )

__all__ = [
    "CLAIMABLE_STATUSES",
    "DEFAULT_LEASE_SECONDS",
    "DLQ_NOT_PROVISIONED",
    "MAX_ATTEMPTS",
    "SECONDS_PER_DAY",
    "SECONDS_PER_HOUR",
    "SECONDS_PER_WEEK",
    "AuthorityDenied",
    "AuthorityEffectOutcome",
    "AuthorityError",
    "BoundEffectAuthority",
    "ClaimedWork",
    "DeadLetterReconcileReport",
    "DlqReconcileResult",
    "DualHorizonPolicy",
    "DueRowAdmission",
    "DueWindow",
    "DuplicateAuthorityFinalizer",
    "DuplicateAuthorityValidator",
    "EffectOnceError",
    "EffectReceipt",
    "EffectReservation",
    "EffectState",
    "EnqueueError",
    "EnqueueOutsideTransactionError",
    "FanoutAdmissionResult",
    "FenceProbeResult",
    "HashPeriod",
    "ImmutableAdmissionError",
    "InvalidAuthorityBinding",
    "InvalidRequestHashError",
    "JsonValue",
    "LeaseRecoveryResult",
    "MissingAuthorityFinalizer",
    "MissingAuthorityValidator",
    "MissingProviderReceipt",
    "OutboxEntry",
    "OutboxFenceLostError",
    "PendingCapacityExceeded",
    "PeriodicCadence",
    "PreEffectAuthorityContext",
    "QueueResolutionError",
    "ReadyEnvelope",
    "ReapReport",
    "ReceiptReconciliationConflict",
    "RequestHashCollisionError",
    "ReservationStateError",
    "RunRecord",
    "TenantDbBinding",
    "TenantScopeConflict",
    "TenantScopeRefusedError",
    "TenantSweepReport",
    "WorkLane",
    "WorkStatus",
    "acquire_fanout_advisory_lock",
    "admit_due_rows_for_tenant",
    "assert_payload_invariant",
    "bind_tenant_scope_or_conflict",
    "canonical_json",
    "canonical_request_hash",
    "claim_due_entries",
    "clear_authority_registry",
    "clear_unprovisioned_warnings",
    "deliver_effect_once",
    "derive_advisory_lock_key",
    "derive_idempotency_key",
    "enqueue_work",
    "fenced_live_lease_rearm",
    "finalize_post_effect_authority",
    "get_receipt",
    "has_post_effect_authority_finalizer",
    "has_pre_effect_authority_validator",
    "mark_attempt_failed",
    "mark_done",
    "partition_tenants_by_shard",
    "reap_stale_runs",
    "reap_stale_runs_for_tenant",
    "reconcile_all_dlqs",
    "reconcile_dead_letters",
    "reconcile_dlq",
    "record_receipt",
    "recover_expired_leases",
    "recover_expired_running_row",
    "recover_released_row",
    "register_post_effect_authority_finalizer",
    "register_pre_effect_authority_validator",
    "require_post_effect_authority_finalizer",
    "reserve_effect",
    "select_tenants_for_shard",
    "sweep_tenants",
    "tenant_shard_index",
    "validate_authority_payload",
    "validate_pre_effect_authority",
    "validate_request_hash",
    "validate_task_name",
    "validate_tenant_id",
    "verify_rls_fence",
]
