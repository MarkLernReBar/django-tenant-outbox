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
    from django_tenant_outbox.models import (  # noqa: F401
        EffectReceipt,
        EffectReservation,
        ImmutableAdmissionError,
        OutboxEntry,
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
    "MAX_ATTEMPTS",
    "AuthorityDenied",
    "AuthorityEffectOutcome",
    "AuthorityError",
    "BoundEffectAuthority",
    "ClaimedWork",
    "DeadLetterReconcileReport",
    "DuplicateAuthorityFinalizer",
    "DuplicateAuthorityValidator",
    "EffectOnceError",
    "EffectReceipt",
    "EffectReservation",
    "EffectState",
    "EnqueueError",
    "EnqueueOutsideTransactionError",
    "ImmutableAdmissionError",
    "InvalidAuthorityBinding",
    "InvalidRequestHashError",
    "JsonValue",
    "LeaseRecoveryResult",
    "MissingAuthorityFinalizer",
    "MissingAuthorityValidator",
    "MissingProviderReceipt",
    "OutboxEntry",
    "PreEffectAuthorityContext",
    "ReceiptReconciliationConflict",
    "RequestHashCollisionError",
    "ReservationStateError",
    "TenantSweepReport",
    "WorkLane",
    "WorkStatus",
    "canonical_json",
    "canonical_request_hash",
    "claim_due_entries",
    "clear_authority_registry",
    "deliver_effect_once",
    "derive_idempotency_key",
    "enqueue_work",
    "finalize_post_effect_authority",
    "get_receipt",
    "has_post_effect_authority_finalizer",
    "has_pre_effect_authority_validator",
    "mark_attempt_failed",
    "mark_done",
    "reconcile_dead_letters",
    "record_receipt",
    "recover_expired_leases",
    "register_post_effect_authority_finalizer",
    "register_pre_effect_authority_validator",
    "require_post_effect_authority_finalizer",
    "reserve_effect",
    "sweep_tenants",
    "validate_authority_payload",
    "validate_pre_effect_authority",
    "validate_request_hash",
    "validate_task_name",
    "validate_tenant_id",
]
