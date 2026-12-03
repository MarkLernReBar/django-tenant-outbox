"""Two-phase effect-once delivery.

An external provider that honors an idempotency key can collapse duplicate
attempts into one effect. The database does not need to be locked across the
provider call, and it must not be: holding a transaction open while a third
party is called is how outboxes stall. Instead this module makes the *retry*
safe.

Phase one -- :func:`reserve_effect`
    Reserve ``(tenant_id, effect_kind, idempotency_key)`` before calling the
    provider. Concurrent workers reserve the same key and both call the provider
    with the *same* idempotency key; the provider collapses them.

Phase two -- :func:`record_receipt`
    Commit the provider's receipt durably. If the receipt is already recorded
    and differs, raise :class:`ReceiptReconciliationConflict`; never overwrite
    evidence.

A reservation with no receipt is **not** success. It means a worker crashed
between the provider call and the local commit. :func:`deliver_effect_once`
detects that state and calls the provider again with the identical key so the
provider can replay its own prior success. The key is derived solely from the
outbox reference, so every retry of the same intent carries the same key.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any
from uuid import UUID

from django.db import IntegrityError, transaction
from django.utils import timezone

from django_tenant_outbox.authority import (
    AuthorityDenied,
    AuthorityEffectOutcome,
    finalize_post_effect_authority,
    has_post_effect_authority_finalizer,
    require_post_effect_authority_finalizer,
    validate_pre_effect_authority,
)
from django_tenant_outbox.contracts import (
    EffectState,
    JsonValue,
    canonical_json,
    canonical_request_hash,
    validate_tenant_id,
)
from django_tenant_outbox.models import EffectReceipt, EffectReservation

#: Callable the outbox invokes to perform the external effect. It receives the
#: deterministic ``idempotency_key`` as its only argument and must return a
#: JSON-serializable receipt. It must never return ``None``.
ProviderCallback = Callable[..., JsonValue]


class EffectOnceError(RuntimeError):
    """Base error for an invalid or irreconcilable effect-once result."""


class MissingProviderReceipt(EffectOnceError):
    """The provider returned no receipt, so the effect cannot be closed."""


class ReceiptReconciliationConflict(EffectOnceError):
    """The provider returned a receipt that conflicts with the durable receipt."""


class ReservationStateError(EffectOnceError):
    """The reservation is in a state that cannot be advanced."""


def derive_idempotency_key(outbox_ref: UUID | str) -> str:
    """Derive the provider-safe idempotency key from an outbox reference.

    The key is a canonical-JSON SHA-256 of ``{"outbox_ref": <uuid>}``. Deriving
    it from the reference -- not from a payload, timestamp, or random value --
    is what makes a retry carry the same key as the attempt it is reconciling.
    """

    try:
        normalized_ref = UUID(str(outbox_ref))
    except (AttributeError, TypeError, ValueError) as exc:
        raise ValueError("outbox_ref must be a UUID or UUID string") from exc
    return canonical_request_hash({"outbox_ref": str(normalized_ref)})


def reserve_effect(
    *,
    tenant_id: object,
    effect_kind: str,
    outbox_ref: UUID | str,
    using: str = "default",
) -> tuple[bool, EffectReservation]:
    """Race-safely reserve or fetch one tenant-scoped reservation row.

    Returns ``(created, reservation)``. ``created`` is ``False`` when the row
    already existed, which is the normal path on redelivery.
    """

    normalized_tenant_id = validate_tenant_id(tenant_id)
    if not isinstance(effect_kind, str) or not effect_kind.strip():
        raise ValueError("effect_kind must be a non-empty string")
    key = derive_idempotency_key(outbox_ref)
    try:
        reservation, created = EffectReservation.objects.using(using).get_or_create(
            tenant_id=normalized_tenant_id,
            effect_kind=effect_kind.strip(),
            idempotency_key=key,
            defaults={"outbox_ref": UUID(str(outbox_ref))},
        )
    except IntegrityError:
        reservation = EffectReservation.objects.using(using).get(
            tenant_id=normalized_tenant_id,
            effect_kind=effect_kind.strip(),
            idempotency_key=key,
        )
        created = False
    return created, reservation


def _receipt_value(reservation: EffectReservation, *, using: str) -> JsonValue | None:
    receipt = (
        EffectReceipt.objects.using(using)
        .filter(reservation_id=reservation.pk)
        .values_list("receipt", flat=True)
        .first()
    )
    return receipt


def record_receipt(
    *,
    reservation: EffectReservation,
    receipt: JsonValue,
    using: str = "default",
) -> JsonValue:
    """Commit the one authoritative receipt for a reservation.

    Uses a conditional insert plus a re-read rather than a lock held across the
    provider call. A concurrent writer that recorded the *same* receipt is
    treated as the winner; a writer that recorded a *different* receipt is a
    conflict.
    """

    if receipt is None:
        raise MissingProviderReceipt("provider must return a non-null receipt")
    normalized = canonical_json(receipt)
    confirmed_at = timezone.now()
    with transaction.atomic(using=using):
        try:
            obj, created = EffectReceipt.objects.using(using).get_or_create(
                reservation_id=reservation.pk,
                defaults={
                    "tenant_id": reservation.tenant_id,
                    "receipt": receipt,
                    "confirmed_at": confirmed_at,
                },
            )
        except IntegrityError:
            obj = EffectReceipt.objects.using(using).get(reservation_id=reservation.pk)
            created = False
        recorded = obj.receipt
        if not created and canonical_json(recorded) != normalized:
            raise ReceiptReconciliationConflict(
                "provider receipt conflicts with the receipt already recorded for this effect"
            )
        EffectReservation.objects.using(using).filter(
            pk=reservation.pk, state=EffectState.RESERVED
        ).update(
            state=EffectState.CONFIRMED,
            confirmed_at=confirmed_at,
            updated_at=confirmed_at,
        )
    return recorded


def get_receipt(
    *,
    tenant_id: object,
    effect_kind: str,
    idempotency_key: str,
    using: str = "default",
) -> JsonValue | None:
    """Return the confirmed receipt for a key, or ``None`` if there is none."""

    normalized_tenant_id = validate_tenant_id(tenant_id)
    return (
        EffectReceipt.objects.using(using)
        .filter(
            tenant_id=normalized_tenant_id,
            reservation__effect_kind=effect_kind,
            reservation__idempotency_key=idempotency_key,
        )
        .values_list("receipt", flat=True)
        .first()
    )


def deliver_effect_once(
    *,
    tenant_id: object,
    effect_kind: str,
    outbox_ref: UUID | str,
    provider: ProviderCallback,
    using: str = "default",
    subject: str = "",
    authority_ref: Any | None = None,
) -> JsonValue:
    """Deliver or replay one effect under the two-phase contract.

    When ``authority_ref`` is supplied, the policy-owned pre-effect validator
    runs *before* the provider is called. A denial raises
    :class:`~django_tenant_outbox.authority.AuthorityDenied` and the provider is
    never invoked; the policy finalizer receives ``DENIED``. On success the
    finalizer receives ``SUCCEEDED`` after the receipt is durable.
    """

    if not callable(provider):
        raise TypeError("provider must be callable")
    normalized_tenant_id = validate_tenant_id(tenant_id)
    key = derive_idempotency_key(outbox_ref)

    context = None
    if authority_ref is not None:
        try:
            context = validate_pre_effect_authority(
                tenant_id=normalized_tenant_id,
                subject=subject,
                authority_ref=authority_ref,
            )
            require_post_effect_authority_finalizer(context)
        except AuthorityDenied as exc:
            denied_context = exc.context
            if denied_context is not None and has_post_effect_authority_finalizer(
                denied_context.authority_kind
            ):
                finalize_post_effect_authority(
                    denied_context, outcome=AuthorityEffectOutcome.DENIED
                )
            raise

    _, reservation = reserve_effect(
        tenant_id=normalized_tenant_id,
        effect_kind=effect_kind,
        outbox_ref=outbox_ref,
        using=using,
    )

    existing = _receipt_value(reservation, using=using)
    if existing is not None:
        # Replay: the effect is already durable. Never call the provider again.
        return existing

    receipt = provider(idempotency_key=key)
    if receipt is None:
        raise MissingProviderReceipt("provider must return a non-null receipt")
    canonical_json(receipt)
    recorded = record_receipt(reservation=reservation, receipt=receipt, using=using)

    if context is not None:
        finalize_post_effect_authority(context, outcome=AuthorityEffectOutcome.SUCCEEDED)
    return recorded
