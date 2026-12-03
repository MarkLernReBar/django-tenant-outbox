from __future__ import annotations

import uuid

import pytest

from django_tenant_outbox.authority import (
    AuthorityDenied,
    AuthorityEffectOutcome,
    register_post_effect_authority_finalizer,
    register_pre_effect_authority_validator,
)
from django_tenant_outbox.contracts import (
    BoundEffectAuthority,
    EffectState,
    canonical_request_hash,
)
from django_tenant_outbox.effect_once import (
    MissingProviderReceipt,
    ReceiptReconciliationConflict,
    deliver_effect_once,
    derive_idempotency_key,
    get_receipt,
    record_receipt,
    reserve_effect,
)
from django_tenant_outbox.models import EffectReceipt, EffectReservation

pytestmark = pytest.mark.django_db

EFFECT_KIND = "email.send"


class RecordingProvider:
    """An idempotent provider: the external side effect happens once per key."""

    def __init__(self, receipt: dict | None = None) -> None:
        self.calls: list[str] = []
        self.executions = 0
        self._by_key: dict[str, dict] = {}
        self._receipt = receipt or {"provider_id": "p-1", "status": "accepted"}

    def __call__(self, *, idempotency_key: str) -> dict:
        self.calls.append(idempotency_key)
        if idempotency_key not in self._by_key:
            self.executions += 1
            self._by_key[idempotency_key] = dict(self._receipt)
        return self._by_key[idempotency_key]


def test_idempotency_key_is_derived_only_from_the_outbox_ref() -> None:
    ref = uuid.uuid4()
    key = derive_idempotency_key(ref)
    assert key == derive_idempotency_key(str(ref))
    assert key != derive_idempotency_key(uuid.uuid4())
    assert len(key) == 64


def test_reserve_is_idempotent_and_tenant_scoped(tenant_id: str, other_tenant_id: str) -> None:
    ref = uuid.uuid4()
    created, reservation = reserve_effect(
        tenant_id=tenant_id, effect_kind=EFFECT_KIND, outbox_ref=ref
    )
    assert created is True
    created_again, same = reserve_effect(
        tenant_id=tenant_id, effect_kind=EFFECT_KIND, outbox_ref=ref
    )
    assert created_again is False
    assert same.pk == reservation.pk

    created_other, other = reserve_effect(
        tenant_id=other_tenant_id, effect_kind=EFFECT_KIND, outbox_ref=ref
    )
    assert created_other is True
    assert other.pk != reservation.pk


def test_deliver_runs_the_provider_once_and_replays_afterwards(tenant_id: str) -> None:
    ref = uuid.uuid4()
    provider = RecordingProvider()

    first = deliver_effect_once(
        tenant_id=tenant_id,
        effect_kind=EFFECT_KIND,
        outbox_ref=ref,
        provider=provider,
    )
    second = deliver_effect_once(
        tenant_id=tenant_id,
        effect_kind=EFFECT_KIND,
        outbox_ref=ref,
        provider=provider,
    )

    assert first == second
    assert provider.calls == [derive_idempotency_key(ref)]
    assert provider.executions == 1
    reservation = EffectReservation.objects.get(
        tenant_id=tenant_id, idempotency_key=derive_idempotency_key(ref)
    )
    assert reservation.state == EffectState.CONFIRMED
    assert EffectReceipt.objects.filter(reservation=reservation).count() == 1


def test_retry_reconciles_when_the_provider_succeeded_without_a_local_receipt(
    tenant_id: str,
) -> None:
    """The core two-phase failure: provider landed, local receipt was lost."""

    ref = uuid.uuid4()
    provider = RecordingProvider()
    key = derive_idempotency_key(ref)

    # Phase one: reserve, then perform the external effect, then "crash" before
    # the local receipt is committed. The reservation is deliberately left with
    # no receipt.
    created, reservation = reserve_effect(
        tenant_id=tenant_id, effect_kind=EFFECT_KIND, outbox_ref=ref
    )
    assert created is True
    first_receipt = provider(idempotency_key=key)
    assert get_receipt(
        tenant_id=tenant_id, effect_kind=EFFECT_KIND, idempotency_key=key
    ) is None
    assert EffectReceipt.objects.count() == 0

    # Redelivery: the same key is offered to the provider, which replays its own
    # prior success instead of executing a second time. The receipt is now
    # committed locally.
    reconciled = deliver_effect_once(
        tenant_id=tenant_id,
        effect_kind=EFFECT_KIND,
        outbox_ref=ref,
        provider=provider,
    )

    assert reconciled == first_receipt
    assert provider.executions == 1  # never double-executed
    assert provider.calls == [key, key]  # but the retry did ask
    assert EffectReceipt.objects.filter(reservation=reservation).count() == 1
    reservation.refresh_from_db()
    assert reservation.state == EffectState.CONFIRMED


def test_conflicting_receipt_is_detected_not_overwritten(tenant_id: str) -> None:
    ref = uuid.uuid4()
    _, reservation = reserve_effect(
        tenant_id=tenant_id, effect_kind=EFFECT_KIND, outbox_ref=ref
    )
    record_receipt(reservation=reservation, receipt={"provider_id": "p-1"})

    with pytest.raises(ReceiptReconciliationConflict):
        record_receipt(reservation=reservation, receipt={"provider_id": "p-2"})

    stored = EffectReceipt.objects.get(reservation=reservation)
    assert stored.receipt == {"provider_id": "p-1"}


def test_recording_the_same_receipt_twice_is_idempotent(tenant_id: str) -> None:
    ref = uuid.uuid4()
    _, reservation = reserve_effect(
        tenant_id=tenant_id, effect_kind=EFFECT_KIND, outbox_ref=ref
    )
    first = record_receipt(reservation=reservation, receipt={"provider_id": "p-1"})
    second = record_receipt(reservation=reservation, receipt={"provider_id": "p-1"})
    assert first == second
    assert EffectReceipt.objects.filter(reservation=reservation).count() == 1


def test_provider_must_return_a_receipt(tenant_id: str) -> None:
    ref = uuid.uuid4()

    def provider(*, idempotency_key: str):
        return None

    with pytest.raises(MissingProviderReceipt):
        deliver_effect_once(
            tenant_id=tenant_id,
            effect_kind=EFFECT_KIND,
            outbox_ref=ref,
            provider=provider,
        )
    assert EffectReceipt.objects.count() == 0


def _authority() -> BoundEffectAuthority:
    return BoundEffectAuthority(
        kind="approval",
        authority_id=uuid.uuid4(),
        authority_version=1,
        action_key="email.send",
        action_version=1,
        request_hash=canonical_request_hash({"n": 1}),
    )


def test_authority_denial_precedes_the_external_side_effect(tenant_id: str) -> None:
    provider = RecordingProvider()
    authority = _authority()

    def deny(context):
        raise AuthorityDenied(reason_code="mandate_revoked")

    register_pre_effect_authority_validator(authority.kind, deny)
    register_post_effect_authority_finalizer(
        authority.kind, lambda context, outcome: None
    )

    with pytest.raises(AuthorityDenied) as excinfo:
        deliver_effect_once(
            tenant_id=tenant_id,
            effect_kind=EFFECT_KIND,
            outbox_ref=uuid.uuid4(),
            provider=provider,
            subject="user:1",
            authority_ref=authority.to_payload(),
        )

    assert excinfo.value.reason_code == "mandate_revoked"
    assert provider.calls == []
    assert provider.executions == 0
    assert EffectReservation.objects.count() == 0


def test_authority_denial_runs_the_denied_finalizer(tenant_id: str) -> None:
    outcomes = []
    authority = _authority()
    provider = RecordingProvider()

    def deny(context):
        raise AuthorityDenied(reason_code="mandate_revoked")

    register_pre_effect_authority_validator(authority.kind, deny)
    register_post_effect_authority_finalizer(
        authority.kind, lambda context, outcome: outcomes.append(outcome)
    )

    with pytest.raises(AuthorityDenied):
        deliver_effect_once(
            tenant_id=tenant_id,
            effect_kind=EFFECT_KIND,
            outbox_ref=uuid.uuid4(),
            provider=provider,
            subject="user:1",
            authority_ref=authority.to_payload(),
        )

    assert outcomes == [AuthorityEffectOutcome.DENIED]
    assert provider.calls == []


def test_authorized_delivery_finalizes_with_success(tenant_id: str) -> None:
    outcomes = []
    authority = _authority()
    provider = RecordingProvider()

    register_pre_effect_authority_validator(authority.kind, lambda context: None)
    register_post_effect_authority_finalizer(
        authority.kind, lambda context, outcome: outcomes.append(outcome)
    )

    deliver_effect_once(
        tenant_id=tenant_id,
        effect_kind=EFFECT_KIND,
        outbox_ref=uuid.uuid4(),
        provider=provider,
        subject="user:1",
        authority_ref=authority.to_payload(),
    )

    assert provider.executions == 1
    assert outcomes == [AuthorityEffectOutcome.SUCCEEDED]
