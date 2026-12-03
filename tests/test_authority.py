from __future__ import annotations

import uuid

import pytest

from django_tenant_outbox.authority import (
    AuthorityDenied,
    AuthorityEffectOutcome,
    DuplicateAuthorityFinalizer,
    DuplicateAuthorityValidator,
    InvalidAuthorityBinding,
    MissingAuthorityFinalizer,
    MissingAuthorityValidator,
    finalize_post_effect_authority,
    register_post_effect_authority_finalizer,
    register_pre_effect_authority_validator,
    require_post_effect_authority_finalizer,
    validate_pre_effect_authority,
)
from django_tenant_outbox.contracts import (
    BoundEffectAuthority,
    canonical_request_hash,
)


def _authority(kind: str = "approval", n: int = 1) -> BoundEffectAuthority:
    return BoundEffectAuthority(
        kind=kind,
        authority_id=uuid.uuid4(),
        authority_version=1,
        action_key="email.send",
        action_version=1,
        request_hash=canonical_request_hash({"n": n}),
    )


def test_missing_validator_fails_closed(tenant_id: str) -> None:
    with pytest.raises(MissingAuthorityValidator):
        validate_pre_effect_authority(
            tenant_id=tenant_id,
            subject="user:1",
            authority_ref=_authority().to_payload(),
        )


def test_no_authority_returns_none(tenant_id: str) -> None:
    assert (
        validate_pre_effect_authority(tenant_id=tenant_id, subject="user:1", authority_ref=None)
        is None
    )


def test_invalid_binding_is_refused(tenant_id: str) -> None:
    with pytest.raises(InvalidAuthorityBinding):
        validate_pre_effect_authority(
            tenant_id=tenant_id,
            subject="user:1",
            authority_ref={"kind": "approval"},
        )


def test_validator_context_is_reconstructed_from_the_binding(tenant_id: str) -> None:
    seen = []

    def validator(context):
        seen.append(context)

    authority = _authority()
    register_pre_effect_authority_validator(authority.kind, validator)
    context = validate_pre_effect_authority(
        tenant_id=tenant_id,
        subject="user:1",
        authority_ref=authority.to_payload(),
    )
    assert context is seen[0]
    assert context.tenant_id == tenant_id
    assert context.authority_id == authority.authority_id
    assert context.action_key == "email.send"


def test_duplicate_validator_for_a_different_callable_is_refused() -> None:
    register_pre_effect_authority_validator("approval", lambda context: None)
    with pytest.raises(DuplicateAuthorityValidator):
        register_pre_effect_authority_validator("approval", lambda context: None)


def test_reregistering_the_same_callable_is_idempotent() -> None:
    def validator(context):
        return None

    register_pre_effect_authority_validator("approval", validator)
    register_pre_effect_authority_validator("approval", validator)


def test_duplicate_finalizer_for_a_different_callable_is_refused() -> None:
    register_post_effect_authority_finalizer("approval", lambda context, outcome: None)
    with pytest.raises(DuplicateAuthorityFinalizer):
        register_post_effect_authority_finalizer("approval", lambda context, outcome: None)


def test_denial_carries_the_reconstructed_context(tenant_id: str) -> None:
    def validator(context):
        raise AuthorityDenied(reason_code="revoked")

    authority = _authority()
    register_pre_effect_authority_validator(authority.kind, validator)
    with pytest.raises(AuthorityDenied) as excinfo:
        validate_pre_effect_authority(
            tenant_id=tenant_id,
            subject="user:1",
            authority_ref=authority.to_payload(),
        )
    assert excinfo.value.reason_code == "revoked"
    assert excinfo.value.context is not None
    assert excinfo.value.context.authority_id == authority.authority_id


def test_finalizer_receives_the_closed_outcome(tenant_id: str) -> None:
    outcomes = []

    def finalizer(context, outcome):
        outcomes.append((context.tenant_id, outcome))

    authority = _authority()
    register_pre_effect_authority_validator(authority.kind, lambda context: None)
    register_post_effect_authority_finalizer(authority.kind, finalizer)
    context = validate_pre_effect_authority(
        tenant_id=tenant_id,
        subject="user:1",
        authority_ref=authority.to_payload(),
    )
    require_post_effect_authority_finalizer(context)
    finalize_post_effect_authority(context, outcome=AuthorityEffectOutcome.SUCCEEDED)
    assert outcomes == [(tenant_id, AuthorityEffectOutcome.SUCCEEDED)]


def test_missing_finalizer_is_detected_before_the_effect(tenant_id: str) -> None:
    authority = _authority()
    register_pre_effect_authority_validator(authority.kind, lambda context: None)
    context = validate_pre_effect_authority(
        tenant_id=tenant_id,
        subject="user:1",
        authority_ref=authority.to_payload(),
    )
    with pytest.raises(MissingAuthorityFinalizer):
        require_post_effect_authority_finalizer(context)


def test_finalizer_rejects_an_out_of_catalogue_outcome(tenant_id: str) -> None:
    authority = _authority()
    register_pre_effect_authority_validator(authority.kind, lambda context: None)
    register_post_effect_authority_finalizer(authority.kind, lambda context, outcome: None)
    context = validate_pre_effect_authority(
        tenant_id=tenant_id,
        subject="user:1",
        authority_ref=authority.to_payload(),
    )
    with pytest.raises(ValueError):
        finalize_post_effect_authority(context, outcome="succeeded")  # type: ignore[arg-type]
