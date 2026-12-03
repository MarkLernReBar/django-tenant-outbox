"""Policy-decoupled pre-effect authority.

The outbox owns *when* an effect is attempted. It does not own *whether* the
effect is still allowed: that is domain policy, and it belongs to whoever
admitted the work. This module is the seam between the two.

A policy owner registers, once per authority ``kind``:

* a **pre-effect validator**, called after reconstruction of the trusted
  context and *before* any provider call. It raises :class:`AuthorityDenied`
  to cancel the effect. Because the outbox stores only an opaque
  :class:`~django_tenant_outbox.contracts.BoundEffectAuthority` payload, the
  infrastructure never imports the domain models the validator reads.
* a **post-effect finalizer**, called with a closed
  :class:`AuthorityEffectOutcome` after the effect succeeds. It lets policy
  owners close their own lineage without exposing the raw provider result to
  the outbox.

Registration is fail-closed and startup-idempotent: the same callable may be
registered repeatedly (Django app reloads), but registering a *different*
callable for a kind already in use raises rather than silently changing
authority at runtime. An authority-tagged row whose kind has no validator is
refused, never waved through.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator
from dataclasses import dataclass
from enum import StrEnum
from threading import RLock
from typing import TypeAlias

from django_tenant_outbox.contracts import (
    BoundEffectAuthority,
    PreEffectAuthorityContext,
)

PreEffectAuthorityValidator: TypeAlias = Callable[[PreEffectAuthorityContext], None]
PostEffectAuthorityFinalizer: TypeAlias = Callable[
    [PreEffectAuthorityContext, "AuthorityEffectOutcome"], None
]


class AuthorityEffectOutcome(StrEnum):
    """Closed set of lifecycle outcomes passed to a policy finalizer."""

    SUCCEEDED = "succeeded"
    DENIED = "denied"


class AuthorityError(RuntimeError):
    """Base class for fail-closed authority errors."""


class MissingAuthorityValidator(AuthorityError):
    """Authority-tagged work cites a kind with no registered validator."""

    def __init__(self, kind: str) -> None:
        self.kind = kind
        super().__init__(f"no pre-effect authority validator is registered for {kind!r}")


class MissingAuthorityFinalizer(AuthorityError):
    """Authority-tagged work cites a kind with no registered finalizer."""

    def __init__(self, kind: str) -> None:
        self.kind = kind
        super().__init__(f"no post-effect authority finalizer is registered for {kind!r}")


class AuthorityDenied(AuthorityError):
    """Policy refused the effect. The provider must not be called.

    When raised by a registered validator, the registry annotates the exception
    with the reconstructed ``context`` so the caller can run the denied-outcome
    finalizer without re-deriving authority from untrusted input.
    """

    def __init__(self, *, reason_code: str = "authority_denied") -> None:
        normalized = str(reason_code or "").strip()
        if not normalized:
            raise ValueError("reason_code must not be blank")
        self.reason_code = normalized
        self.context: PreEffectAuthorityContext | None = None
        super().__init__(normalized)


class InvalidAuthorityBinding(AuthorityError):
    """The stored authority payload is malformed or semantically invalid."""


class DuplicateAuthorityValidator(AuthorityError):
    pass


class DuplicateAuthorityFinalizer(AuthorityError):
    pass


_VALIDATORS: dict[str, PreEffectAuthorityValidator] = {}
_FINALIZERS: dict[str, PostEffectAuthorityFinalizer] = {}
_REGISTRY_LOCK = RLock()


def _normalized_kind(kind: object) -> str:
    if not isinstance(kind, str):
        raise TypeError("authority kind must be a string")
    normalized = kind.strip()
    if not normalized:
        raise ValueError("authority kind must not be blank")
    if len(normalized) > 64:
        raise ValueError("authority kind must be at most 64 characters")
    return normalized


def register_pre_effect_authority_validator(
    kind: str,
    validator: PreEffectAuthorityValidator,
) -> None:
    """Register the sole validator for ``kind``. Idempotent for one callable."""

    normalized_kind = _normalized_kind(kind)
    if not callable(validator):
        raise TypeError("validator must be callable")
    with _REGISTRY_LOCK:
        existing = _VALIDATORS.get(normalized_kind)
        if existing is not None and existing is not validator:
            raise DuplicateAuthorityValidator(
                f"a pre-effect authority validator is already registered for {normalized_kind!r}"
            )
        _VALIDATORS[normalized_kind] = validator


def register_post_effect_authority_finalizer(
    kind: str,
    finalizer: PostEffectAuthorityFinalizer,
) -> None:
    """Register the sole success finalizer for ``kind``. Idempotent for one callable."""

    normalized_kind = _normalized_kind(kind)
    if not callable(finalizer):
        raise TypeError("finalizer must be callable")
    with _REGISTRY_LOCK:
        existing = _FINALIZERS.get(normalized_kind)
        if existing is not None and existing is not finalizer:
            raise DuplicateAuthorityFinalizer(
                f"a post-effect authority finalizer is already registered for {normalized_kind!r}"
            )
        _FINALIZERS[normalized_kind] = finalizer


def has_pre_effect_authority_validator(kind: str) -> bool:
    """Return whether a validator is registered for ``kind``."""

    return _normalized_kind(kind) in _VALIDATORS


def has_post_effect_authority_finalizer(kind: str) -> bool:
    """Return whether a finalizer is registered for ``kind``."""

    return _normalized_kind(kind) in _FINALIZERS


def validate_pre_effect_authority(
    *,
    tenant_id: object,
    subject: object,
    authority_ref: object,
) -> PreEffectAuthorityContext | None:
    """Reconstruct trusted context and run the registered validator.

    Returns ``None`` when the row carries no authority (unchained work). When it
    does, a missing validator fails closed.
    """

    if authority_ref is None:
        return None
    try:
        authority = BoundEffectAuthority.from_payload(authority_ref)
    except (TypeError, ValueError) as exc:
        raise InvalidAuthorityBinding(str(exc)) from exc
    context = PreEffectAuthorityContext.from_bound_authority(
        tenant_id=tenant_id,
        subject=subject,
        authority=authority,
    )
    with _REGISTRY_LOCK:
        validator = _VALIDATORS.get(authority.kind)
    if validator is None:
        raise MissingAuthorityValidator(authority.kind)
    try:
        result = validator(context)
    except AuthorityDenied as exc:
        exc.context = context
        raise
    if result is not None:
        raise TypeError("pre-effect authority validators must return None")
    return context


def require_post_effect_authority_finalizer(
    context: PreEffectAuthorityContext | None,
) -> None:
    """Fail before the task body if tagged work has no completion authority."""

    if context is None:
        return
    with _REGISTRY_LOCK:
        finalizer = _FINALIZERS.get(context.authority_kind)
    if finalizer is None:
        raise MissingAuthorityFinalizer(context.authority_kind)


def finalize_post_effect_authority(
    context: PreEffectAuthorityContext | None,
    *,
    outcome: AuthorityEffectOutcome,
) -> None:
    """Run the policy-owned finalizer for a completed or denied effect.

    ``DENIED`` is finalized only after the outbox has fenced the row, so a
    policy owner can close its lineage against a durable cancellation.
    """

    if context is None:
        return
    if not isinstance(outcome, AuthorityEffectOutcome):
        raise ValueError("outcome must be an AuthorityEffectOutcome")
    with _REGISTRY_LOCK:
        finalizer = _FINALIZERS.get(context.authority_kind)
    if finalizer is None:
        raise MissingAuthorityFinalizer(context.authority_kind)
    result = finalizer(context, outcome)
    if result is not None:
        raise TypeError("post-effect authority finalizers must return None")


@dataclass(frozen=True, slots=True)
class _RegistrySnapshot:
    validators: dict[str, PreEffectAuthorityValidator]
    finalizers: dict[str, PostEffectAuthorityFinalizer]


def snapshot_authority_registry() -> _RegistrySnapshot:
    """Return a copy of the registry (used by tests and diagnostics)."""

    with _REGISTRY_LOCK:
        return _RegistrySnapshot(validators=dict(_VALIDATORS), finalizers=dict(_FINALIZERS))


def clear_authority_registry() -> None:
    """Remove every registration. Intended for isolated tests and app teardown."""

    with _REGISTRY_LOCK:
        _VALIDATORS.clear()
        _FINALIZERS.clear()


def _restore_authority_registry(snapshot: _RegistrySnapshot) -> None:
    with _REGISTRY_LOCK:
        _VALIDATORS.clear()
        _VALIDATORS.update(snapshot.validators)
        _FINALIZERS.clear()
        _FINALIZERS.update(snapshot.finalizers)


class override_authority_registry_for_test:
    """Context manager that snapshots and restores the whole registry."""

    def __enter__(self) -> _RegistrySnapshot:
        self._snapshot = snapshot_authority_registry()
        clear_authority_registry()
        return self._snapshot

    def __exit__(self, *exc_info: object) -> None:
        _restore_authority_registry(self._snapshot)


def iter_registered_authority_kinds() -> Iterator[str]:
    """Yield every kind that has at least one registered callback."""

    with _REGISTRY_LOCK:
        kinds = sorted(set(_VALIDATORS) | set(_FINALIZERS))
    yield from kinds
