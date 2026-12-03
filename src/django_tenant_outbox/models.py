"""Tenant-scoped models for the outbox and the effect-once ledger.

Three tables, three responsibilities:

``OutboxEntry``
    The durable intent to do something, written inside the caller's domain
    transaction. It stores an opaque ``tenant_id`` string -- never a foreign key
    onto an application model the package does not own.

``EffectReservation``
    Phase one of effect-once: the race-safe claim on one idempotency key,
    recorded *before* the provider is called.

``EffectReceipt``
    Phase two of effect-once: the durable provider receipt. A reservation with
    no receipt is not success; it means "retry the provider with the same key so
    it can reconcile".
"""

from __future__ import annotations

import uuid

import django
from django.core.exceptions import ValidationError
from django.db import models
from django.db.models import Q
from django.utils import timezone

from django_tenant_outbox.contracts import (
    MAX_ATTEMPTS,
    EffectState,
    WorkLane,
    WorkStatus,
    canonical_json,
    validate_authority_payload,
    validate_request_hash,
    validate_safe_error_code,
    validate_task_name,
    validate_tenant_id,
)

#: Fields that carry the audited admission and must never be rewritten in place.
ADMITTED_FIELD_NAMES = frozenset(
    {
        "tenant_id",
        "task_name",
        "lane",
        "payload",
        "authority_ref",
        "subject",
        "request_hash",
        "priority",
        "idempotency_key",
    }
)


def _check_constraint(cond: Q, name: str) -> models.CheckConstraint:
    if django.VERSION >= (5, 1):
        return models.CheckConstraint(condition=cond, name=name)
    return models.CheckConstraint(check=cond, name=name)


class ImmutableAdmissionError(ValueError):
    """Raised when code tries to rewrite the audited admission envelope."""


class OutboxEntryQuerySet(models.QuerySet):
    """Refuses bulk rewrites of the admitted admission envelope."""

    def update(self, **kwargs):
        forbidden = ADMITTED_FIELD_NAMES.intersection(kwargs)
        if forbidden:
            names = ", ".join(sorted(forbidden))
            raise ImmutableAdmissionError(
                f"OutboxEntry admitted fields are immutable: {names}"
            )
        return super().update(**kwargs)

    def bulk_update(self, objs, fields, batch_size=None):
        forbidden = ADMITTED_FIELD_NAMES.intersection(fields)
        if forbidden:
            names = ", ".join(sorted(forbidden))
            raise ImmutableAdmissionError(
                f"OutboxEntry admitted fields are immutable: {names}"
            )
        return super().bulk_update(objs, fields, batch_size=batch_size)


class OutboxEntry(models.Model):
    """One durable unit of deferred work, scoped to a tenant."""

    id = models.UUIDField(primary_key=True, default=uuid.uuid4, editable=False)
    tenant_id = models.CharField(max_length=64, db_index=True)
    task_name = models.CharField(max_length=255)
    lane = models.CharField(max_length=32, choices=WorkLane.choices, default=WorkLane.DEFAULT)
    # ``blank=True`` because ``{}`` is a legitimate payload (a task with no
    # arguments) and is the field's own default. Django counts ``{}`` among
    # ``Field.empty_values``, so ``default=dict`` without ``blank=True`` makes
    # the model refuse the very default it just applied.
    payload = models.JSONField(default=dict, blank=True)
    subject = models.CharField(max_length=255, blank=True)
    #: Opaque, validated ``BoundEffectAuthority`` payload. The outbox never
    #: interprets it; the authority registry maps ``kind`` to a policy callback.
    authority_ref = models.JSONField(null=True, blank=True)
    request_hash = models.CharField(max_length=64)
    idempotency_key = models.CharField(max_length=255, blank=True)
    priority = models.IntegerField(default=0)

    status = models.CharField(
        max_length=24,
        choices=WorkStatus.choices,
        default=WorkStatus.PENDING,
    )
    available_at = models.DateTimeField(default=timezone.now)
    released_at = models.DateTimeField(null=True, blank=True)
    started_at = models.DateTimeField(null=True, blank=True)
    lease_expires_at = models.DateTimeField(null=True, blank=True)
    completed_at = models.DateTimeField(null=True, blank=True)
    attempt_count = models.PositiveIntegerField(default=0)
    safe_error_code = models.CharField(max_length=120, blank=True)
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    objects = OutboxEntryQuerySet.as_manager()

    class Meta:
        ordering = ["created_at", "id"]
        constraints = [
            models.UniqueConstraint(
                fields=["tenant_id", "request_hash"],
                name="dto_outbox_unique_tenant_request",
            ),
            _check_constraint(
                Q(attempt_count__gte=0),
                name="dto_outbox_attempt_nonnegative",
            ),
            _check_constraint(
                Q(attempt_count__lte=MAX_ATTEMPTS),
                name="dto_outbox_attempt_capped",
            ),
            _check_constraint(
                ~Q(status=WorkStatus.RUNNING) | Q(lease_expires_at__isnull=False),
                name="dto_outbox_running_has_lease",
            ),
            _check_constraint(
                Q(lane__in=WorkLane.values),
                name="dto_outbox_lane_valid",
            ),
            _check_constraint(
                Q(status__in=WorkStatus.values),
                name="dto_outbox_status_valid",
            ),
        ]
        indexes = [
            models.Index(
                fields=[
                    "tenant_id",
                    "lane",
                    "status",
                    "available_at",
                    "created_at",
                    "id",
                ],
                name="dto_outbox_due_idx",
            ),
            models.Index(
                fields=["tenant_id", "status", "lease_expires_at"],
                name="dto_outbox_lease_idx",
            ),
        ]

    def __str__(self) -> str:
        return f"{self.tenant_id}:{self.task_name}:{self.id}"

    def clean(self) -> None:
        errors: dict[str, str] = {}
        try:
            self.tenant_id = validate_tenant_id(self.tenant_id)
        except (TypeError, ValueError) as exc:
            errors["tenant_id"] = str(exc)
        try:
            self.task_name = validate_task_name(self.task_name)
        except (TypeError, ValueError) as exc:
            errors["task_name"] = str(exc)
        try:
            canonical_json(self.payload)
        except (TypeError, ValueError) as exc:
            errors["payload"] = str(exc)
        if self.authority_ref is not None:
            try:
                self.authority_ref = validate_authority_payload(self.authority_ref)
                if self.authority_ref["request_hash"] != self.request_hash:
                    raise ValueError(
                        "bound effect authority request_hash must match the outbox request_hash"
                    )
            except (TypeError, ValueError) as exc:
                errors["authority_ref"] = str(exc)
        try:
            self.request_hash = validate_request_hash(self.request_hash)
        except (TypeError, ValueError) as exc:
            errors["request_hash"] = str(exc)
        try:
            self.safe_error_code = validate_safe_error_code(self.safe_error_code)
        except (TypeError, ValueError) as exc:
            errors["safe_error_code"] = str(exc)
        if isinstance(self.priority, bool) or not isinstance(self.priority, int):
            errors["priority"] = "priority must be an integer"
        if self.available_at is None or timezone.is_naive(self.available_at):
            errors["available_at"] = "available_at must be a timezone-aware datetime"
        if self.status == WorkStatus.RUNNING and self.lease_expires_at is None:
            errors["lease_expires_at"] = "running work must have a lease expiry"
        if errors:
            raise ValidationError(errors)

    def save(self, *args, **kwargs) -> None:
        # Validate the audited envelope on first write. Later state-transition
        # saves (claim, recover, complete) change only lifecycle columns, whose
        # shape is enforced by the table's check constraints.
        if self._state.adding:
            self.full_clean(validate_unique=False, validate_constraints=False)
        super().save(*args, **kwargs)


class EffectReservation(models.Model):
    """Phase one: the durable, race-safe reservation of one idempotency key."""

    id = models.UUIDField(primary_key=True, default=uuid.uuid4, editable=False)
    tenant_id = models.CharField(max_length=64, db_index=True)
    effect_kind = models.CharField(max_length=64)
    idempotency_key = models.CharField(max_length=255)
    outbox_ref = models.UUIDField(null=True, blank=True, db_index=True)
    state = models.CharField(
        max_length=16,
        choices=EffectState.choices,
        default=EffectState.RESERVED,
    )
    confirmed_at = models.DateTimeField(null=True, blank=True)
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        ordering = ["created_at", "id"]
        constraints = [
            models.UniqueConstraint(
                fields=["tenant_id", "effect_kind", "idempotency_key"],
                name="dto_reservation_unique_key",
            ),
            _check_constraint(
                Q(state__in=EffectState.values),
                name="dto_reservation_state_valid",
            ),
        ]
        indexes = [
            models.Index(
                fields=["tenant_id", "state", "created_at", "id"],
                name="dto_reservation_state_idx",
            ),
        ]

    def __str__(self) -> str:
        return f"{self.tenant_id}:{self.effect_kind}:{self.idempotency_key}"

    def clean(self) -> None:
        errors: dict[str, str] = {}
        try:
            self.tenant_id = validate_tenant_id(self.tenant_id)
        except (TypeError, ValueError) as exc:
            errors["tenant_id"] = str(exc)
        if not isinstance(self.effect_kind, str) or not self.effect_kind.strip():
            errors["effect_kind"] = "effect_kind must not be blank"
        elif len(self.effect_kind.strip()) > 64:
            errors["effect_kind"] = "effect_kind must be at most 64 characters"
        else:
            self.effect_kind = self.effect_kind.strip()
        if not isinstance(self.idempotency_key, str) or not self.idempotency_key.strip():
            errors["idempotency_key"] = "idempotency_key must not be blank"
        if errors:
            raise ValidationError(errors)

    def save(self, *args, **kwargs) -> None:
        if self._state.adding:
            self.full_clean(validate_unique=False, validate_constraints=False)
        super().save(*args, **kwargs)


class EffectReceipt(models.Model):
    """Phase two: the durable provider receipt that proves the effect landed."""

    id = models.UUIDField(primary_key=True, default=uuid.uuid4, editable=False)
    reservation = models.OneToOneField(
        EffectReservation,
        on_delete=models.CASCADE,
        related_name="receipt",
    )
    tenant_id = models.CharField(max_length=64, db_index=True)
    receipt = models.JSONField()
    confirmed_at = models.DateTimeField(default=timezone.now)
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        ordering = ["created_at", "id"]
        indexes = [
            models.Index(
                fields=["tenant_id", "confirmed_at", "id"],
                name="dto_receipt_tenant_idx",
            ),
        ]

    def __str__(self) -> str:
        return f"receipt:{self.reservation_id}"

    def clean(self) -> None:
        errors: dict[str, str] = {}
        try:
            self.tenant_id = validate_tenant_id(self.tenant_id)
        except (TypeError, ValueError) as exc:
            errors["tenant_id"] = str(exc)
        try:
            canonical_json(self.receipt)
        except (TypeError, ValueError) as exc:
            errors["receipt"] = str(exc)
        if errors:
            raise ValidationError(errors)

    def save(self, *args, **kwargs) -> None:
        if self._state.adding:
            self.full_clean(validate_unique=False, validate_constraints=False)
        super().save(*args, **kwargs)
