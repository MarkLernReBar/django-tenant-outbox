"""Wire contracts and value objects for :mod:`django_tenant_outbox`.

Everything in this module is plain Python plus Django's ``TextChoices``. The
contracts deliberately avoid importing the models so the vocabulary can be used
from policy code, task code, and the authority registry without a database.

Two ideas live here and are worth keeping apart:

``BoundEffectAuthority``
    The immutable, serializable admission lineage that travels *on* an outbox
    row. It is data only: the outbox never interprets it.

``PreEffectAuthorityContext``
    The trusted callback input reconstructed at delivery time and handed to the
    policy-owned pre-effect validator. Reconstructing the context from admitted
    row data (rather than trusting caller arguments) is what keeps the policy
    seam honest.
"""

from __future__ import annotations

import hashlib
import json
import math
import re
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, ClassVar, TypeAlias, cast
from uuid import UUID

from django.db import models

#: Maximum delivery attempts before a row is treated as poisoned (dead-lettered).
MAX_ATTEMPTS = 6

#: Lease duration, in seconds, applied by :func:`django_tenant_outbox.sweep.claim_due_entries`
#: unless the caller names a different one.
DEFAULT_LEASE_SECONDS = 60


class WorkLane(models.TextChoices):
    """Coarse routing class for a unit of work.

    Lanes let operators bound concurrency and priority per traffic class without
    splitting the outbox. They are intentionally generic; a project that needs a
    different vocabulary can subclass or map onto these.

    Each member is wrapped in ``cast`` because Django does not ship ``py.typed``:
    without it mypy reads ``DEFAULT = "default", "Default"`` as a plain
    ``tuple[str, str]`` class attribute rather than a ``TextChoices`` member.
    The cast has no runtime effect -- ``ChoicesMeta`` still sees the tuple and
    converts it -- and it is harmless once django-stubs is present.
    """

    INTERACTIVE = cast("WorkLane", ("interactive", "Interactive"))
    DEFAULT = cast("WorkLane", ("default", "Default"))
    HEAVY = cast("WorkLane", ("heavy", "Heavy"))
    EMAIL = cast("WorkLane", ("email", "Email"))
    CRM = cast("WorkLane", ("crm", "CRM"))
    BULK = cast("WorkLane", ("bulk", "Bulk"))


class WorkStatus(models.TextChoices):
    """Lifecycle state of one outbox row.

    Members are ``cast`` for the same reason as :class:`WorkLane`.
    """

    PENDING = cast("WorkStatus", ("pending", "Pending"))
    RELEASED = cast("WorkStatus", ("released", "Released"))
    RUNNING = cast("WorkStatus", ("running", "Running"))
    RETRY_PENDING = cast("WorkStatus", ("retry_pending", "Retry pending"))
    DONE = cast("WorkStatus", ("done", "Done"))
    POISONED = cast("WorkStatus", ("poisoned", "Poisoned"))
    CANCELLED = cast("WorkStatus", ("cancelled", "Cancelled"))


class EffectState(models.TextChoices):
    """Two-phase state of an effect-once reservation.

    Members are ``cast`` for the same reason as :class:`WorkLane`.
    """

    RESERVED = cast("EffectState", ("reserved", "Reserved"))
    CONFIRMED = cast("EffectState", ("confirmed", "Confirmed"))


#: Statuses from which the bounded sweep is allowed to claim work.
CLAIMABLE_STATUSES = (
    WorkStatus.PENDING,
    WorkStatus.RETRY_PENDING,
    WorkStatus.RELEASED,
)

JsonScalar: TypeAlias = None | bool | int | float | str
JsonValue: TypeAlias = JsonScalar | list["JsonValue"] | dict[str, "JsonValue"]

_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_TASK_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_.:-]{0,254}$")
_SAFE_ERROR_CODE_RE = re.compile(r"^[a-z0-9][a-z0-9_.:-]{0,119}$")


def _required_text(value: object, *, field: str, max_length: int = 255) -> str:
    if not isinstance(value, str):
        raise TypeError(f"{field} must be a string")
    normalized = value.strip()
    if not normalized:
        raise ValueError(f"{field} must not be blank")
    if len(normalized) > max_length:
        raise ValueError(f"{field} must be at most {max_length} characters")
    return normalized


def validate_task_name(value: object) -> str:
    """Validate a task name: a dotted/snake identifier, at most 255 characters."""

    task_name = _required_text(value, field="task_name")
    if not _TASK_NAME_RE.fullmatch(task_name):
        raise ValueError("task_name contains unsupported characters")
    return task_name


def validate_tenant_id(value: object) -> str:
    """Normalize a tenant identifier to a non-empty string of at most 64 chars.

    The package stores tenancy as an opaque string so it can represent a UUID,
    a slug, or a legacy account key without forcing a foreign key onto an
    application model it does not own.
    """

    return _required_text(value, field="tenant_id", max_length=64)


def validate_safe_error_code(value: object) -> str:
    """Validate a content-free error code safe to persist and surface."""

    if value in (None, ""):
        return ""
    code = _required_text(value, field="safe_error_code", max_length=120)
    if not _SAFE_ERROR_CODE_RE.fullmatch(code):
        raise ValueError("safe_error_code contains unsupported characters")
    return code


def _validate_json_value(value: object, *, path: str = "$") -> None:
    if value is None or isinstance(value, (bool, str, int)):
        return
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError(f"{path} must not contain NaN or infinity")
        return
    if isinstance(value, list):
        for index, item in enumerate(value):
            _validate_json_value(item, path=f"{path}[{index}]")
        return
    if isinstance(value, dict):
        for key, item in value.items():
            if not isinstance(key, str):
                raise TypeError(f"{path} contains a non-string object key")
            _validate_json_value(item, path=f"{path}.{key}")
        return
    raise TypeError(f"{path} contains non-JSON value {type(value).__name__}")


def canonical_json(value: object) -> str:
    """Return the one accepted JSON representation used for hashing.

    Deterministic key ordering, no insignificant whitespace, and a hard refusal
    of ``NaN``/``infinity`` keep a request hash reproducible across processes
    and drivers.
    """

    _validate_json_value(value)
    return json.dumps(
        value,
        ensure_ascii=False,
        allow_nan=False,
        sort_keys=True,
        separators=(",", ":"),
    )


def canonical_request_hash(request: object) -> str:
    """Hash any JSON value into a lowercase SHA-256 hex digest."""

    return hashlib.sha256(canonical_json(request).encode("utf-8")).hexdigest()


def validate_request_hash(value: object) -> str:
    """Validate a lowercase 64-character SHA-256 hex digest."""

    if not isinstance(value, str) or not _SHA256_RE.fullmatch(value):
        raise ValueError("request_hash must be a lowercase 64-character SHA-256 hex digest")
    return value


@dataclass(frozen=True, slots=True)
class BoundEffectAuthority:
    """Serializable admission lineage for one effect, stored on an outbox row.

    ``kind`` names the policy family that owns this effect (for example
    ``"approval"`` or ``"purchase_order"``). The outbox treats it as an opaque,
    validated string; the authority registry maps it to the policy callback.
    """

    schema_version: ClassVar[int] = 1

    kind: str
    authority_id: UUID
    authority_version: int
    action_key: str
    action_version: int
    request_hash: str

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            "kind",
            _required_text(self.kind, field="BoundEffectAuthority.kind", max_length=64),
        )
        object.__setattr__(self, "authority_id", UUID(str(self.authority_id)))
        if (
            isinstance(self.authority_version, bool)
            or not isinstance(self.authority_version, int)
            or self.authority_version <= 0
        ):
            raise ValueError("BoundEffectAuthority.authority_version must be a positive integer")
        object.__setattr__(
            self,
            "action_key",
            _required_text(self.action_key, field="BoundEffectAuthority.action_key"),
        )
        if (
            isinstance(self.action_version, bool)
            or not isinstance(self.action_version, int)
            or self.action_version <= 0
        ):
            raise ValueError("BoundEffectAuthority.action_version must be a positive integer")
        object.__setattr__(self, "request_hash", validate_request_hash(self.request_hash))

    def to_payload(self) -> dict[str, object]:
        return {
            "schema_version": self.schema_version,
            "kind": self.kind,
            "authority_id": str(self.authority_id),
            "authority_version": self.authority_version,
            "action_key": self.action_key,
            "action_version": self.action_version,
            "request_hash": self.request_hash,
        }

    @classmethod
    def from_payload(cls, value: object) -> BoundEffectAuthority:
        expected = {
            "schema_version",
            "kind",
            "authority_id",
            "authority_version",
            "action_key",
            "action_version",
            "request_hash",
        }
        if not isinstance(value, Mapping) or set(value) != expected:
            raise ValueError(
                "bound effect authority must contain exactly schema_version, kind, "
                "authority_id, authority_version, action_key, action_version, and request_hash"
            )
        if value["schema_version"] != cls.schema_version:
            raise ValueError(
                f"unsupported bound effect authority version {value['schema_version']!r}"
            )
        return cls(
            kind=value["kind"],  # type: ignore[arg-type]
            authority_id=value["authority_id"],  # type: ignore[arg-type]
            authority_version=value["authority_version"],  # type: ignore[arg-type]
            action_key=value["action_key"],  # type: ignore[arg-type]
            action_version=value["action_version"],  # type: ignore[arg-type]
            request_hash=value["request_hash"],  # type: ignore[arg-type]
        )


def validate_authority_payload(value: object) -> dict[str, object]:
    """Validate a raw authority payload and return its normalized dict form."""

    if value is None:
        raise ValueError("authority payload must not be null")
    if not isinstance(value, Mapping):
        raise TypeError("authority payload must be an object")
    return BoundEffectAuthority.from_payload(value).to_payload()


@dataclass(frozen=True, slots=True)
class PreEffectAuthorityContext:
    """Trusted input to a policy-owned pre-effect validator or finalizer.

    It carries exactly what the policy owner needs to reauthorize the same
    effect that was admitted: the tenant, the acting subject, the authority that
    was cited, the bound action, and the request hash. It does not carry the
    outbox payload -- the policy callback asks for that through its own
    repository, so task input never becomes an authority argument.
    """

    tenant_id: str
    subject: str
    authority_kind: str
    authority_id: UUID
    authority_version: int
    action_key: str
    action_version: int
    request_hash: str

    @classmethod
    def from_bound_authority(
        cls,
        *,
        tenant_id: object,
        subject: object,
        authority: BoundEffectAuthority,
    ) -> PreEffectAuthorityContext:
        return cls(
            tenant_id=validate_tenant_id(tenant_id),
            subject=_required_text(subject, field="subject"),
            authority_kind=authority.kind,
            authority_id=authority.authority_id,
            authority_version=authority.authority_version,
            action_key=authority.action_key,
            action_version=authority.action_version,
            request_hash=authority.request_hash,
        )


@dataclass(frozen=True, slots=True)
class ClaimedWork:
    """A row that a worker has claimed and may now execute."""

    outbox_ref: UUID
    tenant_id: str
    task_name: str
    lane: str
    payload: Mapping[str, Any]
    subject: str
    request_hash: str
    attempt_count: int
    idempotency_key: str
    authority_ref: Mapping[str, Any] | None
    lease_expires_at: Any
    started_at: Any
