"""Dual-horizon run lease and reaper engine with self-verifying RLS fence.

Two thresholds are deliberately kept apart:

- **Capacity horizon** (``capacity_lease_seconds``, default 3,600s, floor 900s):
  controls whether a ``RUNNING`` run still consumes a tenant's concurrency slot.
  Excluding a lapsed run from capacity accounting is reversible and prevents an
  abandoned worker from wedging a tenant permanently.
- **Reap horizon** (``reap_after_seconds``, floor 43,200s / 12h or the widest
  configured lane base + extension lease): controls when a lapsed run may be
  irreversibly terminalized.

Even past the reap horizon, the reaper refuses to terminalize any run that
still owns non-terminal outbox entries (``PENDING``, ``RELEASED``, ``RUNNING``,
or ``RETRY_PENDING``). Before consulting that outbox fence, the pass performs a
read-only self-verification check (:func:`verify_rls_fence`) confirming that
either ``app.tenant_id`` (configurable GUC name) matches the target tenant or
row-level security is inactive on the fence table. If the fence would be blind,
the pass fails closed instead of interpreting zero visible rows as no live work.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Iterable, Mapping, Sequence
from contextlib import AbstractContextManager, nullcontext
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any, Protocol

from django.db import connections, transaction
from django.utils import timezone

from django_tenant_outbox.contracts import WorkLane, WorkStatus, validate_tenant_id
from django_tenant_outbox.models import OutboxEntry

logger = logging.getLogger(__name__)

DEFAULT_CAPACITY_LEASE_SECONDS = 3_600
MINIMUM_CAPACITY_LEASE_SECONDS = 900
MINIMUM_REAP_AFTER_SECONDS = 43_200

DEFAULT_REAP_LIMIT = 200
MAX_REAP_LIMIT = 1_000

LEASE_EXPIRED_TERMINAL_REASON = "lease_expired"
DEFAULT_OUTBOX_FENCE_TABLE = "django_tenant_outbox_outboxentry"
DEFAULT_TENANT_GUC = "app.tenant_id"

NON_TERMINAL_OUTBOX_STATUSES = (
    WorkStatus.PENDING,
    WorkStatus.RELEASED,
    WorkStatus.RUNNING,
    WorkStatus.RETRY_PENDING,
)


class TenantScopeRefusedError(RuntimeError):
    """Raised when tenant scope binding or RLS fence self-verification fails."""


@dataclass(frozen=True, slots=True)
class RunRecord:
    """Minimal run snapshot evaluated by the dual-horizon lease and reaper engine."""

    run_id: str
    tenant_id: str
    run_key: str
    created_at: datetime
    lease_expires_at: datetime | None = None
    current_step: str = ""


@dataclass(frozen=True, slots=True)
class DualHorizonPolicy:
    """Single source of truth for capacity-vs-reap lease horizons."""

    configured_capacity_lease_seconds: int = DEFAULT_CAPACITY_LEASE_SECONDS
    lane_lease_bounds: Mapping[WorkLane | str, tuple[int, int]] = field(default_factory=dict)
    minimum_capacity_lease_seconds: int = MINIMUM_CAPACITY_LEASE_SECONDS
    minimum_reap_after_seconds: int = MINIMUM_REAP_AFTER_SECONDS

    def __post_init__(self) -> None:
        for name, val in (
            ("configured_capacity_lease_seconds", self.configured_capacity_lease_seconds),
            ("minimum_capacity_lease_seconds", self.minimum_capacity_lease_seconds),
            ("minimum_reap_after_seconds", self.minimum_reap_after_seconds),
        ):
            if isinstance(val, bool) or not isinstance(val, int) or val <= 0:
                raise ValueError(f"{name} must be a positive integer")
        for lane, bounds in self.lane_lease_bounds.items():
            if not isinstance(bounds, tuple) or len(bounds) != 2:
                raise ValueError(
                    f"lane_lease_bounds[{lane!r}] must be a (base_seconds, extension_seconds) tuple"
                )
            base, ext = bounds
            if (
                isinstance(base, bool)
                or isinstance(ext, bool)
                or not isinstance(base, int)
                or not isinstance(ext, int)
                or base < 0
                or ext < 0
            ):
                raise ValueError(
                    f"lane_lease_bounds[{lane!r}] values must be non-negative integers"
                )

    @property
    def capacity_lease_seconds(self) -> int:
        return max(self.configured_capacity_lease_seconds, self.minimum_capacity_lease_seconds)

    @property
    def reap_after_seconds(self) -> int:
        widest = 0
        for base, extension in self.lane_lease_bounds.values():
            widest = max(widest, base + extension)
        return max(widest, self.minimum_reap_after_seconds)

    def next_lease_expiry(self, now: datetime) -> datetime:
        return now + timedelta(seconds=self.capacity_lease_seconds)

    def is_lease_live(self, run: RunRecord, *, now: datetime) -> bool:
        """Return whether ``run`` still counts against tenant concurrency capacity."""

        if run.lease_expires_at is not None:
            return run.lease_expires_at > now
        unleased_cutoff = now - timedelta(seconds=self.capacity_lease_seconds)
        return run.created_at > unleased_cutoff

    def is_lease_lapsed(self, run: RunRecord, *, now: datetime) -> bool:
        """Return whether ``run`` has lapsed, handling NULL leases positively."""

        if run.lease_expires_at is not None:
            return run.lease_expires_at <= now
        unleased_cutoff = now - timedelta(seconds=self.capacity_lease_seconds)
        return run.created_at <= unleased_cutoff

    def is_reapable(self, run: RunRecord, *, now: datetime) -> bool:
        """Return whether ``run`` is both lease-lapsed and past the reap horizon."""

        reap_cutoff = now - timedelta(seconds=self.reap_after_seconds)
        return self.is_lease_lapsed(run, now=now) and run.created_at <= reap_cutoff


@dataclass(frozen=True, slots=True)
class FenceProbeResult:
    """Observed database RLS posture for the outbox fence table."""

    bound_tenant_id: str | None
    rls_active: bool
    vendor: str = "postgresql"


class FenceProbe(Protocol):
    """Read-only probe returning current tenant GUC and table RLS state."""

    def __call__(
        self,
        *,
        tenant_id: str,
        using: str,
        table_name: str,
        guc_name: str,
    ) -> FenceProbeResult: ...


class OutboxFenceReader(Protocol):
    """Port returning a mapping of ``run_id -> list[outbox_row_summary]`` for live work."""

    def __call__(self, *, tenant_id: str, using: str) -> dict[str, list[dict[str, Any]]]: ...


class RunStore(Protocol):
    """Port for listing candidate running runs and terminalizing one run."""

    def list_running_runs(
        self,
        *,
        tenant_id: str,
        using: str,
        limit: int,
    ) -> Sequence[RunRecord]: ...

    def terminalize_run(
        self,
        *,
        run: RunRecord,
        reason: str,
        now: datetime,
        using: str,
    ) -> int: ...


@dataclass
class ReapReport:
    """Auditable report of one reap pass for one tenant."""

    tenant_id: str = ""
    scanned: int = 0
    reaped: int = 0
    steps_terminalized: int = 0
    reaped_runs: list[dict[str, Any]] = field(default_factory=list)
    held_back: list[dict[str, Any]] = field(default_factory=list)
    tenant_bound: bool = False
    tenant_guc_bound: bool = False
    tenant_bind_error: str = ""
    settle_failed: list[dict[str, Any]] = field(default_factory=list)

    def as_payload(self) -> dict[str, Any]:
        return {
            "tenant_id": self.tenant_id,
            "tenant_bound": self.tenant_bound,
            "tenant_guc_bound": self.tenant_guc_bound,
            "tenant_bind_error": self.tenant_bind_error,
            "scanned": self.scanned,
            "reaped": self.reaped,
            "steps_terminalized": self.steps_terminalized,
            "reaped_runs": list(self.reaped_runs),
            "held_back": list(self.held_back),
            "held_back_count": len(self.held_back),
            "settle_failed": list(self.settle_failed),
            "settle_failed_count": len(self.settle_failed),
        }


def default_fence_probe(
    *,
    tenant_id: str,
    using: str,
    table_name: str,
    guc_name: str,
) -> FenceProbeResult:
    """Query PostgreSQL for the active tenant GUC and ``row_security_active`` posture."""

    connection = connections[using]
    if connection.vendor != "postgresql":
        return FenceProbeResult(bound_tenant_id=None, rls_active=False, vendor=connection.vendor)
    with connection.cursor() as cursor:
        cursor.execute(
            "SELECT current_setting(%s, true), "
            "CASE WHEN to_regclass(%s) IS NULL THEN false "
            "ELSE row_security_active(to_regclass(%s)) END",
            [guc_name, table_name, table_name],
        )
        bound_tenant, fence_rls_active = cursor.fetchone()
    return FenceProbeResult(
        bound_tenant_id=str(bound_tenant) if bound_tenant is not None else None,
        rls_active=bool(fence_rls_active),
        vendor=connection.vendor,
    )


def verify_rls_fence(
    *,
    tenant_id: object,
    using: str = "default",
    table_name: str = DEFAULT_OUTBOX_FENCE_TABLE,
    guc_name: str = DEFAULT_TENANT_GUC,
    probe: FenceProbe = default_fence_probe,
) -> tuple[bool, str]:
    """Read-only verification that the outbox fence cannot silently hide tenant rows.

    Returns ``(guc_bound, blind_reason)``. ``blind_reason`` is empty when the
    fence is trustworthy: either the database is non-PostgreSQL, RLS is inactive
    on the fence table for this connection role, or ``guc_name`` is bound to
    ``tenant_id``. Fails closed on probe errors.
    """

    normalized_tenant = validate_tenant_id(tenant_id)
    try:
        result = probe(
            tenant_id=normalized_tenant,
            using=using,
            table_name=table_name,
            guc_name=guc_name,
        )
    except Exception as exc:
        return False, f"could not verify tenant scope: {type(exc).__name__}: {exc}"

    if result.vendor != "postgresql":
        return False, ""

    guc_bound = str(result.bound_tenant_id or "") == normalized_tenant
    if guc_bound or not result.rls_active:
        return guc_bound, ""
    return False, (
        f"{guc_name} is not bound to {normalized_tenant!r} on alias {using!r} while "
        f"row-level security is active on {table_name}: the outbox fence would "
        "report live queued work as absent"
    )


def default_outbox_fence_reader(
    *,
    tenant_id: str,
    using: str,
    run_id_from_entry: Callable[[OutboxEntry], str | None] | None = None,
) -> dict[str, list[dict[str, Any]]]:
    """Read all non-terminal :class:`OutboxEntry` rows owned by runs for ``tenant_id``.

    Status-only on purpose: ``PENDING``, ``RELEASED``, ``RUNNING``, and
    ``RETRY_PENDING`` all pin their owning run even when no lease is currently
    held (for example, a ``RETRY_PENDING`` row waiting in backoff).
    """

    def _extract_run_id(entry: OutboxEntry) -> str | None:
        if run_id_from_entry is not None:
            return run_id_from_entry(entry)
        if isinstance(entry.authority_ref, Mapping):
            raw = entry.authority_ref.get("authority_id")
            if raw:
                return str(raw)
        if isinstance(entry.payload, Mapping):
            raw = entry.payload.get("run_id")
            if raw:
                return str(raw)
        return None

    rows = OutboxEntry.objects.using(using).filter(
        tenant_id=tenant_id,
        status__in=NON_TERMINAL_OUTBOX_STATUSES,
    )
    pinned: dict[str, list[dict[str, Any]]] = {}
    for entry in rows:
        run_id = _extract_run_id(entry)
        if not run_id:
            continue
        pinned.setdefault(run_id, []).append(
            {
                "row_id": str(entry.id),
                "status": str(entry.status),
                "task_name": str(entry.task_name),
            }
        )
    return pinned


def reap_stale_runs_for_tenant(
    *,
    tenant_id: object,
    run_store: RunStore,
    policy: DualHorizonPolicy | None = None,
    limit: int = DEFAULT_REAP_LIMIT,
    apply: bool = False,
    using: str = "default",
    outbox_fence_reader: OutboxFenceReader = default_outbox_fence_reader,
    fence_probe: FenceProbe = default_fence_probe,
    fence_table: str = DEFAULT_OUTBOX_FENCE_TABLE,
    guc_name: str = DEFAULT_TENANT_GUC,
    tenant_scope_unit: Callable[[str, str], AbstractContextManager[Any]] | None = None,
    now: datetime | None = None,
) -> ReapReport:
    """Reap abandoned running runs for one tenant behind a verified outbox fence."""

    if not isinstance(using, str) or not using.strip():
        raise ValueError("using must name a database alias")
    normalized_tenant = validate_tenant_id(tenant_id)
    bounded_limit = max(1, min(int(limit or DEFAULT_REAP_LIMIT), MAX_REAP_LIMIT))
    active_policy = policy or DualHorizonPolicy()
    observed_at = now or timezone.now()
    report = ReapReport(tenant_id=normalized_tenant)

    scope_cm = (
        tenant_scope_unit(normalized_tenant, using)
        if tenant_scope_unit is not None
        else nullcontext()
    )

    try:
        with scope_cm, transaction.atomic(using=using):
            guc_bound, blind_reason = verify_rls_fence(
                tenant_id=normalized_tenant,
                using=using,
                table_name=fence_table,
                guc_name=guc_name,
                probe=fence_probe,
            )
            if blind_reason:
                raise TenantScopeRefusedError(blind_reason)

            report.tenant_guc_bound = guc_bound
            report.tenant_bound = True

            pinned = outbox_fence_reader(tenant_id=normalized_tenant, using=using)
            running_runs = sorted(
                run_store.list_running_runs(
                    tenant_id=normalized_tenant,
                    using=using,
                    limit=bounded_limit,
                ),
                key=lambda item: (item.created_at, item.run_id),
            )
            candidates = [
                run for run in running_runs if active_policy.is_reapable(run, now=observed_at)
            ][:bounded_limit]
            report.scanned = len(candidates)

            claimed: list[RunRecord] = []
            for run in candidates:
                if run.run_id in pinned:
                    report.held_back.append(
                        {
                            "run_id": run.run_id,
                            "run_key": run.run_key,
                            "created_at": run.created_at.isoformat(),
                            "reason": "bound_outbox_work_not_terminal",
                            "outbox_rows": pinned[run.run_id],
                        }
                    )
                    continue
                claimed.append(run)
                report.reaped_runs.append(
                    {
                        "run_id": run.run_id,
                        "run_key": run.run_key,
                        "current_step": run.current_step,
                        "created_at": run.created_at.isoformat(),
                        "lease_expires_at": (
                            run.lease_expires_at.isoformat() if run.lease_expires_at else None
                        ),
                    }
                )

            if not apply:
                return report

            for run in claimed:
                try:
                    with transaction.atomic(using=using):
                        steps = run_store.terminalize_run(
                            run=run,
                            reason=LEASE_EXPIRED_TERMINAL_REASON,
                            now=observed_at,
                            using=using,
                        )
                        report.steps_terminalized += int(steps)
                        report.reaped += 1
                except Exception as exc:
                    report.settle_failed.append(
                        {
                            "run_id": run.run_id,
                            "run_key": run.run_key,
                            "error": f"{type(exc).__name__}: {exc}",
                        }
                    )
                    logger.exception(
                        "run_reaper_settle_failed tenant=%s run=%s",
                        normalized_tenant,
                        run.run_id,
                    )
    except TenantScopeRefusedError as exc:
        report.tenant_bound = False
        report.tenant_guc_bound = False
        report.tenant_bind_error = str(exc) or "tenant scope verification failed"
        report.scanned = 0
        report.reaped = 0
        report.steps_terminalized = 0
        report.reaped_runs = []
        report.held_back = []
        report.settle_failed = []
        logger.warning(
            "run_reaper_tenant_scope_refused tenant=%s alias=%s reason=%s",
            normalized_tenant,
            using,
            report.tenant_bind_error,
        )

    return report


def reap_stale_runs(
    *,
    tenant_ids: Iterable[object],
    run_store: RunStore,
    policy: DualHorizonPolicy | None = None,
    limit: int = DEFAULT_REAP_LIMIT,
    apply: bool = False,
    using: str = "default",
    outbox_fence_reader: OutboxFenceReader = default_outbox_fence_reader,
    fence_probe: FenceProbe = default_fence_probe,
    fence_table: str = DEFAULT_OUTBOX_FENCE_TABLE,
    guc_name: str = DEFAULT_TENANT_GUC,
    tenant_scope_unit: Callable[[str, str], AbstractContextManager[Any]] | None = None,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Reap stale runs across tenants and return an aggregate report."""

    active_policy = policy or DualHorizonPolicy()
    reports = [
        reap_stale_runs_for_tenant(
            tenant_id=tid,
            run_store=run_store,
            policy=active_policy,
            limit=limit,
            apply=apply,
            using=using,
            outbox_fence_reader=outbox_fence_reader,
            fence_probe=fence_probe,
            fence_table=fence_table,
            guc_name=guc_name,
            tenant_scope_unit=tenant_scope_unit,
            now=now,
        )
        for tid in tenant_ids
    ]
    return {
        "apply": bool(apply),
        "capacity_lease_seconds": active_policy.capacity_lease_seconds,
        "reap_after_seconds": active_policy.reap_after_seconds,
        "scanned": sum(r.scanned for r in reports),
        "reaped": sum(r.reaped for r in reports),
        "steps_terminalized": sum(r.steps_terminalized for r in reports),
        "held_back_count": sum(len(r.held_back) for r in reports),
        "tenant_bind_failures": sum(1 for r in reports if not r.tenant_bound),
        "settle_failed_count": sum(len(r.settle_failed) for r in reports),
        "tenants": [r.as_payload() for r in reports],
    }
