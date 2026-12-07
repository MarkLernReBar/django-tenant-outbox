#!/usr/bin/env python3
"""End-to-end demonstration of django-tenant-outbox.

Run it with:

    PYTHONPATH=src python3 examples/demo.py

It bootstraps a throwaway Django configuration backed by a temporary SQLite
database, runs the package's real migration, and then walks two scenarios:

1. **Pre-effect authority denial.** A revoked mandate means the provider is
   never called -- the check runs before the external side effect.
2. **Effect-once retry reconciliation.** The first attempt reaches the provider
   but "crashes" before the local receipt is committed. The retry offers the
   provider the *same* idempotency key, which replays its prior success instead
   of executing a second time. The receipt is then committed locally.

The demo asserts every invariant it claims, so a regression exits non-zero.
"""

from __future__ import annotations

import os
import sys
import tempfile
import uuid
from pathlib import Path

# Allow running the file directly without an installed package.
SRC = Path(__file__).resolve().parent.parent / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

import django  # noqa: E402
from django.conf import settings  # noqa: E402


def configure_django(db_path: str) -> None:
    settings.configure(
        DEBUG=True,
        SECRET_KEY="django-tenant-outbox-demo",
        INSTALLED_APPS=["django_tenant_outbox"],
        DATABASES={
            "default": {
                "ENGINE": "django.db.backends.sqlite3",
                "NAME": db_path,
            }
        },
        USE_TZ=True,
        DEFAULT_AUTO_FIELD="django.db.models.BigAutoField",
    )
    django.setup()


class IdempotentProvider:
    """A provider that executes once per idempotency key and replays afterwards."""

    def __init__(self) -> None:
        self.calls: list[str] = []
        self.executions = 0
        self._effects: dict[str, dict] = {}

    def __call__(self, *, idempotency_key: str) -> dict:
        self.calls.append(idempotency_key)
        if idempotency_key not in self._effects:
            self.executions += 1
            self._effects[idempotency_key] = {
                "provider_id": f"effect-{self.executions}",
                "status": "settled",
            }
        return self._effects[idempotency_key]


def main() -> int:
    with tempfile.TemporaryDirectory(prefix="dto-demo-") as tmp:
        configure_django(os.path.join(tmp, "demo.sqlite3"))

        # Imports below require a configured, ready Django app registry.
        from django.core.management import call_command
        from django.db import transaction

        from django_tenant_outbox import (
            AuthorityDenied,
            AuthorityEffectOutcome,
            BoundEffectAuthority,
            canonical_request_hash,
            deliver_effect_once,
            derive_idempotency_key,
            enqueue_work,
            get_receipt,
            register_post_effect_authority_finalizer,
            register_pre_effect_authority_validator,
            reserve_effect,
        )
        from django_tenant_outbox.models import EffectReceipt, OutboxEntry

        call_command("migrate", run_syncdb=True, verbosity=0)

        print("=" * 72)
        print("django-tenant-outbox demo")
        print("=" * 72)

        tenant_id = str(uuid.uuid4())
        print(f"\ntenant_id: {tenant_id}")

        # ---------------------------------------------------------------- #
        # Policy-owned authority callbacks. The outbox never imports these
        # tables; the policy package registers callbacks against a kind.
        # ---------------------------------------------------------------- #
        mandates: dict[uuid.UUID, dict] = {}
        finalized: list[tuple[str, str]] = []

        def validate_mandate(context) -> None:
            mandate = mandates.get(context.authority_id)
            if mandate is None:
                raise AuthorityDenied(reason_code="mandate_unknown")
            if mandate["version"] != context.authority_version:
                raise AuthorityDenied(reason_code="mandate_superseded")
            if mandate["revoked"]:
                raise AuthorityDenied(reason_code="mandate_revoked")

        def finalize_mandate(context, outcome: AuthorityEffectOutcome) -> None:
            finalized.append((context.action_key, outcome.value))

        register_pre_effect_authority_validator("mandate", validate_mandate)
        register_post_effect_authority_finalizer("mandate", finalize_mandate)

        # ================================================================ #
        # Scenario 1: pre-effect authority denial
        # ================================================================ #
        print("\n--- Scenario 1: pre-effect authority denial ---")
        revoked_id = uuid.uuid4()
        mandates[revoked_id] = {"version": 1, "revoked": True}
        revoked_hash = canonical_request_hash({"order": "A-1001"})
        revoked_authority = BoundEffectAuthority(
            kind="mandate",
            authority_id=revoked_id,
            authority_version=1,
            action_key="payments.charge",
            action_version=1,
            request_hash=revoked_hash,
        )

        with transaction.atomic():
            denied_entry = enqueue_work(
                tenant_id=tenant_id,
                task_name="payments.charge",
                request_hash=revoked_hash,
                payload={"amount_cents": 2500},
                subject="user:17",
                authority_ref=revoked_authority,
            )
        print(f"admitted outbox entry {denied_entry.id} (pending)")

        provider = IdempotentProvider()
        try:
            deliver_effect_once(
                tenant_id=tenant_id,
                effect_kind="payments.charge",
                outbox_ref=denied_entry.id,
                provider=provider,
                subject="user:17",
                authority_ref=denied_entry.authority_ref,
            )
        except AuthorityDenied as exc:
            print(f"delivery refused before the provider: reason_code={exc.reason_code!r}")
        else:
            raise AssertionError("a revoked mandate must be denied")

        assert provider.calls == [], "the provider must not be called on denial"
        assert provider.executions == 0
        assert finalized == [("payments.charge", "denied")]
        print("provider calls: 0   provider executions: 0   finalizer: denied")
        print("PASS: authority was checked before any external side effect")

        # ================================================================ #
        # Scenario 2: effect-once retry reconciliation
        # ================================================================ #
        print("\n--- Scenario 2: effect-once retry reconciliation ---")
        active_id = uuid.uuid4()
        mandates[active_id] = {"version": 3, "revoked": False}
        active_hash = canonical_request_hash({"order": "A-1002"})
        active_authority = BoundEffectAuthority(
            kind="mandate",
            authority_id=active_id,
            authority_version=3,
            action_key="payments.charge",
            action_version=1,
            request_hash=active_hash,
        )

        with transaction.atomic():
            live_entry = enqueue_work(
                tenant_id=tenant_id,
                task_name="payments.charge",
                request_hash=active_hash,
                payload={"amount_cents": 2500},
                subject="user:17",
                authority_ref=active_authority,
            )
        outbox_ref = live_entry.id
        key = derive_idempotency_key(outbox_ref)
        print(f"admitted outbox entry {outbox_ref}")
        print(f"derived idempotency_key {key}")

        # Phase one: reserve, then reach the provider ... and crash before the
        # receipt is committed locally. The reservation is left with no receipt.
        created, reservation = reserve_effect(
            tenant_id=tenant_id,
            effect_kind="payments.charge",
            outbox_ref=outbox_ref,
        )
        assert created is True
        first_receipt = provider(idempotency_key=key)
        print(f"attempt 1: provider executed effect {first_receipt['provider_id']!r}")
        print("attempt 1: simulated crash before committing the local receipt")

        assert get_receipt(
            tenant_id=tenant_id,
            effect_kind="payments.charge",
            idempotency_key=key,
        ) is None
        assert EffectReceipt.objects.count() == 0
        assert provider.executions == 1
        print("local state: reservation present, receipt absent (not success)")

        # Phase two: redelivery. The same key goes to the provider, which replays
        # its prior success; the receipt is then committed.
        reconciled = deliver_effect_once(
            tenant_id=tenant_id,
            effect_kind="payments.charge",
            outbox_ref=outbox_ref,
            provider=provider,
            subject="user:17",
            authority_ref=live_entry.authority_ref,
        )
        print(f"attempt 2: provider replayed {reconciled['provider_id']!r} under the same key")
        print(f"attempt 2: committed receipt for reservation {reservation.id}")

        assert reconciled == first_receipt
        assert provider.executions == 1, "the retry must not double-execute"
        assert provider.calls == [key, key], "the retry asks with the identical key"
        assert EffectReceipt.objects.filter(reservation=reservation).count() == 1
        assert ("payments.charge", "succeeded") in finalized
        print(f"provider calls: {len(provider.calls)}   provider executions: {provider.executions}")
        print("PASS: retry reconciled without double-executing")

        # A third delivery is a pure replay: the provider is not called again.
        calls_before = len(provider.calls)
        replay = deliver_effect_once(
            tenant_id=tenant_id,
            effect_kind="payments.charge",
            outbox_ref=outbox_ref,
            provider=provider,
            subject="user:17",
            authority_ref=live_entry.authority_ref,
        )
        assert replay == first_receipt
        assert len(provider.calls) == calls_before
        print("attempt 3: local receipt replayed, provider not called")
        print("PASS: a confirmed receipt suppresses further calls")

        # ================================================================ #
        # Scenario 3: periodic cadence collapse and sharded fan-out
        # ================================================================ #
        print("\n--- Scenario 3: periodic cadence collapse and sharded fan-out ---")
        from datetime import UTC, datetime, timedelta

        from django_tenant_outbox import (
            DualHorizonPolicy,
            DueRowAdmission,
            FenceProbeResult,
            PeriodicCadence,
            RunRecord,
            WorkLane,
            admit_due_rows_for_tenant,
            reap_stale_runs_for_tenant,
            tenant_shard_index,
        )

        daily_cadence = PeriodicCadence.daily_at_hour(6)
        tick_a = datetime(2026, 6, 15, 6, 10, tzinfo=UTC)
        tick_b = datetime(2026, 6, 15, 11, 45, tzinfo=UTC)
        hash_a = daily_cadence.build_request_hash(
            family="billing.daily", tenant_id=tenant_id, at=tick_a
        )
        hash_b = daily_cadence.build_request_hash(
            family="billing.daily", tenant_id=tenant_id, at=tick_b
        )
        assert hash_a == hash_b, "duplicate daily ticks must collapse to one request hash"

        shard = tenant_shard_index(tenant_id, shard_count=8)
        published_envelopes: list[str] = []
        fanout_result = admit_due_rows_for_tenant(
            tenant_id=tenant_id,
            due_rows=lambda _tid, _using: [
                DueRowAdmission(
                    task_name="billing.daily",
                    lane=WorkLane.DEFAULT,
                    payload={"mode": "summary"},
                    available_at=tick_a,
                    request_hash=hash_a,
                ),
                DueRowAdmission(
                    task_name="billing.daily",
                    lane=WorkLane.DEFAULT,
                    payload={"mode": "summary"},
                    available_at=tick_b,
                    request_hash=hash_b,
                ),
            ],
            ready_publisher=lambda env, db_reference=None: published_envelopes.append(
                f"{env.tenant_id}:{env.lane.value}"
            ),
            clock=lambda: tick_b,
        )
        assert fanout_result.admitted == 1
        assert fanout_result.duplicate == 1
        assert fanout_result.immediate_published == 1
        print(
            f"shard={shard}/8   admitted={fanout_result.admitted}   "
            f"duplicate={fanout_result.duplicate}   envelopes={len(published_envelopes)}"
        )
        print("PASS: duplicate ticks collapsed and fanned in to 1 ready envelope")

        # ================================================================ #
        # Scenario 4: dual-horizon run reaper refuses blind RLS fences
        # ================================================================ #
        print("\n--- Scenario 4: dual-horizon run reaper with RLS fence verification ---")
        now_reap = datetime(2026, 6, 16, 12, 0, tzinfo=UTC)
        stale_run = RunRecord(
            run_id=str(uuid.uuid4()),
            tenant_id=tenant_id,
            run_key="billing.sync",
            created_at=now_reap - timedelta(hours=18),
            lease_expires_at=now_reap - timedelta(hours=17),
        )

        class _DemoStore:
            def __init__(self) -> None:
                self.reaped: list[str] = []

            def list_running_runs(self, *, tenant_id: str, using: str, limit: int):
                return [stale_run]

            def terminalize_run(self, *, run: RunRecord, reason: str, now: datetime, using: str):
                self.reaped.append(run.run_id)
                return 1

        store = _DemoStore()
        refused = reap_stale_runs_for_tenant(
            tenant_id=tenant_id,
            run_store=store,
            policy=DualHorizonPolicy(),
            apply=True,
            fence_probe=lambda **_: FenceProbeResult(bound_tenant_id=None, rls_active=True),
            now=now_reap,
        )
        assert refused.tenant_bound is False and refused.reaped == 0
        print(f"blind RLS fence refused pass: reaped={refused.reaped}")

        verified = reap_stale_runs_for_tenant(
            tenant_id=tenant_id,
            run_store=store,
            policy=DualHorizonPolicy(),
            apply=True,
            fence_probe=lambda **_: FenceProbeResult(bound_tenant_id=tenant_id, rls_active=True),
            now=now_reap,
        )
        assert verified.tenant_bound is True and verified.reaped == 1
        print(f"verified RLS fence reaped stale run: reaped={verified.reaped}")
        print("PASS: dual-horizon reaper enforces fail-closed RLS fence")

        # ---------------------------------------------------------------- #
        print("\n" + "=" * 72)
        print(f"outbox entries stored: {OutboxEntry.objects.count()}")
        print(f"effect receipts stored: {EffectReceipt.objects.count()}")
        print("DEMO OK")
        print("=" * 72)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
