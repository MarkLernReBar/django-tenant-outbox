"""Tests for the raw broker DLQ reconciler and live-vs-expired lease recovery."""

from __future__ import annotations

import logging
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from django.db import transaction

from django_tenant_outbox.contracts import (
    MAX_ATTEMPTS,
    WorkLane,
    WorkStatus,
    canonical_request_hash,
)
from django_tenant_outbox.dlq_reconciler import (
    DLQ_NOT_PROVISIONED,
    LANE_HEADER,
    OUTBOX_REF_HEADER,
    TASK_NAME_HEADER,
    TENANT_ID_HEADER,
    OutboxFenceLostError,
    QueueResolutionError,
    ReadyEnvelope,
    TenantDbBinding,
    clear_unprovisioned_warnings,
    fenced_live_lease_rearm,
    reconcile_all_dlqs,
    reconcile_dlq,
)
from django_tenant_outbox.enqueue import enqueue_work
from django_tenant_outbox.models import OutboxEntry

UTC = UTC


class FakeQueueClient:
    """In-memory raw SQS-like queue client for deterministic offline testing."""

    def __init__(
        self,
        *,
        queues: dict[str, list[dict[str, Any]]] | None = None,
        resolve_errors: dict[str, Exception] | None = None,
    ) -> None:
        self.queues: dict[str, list[dict[str, Any]]] = {
            k: list(v) for k, v in (queues or {}).items()
        }
        self.resolve_errors = dict(resolve_errors or {})
        self.deleted: list[tuple[str, str]] = []

    def get_queue_url(self, *, QueueName: str) -> Mapping[str, Any]:
        if QueueName in self.resolve_errors:
            raise self.resolve_errors[QueueName]
        if QueueName not in self.queues:
            raise QueueResolutionError("AWS.SimpleQueueService.NonExistentQueue")
        return {"QueueUrl": f"https://queue.local/{QueueName}"}

    def receive_message(
        self,
        *,
        QueueUrl: str,
        MaxNumberOfMessages: int,
        MessageAttributeNames: list[str],
    ) -> Mapping[str, Any]:
        name = QueueUrl.rsplit("/", 1)[-1]
        bucket = self.queues[name]
        batch = bucket[:MaxNumberOfMessages]
        del bucket[:MaxNumberOfMessages]
        return {"Messages": batch}

    def delete_message(self, *, QueueUrl: str, ReceiptHandle: str) -> Any:
        self.deleted.append((QueueUrl, ReceiptHandle))
        return {}

    def get_queue_attributes(
        self,
        *,
        QueueUrl: str,
        AttributeNames: list[str],
    ) -> Mapping[str, Any]:
        name = QueueUrl.rsplit("/", 1)[-1]
        return {"Attributes": {"ApproximateNumberOfMessages": str(len(self.queues[name]))}}


def _msg(receipt: str, **attrs: str) -> dict[str, Any]:
    return {
        "ReceiptHandle": receipt,
        "MessageAttributes": {k: {"StringValue": v} for k, v in attrs.items()},
    }


@pytest.mark.django_db
class TestDlqReconciler:
    def setup_method(self) -> None:
        clear_unprovisioned_warnings()

    def test_unprovisioned_dlq_skips_and_dedups_warning_per_physical_queue(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        client = FakeQueueClient(
            resolve_errors={
                "prod-default-dlq": QueueResolutionError("AccessDenied"),
                "stage-default-dlq": QueueResolutionError("NonExistentQueue"),
            }
        )
        with caplog.at_level(logging.DEBUG, logger="django_tenant_outbox.dlq_reconciler"):
            first = reconcile_dlq(
                dlq_key="default",
                queue_name="default-dlq",
                queue_name_prefix="prod-",
                queue_client=client,
            )
            second = reconcile_dlq(
                dlq_key="default",
                queue_name="default-dlq",
                queue_name_prefix="prod-",
                queue_client=client,
            )
            # Same logical dlq_key, different physical prefix => fresh WARNING.
            third = reconcile_dlq(
                dlq_key="default",
                queue_name="default-dlq",
                queue_name_prefix="stage-",
                queue_client=client,
            )

        assert first.skipped == DLQ_NOT_PROVISIONED
        assert first.skipped_error_code == "AccessDenied"
        assert second.skipped == DLQ_NOT_PROVISIONED
        assert third.skipped_error_code == "NonExistentQueue"

        warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
        debugs = [r for r in caplog.records if r.levelno == logging.DEBUG]
        assert len(warnings) == 2
        assert len(debugs) == 1

    def test_unexpected_resolution_error_propagates(self) -> None:
        client = FakeQueueClient(
            resolve_errors={"default-dlq": QueueResolutionError("InternalError")}
        )
        with pytest.raises(QueueResolutionError, match="InternalError"):
            reconcile_dlq(dlq_key="default", queue_name="default-dlq", queue_client=client)

    def test_dead_ready_envelopes_requeue_valid_and_discard_interactive_at_error(
        self, tenant_id: str, caplog: pytest.LogCaptureFixture
    ) -> None:
        published: list[tuple[ReadyEnvelope, str | None]] = []
        client = FakeQueueClient(
            queues={
                "ready-dlq": [
                    _msg("r-valid", **{TENANT_ID_HEADER: tenant_id, LANE_HEADER: "default"}),
                    _msg(
                        "r-interactive",
                        **{TENANT_ID_HEADER: tenant_id, LANE_HEADER: "interactive"},
                    ),
                    _msg("r-bad", **{TENANT_ID_HEADER: tenant_id, LANE_HEADER: "bogus"}),
                ]
            }
        )
        with caplog.at_level(logging.WARNING, logger="django_tenant_outbox.dlq_reconciler"):
            result = reconcile_dlq(
                dlq_key="ready",
                queue_name="ready-dlq",
                queue_client=client,
                ready_publisher=lambda env, db_reference=None: published.append(
                    (env, db_reference)
                ),
                tenant_resolver=lambda _tid: TenantDbBinding(
                    using="default",
                    db_reference="shard-7",
                ),
            )

        assert result.scanned == 3
        assert result.requeued == 1
        assert result.noop == 2
        assert published == [(ReadyEnvelope(tenant_id=tenant_id, lane=WorkLane.DEFAULT), "shard-7")]
        # All three messages deleted so poison interactive/malformed envelopes never wedge the DLQ.
        assert len(client.deleted) == 3
        assert any(r.levelno == logging.ERROR for r in caplog.records)

    def test_dead_tickets_separate_expired_lease_recovery_from_live_lease(
        self, tenant_id: str
    ) -> None:
        now = datetime(2026, 6, 15, 12, 0, tzinfo=UTC)
        with transaction.atomic():
            expired_running = enqueue_work(
                tenant_id=tenant_id,
                task_name="jobs.send",
                request_hash=canonical_request_hash({"n": 1}),
            )
            live_running = enqueue_work(
                tenant_id=tenant_id,
                task_name="jobs.send",
                request_hash=canonical_request_hash({"n": 2}),
            )
            expired_released = enqueue_work(
                tenant_id=tenant_id,
                task_name="jobs.send",
                request_hash=canonical_request_hash({"n": 3}),
            )
            exhausted_running = enqueue_work(
                tenant_id=tenant_id,
                task_name="jobs.send",
                request_hash=canonical_request_hash({"n": 4}),
            )

        OutboxEntry.objects.filter(pk=expired_running.pk).update(
            status=WorkStatus.RUNNING,
            lease_expires_at=now - timedelta(seconds=10),
        )
        OutboxEntry.objects.filter(pk=live_running.pk).update(
            status=WorkStatus.RUNNING,
            lease_expires_at=now + timedelta(seconds=60),
        )
        OutboxEntry.objects.filter(pk=expired_released.pk).update(
            status=WorkStatus.RELEASED,
            lease_expires_at=now - timedelta(seconds=5),
        )
        OutboxEntry.objects.filter(pk=exhausted_running.pk).update(
            status=WorkStatus.RUNNING,
            attempt_count=MAX_ATTEMPTS - 1,
            lease_expires_at=now - timedelta(seconds=1),
        )

        client = FakeQueueClient(
            queues={
                "work-dlq": [
                    _msg(
                        "h1",
                        **{
                            OUTBOX_REF_HEADER: str(expired_running.id),
                            TENANT_ID_HEADER: tenant_id,
                            TASK_NAME_HEADER: "jobs.send",
                        },
                    ),
                    _msg(
                        "h2",
                        **{
                            OUTBOX_REF_HEADER: str(live_running.id),
                            TENANT_ID_HEADER: tenant_id,
                            TASK_NAME_HEADER: "jobs.send",
                        },
                    ),
                    _msg(
                        "h3",
                        **{
                            OUTBOX_REF_HEADER: str(expired_released.id),
                            TENANT_ID_HEADER: tenant_id,
                            TASK_NAME_HEADER: "jobs.send",
                        },
                    ),
                    _msg(
                        "h4",
                        **{
                            OUTBOX_REF_HEADER: str(exhausted_running.id),
                            TENANT_ID_HEADER: tenant_id,
                            TASK_NAME_HEADER: "jobs.send",
                        },
                    ),
                ]
            }
        )

        result = reconcile_dlq(
            dlq_key="work",
            queue_name="work-dlq",
            queue_client=client,
            now=now,
        )

        assert result.scanned == 4
        assert result.rearmed == 1
        assert result.poisoned == 1
        assert result.reset_to_pending == 1
        assert result.noop == 1

        expired_running.refresh_from_db()
        live_running.refresh_from_db()
        expired_released.refresh_from_db()
        exhausted_running.refresh_from_db()

        assert expired_running.status == WorkStatus.RETRY_PENDING
        assert expired_running.attempt_count == 1
        assert live_running.status == WorkStatus.RUNNING  # untouched while live
        assert expired_released.status == WorkStatus.PENDING
        assert exhausted_running.status == WorkStatus.POISONED
        assert exhausted_running.attempt_count == MAX_ATTEMPTS

    def test_fenced_live_lease_rearm_succeeds_only_while_lease_is_valid(
        self, tenant_id: str
    ) -> None:
        now = datetime(2026, 6, 15, 12, 0, tzinfo=UTC)
        with transaction.atomic():
            live = enqueue_work(
                tenant_id=tenant_id,
                task_name="jobs.send",
                request_hash=canonical_request_hash({"k": "live"}),
            )
            expired = enqueue_work(
                tenant_id=tenant_id,
                task_name="jobs.send",
                request_hash=canonical_request_hash({"k": "expired"}),
            )

        OutboxEntry.objects.filter(pk=live.pk).update(
            status=WorkStatus.RUNNING,
            lease_expires_at=now + timedelta(seconds=30),
        )
        OutboxEntry.objects.filter(pk=expired.pk).update(
            status=WorkStatus.RUNNING,
            lease_expires_at=now - timedelta(seconds=1),
        )

        # Expired lease MUST raise OutboxFenceLostError under live-lease rearm.
        with pytest.raises(OutboxFenceLostError):
            fenced_live_lease_rearm(
                outbox_ref=expired.id,
                tenant_id=tenant_id,
                safe_error_code="provider_timeout",
                now=now,
            )

        # Valid live lease succeeds cleanly and clears lease.
        new_status = fenced_live_lease_rearm(
            outbox_ref=live.id,
            tenant_id=tenant_id,
            safe_error_code="provider_timeout",
            retry_available_at=now + timedelta(seconds=15),
            now=now,
        )
        assert new_status == WorkStatus.RETRY_PENDING.value
        live.refresh_from_db()
        assert live.status == WorkStatus.RETRY_PENDING
        assert live.attempt_count == 1
        assert live.safe_error_code == "provider_timeout"
        assert live.lease_expires_at is None

    def test_transient_tenant_bind_failure_defers_without_deleting_message(
        self, tenant_id: str
    ) -> None:
        client = FakeQueueClient(
            queues={
                "work-dlq": [
                    _msg(
                        "h-defer",
                        **{
                            OUTBOX_REF_HEADER: "11111111-1111-1111-1111-111111111111",
                            TENANT_ID_HEADER: tenant_id,
                            TASK_NAME_HEADER: "jobs.send",
                        },
                    )
                ]
            }
        )
        result = reconcile_dlq(
            dlq_key="work",
            queue_name="work-dlq",
            queue_client=client,
            tenant_resolver=lambda _tid: None,
        )
        assert result.deferred == 1
        assert client.deleted == []

    def test_reconcile_all_dlqs_spans_multiple_profiles(self, tenant_id: str) -> None:
        published: list[ReadyEnvelope] = []
        client = FakeQueueClient(
            queues={
                "ready-dlq": [
                    _msg("h1", **{TENANT_ID_HEADER: tenant_id, LANE_HEADER: "email"})
                ]
            }
        )
        results = reconcile_all_dlqs(
            dlq_profiles={"ready": "ready-dlq", "missing": "missing-dlq"},
            queue_client=client,
            ready_publisher=lambda env, db_reference=None: published.append(env),
        )
        assert results["ready"].requeued == 1
        assert results["missing"].skipped == DLQ_NOT_PROVISIONED
        assert len(published) == 1
