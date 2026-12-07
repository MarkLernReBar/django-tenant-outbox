# django-tenant-outbox

**Eliminate double-charges, revoked-mandate sends, and orphaned side effects in multi-tenant Django when workers crash between external API calls and database commits.**

`django-tenant-outbox` separates atomic admission, policy-decoupled pre-effect authority validation, and two-phase effect-once idempotency reservation for Python 3.11+ and Django 4.2 to 6.0 with zero required broker dependencies.

[![CI](https://github.com/MarkLernReBar/django-tenant-outbox/actions/workflows/ci.yml/badge.svg)](https://github.com/MarkLernReBar/django-tenant-outbox/actions/workflows/ci.yml)
![Python 3.11+](https://img.shields.io/badge/python-3.11%2B-blue)
![Tests: 77 passed](https://img.shields.io/badge/tests-77%20passed-brightgreen)
![Dependencies: Django 4.2+](https://img.shields.io/badge/deps-Django%204.2%2B-blue)
[![License: MIT](https://img.shields.io/badge/license-MIT-lightgrey)](LICENSE)

![django-tenant-outbox demo](assets/demo.gif)

[Watch full-resolution MP4](assets/demo.mp4)

## Why standard approaches break

| Failure mode | What naive setups do | What django-tenant-outbox guarantees mechanically |
| --- | --- | --- |
| Crash between domain write and queue push | Call `task.delay()` outside the DB transaction. A rollback fires an orphaned side effect, or a crash drops the job permanently. | `enqueue_work` refuses to run outside `transaction.atomic()` (`EnqueueOutsideTransactionError`) and deduplicates on `(tenant_id, request_hash)`, raising `RequestHashCollisionError` on mismatched reuse. |
| Mandate or approval revoked after enqueue | Check permissions only at enqueue time, or pull domain policy tables into queue infrastructure where checks drift or skip silently. | Runs the registered pre-effect authority validator right before the provider call against a DB-reconstructed `PreEffectAuthorityContext`. Revoked mandates abort via `AuthorityDenied` at 0 external calls, and unregistered kinds fail closed (`MissingAuthorityValidator`). |
| Worker crashes after API call and before DB commit | Call Stripe or an email API and mark the row `done` afterward. A crash in that window causes the retry to charge or send twice. | Reserves `EffectReservation` with `derive_idempotency_key(outbox_ref)` (`sha256` of `{"outbox_ref": "<uuid>"}`) before calling the provider. A reservation without an `EffectReceipt` is never treated as success. Retry replays the exact key so the provider reconciles its prior execution, and a confirmed receipt suppresses further calls. |
| Concurrent workers racing on one row | Hold a DB lock across the external HTTP call, stalling connection pools, or race unchecked and overwrite prior receipts. | Never locks the database across the provider call. Enforces `(tenant_id, effect_kind, idempotency_key)` uniqueness and conditional receipt writes. Conflicting receipts raise `ReceiptReconciliationConflict` without overwriting evidence. |
| Noisy tenant starvation and blind DLQ replays | Drain the oldest rows globally and blindly replay poisoned rows. One tenant's spike starves every other tenant, and DLQ retries duplicate completed work. | `sweep_tenants` drains round-robin with bounded per-tenant batches. `reconcile_dead_letters` closes poisoned rows only when a confirmed `EffectReceipt` exists, and `reconcile_dlq` reconciles raw broker DLQ messages by separating expired-lease recovery from live-lease fenced rearm. |
| Duplicate schedule ticks and silent RLS empty reads | Hand-roll cron hashes per job and proceed when a connection carries the wrong tenant scope. Duplicate ticks collide or double-enqueue, and blind RLS queries look like zero rows. | `PeriodicCadence` crosses `HashPeriod` and `DueWindow` (`fixed_bucket`, `hourly_from_offset`, `daily_at_hour`, `weekly_at`) to collapse duplicate ticks onto deterministic request hashes. `admit_due_rows_for_tenant` shards deterministically, locks via 64-bit advisory keys, and raises `TenantScopeConflict` on scope mismatch. |
| Abandoned runs wedging capacity or killed mid-flight | Count stale runs against concurrency forever, or reap runs aggressively while queued outbox rows are still live. | `DualHorizonPolicy` separates reversible capacity expiry from irreversible reap horizons, and `reap_stale_runs_for_tenant` holds back runs owning live outbox work behind a self-verifying RLS fence (`verify_rls_fence`). |

## Verify in 30 seconds

Run the offline demo and test suite with zero external broker, zero API keys, and a throwaway SQLite database created by the script:

```bash
git clone https://github.com/MarkLernReBar/django-tenant-outbox.git
cd django-tenant-outbox
python3 -m pip install -e ".[dev]"

# End-to-end proof: real Django migrations, revoked-mandate abort at 0 calls,
# and simulated mid-crash retry reconciliation with 1 provider execution
PYTHONPATH=src python3 examples/demo.py

# Full test, lint, type-check, and migration-sync gates
pytest -q
ruff check src tests examples
mypy src --ignore-missing-imports
PYTHONPATH=src python3 -m django makemigrations --check --dry-run --settings=tests.settings
```

Captured output from `PYTHONPATH=src python3 examples/demo.py`:

```text
--- Scenario 1: pre-effect authority denial ---
admitted outbox entry 1c5624b9-4621-4fe4-a2f3-3d593802a8c8 (pending)
delivery refused before the provider: reason_code='mandate_revoked'
provider calls: 0   provider executions: 0   finalizer: denied
PASS: authority was checked before any external side effect

--- Scenario 2: effect-once retry reconciliation ---
admitted outbox entry 978cf656-b12e-49de-ad7f-1c7286ea2975
derived idempotency_key 967488bce97a69d1917fd71472b957d4122e3fa73010430c2dcadbb2e4101b29
attempt 1: provider executed effect 'effect-1'
attempt 1: simulated crash before committing the local receipt
local state: reservation present, receipt absent (not success)
attempt 2: provider replayed 'effect-1' under the same key
attempt 2: committed receipt for reservation b6626e05-38a8-4203-adcc-08da2b45f70c
provider calls: 2   provider executions: 1
PASS: retry reconciled without double-executing
attempt 3: local receipt replayed, provider not called
PASS: a confirmed receipt suppresses further calls

outbox entries stored: 2
effect receipts stored: 1
DEMO OK
```

## Architecture

Admission commits with your domain write, authority runs before any network call, and effect reservation precedes the provider call so a crash between the provider response and local commit reconciles cleanly on retry.

```mermaid
flowchart LR
    DT["Domain Tx<br/>order write + enqueue_work"] --> OE["OutboxEntry<br/>tenant_id, request_hash, authority_ref"]
    OE --> PEA{"Pre-Effect Authority<br/>Validator"}
    PEA -->|"denied, or no validator registered"| FC["Fail closed<br/>provider never called"]
    PEA -->|"allowed"| ER["EffectReservation<br/>sha256(outbox_ref) key"]
    ER --> P["Provider<br/>honors idempotency_key"]
    P -->|"acknowledged"| RC["EffectReceipt<br/>reconcile on crash"]
    P -.->|"crash before local commit"| ER
    RC -->|"confirmed receipt exists"| SUP["Replay suppressed<br/>provider not called again"]
    RC -->|"row poisoned, effect unproven"| DLQ["reconcile_dead_letters<br/>close if proven, else human review"]
```

### 1. Atomic admission scoped from the first write

`enqueue_work` requires an active `transaction.atomic()` block and writes the `OutboxEntry` on the same connection as your domain change so rollbacks leave zero orphan rows. Admission is idempotent on `(tenant_id, request_hash)`, returning the existing row for identical retries and raising `RequestHashCollisionError` when a different intention reuses an active hash. Tenancy is an opaque `tenant_id` string with no foreign key to application models.

```python
from django.db import transaction
from django_tenant_outbox import canonical_request_hash, enqueue_work

with transaction.atomic():
    order = Order.objects.create(...)  # your domain write
    enqueue_work(                      # commits or rolls back with the domain write
        tenant_id=order.tenant_id,
        task_name="orders.charge",
        request_hash=canonical_request_hash({"order": str(order.id)}),
        payload={"order_id": str(order.id)},
    )
```

### 2. Policy-decoupled pre-effect authority

The outbox stores an opaque `BoundEffectAuthority` payload without importing your policy models. Each policy owner registers a pre-effect validator and post-effect finalizer once per authority `kind` at startup:

```python
from django_tenant_outbox import (
    AuthorityDenied,
    register_post_effect_authority_finalizer,
    register_pre_effect_authority_validator,
)

def validate_mandate(context):
    mandate = Mandate.objects.get(
        pk=context.authority_id,
        tenant_id=context.tenant_id,
    )
    if mandate.version != context.authority_version:
        raise AuthorityDenied(reason_code="mandate_superseded")

def close_mandate_lineage(context, outcome):
    Mandate.objects.filter(pk=context.authority_id).update(last_outcome=outcome.value)

register_pre_effect_authority_validator("mandate", validate_mandate)
register_post_effect_authority_finalizer("mandate", close_mandate_lineage)
```

The validator receives a `PreEffectAuthorityContext` reconstructed from the admitted row (tenant, subject, authority ID and version, bound action, request hash) before any provider call runs. Raising `AuthorityDenied` aborts delivery at zero external calls, and an authority-tagged row whose `kind` has no registered validator fails closed with `MissingAuthorityValidator`.

### 3. Two-phase effect-once idempotency

External effects record in two separate tables so a local `done` flag never substitutes for remote proof:

| Phase | Model | Meaning |
| --- | --- | --- |
| Reserve | `EffectReservation` | Written before calling the provider with `idempotency_key` |
| Confirm | `EffectReceipt` | Written after the provider acknowledges the effect |

`derive_idempotency_key(outbox_ref)` hashes `{"outbox_ref": "<uuid>"}` with SHA-256 so every retry of the same outbox entry sends the identical key to the provider:

```python
from django_tenant_outbox import deliver_effect_once

receipt = deliver_effect_once(
    tenant_id=tenant_id,
    effect_kind="payments.charge",
    outbox_ref=entry.id,
    provider=charge_card,  # must honor idempotency_key
)
```

Calling `deliver_effect_once` repeatedly has three deterministic outcomes:

- **Confirmed receipt exists.** Returns the stored receipt immediately and never calls the provider again.
- **Reservation exists without a receipt.** Calls the provider again with the identical idempotency key so the provider replays its prior result, then commits the receipt locally.
- **Conflicting receipt returned.** Raises `ReceiptReconciliationConflict` and refuses to overwrite stored evidence.

Concurrency relies on the `(tenant_id, effect_kind, idempotency_key)` uniqueness constraint and conditional writes rather than holding a database lock across external network I/O.

### 4. Bounded tenant-fair sweep and DLQ reconciliation

```python
from django_tenant_outbox import recover_expired_leases, sweep_tenants

recover_expired_leases(tenant_id=tenant_id)  # re-arm or poison abandoned leases
report = sweep_tenants(tenant_ids=active_tenants, max_total=500, per_tenant_batch=20)
report.claimed     # total claimed across tenants
report.per_tenant  # {"acme": 20, "globex": 12, ...}
report.exhausted   # True when no tenant had due work left
```

`sweep_tenants` drains round-robin with one bounded batch per tenant per round so a backlog in one tenant cannot starve the others. `reconcile_dead_letters` closes a poisoned row as done only when a confirmed `EffectReceipt` keyed by that row's reference exists, and leaves every unproven row poisoned for manual review.

### 5. Raw broker DLQ reconciliation, schedule cadence algebra, sharded fan-out, and run reaping

Four port-injected modules extend the core outbox without adding broker or policy dependencies:

- `dlq_reconciler.py` reads raw broker DLQ messages through a `BrokerQueueClient` protocol. Expired `RUNNING` leases recover through `recover_expired_running_row`, live in-task retries use `fenced_live_lease_rearm` (raising `OutboxFenceLostError` after expiry), and unresolvable queues skip with `DLQ_NOT_PROVISIONED` and one `WARNING` per physical queue name per process.
- `periodic_cadence.py` crosses `HashPeriod` (`BUCKET`, `HOUR`, `DAY`, `WEEK`) with `DueWindow` (`ALWAYS`, `OFFSET_THRESHOLD`). `fixed_bucket` enforces `86400 % bucket_seconds == 0`, while `hourly_from_offset`, `daily_at_hour`, and `weekly_at` collapse duplicate ticks onto deterministic SHA-256 request hashes.
- `fanout.py` partitions tenants deterministically with SHA-256 (`tenant_shard_index`), serializes per-tenant admission with signed 64-bit advisory lock keys (`derive_advisory_lock_key`), raises `TenantScopeConflict` on mismatched RLS scopes instead of reading zero rows, and fans in post-commit wakeups per lane.
- `run_reaper.py` separates reversible capacity lease expiry from irreversible reap horizons (`DualHorizonPolicy`), holds back any run owning non-terminal outbox rows (`PENDING`, `RELEASED`, `RUNNING`, `RETRY_PENDING`), and refuses the pass whenever `verify_rls_fence` detects an unbound PostgreSQL RLS fence.

## Install and Django setup

Requires Python 3.11+ and Django 4.2+ (tested in CI on Python 3.11 to 3.14 and Django 4.2, 5.2, and 6.0). Celery is optional and the package ships no task decorators so broker wiring stays in application code.

```bash
pip install "git+https://github.com/MarkLernReBar/django-tenant-outbox.git"
# optional celery extra:
pip install "django-tenant-outbox[celery] @ git+https://github.com/MarkLernReBar/django-tenant-outbox.git"
```

Add the app to `INSTALLED_APPS` and run migrations:

```python
INSTALLED_APPS = [
    ...,
    "django_tenant_outbox",
]
```

```bash
python manage.py migrate django_tenant_outbox
```

See [docs/architecture.md](docs/architecture.md) for the outbox lifecycle, authority seam, and effect-once state transitions, and [SECURITY.md](SECURITY.md) for the security policy.

## Explicit non-goals

- **Does not call providers for you.** You supply a callable that honors an idempotency key. If a provider does not support idempotency keys, no outbox can make it exactly-once.
- **Does not dictate lanes or schedulers.** Lanes are generic routing labels, and invoking the sweep remains your scheduler's job.
- **Does not own your policy tables.** The package calls the validator you register with a reconstructed `PreEffectAuthorityContext`.

## Layout

```text
src/django_tenant_outbox/
  contracts.py         # canonical hashing, lanes, statuses, BoundEffectAuthority, context types
  models.py            # OutboxEntry, EffectReservation, EffectReceipt
  enqueue.py           # atomic admission inside transaction.atomic()
  authority.py         # fail-closed pre-effect validator and post-effect finalizer registry
  effect_once.py       # two-phase reserve, provider call, and receipt reconciliation
  sweep.py             # bounded claim, tenant-fair drain, lease recovery, receipt DLQ reconciler
  dlq_reconciler.py    # raw broker DLQ reconciler, expired vs live-lease rearm, warning dedup
  periodic_cadence.py  # HashPeriod x DueWindow schedule algebra and request-hash collapse
  fanout.py            # SHA-256 tenant sharding, advisory lock keys, TenantScopeConflict guard
  run_reaper.py        # dual-horizon lease reaper, outbox pin fence, self-verifying RLS check
examples/demo.py       # runnable offline demonstration on temporary SQLite
docs/architecture.md
SECURITY.md
```

<!-- PORTFOLIO_STACK_START -->
## Part of the Proof-Carrying Agents stack

This repository belongs to **Layer 2. Zero-secret security, streams, and verified actions** in Mark Lerner's open-source [Proof-Carrying Agents portfolio](https://github.com/MarkLernReBar). Every repository replaces prompt guesswork with a mechanical check you can verify offline.

| Repository | Mechanical guarantee |
| --- | --- |
| [outbound-claim-guard](https://github.com/MarkLernReBar/outbound-claim-guard) | Zero-LLM fail-closed prompt-leak and span-based numeric claim-grounding firewall for AI outbound copy |
| [crm-effect-dag](https://github.com/MarkLernReBar/crm-effect-dag) | Compile-approve-execute DAG planner for multi-object CRM mutations with leases, schema-tolerant batching, and zero-PII readbacks |
| [agent-mandate-gateway](https://github.com/MarkLernReBar/agent-mandate-gateway) | Bounded autonomous-agent pilot mandates, unforgeable capability gateway, cursor-pinned discovery, and two-phase usage accounting |
| [webhook-floor-auth](https://github.com/MarkLernReBar/webhook-floor-auth) | Zero-dependency downgrade-proof multi-scheme webhook signature verifier with monotonic security floors |
| [federated-tenant-auth-edge](https://github.com/MarkLernReBar/federated-tenant-auth-edge) | Unicode-proven federated SSO domain admission, host-tenant anti-loop pinning, and pure custom-auth MFA state machine |
| [mcp-grant-proxy](https://github.com/MarkLernReBar/mcp-grant-proxy) | Zero-secret multi-tenant stdio MCP proxy with single-use HMAC grants and 3D pre-flight cost reservation |
| [tool-refusal-boundary](https://github.com/MarkLernReBar/tool-refusal-boundary) | Zero-echo structural tool validation refusals and Unicode 15.1 secret admission |
| [agui-replay-ledger](https://github.com/MarkLernReBar/agui-replay-ledger) | HMAC-signed resume cursors and hash-chained SQLite AG-UI stream ledger |
| **django-tenant-outbox** (this repo) | Multi-tenant Django outbox with pre-effect authority, two-phase idempotency, DLQ reconciliation, cadence algebra, and RLS reaping |
| [verified-agent-actions](https://github.com/MarkLernReBar/verified-agent-actions) | SHA-256 pinned approved copy and closed-loop destination readback verification |
| [slack-agent-surface](https://github.com/MarkLernReBar/slack-agent-surface) | Zero-dep TypeScript Slack Block Kit validator, double-tap firewall, and session streaming |
| [scene-cue-video](https://github.com/MarkLernReBar/scene-cue-video) | Contract-bound narrated video scene prop resolver, TTS cue alignment, and TypeScript offscreen measurement runtime |

Explore all 6 layers and the complete 50-repository architecture map on the [MarkLernReBar profile](https://github.com/MarkLernReBar).
<!-- PORTFOLIO_STACK_END -->

## License

MIT. See [LICENSE](LICENSE).
