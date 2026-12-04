# django-tenant-outbox

A multi-tenant transactional outbox for Django that separates three things
ordinary outboxes tend to tangle together: **admitting** work, **authorizing**
it at delivery time, and **proving** the external effect happened exactly once.

```python
from django.db import transaction
from django_tenant_outbox import canonical_request_hash, enqueue_work

with transaction.atomic():
    order = Order.objects.create(...)          # your domain write
    enqueue_work(                              # commits atomically with it
        tenant_id=order.tenant_id,
        task_name="orders.charge",
        request_hash=canonical_request_hash({"order": str(order.id)}),
        payload={"order_id": str(order.id)},
    )
```


## Demo Video

[![Watch django-tenant-outbox demo](assets/demo-poster.png)](assets/demo.mp4)

*[Watch the 15-second interactive product demo (MP4)](assets/demo.mp4)*

## How it fits together

```mermaid
flowchart LR
    DT["Domain Tx<br/>order write + enqueue_work"] --> OE["OutboxEntry<br/>tenant_id · request_hash · authority_ref"]
    OE --> PEA{"Pre-Effect Authority<br/>Validator"}
    PEA -->|"denied, or no validator registered"| FC["Fail closed<br/>provider never called"]
    PEA -->|"allowed"| ER["EffectReservation<br/>idempotency_key"]
    ER --> P["Provider<br/>honors idempotency_key"]
    P -->|"acknowledged"| RC["EffectReceipt<br/>reconcile on crash"]
    P -.->|"crash before the local commit"| ER
    RC -->|"confirmed receipt exists"| SUP["Replay suppressed<br/>provider not called again"]
    RC -->|"row poisoned, effect unproven"| DLQ["reconcile_dead_letters<br/>close, or leave for a human"]
```

The admission row and the domain write commit or roll back together. The
reservation is written *before* the provider call, so a crash between the call
and the local commit is a reconciliation on the next attempt (same idempotency
key, provider replays its own prior success) rather than a silent duplicate.

## Why the usual outbox is not enough

A transactional outbox solves the lost-message problem: the intent to act is
written in the same transaction as the domain change, so the two cannot
disagree. That is necessary, but on its own it leaves two ways to get burned.

**Duplicate external effects.** The worker succeeds at the third party, then
dies before marking the row done, or the acknowledgement is lost. The next
attempt replays the work and the customer is charged twice, emailed twice, or
enrolled twice. "At least once delivery" is easy; the interesting problem is
proving that the *effect* landed once. A row status of `done` is not proof --
it is a local guess about a remote fact.

**Policy bleeding into infrastructure.** Real systems rarely admit work without
checking something first: an approval is still valid, a mandate has not been
revoked, a budget reservation is intact. The tempting shortcut is to store
whatever the row needs and let the infrastructure re-evaluate it -- which drags
domain models, tenancy plumbing, and policy tables into the queue library. The
library stops being reusable, and the check drifts away from the policy owner.
The worse failure is silent: a generic worker cannot tell "I may not act" from
"I did not check", so it acts.

There is also a quieter multi-tenant failure. A single sweep that takes the
oldest rows globally will let one noisy tenant consume the whole batch, and a
sweep that is not consistently scoped by tenant is one missing filter away from
processing someone else's work.

`django-tenant-outbox` is three small, composable answers to those three
problems.

## 1. Atomic admission, scoped from the first write

`enqueue_work` refuses to run outside the caller's `transaction.atomic()`. The
outbox row is written on the same connection and in the same transaction as the
domain change, so a rollback takes the row with it. Admission is idempotent on
`(tenant_id, request_hash)`: replaying the same request returns the existing row,
and a *different* request under a hash already in use raises instead of silently
aliasing two intentions.

Tenancy is an opaque `tenant_id` string (a UUID, a slug, a legacy account key --
the package does not care). There is no foreign key onto an application model,
which is what keeps the package installable in a project it has never met.

## 2. Policy-decoupled pre-effect authority

The outbox stores an opaque `BoundEffectAuthority` payload on the row. It never
interprets it. A policy owner registers a validator for that authority `kind`
once, at startup:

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

The validator runs *before* the provider call, against a
`PreEffectAuthorityContext` reconstructed from the admitted row -- tenant, acting
subject, authority id and version, bound action, request hash -- not from
arguments a caller could forge. A validator that raises
`AuthorityDenied` means the provider is never called. A tagged row whose kind has
no registered validator **fails closed**: the library refuses to act rather than
assuming the absence of a check is permission.

The infrastructure imports none of the policy models; the policy package imports
the library. That direction is the whole point.

## 3. Two-phase effect-once

An effect is recorded in two steps:

| Step | Model | Meaning |
| --- | --- | --- |
| Reserve | `EffectReservation` | "I am about to call the provider with this key." |
| Confirm | `EffectReceipt` | "The provider acknowledged it." |

The idempotency key is derived solely from the outbox reference:

```python
derive_idempotency_key(outbox_ref)   # sha256 of {"outbox_ref": "<uuid>"}
```

so every retry of the same intent offers the provider the *same* key.

```python
from django_tenant_outbox import deliver_effect_once

receipt = deliver_effect_once(
    tenant_id=tenant_id,
    effect_kind="payments.charge",
    outbox_ref=entry.id,
    provider=charge_card,          # must honor idempotency_key
)
```

`deliver_effect_once` is safe to call repeatedly:

* If a confirmed receipt already exists, the provider is **not** called again.
* If a reservation exists with *no* receipt, the provider is called again with
  the identical key. That is not a bug to hide: it is a worker that crashed
  between the provider call and the local commit. The provider reconciles its
  own prior success and returns the same receipt, which is then committed.
* If the provider returns a receipt that conflicts with one already stored,
  `ReceiptReconciliationConflict` is raised. Evidence is never overwritten.

The database is never locked across the provider call. Concurrency is handled by
the `(tenant_id, effect_kind, idempotency_key)` uniqueness constraint and a
conditional write, so two workers can race without either stalling on a lock.

## 4. Bounded, tenant-fair sweep and DLQ reconciliation

```python
from django_tenant_outbox import sweep_tenants, recover_expired_leases

recover_expired_leases(tenant_id=tenant_id)     # re-arm or poison abandoned rows
report = sweep_tenants(tenant_ids=active_tenants, max_total=500, per_tenant_batch=20)
report.claimed          # total claimed
report.per_tenant       # {"acme": 20, "globex": 12, ...}
report.exhausted        # True when no tenant had due work left
```

`sweep_tenants` drains round-robin, one bounded batch per tenant per round. A
tenant with a large backlog cannot take a second turn before every other tenant
has had its first, so a flood in one tenant does not starve the rest.

`reconcile_dead_letters` closes the loop on the DLQ: a poisoned row whose
external effect is provably complete -- a confirmed receipt keyed by the row's
own reference -- is closed as done rather than replayed. Everything else stays
poisoned for a human. It never invents a completion.

## Install

```sh
pip install "git+https://github.com/MarkLernReBar/django-tenant-outbox.git"
# with celery helper dependency:
pip install "django-tenant-outbox[celery] @ git+https://github.com/MarkLernReBar/django-tenant-outbox.git"
```

See [docs/architecture.md](docs/architecture.md) for the outbox lifecycle, authority seam, and effect-once state transitions.

Add the app and migrate:

```python
INSTALLED_APPS = [
    ...,
    "django_tenant_outbox",
]
```

```sh
python manage.py migrate django_tenant_outbox
```

Requires Python 3.11+, Django 4.2+. Celery is optional; the package ships no
task decorators, because wiring a broker is an application decision.

## Scope: what this package deliberately does not do

* **It does not perform provider calls for you.** You supply a callable that
  honors an idempotency key. If your provider cannot, this package cannot make
  it exactly-once, and it will not pretend otherwise.
* **It does not choose your lane vocabulary or scheduler.** Lanes are generic
  routing classes; running the sweep is your scheduler's job.
* **It does not own your authority tables.** It runs the validator you register
  and passes it a reconstructed context.

## Layout

```
src/django_tenant_outbox/
  contracts.py    # hashing, lanes/statuses, BoundEffectAuthority, context types
  models.py       # OutboxEntry, EffectReservation, EffectReceipt
  enqueue.py      # atomic admission
  authority.py    # pre-effect validator / post-effect finalizer registry
  effect_once.py  # two-phase reserve -> provider -> receipt
  sweep.py        # bounded claim, fair drain, lease recovery, DLQ reconciler
examples/demo.py  # runnable end-to-end demonstration
docs/architecture.md
```

## License

MIT (c) 2026 Mark Lerner.
