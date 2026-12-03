# Architecture

This document describes how the pieces fit and, more usefully, *why* each
boundary is where it is. The guiding constraint is that the library must be
installable into a Django project it has never seen, with no knowledge of that
project's tenant model, policy tables, or provider clients.

## 1. The outbox lifecycle

An outbox row is admitted inside the caller's transaction and then moves through
a small, explicit state machine.

```
                caller's transaction.atomic()
                          │
        domain write ─────┤
        enqueue_work ─────┤   (row written here; rolls back with the domain write)
                          ▼
                    ┌───────────┐
                    │  pending  │
                    └─────┬─────┘
                          │  release / publish (application-owned)
                    ┌─────▼─────┐
                    │ released  │
                    └─────┬─────┘
                          │  claim_due_entries()  ── lease_expires_at set
                    ┌─────▼─────┐
       ┌────────────│  running  │────────────┐
       │            └─────┬─────┘            │
       │  success         │  failure         │  lease expires
       ▼                  ▼                  ▼
  ┌─────────┐     ┌──────────────┐     (recover_expired_leases)
  │  done   │     │retry_pending │            │
  └─────────┘     └──────┬───────┘      ┌─────┴──────┐
                         │              │            │
                  attempt < MAX         │   attempt reaching MAX
                         │              │            │
                         └──── reclaim ─┘      ┌─────▼─────┐
                                               │ poisoned  │  ── DLQ
                                               └───────────┘
```

States and who may cause a transition:

| State | Entered by | Notes |
| --- | --- | --- |
| `pending` | `enqueue_work` | Default; due at `available_at`. |
| `released` | application release step | Optional intermediate state for a broker publish step. |
| `running` | `claim_due_entries` | Always carries a non-null `lease_expires_at` (DB check constraint). |
| `retry_pending` | `mark_attempt_failed`, `recover_expired_leases` | Immediately due again; attempt count incremented. |
| `done` | `mark_done`, DLQ reconciliation | Terminal success. |
| `poisoned` | attempt ceiling reached | Terminal until a human or the reconciler acts. |
| `cancelled` | application | Terminal refusal. |

Three invariants are enforced in the database rather than in Python:

* `attempt_count` is between `0` and `MAX_ATTEMPTS` (6).
* A `running` row must have a lease expiry.
* `lane` and `status` are constrained to their declared vocabularies.

The advertised admission envelope (`tenant_id`, `task_name`, `lane`, `payload`,
`subject`, `authority_ref`, `request_hash`, `priority`, `idempotency_key`) is
immutable. `OutboxEntryQuerySet.update()` and `bulk_update()` reject any attempt
to bulk-rewrite those columns; lifecycle columns remain writable.

### Why admission is tied to the caller's transaction

`enqueue_work` requires `connection.in_atomic_block`. If it were allowed to
create its own transaction, the outbox row could commit while the domain write it
describes rolled back -- producing work for something that never happened. The
check makes the atomicity structural rather than a convention, and it is why the
function refuses to autocommit.

### Tenancy representation

`tenant_id` is a `CharField(64)` with an index, not a foreign key. Consequences:

* The package has no migration dependency on an application's tenant model.
* A project can represent a tenant as a UUID, a slug, or an external account key
  without an adapter table.
* Tenant isolation is enforced by *every* query path, not by a database router
  the package cannot see. Every select and update in `sweep.py` carries
  `tenant_id`, and `claim_due_entries` matches it independently of the caller's
  ticket.

This is a deliberate trade. A real FK would let the database enforce referential
integrity and would simplify joins; it would also make the library unusable
outside projects that share its definition of a tenant. Isolation is instead a
property of the code paths, kept small enough to audit.

## 2. The pre-effect authority seam

The interesting design question is not "how do we check permission" but "who
owns the check, and when does it run".

```
       domain / policy package                       outbox package
   ┌────────────────────────────┐          ┌──────────────────────────────┐
   │ register_pre_effect_        │          │ OutboxEntry.authority_ref    │
   │   authority_validator(kind) │─────────▶│   = opaque BoundEffectAuthority
   │ register_post_effect_       │          │                              │
   │   authority_finalizer(kind) │          │ never imported by domain     │
   └──────────────┬─────────────┘          └──────────────┬───────────────┘
                  │  callback                               │ data only
                  ▼                                         ▼
   ┌───────────────────────────────────────────────────────────────────────┐
   │ validate_pre_effect_authority()                                       │
   │   reconstruct PreEffectAuthorityContext from admitted row data        │
   │   find the validator registered for authority_ref.kind                │
   │   none registered  ─▶ MissingAuthorityValidator (fail closed)         │
   │   validator raises ─▶ AuthorityDenied (provider never called)         │
   └───────────────────────────────────┬───────────────────────────────────┘
                                       ▼
                              provider call (effect)
                                       ▼
   ┌───────────────────────────────────────────────────────────────────────┐
   │ finalize_post_effect_authority(context, outcome)                      │
   │   outcome ∈ {SUCCEEDED, DENIED}  (closed catalogue)                   │
   └───────────────────────────────────────────────────────────────────────┘
```

Three properties matter:

**The context is reconstructed, not accepted.** `PreEffectAuthorityContext` is
built from the admitted row's own fields. A caller cannot pass "the tenant I
would like this to be" or "the approval I would like to cite"; the binding was
frozen at admission and is re-validated against live policy at delivery.

**Absence of a check is refusal.** If `authority_ref.kind` has no registered
validator, delivery raises `MissingAuthorityValidator`. This is the fail-closed
direction that matters: a generic worker must never infer permission from the
fact that it has no policy to consult.

**The finalizer is a closed catalogue.** `AuthorityEffectOutcome` has exactly
`SUCCEEDED` and `DENIED`. Policy owners get a durable, enumerable lifecycle
signal without the outbox handing them a raw provider result. `DENIED` is
finalized after the outbox has fenced the row, so closing a lineage cannot race
a completion.

Registration is startup-idempotent but not silently mutable: registering the same
callable twice is fine (Django app reloads); registering a *different* callable
for a kind already in use raises `DuplicateAuthorityValidator`. Authority cannot
be swapped at runtime by import order.

## 3. Effect-once state transitions

The effect-once ledger is two tables because there are genuinely two facts: a
claim and a proof.

```
                       reserve_effect()
        (tenant_id, effect_kind, idempotency_key) UNIQUE
                              │
                              ▼
                    ┌──────────────────┐
                    │  reservation:    │
                    │     reserved     │  created_at
                    └────────┬─────────┘
                             │
                    provider(idempotency_key)
                             │
              ┌──────────────┴───────────────┐
              │ receipt returned             │ no receipt / crash
              ▼                              ▼
   ┌──────────────────────┐        (stays reserved, no receipt)
   │ EffectReceipt row    │                 │
   │ reservation: confirmed│                │ redelivery
   └──────────────────────┘                 │
              │                             │
              │                    provider(idempotency_key)  ◀── same key
              │                             │
              │                    receipt committed
              ▼                             ▼
        replay returns the receipt   ┌──────────────────────┐
        (provider never called)      │  reservation:        │
                                     │    confirmed         │
                                     └──────────────────────┘
```

Key derivation:

```
idempotency_key = sha256(canonical_json({"outbox_ref": "<uuid>"}))
```

Deriving the key from the outbox reference alone -- not from the payload, a
timestamp, or randomness -- is what makes a retry the *same* request as the
attempt it reconciles. If the key changed between attempts, the provider would
have no way to recognize the duplicate and would execute twice.

Transitions and their failure modes:

| From | Trigger | To | If it fails |
| --- | --- | --- | --- |
| (none) | `reserve_effect` | `reserved` | Unique constraint makes the race safe; a loser reads the winner's row. |
| `reserved` | provider returns receipt | `confirmed` + `EffectReceipt` | `record_receipt` re-reads and raises `ReceiptReconciliationConflict` on a differing receipt. |
| `reserved` | provider returns `None` | `reserved` | `MissingProviderReceipt`; the reservation remains for a later retry. |
| `reserved` | worker crashes after provider | `reserved` | Redelivery re-calls the provider with the same key; it replays its prior success. |
| `confirmed` | `deliver_effect_once` again | `confirmed` | Replay: the provider is not called. |

Concurrency: the database is not locked across the provider call. Two workers
may call the provider concurrently with the same key, and the provider collapses
them. Locally, the `(tenant_id, effect_kind, idempotency_key)` unique constraint
picks a single reservation, and `record_receipt` uses a conditional insert plus a
re-read. This is what keeps a slow third party from holding a transaction (and
therefore a connection) open.

The distinction between "reserved" and "confirmed" is the whole point. A
reservation with no receipt is **not** success; treating it as success is exactly
how an outbox drops an effect, and treating it as a fresh effect is how an outbox
double-sends. It is a state that says "ask the provider again, with the same key".

## 4. DLQ reconciliation

Poisoned rows are not automatically retried forever. Attempts are bounded
(`MAX_ATTEMPTS`), and the terminal state is `poisoned` with a content-free
`safe_error_code` (`lease_expired`, or whatever code `mark_attempt_failed` was
given). No payload, no provider response, and no credential is copied into the
error record.

Reconciliation answers one question per poisoned row: **did the external effect
actually land, despite the local failure?**

```
      poisoned rows (bounded, oldest first)
              │
              ▼
   for each row:
     key = derive_idempotency_key(row.id)
     receipt = EffectReceipt(tenant_id=row.tenant_id,
                             effect_kind=row.task_name,
                             idempotency_key=key)
              │
      ┌───────┴────────┐
      │ found          │ not found
      ▼                ▼
   status=done      stays poisoned
   (reconciled)     (needs a human)
```

This is deliberately narrow:

* It only looks at `poisoned` rows, and only for a receipt keyed by the row's own
  reference. A receipt under a different reference does not close it.
* It never calls the provider. Reconciliation is a read of local durable
  evidence, so it is safe to run on a schedule.
* It never invents a completion. A row without a receipt is left for a human,
  because "the provider might have succeeded" is not proof.

Why this is the right shape: the failure that creates a poisoned row is often
"the provider succeeded and we could not record it". Re-running the effect risks
a duplicate. The receipt exists precisely to make that case decidable after the
fact, so the DLQ reconciler is the final consumer of the effect-once ledger.

## 5. Where the boundaries are, in one paragraph

Admission owns atomicity. Authority owns permission. Effect-once owns proof.
Sweep owns scheduling and fairness. Each can be reasoned about, tested, and
replaced without the other three knowing: `enqueue_work` does not import the
authority registry; the authority registry does not import the models; the
effect-once boundary does not import a provider; and the sweep imports only the
contracts and the effect-once read surface it needs to reconcile. That is what
makes the package generalizable beyond the project it came from.
