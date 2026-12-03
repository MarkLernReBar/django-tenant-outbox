# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project
adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.1.0] - 2026-12-03

First public release.

### Added

- **Atomic admission.** `enqueue_work` writes the outbox row inside the caller's
  `transaction.atomic()` and refuses to run outside one
  (`EnqueueOutsideTransactionError`). Admission is idempotent on
  `(tenant_id, request_hash)`: replaying the same request returns the existing
  row, and a *different* request under a live hash raises
  `RequestHashCollisionError` instead of aliasing two intentions.
- **Policy-decoupled pre-effect authority.** `BoundEffectAuthority` travels
  opaquely on the row; policy owners register validators and finalizers against
  an authority `kind`. Validators run *before* the provider call, against a
  `PreEffectAuthorityContext` reconstructed from admitted row data rather than
  from caller arguments. The infrastructure imports no domain models.
- **Fail-closed authority seam.** A row whose authority `kind` has no registered
  validator raises `MissingAuthorityValidator` and the provider is never called.
  Absence of a check is never treated as permission.
- **Two-phase effect-once.** `EffectReservation` (written before the call) and
  `EffectReceipt` (written after acknowledgement) separate "about to call" from
  "provider acknowledged". A reservation with no receipt is reconciled on the
  next attempt, not reported as success. `derive_idempotency_key` derives the key
  from the outbox reference alone, so every retry offers the provider the same
  key. Conflicting receipts raise `ReceiptReconciliationConflict`; evidence is
  never overwritten.
- **Bounded, tenant-fair sweep.** `sweep_tenants` drains round-robin, one bounded
  batch per tenant per round, so one tenant's backlog cannot starve the rest.
  `claim_due_entries` takes a lease; `recover_expired_leases` re-arms or poisons
  abandoned rows; `reconcile_dead_letters` closes poisoned rows whose external
  effect is provably complete and leaves everything else for a human.
- **Immutable admission envelope.** `OutboxEntryQuerySet.update()` and
  `bulk_update()` raise `ImmutableAdmissionError` when an admitted field is in
  the write set, and `OutboxEntry.save()` validates the envelope on first write.
- **Typing.** Ships `py.typed` and a PEP 561 `package-data` declaration;
  `mypy src --ignore-missing-imports` is clean.
- **CI.** GitHub Actions matrix across Python 3.11-3.14 and Django 4.2 / 5.2 /
  6.0, running ruff, mypy, pytest, `makemigrations --check --dry-run`, the
  end-to-end demo, and a wheel build.

### Known limits

- Providers must honor an idempotency key. The package cannot make a
  non-idempotent provider exactly-once, and it does not claim to.
- The package ships no task decorators or scheduler. Running the sweep is the
  application's job.

[0.1.0]: https://github.com/MarkLernReBar/django-tenant-outbox/releases/tag/v0.1.0
