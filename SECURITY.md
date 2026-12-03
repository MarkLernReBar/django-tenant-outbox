# Security

## Reporting a vulnerability

Report suspected vulnerabilities privately through GitHub's
[security advisories](https://github.com/MarkLernReBar/django-tenant-outbox/security/advisories/new)
rather than a public issue. Include the package version, a minimal
reproduction, and the impact you believe it has. Expect an acknowledgement
within five working days.

## Security model

`django-tenant-outbox` sits between a domain transaction and an external
provider call. The properties below are the ones an adopter is entitled to rely
on. Each is enforced in code, not by convention.

### 1. Admitted fields are immutable

The admission envelope -- `tenant_id`, `task_name`, `lane`, `payload`,
`authority_ref`, `subject`, `request_hash`, `priority`, `idempotency_key` -- is
written once, inside the caller's transaction, and never rewritten in place.

- `OutboxEntryQuerySet.update()` and `bulk_update()` raise
  `ImmutableAdmissionError` when any of those fields is in the write set. This
  closes the bulk path, which bypasses `Model.save()`.
- `OutboxEntry.save()` runs `full_clean()` on first write, so a row cannot be
  admitted with an unvalidated envelope. `authority_ref` must be a well-formed
  `BoundEffectAuthority` payload whose `request_hash` matches the row's.
- Lifecycle columns (`status`, `attempt_count`, leases, timestamps) are the only
  fields the package mutates after admission. Their shape is enforced by
  database check constraints (`attempt_count` non-negative and capped,
  `running` requires a lease, `lane` and `status` within the declared choices).

Consequence: the authority binding a row carries at delivery time is the one
that was admitted. Code that can reach the queue tables cannot re-point a row at
a different authority, tenant, or payload after admission.

### 2. The authority seam fails closed

A row carrying a `BoundEffectAuthority` is delivered only if a validator is
registered for its `kind`. If none is registered, delivery raises
`MissingAuthorityValidator` and the provider is never called. Absence of a check
is never treated as permission.

A validator that raises `AuthorityDenied` also stops the call. The validator
receives a `PreEffectAuthorityContext` reconstructed from admitted row data --
tenant, acting subject, authority id and version, bound action, request hash --
not the arguments a caller passed to the delivery function. A forged argument
therefore cannot widen the authority under which the effect runs.

`AuthorityError` is the common base of the fail-closed family, so a caller can
treat "I may not act" and "I did not check" with the same handler and neither is
confused with success.

### 3. Tenant scoping

- `tenant_id` is an opaque, normalized string (non-blank, at most 64
  characters). It is stored on every outbox row, reservation, and receipt.
- Effect-once identity is unique per `(tenant_id, effect_kind,
  idempotency_key)`. Two tenants may use the same idempotency key without
  colliding, and one tenant cannot suppress, claim, or observe another tenant's
  effect.
- Admission identity is unique per `(tenant_id, request_hash)`, so a request
  hash replayed by a different tenant is a separate row rather than a collision.
- Delivery, receipt lookup, lease recovery, and claiming all take an explicit
  `tenant_id` and filter on it; `sweep_tenants` takes an explicit list of tenant
  ids. Single-row transitions (`mark_done`, `mark_attempt_failed`) address the
  row by its UUID primary key, which is globally unique and not tenant-guessable.
- The sweep is round-robin per tenant, so a single tenant's backlog cannot
  consume the whole batch and starve the others.

### 4. Out of scope

- **Caller authentication.** The package does not authenticate or authorize
  callers. Whoever can call `enqueue_work` can admit work; that boundary belongs
  to the application.
- **At-rest confidentiality.** `payload` and `authority_ref` are stored as
  ordinary JSON. Treat the queue tables with the same care as any other
  application table holding business data.
- **Non-idempotent providers.** If the provider ignores the idempotency key,
  duplicate effects remain possible. The package will not report a success it
  cannot prove, but it cannot manufacture a guarantee the provider does not
  offer.
