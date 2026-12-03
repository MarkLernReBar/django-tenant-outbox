from __future__ import annotations

import uuid

import pytest

from django_tenant_outbox.contracts import (
    BoundEffectAuthority,
    canonical_json,
    canonical_request_hash,
    validate_authority_payload,
    validate_request_hash,
    validate_task_name,
    validate_tenant_id,
)


def test_canonical_json_is_key_order_independent() -> None:
    assert canonical_json({"b": 1, "a": [2, 3]}) == canonical_json({"a": [2, 3], "b": 1})
    assert canonical_json({"b": 1, "a": 2}) == '{"a":2,"b":1}'


def test_canonical_json_rejects_non_json_values() -> None:
    with pytest.raises(TypeError):
        canonical_json({"bad": object()})
    with pytest.raises(ValueError):
        canonical_json({"bad": float("nan")})


def test_canonical_request_hash_is_stable_and_validated() -> None:
    digest = canonical_request_hash({"task": "send", "n": 1})
    assert digest == canonical_request_hash({"n": 1, "task": "send"})
    assert validate_request_hash(digest) == digest
    with pytest.raises(ValueError):
        validate_request_hash(digest.upper())
    with pytest.raises(ValueError):
        validate_request_hash("not-a-hash")


@pytest.mark.parametrize(
    "task_name",
    ["send_email", "docs.render_pdf", "a", "ns:task-1"],
)
def test_validate_task_name_accepts_identifiers(task_name: str) -> None:
    assert validate_task_name(task_name) == task_name


@pytest.mark.parametrize("task_name", ["1bad", "has space", "", "x/y"])
def test_validate_task_name_rejects_bad_names(task_name: str) -> None:
    with pytest.raises((TypeError, ValueError)):
        validate_task_name(task_name)


def test_validate_tenant_id_normalizes_and_bounds() -> None:
    assert validate_tenant_id("  acme  ") == "acme"
    with pytest.raises(ValueError):
        validate_tenant_id("")
    with pytest.raises(ValueError):
        validate_tenant_id("x" * 65)


def test_bound_authority_round_trips_through_payload() -> None:
    authority = BoundEffectAuthority(
        kind="approval",
        authority_id=uuid.uuid4(),
        authority_version=2,
        action_key="email.send",
        action_version=1,
        request_hash=canonical_request_hash({"n": 1}),
    )
    payload = authority.to_payload()
    assert validate_authority_payload(payload) == payload
    assert BoundEffectAuthority.from_payload(payload) == authority


def test_bound_authority_rejects_unknown_fields() -> None:
    payload = BoundEffectAuthority(
        kind="approval",
        authority_id=uuid.uuid4(),
        authority_version=1,
        action_key="email.send",
        action_version=1,
        request_hash=canonical_request_hash({"n": 1}),
    ).to_payload()
    payload["extra"] = True
    with pytest.raises(ValueError):
        validate_authority_payload(payload)
