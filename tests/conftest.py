"""Shared fixtures.

Every test gets a clean authority registry, so a validator or finalizer
registered in one test can never leak into another. That mirrors the real
contract: registrations are process-global and must be deterministic.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterator

import pytest

from django_tenant_outbox.authority import override_authority_registry_for_test


@pytest.fixture(autouse=True)
def isolated_authority_registry() -> Iterator[None]:
    with override_authority_registry_for_test():
        yield


@pytest.fixture
def tenant_id() -> str:
    return str(uuid.uuid4())


@pytest.fixture
def other_tenant_id() -> str:
    return str(uuid.uuid4())
