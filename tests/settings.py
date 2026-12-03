"""Minimal Django settings used by the test suite.

Deliberately tiny: one in-memory SQLite database and the package itself. Tests
run the package's real migration, so what the test suite exercises is the same
schema an adopter installs.
"""

from __future__ import annotations

SECRET_KEY = "django-tenant-outbox-tests"
DEBUG = False

INSTALLED_APPS = [
    "django.contrib.contenttypes",
    "django.contrib.auth",
    "django_tenant_outbox",
]

DATABASES = {
    "default": {
        "ENGINE": "django.db.backends.sqlite3",
        "NAME": ":memory:",
        "TEST": {"NAME": ":memory:"},
    },
}

USE_TZ = True
TIME_ZONE = "UTC"
DEFAULT_AUTO_FIELD = "django.db.models.BigAutoField"
