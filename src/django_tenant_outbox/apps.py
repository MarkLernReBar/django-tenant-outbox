from django.apps import AppConfig


class DjangoTenantOutboxConfig(AppConfig):
    name = "django_tenant_outbox"
    label = "django_tenant_outbox"
    verbose_name = "Django Tenant Outbox"
    default_auto_field = "django.db.models.BigAutoField"
