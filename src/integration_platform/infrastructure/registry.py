from integration_platform.application.registry import Registry
from integration_platform.infrastructure import retry
from integration_platform.infrastructure.connectors import core


def build_registry() -> Registry:
    registry = Registry()
    registry.retries.update(exponential=retry.exponential, fixed=retry.fixed, none=retry.none)
    core.register(registry)
    return registry
