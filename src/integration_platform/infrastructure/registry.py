from httpx import AsyncClient

from integration_platform.application.registry import Registry
from integration_platform.infrastructure import loop_guards, retry
from integration_platform.infrastructure.connectors import bitrix24, core, http, onec


def build_registry(client: AsyncClient) -> Registry:
    registry = Registry()
    registry.retries.update(exponential=retry.exponential, fixed=retry.fixed, none=retry.none)
    core.register(registry)
    http.register(registry, client)
    bitrix24.register(registry, client)
    onec.register(registry, client)
    loop_guards.register(registry)
    return registry
