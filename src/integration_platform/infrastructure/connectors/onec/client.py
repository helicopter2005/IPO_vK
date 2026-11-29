from uuid import UUID

from integration_platform.domain.errors import PermanentError, RetryableError
from integration_platform.infrastructure.connectors.network import object_body, request, safe_url


def entity_path(entity_set, value):
    try:
        key = UUID(str(value))
    except ValueError:
        raise PermanentError("1C entity ID must be a GUID") from None
    return f"{entity_set}(guid'{key}')"


class OneCClient:
    def __init__(self, http):
        self.http = http

    async def call(self, connection, method, path="", *, params=None, json=None):
        if connection["type"] != "onec":
            raise PermanentError("OData node requires a onec connection")
        base = safe_url(connection["config"]["base_url"])
        url = safe_url(str(base).rstrip("/") + "/" + path)
        secrets = connection["secrets"]
        return await request(self.http, method, url, auth=(secrets["username"], secrets["password"]),
                             params={"$format": "json", **(params or {})}, json=json)

    async def objects(self, connection, entity_set, params):
        response = await self.call(connection, "GET", entity_set, params=params)
        items = object_body(response).get("value")
        if not isinstance(items, list) or not all(isinstance(item, dict) for item in items):
            raise RetryableError("Unexpected 1C collection response")
        return items
