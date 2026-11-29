import asyncio

from integration_platform.domain.errors import PermanentError, RetryableError
from integration_platform.infrastructure.connectors.network import object_body, request, safe_url


class BitrixClient:
    def __init__(self, http):
        self.http = http
        self.gates = {}
        self.next_slot = {}

    async def call(self, connection, method, params):
        if connection["type"] != "bitrix24":
            raise PermanentError("Bitrix24 node requires a bitrix24 connection")
        key = connection["name"]
        async with self.gates.setdefault(key, asyncio.Lock()):
            clock = asyncio.get_running_loop().time
            await asyncio.sleep(max(0, self.next_slot.get(key, 0) - clock()))
            self.next_slot[key] = clock() + 1 / connection["config"]["requests_per_second"]
        base = safe_url(connection["secrets"]["base_url"])
        url = safe_url(str(base).rstrip("/") + "/" + method)
        response = await request(self.http, "POST", url, json=params)
        body = object_body(response)
        if body.get("error") == "QUERY_LIMIT_EXCEEDED":
            raise RetryableError("Bitrix24 request limit exceeded")
        if body.get("error"):
            raise PermanentError("Bitrix24 rejected the operation")
        if "result" not in body:
            raise RetryableError("Bitrix24 response was missing a result")
        return body
