from typing import Annotated, Any, Literal

from pydantic import BaseModel, Field

from integration_platform.application.ports import (
    ConnectionType,
    NodeCategory,
    NodeResult,
    NodeType,
)
from integration_platform.domain.errors import PermanentError
from integration_platform.infrastructure.connectors.network import (
    UrlConnectionConfig,
    request,
    safe_url,
    same_origin,
)


class HttpSecrets(BaseModel, extra="forbid"):
    headers: dict[str, str] = Field(default_factory=dict)


class RequestConfig(BaseModel, extra="forbid"):
    method: Literal["GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"] = "GET"
    url: str
    connection: str | None = None
    headers: dict[str, str] = Field(default_factory=dict)
    query: dict[str, Any] = Field(default_factory=dict)
    body: Any = None
    timeout_seconds: float = Field(default=30, gt=0, le=300)
    expected_statuses: list[Annotated[int, Field(ge=200, le=499)]] | None = None


def register(registry, client):
    async def check(connection):
        url = safe_url(connection["config"]["base_url"])
        await request(client, "HEAD", url, headers=connection["secrets"]["headers"])

    async def execute(ctx, cfg):
        headers = dict(cfg.headers)
        if cfg.connection:
            connection = await ctx.connection(cfg.connection)
            if connection["type"] != "http":
                raise PermanentError("HTTP node requires an http connection")
            origin = safe_url(connection["config"]["base_url"])
            url = safe_url(origin.join(cfg.url))
            if not same_origin(url, origin):
                raise PermanentError("Request URL does not match the connection origin")
            headers.update(connection["secrets"]["headers"])
        else:
            url = safe_url(cfg.url)
        response = await request(
            client, cfg.method, url, expected=cfg.expected_statuses, headers=headers,
            params=cfg.query, json=cfg.body, timeout=cfg.timeout_seconds,
        )
        body = None
        if response.content:
            try:
                body = response.json()
            except ValueError:
                body = response.text
        safe_headers = {key: value for key, value in response.headers.items()
                        if key.lower() not in {"authorization", "proxy-authorization",
                                               "cookie", "set-cookie"}}
        return NodeResult(output={"status": response.status_code, "headers": safe_headers, "body": body})

    registry.connections["http"] = ConnectionType(UrlConnectionConfig, HttpSecrets, check)
    registry.register_node(NodeType("http.request", NodeCategory.ACTION, RequestConfig, execute))
