import math
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime

import httpx
from pydantic import AnyHttpUrl, BaseModel, Field, field_validator

from integration_platform.domain.errors import PermanentError, RetryableError


class ConnectionConfig(BaseModel, extra="forbid"):
    integration_user_id: str | None = None
    max_concurrency: int = Field(default=1, ge=1, le=100)


class UrlConnectionConfig(ConnectionConfig):
    base_url: AnyHttpUrl

    @field_validator("base_url")
    @classmethod
    def validate_url(cls, url):
        if url.username or url.password or url.query or url.fragment:
            raise ValueError("Use a base URL without credentials, query or fragment")
        return url


def retry_after(value: str | None) -> float:
    if not value:
        return 0
    try:
        seconds = float(value)
    except ValueError:
        try:
            stamp = parsedate_to_datetime(value)
            seconds = (stamp.astimezone(UTC) - datetime.now(UTC)).total_seconds()
        except (ValueError, TypeError, OverflowError):
            return 0
    return min(max(0, seconds), 30 * 86400) if math.isfinite(seconds) else 0


async def request(client, method, url, *, expected=None, **kwargs):
    try:
        response = await client.request(method, url, **kwargs)
    except (httpx.InvalidURL, httpx.UnsupportedProtocol, httpx.LocalProtocolError):
        raise PermanentError("Invalid HTTP request configuration") from None
    except httpx.TransportError:
        raise RetryableError("External HTTP transport failed") from None
    if response.status_code == 429 or response.status_code >= 500:
        raise RetryableError(f"External service returned HTTP {response.status_code}",
                             retry_after(response.headers.get("Retry-After")))
    if not (response.is_success if expected is None else response.status_code in expected):
        raise PermanentError(f"Unexpected external HTTP status {response.status_code}")
    return response


def object_body(response):
    try:
        body = response.json()
    except ValueError:
        raise RetryableError("External service returned invalid JSON") from None
    if not isinstance(body, dict):
        raise RetryableError("External service returned an unexpected JSON shape")
    return body


def safe_url(url):
    try:
        parsed = httpx.URL(str(url))
    except httpx.InvalidURL:
        raise PermanentError("Invalid HTTP URL") from None
    if parsed.scheme not in {"http", "https"} or not parsed.host or parsed.userinfo:
        raise PermanentError("Expected an absolute HTTP URL without user information")
    return parsed


def same_origin(left, right):
    return (left.scheme, left.host, left.port) == (right.scheme, right.host, right.port)
