import json
import re
from urllib.parse import parse_qsl

from integration_platform.application.ports import PollResult
from integration_platform.domain.errors import (
    PermanentError,
    PlatformError,
    RetryableError,
    Unauthorized,
)
from integration_platform.domain.events import ChangeEvent
from integration_platform.infrastructure.connectors.polling import cursor_window, parse_timestamp

EVENT = re.compile(r"ONCRM(DEAL|LEAD|COMPANY|CONTACT)(ADD|UPDATE|DELETE)")


def unpack(headers, body):
    content_type = headers.get("content-type", "").partition(";")[0].strip().lower()
    try:
        if content_type == "application/json":
            data = json.loads(body)
            auth = data.get("auth", {})
            return data.get("event"), data.get("ts"), auth.get("application_token"), (
                data.get("data", {}).get("FIELDS", {})
            )
        if content_type != "application/x-www-form-urlencoded":
            raise PlatformError("Unsupported webhook content type")
        pairs = dict(parse_qsl(body.decode("utf-8"), max_num_fields=1024, errors="strict"))
        fields = {key[13:-1]: value for key, value in pairs.items()
                  if key.startswith("data[FIELDS][") and key.endswith("]")}
        return pairs.get("event"), pairs.get("ts"), pairs.get("auth[application_token]"), fields
    except (AttributeError, UnicodeError, ValueError):
        raise PlatformError("Malformed Bitrix24 webhook") from None


class BitrixTriggers:
    def __init__(self, client):
        self.client = client

    def authenticate(self, headers, body, config, connection):
        from hmac import compare_digest

        if connection["type"] != "bitrix24":
            raise Unauthorized("Invalid webhook connection")
        _, _, token, _ = unpack(headers, body)
        secrets = connection["secrets"]
        expected = (secrets["application_tokens"].get(config.token_ref)
                    if config.token_ref else secrets.get("application_token"))
        if not expected or not isinstance(token, str) or not compare_digest(
            expected.encode(), token.encode()
        ):
            raise Unauthorized("Invalid webhook application token")

    def parse(self, headers, body, config):
        event, sent_at, _, fields = unpack(headers, body)
        if not isinstance(event, str):
            raise PlatformError("Missing Bitrix24 event name")
        name = event.upper()
        match = EVENT.fullmatch(name)
        if name not in {item.upper() for item in config.events}:
            return []
        if not match or not isinstance(fields, dict) or not fields.get("ID"):
            raise PlatformError("Invalid Bitrix24 event or entity ID")
        try:
            # Standard outgoing webhooks omit DATE_MODIFY. Their ts describes delivery.
            stamp = parse_timestamp(fields["DATE_MODIFY"]) if fields.get("DATE_MODIFY") else None
            payload = {key: fields[key] for key in ("ID", "DATE_MODIFY", "MODIFY_BY_ID")
                       if key in fields}
            if sent_at is not None:
                payload["event_id"] = f"{name}:{sent_at}"
            return [ChangeEvent(
                source_connection=config.connection, entity_type=match[1].lower(),
                entity_id=str(fields["ID"]), changed_at=stamp,
                author_id=author(fields), event_name=name, payload=payload,
            )]
        except RetryableError:
            raise PlatformError("Invalid Bitrix24 modification time") from None

    async def poll(self, config, connection, cursor, started):
        high, lower = cursor_window(cursor, started, config)
        events = []
        offset = 0
        for _ in range(1000):
            result = await self.client.call(connection, f"crm.{config.entity}.list", {
                "ORDER": {"DATE_MODIFY": "ASC", "ID": "ASC"},
                "FILTER": {">DATE_MODIFY": lower.isoformat()},
                "SELECT": ["ID", "DATE_MODIFY", "MODIFY_BY_ID"],
                "start": offset,
            })
            for item in result["result"]:
                changed = parse_timestamp(item["DATE_MODIFY"])
                high = max(high, changed)
                events.append(ChangeEvent(
                    source_connection=config.connection, entity_type=config.entity,
                    entity_id=str(item["ID"]), changed_at=changed, author_id=author(item),
                    event_name="modified", payload=item,
                ))
            following = result.get("next")
            if following is None:
                return PollResult(events, {"watermark": high.isoformat()})
            if not isinstance(following, int) or following <= offset:
                raise RetryableError("Bitrix24 returned an invalid page offset")
            offset = following
        raise PermanentError("Bitrix24 poll exceeded the page limit")


def author(fields):
    value = fields.get("MODIFY_BY_ID")
    return str(value) if value is not None else None
