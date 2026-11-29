import hashlib
import json
from datetime import timedelta
from secrets import token_urlsafe
from uuid import UUID, uuid4

from pydantic import ValidationError

from integration_platform.application.ports import (
    Clock,
    ExpressionEvaluator,
    Record,
    SecretCipher,
    Store,
)
from integration_platform.application.registry import Registry
from integration_platform.application.validation import validate
from integration_platform.domain.errors import Conflict, InvalidFlow, NotFound, PlatformError
from integration_platform.domain.flow import FlowDefinition


async def required(store: Store, table: str, *, lock: bool = False, **where: object) -> Record:
    row = await store.find(table, lock=lock, **where)
    if row is None:
        raise NotFound("Resource not found")
    return row


class Management:
    def __init__(self, registry: Registry, evaluator: ExpressionEvaluator,
                 cipher: SecretCipher, clock: Clock) -> None:
        self.registry = registry
        self.evaluator = evaluator
        self.cipher = cipher
        self.clock = clock

    def validate(self, raw: Record) -> Record:
        try:
            flow = FlowDefinition.model_validate(raw)
        except ValidationError as error:
            return {"plan": None, "issues": [
                {"code": "invalid_definition", "message": f"{item['loc']}: {item['msg']}"}
                for item in error.errors(include_input=False, include_context=False)
            ]}
        plan, issues = validate(flow, self.registry, self.evaluator)
        return {"plan": plan.model_dump(mode="json", by_alias=True) if plan else None,
                "issues": [issue.model_dump(exclude_none=True) for issue in issues]}

    async def save(self, store: Store, raw: Record, description: str | None,
                   flow_id: UUID | None = None) -> Record:
        values = {"name": raw.get("name") if isinstance(raw.get("name"), str) else "Untitled",
                  "description": description, "draft": raw, "updated_at": self.clock()}
        if flow_id is None:
            flow_id = uuid4()
            await store.insert("flows", {"id": flow_id, **values})
        else:
            await required(store, "flows", id=flow_id, lock=True)
            await store.update("flows", values, id=flow_id)
        return {**await required(store, "flows", id=flow_id), **self.validate(raw)}

    async def publish(self, store: Store, flow_id: UUID) -> Record:
        flow = await required(store, "flows", id=flow_id, lock=True)
        draft = flow["draft"]
        checked = self.validate(draft)
        if checked["issues"]:
            raise InvalidFlow("Draft cannot be published", checked["issues"])

        previous = await store.list("trigger_bindings", flow_id=flow_id, enabled=True)
        bindings = {binding["node_id"]: binding for binding in previous}
        await store.update("trigger_bindings", {"enabled": False, "webhook_token": None,
                                                "lease_token": None, "locked_until": None},
                           flow_id=flow_id, enabled=True)
        active = await store.find("flow_versions", id=flow["active_version_id"])
        version_id = uuid4()
        values = {
            "id": version_id, "flow_id": flow_id, "version": active["version"] + 1 if active else 1,
            "definition": draft, "plan": checked["plan"],
            "checksum": hashlib.sha256(json.dumps(draft, sort_keys=True).encode()).hexdigest(),
        }
        await store.insert("flow_versions", values)
        for node in FlowDefinition.model_validate(draft).nodes:
            descriptor = self.registry.nodes[node.type]
            kind = descriptor.trigger_kind
            if kind is None:
                continue
            prior = bindings.get(node.id, {})
            comparable = prior.get("kind") == kind
            due = None
            schedule = None
            if kind in {"poll", "schedule"}:
                resolved = descriptor.config_model.model_validate(node.config).model_dump()
                schedule = {key: resolved[key] for key in ("interval_seconds", "cron")
                            if resolved.get(key) is not None}
                # The scheduler derives later ticks from the stored due time.
                due = prior.get("next_run_at") if comparable and prior.get("schedule") == schedule else None
                due = due or self.clock() + timedelta(seconds=schedule.get("interval_seconds", 0))
                if schedule.get("cron") and (not comparable or prior.get("schedule") != schedule):
                    from croniter import croniter

                    due = croniter(schedule["cron"], self.clock()).get_next(type(due))
            await store.insert("trigger_bindings", {
                "id": uuid4(), "flow_id": flow_id, "flow_version_id": version_id,
                "node_id": node.id, "kind": kind, "enabled": True, "schedule": schedule,
                "webhook_token": (prior.get("webhook_token") or token_urlsafe(32))
                if kind == "webhook" else None,
                "cursor": prior.get("cursor") if comparable and kind == "poll" else None,
                "next_run_at": due,
            })
        await store.update("flows", {"active_version_id": version_id, "updated_at": self.clock()},
                           id=flow_id)
        return await required(store, "flow_versions", id=version_id)

    async def save_connection(self, store: Store, name: str, kind: str, config: Record,
                              secrets: Record | None, connection_id: UUID | None = None) -> Record:
        descriptor = self.registry.connections.get(kind)
        if descriptor is None:
            raise PlatformError("Unknown connection type")
        existing = None
        if connection_id is not None:
            existing = await required(store, "connections", id=connection_id, lock=True)
        try:
            public = descriptor.config_model.model_validate(config).model_dump(mode="json")
            secret_data = secrets if secrets is not None else (
                self.cipher.decrypt(existing["secrets"]) if existing is not None else {}
            )
            validated = descriptor.secrets_model.model_validate(secret_data).model_dump(mode="json")
        except ValidationError as error:
            raise PlatformError("Invalid connection settings", [
                {"path": item["loc"], "message": item["msg"]}
                for item in error.errors(include_input=False, include_context=False)
            ]) from None

        if existing is None:
            connection_id = uuid4()
        values = {"name": name, "type": kind, "config": public,
                  "secrets": self.cipher.encrypt(validated), "updated_at": self.clock()}
        if existing is not None:
            await store.update("connections", values, id=connection_id)
        elif await store.insert("connections", {"id": connection_id, **values}, ignore=("name",)) is None:
            raise Conflict("Connection name already exists")
        return self.public_connection(await required(store, "connections", id=connection_id))

    @staticmethod
    def public_connection(row: Record) -> Record:
        return {**row, "secrets": "********"}
