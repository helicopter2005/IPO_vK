from datetime import datetime, timedelta
from uuid import UUID, uuid4

from croniter import croniter

from integration_platform.application.engine import Engine
from integration_platform.application.management import required
from integration_platform.application.ports import Record, Store
from integration_platform.domain.errors import Conflict, NotFound
from integration_platform.domain.events import ChangeEvent
from integration_platform.domain.flow import FlowDefinition, NodeSpec


def next_tick(schedule: Record, after: datetime) -> datetime:
    if schedule.get("cron"):
        return croniter(schedule["cron"], after).get_next(datetime)
    return after + timedelta(seconds=schedule["interval_seconds"])


def trigger_node(version: Record, binding: Record) -> NodeSpec:
    return next(node for node in FlowDefinition.model_validate(version["definition"]).nodes
                if node.id == binding["node_id"])


class Triggers:
    def __init__(self, engine: Engine) -> None:
        self.engine = engine

    async def ingest(self, store: Store, flow: Record, version: Record, binding: Record,
                     event: ChangeEvent, via: str, *, dedup_key: str | None = None) -> Record:
        message = await store.insert("inbox_messages", {
            "id": uuid4(), "flow_id": flow["id"], "binding_id": binding["id"],
            "dedup_key": dedup_key or event.dedup_key(), "received_via": via, "status": "started",
            "payload": event.model_dump(mode="json"),
        }, ignore=("flow_id", "dedup_key"))
        if message is None:
            return {"status": "duplicate"}
        definition = FlowDefinition.model_validate(version["definition"])
        settings = definition.settings.get("loop_guard", {})
        if not isinstance(settings, dict):
            settings = {}
        for guard in self.engine.registry.guards.values():
            if await guard.is_echo(event, settings, store):
                await store.update("inbox_messages", {"status": "ignored_echo"}, id=message["id"])
                return {"status": "ignored_echo"}
        if not flow["enabled"]:
            await store.update("inbox_messages", {"status": "ignored_disabled"}, id=message["id"])
            return {"status": "ignored_disabled"}
        run = await self.engine.start(store, version, binding["node_id"], event, message["id"])
        await store.update("inbox_messages", {"run_id": run["id"]}, id=message["id"])
        return {"status": "started", "run_id": run["id"]}

    async def webhook(self, token: str, headers: Record, body: bytes) -> list[Record]:
        async with self.engine.uow() as store:
            binding = await required(store, "trigger_bindings", webhook_token=token, enabled=True)
            flow = await required(store, "flows", id=binding["flow_id"], lock=True)
            # Publication can move the token while this request waits for the flow lock.
            binding = await required(store, "trigger_bindings", webhook_token=token, enabled=True)
            version = await required(store, "flow_versions", id=binding["flow_version_id"])
            node = trigger_node(version, binding)
            descriptor = self.engine.registry.nodes[node.type]
            config = descriptor.config_model.model_validate(node.config)
            connection = await required(store, "connections", name=node.config["connection"])
            connection["secrets"] = self.engine.cipher.decrypt(connection["secrets"])
            assert descriptor.webhook is not None
            descriptor.webhook.authenticate(headers, body, config, connection)
            return [
                await self.ingest(store, flow, version, binding, event, "webhook")
                for event in descriptor.webhook.parse(headers, body, config)
            ]

    async def manual(self, store: Store, flow_id: UUID, event: ChangeEvent,
                     node_id: str | None) -> Record:
        flow = await required(store, "flows", id=flow_id, lock=True)
        version, bindings = await self.active_bindings(store, flow)
        binding = next((row for row in bindings if node_id is None or row["node_id"] == node_id), None)
        if binding is None:
            raise NotFound("Active trigger not found")
        # Each requested manual execution is a deliberate separate input.
        return await self.ingest(store, flow, version, binding, event, "manual",
                                 dedup_key=f"manual:{uuid4()}")

    async def replay(self, store: Store, message_id: UUID) -> Record:
        previous = await required(store, "inbox_messages", id=message_id)
        flow = await required(store, "flows", id=previous["flow_id"], lock=True)
        message = await required(store, "inbox_messages", id=message_id, lock=True)
        if not flow["enabled"]:
            raise Conflict("Enable the flow before replaying inbox events")
        if message["run_id"] is not None:
            run = await store.find("runs", id=message["run_id"], lock=True)
            if run and (run["status"] == "running" or await store.find(
                "step_runs", run_id=run["id"], status__in=("pending", "running")
            )):
                raise Conflict("An execution for this event is still active")
        old_binding = await required(store, "trigger_bindings", id=message["binding_id"])
        version, bindings = await self.active_bindings(store, flow)
        binding = next((row for row in bindings if row["node_id"] == old_binding["node_id"]
                        and row["kind"] == old_binding["kind"]), None)
        if binding is None:
            raise Conflict("The original trigger is unavailable in the active version")
        event = ChangeEvent.model_validate(message["payload"])
        run = await self.engine.start(store, version, binding["node_id"], event, message_id)
        await store.update("inbox_messages", {"run_id": run["id"], "status": "started"},
                           id=message_id)
        return {"status": "started", "run_id": run["id"]}

    async def active_bindings(self, store: Store, flow: Record) -> tuple[Record, list[Record]]:
        if flow["active_version_id"] is None:
            raise Conflict("Publish the flow before starting it")
        version = await required(store, "flow_versions", id=flow["active_version_id"])
        return version, await store.list("trigger_bindings", order="node_id",
                                         flow_version_id=version["id"], enabled=True)

    async def fetch(self, binding: Record) -> tuple[Record, list[ChangeEvent], Record | None]:
        async with self.engine.uow() as store:
            version = await required(store, "flow_versions", id=binding["flow_version_id"])
            node = trigger_node(version, binding)
            if binding["kind"] == "schedule":
                due = binding["next_run_at"].isoformat()
                event = ChangeEvent(source_connection="schedule", entity_type="scheduled_tick",
                                    entity_id=node.id, changed_at=binding["next_run_at"],
                                    payload={"fired_at": due})
                return version, [event], None
            descriptor = self.engine.registry.nodes[node.type]
            config = descriptor.config_model.model_validate(node.config)
            connection = await required(store, "connections", name=node.config["connection"])
            connection["secrets"] = self.engine.cipher.decrypt(connection["secrets"])
        assert descriptor.polling is not None
        polled = await descriptor.polling.poll(
            config, connection, binding["cursor"], version["created_at"],
        )
        return version, polled.events, polled.cursor

    async def finish(self, binding: Record, version: Record, events: list[ChangeEvent],
                     cursor: Record | None) -> None:
        async with self.engine.uow() as store:
            flow = await required(store, "flows", id=binding["flow_id"], lock=True)
            owned = await store.find("trigger_bindings", id=binding["id"], enabled=True,
                                     lease_token=binding["lease_token"], lock=True)
            if owned is None:
                return
            for event in events:
                await self.ingest(store, flow, version, binding, event, binding["kind"])
            after = (binding["next_run_at"] if binding["kind"] == "schedule" else self.engine.clock())
            await store.update("trigger_bindings", {
                "cursor": cursor, "next_run_at": next_tick(binding["schedule"], after),
                "locked_until": None, "lease_token": None,
            }, id=binding["id"])

    async def defer(self, binding: Record, seconds: float) -> None:
        async with self.engine.uow() as store:
            await store.update("trigger_bindings", {
                "locked_until": self.engine.clock() + timedelta(seconds=seconds), "lease_token": None,
            }, id=binding["id"], enabled=True, lease_token=binding["lease_token"])
