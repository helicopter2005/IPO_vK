from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import datetime
from hmac import compare_digest
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, FastAPI, Header, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field
from sqlalchemy.exc import IntegrityError, SQLAlchemyError
from starlette.exceptions import HTTPException

from integration_platform.application.management import required
from integration_platform.application.ports import Record
from integration_platform.domain.errors import (
    PermanentError,
    PlatformError,
    RetryableError,
    Unauthorized,
)
from integration_platform.domain.events import ChangeEvent
from integration_platform.domain.run import RunStatus
from integration_platform.interfaces.container import Container
from integration_platform.interfaces.settings import Settings


def error_response(status, code, message, details=None):
    return JSONResponse(
        status_code=status, content={"error": {"code": code, "message": message, "details": details}}
    )


class FlowInput(BaseModel):
    definition: Record
    description: str | None = None


class ConnectionInput(BaseModel):
    name: str = Field(min_length=1, max_length=128, pattern=r"^[a-zA-Z0-9_-]+$")
    type: str
    config: Record = Field(default_factory=dict)
    secrets: Record | None = None


class RunInput(BaseModel):
    event: ChangeEvent
    trigger_node_id: str | None = None


def create_app(container: Container | None = None) -> FastAPI:
    runtime = container or Container(Settings())

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        try:
            yield
        finally:
            await runtime.close()

    app = FastAPI(lifespan=lifespan)

    async def authorize(x_api_key: Annotated[str | None, Header()] = None):
        expected = runtime.settings.api_key.get_secret_value()
        if not compare_digest((x_api_key or "").encode(), expected.encode()):
            raise Unauthorized("Invalid API key")

    admin = APIRouter(dependencies=[Depends(authorize)])

    @app.exception_handler(PlatformError)
    async def platform_error(_: Request, error: PlatformError):
        return error_response(error.status, error.code, str(error), error.details)

    @app.exception_handler(RequestValidationError)
    async def validation_error(_: Request, error: RequestValidationError):
        return error_response(422, "invalid_request", "Request validation failed", [
            {"path": list(item["loc"]), "message": item["msg"]} for item in error.errors()
        ])

    @app.exception_handler(HTTPException)
    async def http_error(_: Request, error: HTTPException):
        return error_response(error.status_code, "http_error", str(error.detail))

    @app.exception_handler(IntegrityError)
    async def integrity_error(_: Request, error: IntegrityError):
        return error_response(409, "conflict", "A database constraint was violated")

    @app.exception_handler(SQLAlchemyError)
    async def db_error(_: Request, error: SQLAlchemyError):
        runtime.log.warning("database_error", error_type=type(error).__name__)
        return error_response(503, "database_unavailable", "Database operation failed")

    @app.get("/health")
    async def health():
        try:
            await runtime.db.ping()
        except OSError:
            return error_response(503, "database_unavailable", "Database operation failed")
        return {"status": "ok"}

    @app.post("/hooks/{token}")
    async def webhook(token: str, request: Request):
        data = bytearray()
        async for chunk in request.stream():
            if len(data) + len(chunk) > runtime.settings.webhook_max_bytes:
                return error_response(413, "payload_too_large", "Webhook body exceeds the limit")
            data.extend(chunk)
        try:
            results = await runtime.triggers.webhook(token, dict(request.headers), bytes(data))
        except OSError:
            return error_response(503, "database_unavailable", "Database operation failed")
        return {"events": results}

    @admin.get("/node-types")
    async def node_types():
        return [
            {"type": item.name, "category": item.category,
             "config_schema": item.config_model.model_json_schema(), "ports": sorted(item.handles),
             "default_retry": item.default_retry.model_dump()}
            for item in runtime.registry.nodes.values()
        ]

    @admin.get("/flows")
    async def flows():
        async with runtime.db.transaction() as db:
            return await db.list("flows", order="created_at")

    @admin.post("/flows", status_code=201)
    async def create_flow(body: FlowInput):
        async with runtime.db.transaction() as db:
            return await runtime.management.save(db, body.definition, body.description)

    @admin.get("/flows/{flow_id}")
    async def get_flow(flow_id: UUID):
        async with runtime.db.transaction() as db:
            return await required(db, "flows", id=flow_id)

    @admin.put("/flows/{flow_id}")
    async def update_flow(flow_id: UUID, body: FlowInput):
        async with runtime.db.transaction() as db:
            return await runtime.management.save(db, body.definition, body.description, flow_id)

    @admin.post("/flows/{flow_id}/validate")
    async def validate_flow(flow_id: UUID):
        async with runtime.db.transaction() as db:
            flow = await required(db, "flows", id=flow_id)
            return runtime.management.validate(flow["draft"])

    @admin.post("/flows/{flow_id}/publish", status_code=201)
    async def publish_flow(flow_id: UUID):
        async with runtime.db.transaction() as db:
            return await runtime.management.publish(db, flow_id)

    async def set_enabled(flow_id, enabled):
        async with runtime.db.transaction() as db:
            await required(db, "flows", id=flow_id, lock=True)
            await db.update("flows", {"enabled": enabled, "updated_at": runtime.clock()}, id=flow_id)
            return await required(db, "flows", id=flow_id)

    @admin.post("/flows/{flow_id}/enable")
    async def enable_flow(flow_id: UUID):
        return await set_enabled(flow_id, True)

    @admin.post("/flows/{flow_id}/disable")
    async def disable_flow(flow_id: UUID):
        return await set_enabled(flow_id, False)

    @admin.get("/flows/{flow_id}/versions")
    async def versions(flow_id: UUID):
        async with runtime.db.transaction() as db:
            await required(db, "flows", id=flow_id)
            return await db.list("flow_versions", flow_id=flow_id, order="-version")

    @admin.get("/flows/{flow_id}/triggers")
    async def triggers(flow_id: UUID):
        async with runtime.db.transaction() as db:
            await required(db, "flows", id=flow_id)
            rows = await db.list("trigger_bindings", flow_id=flow_id, enabled=True)
        for row in rows:
            token = row.pop("webhook_token")
            row.pop("lease_token")
            if token:
                row["webhook_url"] = f"/hooks/{token}"
        return rows

    @admin.get("/connections")
    async def connections():
        async with runtime.db.transaction() as db:
            return [runtime.management.public_connection(row)
                    for row in await db.list("connections", order="name")]

    @admin.post("/connections", status_code=201)
    async def create_connection(body: ConnectionInput):
        async with runtime.db.transaction() as db:
            return await runtime.management.save_connection(
                db, body.name, body.type, body.config, body.secrets
            )

    @admin.get("/connections/{connection_id}")
    async def get_connection(connection_id: UUID):
        async with runtime.db.transaction() as db:
            return runtime.management.public_connection(
                await required(db, "connections", id=connection_id)
            )

    @admin.put("/connections/{connection_id}")
    async def update_connection(connection_id: UUID, body: ConnectionInput):
        async with runtime.db.transaction() as db:
            return await runtime.management.save_connection(
                db, body.name, body.type, body.config, body.secrets, connection_id
            )

    @admin.delete("/connections/{connection_id}")
    async def delete_connection(connection_id: UUID):
        async with runtime.db.transaction() as db:
            await required(db, "connections", id=connection_id, lock=True)
            await db.delete("connections", id=connection_id)
        return {"deleted": True}

    @admin.post("/connections/{connection_id}/test")
    async def test_connection(connection_id: UUID):
        async with runtime.db.transaction() as db:
            row = await required(db, "connections", id=connection_id)
        connection = {**row, "secrets": runtime.cipher.decrypt(row["secrets"])}
        try:
            await runtime.registry.connections[row["type"]].test(connection)
        except (PermanentError, RetryableError):
            return {"status": "failed"}
        return {"status": "ok"}

    @admin.get("/runs")
    async def runs(flow_id: UUID | None = None, status: RunStatus | None = None,
                   from_date: Annotated[datetime | None, Query(alias="from")] = None,
                   to: datetime | None = None, limit: Annotated[int, Query(ge=1, le=200)] = 50,
                   offset: Annotated[int, Query(ge=0)] = 0):
        filters = {key: value for key, value in {
            "flow_id": flow_id, "status": status, "started_at__gte": from_date, "started_at__lte": to,
        }.items() if value is not None}
        if any(date is not None and date.tzinfo is None for date in (from_date, to)):
            raise PlatformError("Time filters must include a time zone")
        async with runtime.db.transaction() as db:
            return await db.list("runs", order="-started_at", limit=limit, offset=offset, **filters)

    @admin.get("/runs/{run_id}")
    async def run(run_id: UUID):
        async with runtime.db.transaction() as db:
            row = await required(db, "runs", id=run_id)
            return {**row, "steps": await db.list("step_runs", run_id=run_id, order="node_id")}

    @admin.post("/runs/{run_id}/steps/{node_id}/retry")
    async def retry_step(run_id: UUID, node_id: str):
        async with runtime.db.transaction() as db:
            return await runtime.engine.retry(db, run_id, node_id)

    @admin.post("/flows/{flow_id}/run", status_code=202)
    async def manual_run(flow_id: UUID, body: RunInput):
        async with runtime.db.transaction() as db:
            return await runtime.triggers.manual(db, flow_id, body.event, body.trigger_node_id)

    @admin.get("/inbox")
    async def inbox(flow_id: UUID | None = None, status: str | None = None,
                    limit: Annotated[int, Query(ge=1, le=200)] = 50,
                    offset: Annotated[int, Query(ge=0)] = 0):
        filters = {key: value for key, value in {"flow_id": flow_id, "status": status}.items()
                   if value is not None}
        async with runtime.db.transaction() as db:
            return await db.list("inbox_messages", order="-received_at", limit=limit,
                                 offset=offset, **filters)

    @admin.post("/inbox/{message_id}/replay", status_code=202)
    async def replay(message_id: UUID):
        async with runtime.db.transaction() as db:
            return await runtime.triggers.replay(db, message_id)

    app.include_router(admin)
    return app
