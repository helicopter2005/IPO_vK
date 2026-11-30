import asyncio
import json
import os
import socket
import sys
from contextlib import AsyncExitStack, asynccontextmanager
from pathlib import Path
from uuid import uuid4

import httpx
import pytest
import uvicorn
from fastapi import FastAPI, Request
from sqlalchemy import text

from integration_platform.interfaces.api import create_app

PROCESS_ENTRY = Path(__file__).with_name("process_entry.py")
CRASH_EXIT_CODE = 73


async def eventually(probe, *, timeout=15):
    async with asyncio.timeout(timeout):
        while True:
            result = await probe()
            if result:
                return result
            await asyncio.sleep(0.1)


@pytest.fixture
async def start_process(tmp_path):
    async with AsyncExitStack() as cleanup:

        async def start(runtime, role, *, lease=20, **options):
            async with runtime.db.engine.connect() as connection:
                schema = await connection.scalar(text("SELECT current_schema()"))
            output = tmp_path / f"{role}-{uuid4().hex}.log"
            with output.open("wb") as stream:
                process = await asyncio.create_subprocess_exec(
                    sys.executable,
                    "-u",
                    str(PROCESS_ENTRY),
                    role,
                    stdout=stream,
                    stderr=stream,
                    env={
                        **os.environ,
                        "DATABASE_URL": runtime.settings.database_url.get_secret_value(),
                        "FERNET_KEY": runtime.settings.fernet_key.get_secret_value(),
                        "API_KEY": runtime.settings.api_key.get_secret_value(),
                        "LEASE_SECONDS": str(lease),
                        "PROCESS_TEST_SCHEMA": schema,
                        **options,
                    },
                )

            async def close():
                if process.returncode is None:
                    try:
                        process.terminate()
                    except ProcessLookupError:
                        pass
                await asyncio.wait_for(process.wait(), timeout=10)

            cleanup.push_async_callback(close)
            return process

        yield start


@asynccontextmanager
async def live_api(runtime, start_process):
    with socket.socket() as available:
        available.bind(("127.0.0.1", 0))
        port = available.getsockname()[1]
    process = await start_process(runtime, "api", PROCESS_TEST_PORT=str(port))
    async with httpx.AsyncClient(
        base_url=f"http://127.0.0.1:{port}",
        timeout=5,
        headers={"X-API-Key": runtime.settings.api_key.get_secret_value()},
    ) as api:

        async def ready():
            assert process.returncode is None, "API exited before becoming ready"
            try:
                return (await api.get("/health")).status_code == 200
            except httpx.TransportError:
                return False

        await eventually(ready)
        yield api, process


def flow_definition(name, *, action="transform.map", config=None, interval=3600, trigger=None):
    return {
        "name": name,
        "nodes": [
            trigger
            or {
                "id": "start",
                "type": "trigger.schedule",
                "config": {"interval_seconds": interval},
            },
            {
                "id": "action",
                "type": action,
                "config": {"mapping": {"processed": True}} if config is None else config,
            },
        ],
        "edges": [{"id": "edge", "source": "start", "target": "action"}],
    }


async def publish(api, definition):
    response = await api.post("/flows", json={"definition": definition})
    assert response.status_code == 201, response.text
    flow_id = response.json()["id"]
    response = await api.post(f"/flows/{flow_id}/publish")
    assert response.status_code == 201, response.text
    return flow_id


async def fire_manually(api, flow_id, *, entity_id="7"):
    response = await api.post(
        f"/flows/{flow_id}/run",
        json={
            "trigger_node_id": "start",
            "event": {
                "source_connection": "test",
                "entity_type": "deal",
                "entity_id": entity_id,
                "payload": {},
            },
        },
    )
    assert response.status_code == 202, response.text
    return response.json()["run_id"]


async def read_run(api, run_id):
    response = await api.get(f"/runs/{run_id}")
    assert response.status_code == 200, response.text
    return response.json()


async def wait_run(api, run_id, status):
    async def reached():
        run = await read_run(api, run_id)
        if run["status"] in {"succeeded", "failed"}:
            assert run["status"] == status, run
            return run
        return None

    return await eventually(reached)


def action_step(run):
    return next(step for step in run["steps"] if step["node_id"] == "action")


@pytest.mark.parametrize(
    ("invalid", "status"),
    [
        ("invalid_utf8", {400}),
        ("nested_json", {400, 422}),
        ("nan", {400, 422}),
        ("50_mib", {413}),
    ],
)
async def test_bad_webhook_payload_is_rejected_and_worker_keeps_processing(
    runtime, start_process, invalid, status
):
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=create_app(runtime), raise_app_exceptions=False),
        base_url="http://test",
        headers={"X-API-Key": runtime.settings.api_key.get_secret_value()},
    ) as api:
        worker = await start_process(runtime, "worker")
        token = uuid4().hex
        connection = await api.post(
            "/connections",
            json={
                "name": "source",
                "type": "bitrix24",
                "config": {},
                "secrets": {
                    "base_url": "https://bitrix.example.test/rest/test/",
                    "application_token": token,
                },
            },
        )
        assert connection.status_code == 201, connection.text
        flow_id = await publish(
            api,
            flow_definition(
                "Webhook payloads",
                trigger={
                    "id": "start",
                    "type": "bitrix24.webhook",
                    "config": {"connection": "source", "events": ["ONCRMDEALUPDATE"]},
                },
            ),
        )
        bindings = (await api.get(f"/flows/{flow_id}/triggers")).json()
        hook = bindings[0]["webhook_url"]
        payload = {
            "event": "ONCRMDEALUPDATE",
            "auth": {"application_token": token},
            "data": {"FIELDS": {"ID": "7"}},
            "ts": "1760000000",
        }
        baseline = await api.post(hook, json=payload)
        assert baseline.status_code == 200, baseline.text
        await wait_run(api, baseline.json()["events"][0]["run_id"], "succeeded")

        async def oversized_body():
            block = b"x" * (64 * 1024)
            for _ in range(50 * 16):
                yield block

        payload["ts"] = "1760000001"
        valid_json = json.dumps(payload).encode()
        nested_id = b"[" * 1500 + b"7" + b"]" * 1500
        bodies = {
            "invalid_utf8": valid_json[:-1] + b', "text": "\xff"}',
            "nested_json": valid_json.replace(b'"ID": "7"', b'"ID": ' + nested_id),
            "nan": valid_json.replace(b'"ID": "7"', b'"ID": NaN'),
            "50_mib": oversized_body(),
        }
        rejected = await api.post(
            hook, content=bodies[invalid], headers={"Content-Type": "application/json"}
        )
        inbox = (await api.get("/inbox", params={"flow_id": flow_id})).json()
        assert worker.returncode is None

        payload["ts"] = "1760000002"
        following = await api.post(hook, json=payload)
        assert following.status_code == 200, following.text
        await wait_run(api, following.json()["events"][0]["run_id"], "succeeded")
        assert worker.returncode is None
        assert rejected.status_code in status, rejected.text
        assert len(inbox) == 1


async def test_process_crash_exhausts_claim_attempts_without_blocking_healthy_jobs(
    runtime, start_process
):
    async with live_api(runtime, start_process) as (api, _):
        await start_process(runtime, "scheduler", lease=1)
        poison = flow_definition("Poison task", action="test.crash", config={})
        poison["nodes"][1]["retry"] = {"policy": "fixed", "max_attempts": 2, "initial_seconds": 0}
        poison_flow = await publish(api, poison)
        healthy_flow = await publish(api, flow_definition("Healthy task"))
        poison_run = await fire_manually(api, poison_flow)

        for attempt in (1, 2):
            crashed = await start_process(runtime, "worker", lease=1)
            assert await asyncio.wait_for(crashed.wait(), timeout=15) == CRASH_EXIT_CODE
            run = await read_run(api, poison_run)
            assert action_step(run)["attempt"] == attempt

        failed = await wait_run(api, poison_run, "failed")
        assert action_step(failed)["attempt"] == 2
        assert action_step(failed)["error"]["message"] == "Worker lease expired"
        async with runtime.db.transaction() as store:
            assert not await store.list("tasks")

        healthy_worker = await start_process(runtime, "worker")
        healthy_run = await fire_manually(api, healthy_flow)
        await wait_run(api, healthy_run, "succeeded")
        assert healthy_worker.returncode is None


async def test_postgres_restart_recovers_api_worker_and_scheduler(
    restartable_runtime, start_process
):
    runtime, postgres = restartable_runtime
    async with live_api(runtime, start_process) as (api, api_process):
        worker = await start_process(runtime, "worker")
        scheduler = await start_process(runtime, "scheduler")
        flow_id = await publish(api, flow_definition("Continuous schedule", interval=1))

        async def succeeded(after=None):
            filters = {"flow_id": flow_id, "status": "succeeded"}
            if after is not None:
                filters["from"] = after.isoformat()
            response = await api.get("/runs", params=filters)
            return response.json() if response.status_code == 200 else None

        await eventually(succeeded)
        await postgres("stop")
        try:
            assert (await api.get("/health")).status_code == 503
        finally:
            restarted = runtime.clock()
            await postgres("start")

        async def api_recovered():
            return (await api.get("/health")).status_code == 200

        await eventually(api_recovered)
        await eventually(lambda: succeeded(restarted), timeout=25)
        assert all(process.returncode is None for process in (api_process, worker, scheduler))


async def test_worker_polls_after_its_listen_connection_is_terminated(runtime, start_process):
    async with live_api(runtime, start_process) as (api, _):
        tag = f"listener-{uuid4().hex}"
        worker = await start_process(runtime, "worker", PROCESS_TEST_LISTENER=tag)
        flow_id = await publish(api, flow_definition("Polling fallback"))

        async def listener_pid():
            async with runtime.db.engine.connect() as connection:
                return await connection.scalar(
                    text(
                        "SELECT pid FROM pg_stat_activity WHERE application_name = :name "
                        "AND query LIKE 'LISTEN%tasks_ready%'"
                    ),
                    {"name": tag},
                )

        pid = await eventually(listener_pid)
        first_run = await fire_manually(api, flow_id)
        await wait_run(api, first_run, "succeeded")
        async with runtime.db.engine.begin() as connection:
            assert await connection.scalar(text("SELECT pg_terminate_backend(:pid)"), {"pid": pid})

        async def disconnected():
            return await listener_pid() is None

        await eventually(disconnected)
        following = await fire_manually(api, flow_id)
        await wait_run(api, following, "succeeded")
        assert await listener_pid() is None
        assert worker.returncode is None


@pytest.fixture
async def fake_onec():
    app = FastAPI()
    orders = {}
    creations = []

    @app.get("/odata/Orders")
    async def find_order(request: Request):
        _, _, marker = request.query_params["$filter"].partition(" eq ")
        return {
            "value": [row for row in orders.values() if row["IntegrationKey"] == marker.strip("'")]
        }

    @app.post("/odata/Orders", status_code=201)
    async def create_order(request: Request):
        order_id = str(uuid4())
        order = {"Ref_Key": order_id, **await request.json()}
        orders[order_id] = order
        creations.append(order_id)
        return order

    @app.patch("/odata/Orders(guid'{order_id}')", status_code=204)
    async def update_order(order_id: str, request: Request):
        orders[order_id].update(await request.json())

    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen()
        port = listener.getsockname()[1]
        server = uvicorn.Server(uvicorn.Config(app, access_log=False, log_level="error"))
        serving = asyncio.create_task(server.serve(sockets=[listener]))
        try:

            async def started():
                return server.started

            await eventually(started)
            yield f"http://127.0.0.1:{port}/odata/", orders, creations
        finally:
            server.should_exit = True
            await asyncio.wait_for(serving, timeout=10)


async def test_live_worker_blocked_past_lease_does_not_duplicate_onec_order(
    runtime,
    start_process,
    fake_onec,
    tmp_path,
):
    onec_url, orders, creations = fake_onec
    marker = tmp_path / "worker-blocked"
    async with live_api(runtime, start_process) as (api, _):
        connection = await api.post(
            "/connections",
            json={
                "name": "onec",
                "type": "onec",
                "config": {"base_url": onec_url, "idempotency_field": "IntegrationKey"},
                "secrets": {"username": "demo", "password": uuid4().hex},
            },
        )
        assert connection.status_code == 201, connection.text
        definition = flow_definition(
            "Slow upsert",
            action="onec.upsert",
            config={
                "connection": "onec",
                "entity_set": "Orders",
                "link": {
                    "source_connection": "test",
                    "source_entity_type": "deal",
                    "source_entity_id": "=trigger.entity_id",
                },
                "data": {"Description": "Slow order"},
            },
        )
        definition["nodes"][1]["retry"] = {
            "policy": "fixed",
            "initial_seconds": 0,
            "max_attempts": 3,
        }
        flow_id = await publish(api, definition)
        await start_process(runtime, "scheduler")
        slow = await start_process(runtime, "worker", lease=1.5, PROCESS_TEST_BLOCKED=str(marker))
        run_id = await fire_manually(api, flow_id)

        async def blocked():
            return marker.is_file()

        await eventually(blocked)
        assert len(creations) == 1
        first = action_step(await read_run(api, run_id))
        assert first["attempt"] == 1

        try:
            replacement = await start_process(runtime, "worker")

            async def reclaimed():
                step = action_step(await read_run(api, run_id))
                return step["attempt"] >= 2 and step

            await eventually(reclaimed, timeout=10)
            assert slow.returncode is None
        finally:
            marker.with_suffix(".release").touch()
        result = await wait_run(api, run_id, "succeeded")
        assert action_step(result)["attempt"] == 2
        assert slow.returncode is None
        assert replacement.returncode is None
        assert len(creations) == 1
        assert set(orders) == set(creations)
        async with runtime.db.transaction() as store:
            links = await store.list("entity_links", source_entity_id="7")
        assert [link["target_entity_id"] for link in links] == creations
