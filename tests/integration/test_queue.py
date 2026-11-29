import asyncio
from uuid import uuid4

import pytest

from integration_platform.domain.events import ChangeEvent


async def start(runtime, *, runs=1):
    definition = {
        "name": "queue",
        "nodes": [
            {"id": "start", "type": "trigger.schedule", "config": {"interval_seconds": 10}},
            {"id": "map", "type": "transform.map", "config": {"mapping": {"n": 1}},
             "retry": {"policy": "fixed", "initial_seconds": 0}},
            {"id": "last", "type": "transform.map", "config": {"mapping": {"n": "=nodes.map.n"}}},
        ],
        "edges": [
            {"id": "e1", "source": "start", "target": "map"},
            {"id": "e2", "source": "map", "target": "last"},
        ],
    }
    async with runtime.db.transaction() as store:
        flow = await runtime.management.save(store, definition, None)
        version = await runtime.management.publish(store, flow["id"])
        return [
            await runtime.engine.start(
                store, version, "start",
                ChangeEvent(source_connection="test", entity_type="test",
                            entity_id=str(uuid4()), payload={}),
            ) for _ in range(runs)
        ]


async def test_concurrent_claims(runtime):
    await start(runtime, runs=8)
    claimed = await asyncio.gather(*(runtime.engine.claim(str(i), 5) for i in range(16)))
    ids = [item["id"] for item in claimed if item is not None]
    assert len(ids) == len(set(ids)) == 8


async def test_expiration_fences_old_worker(runtime):
    await start(runtime)
    old = await runtime.engine.claim("old", 0.01)
    await asyncio.sleep(0.03)
    assert await runtime.engine.recover_expired()
    new = await runtime.engine.claim("new", 5)
    assert new["id"] == old["id"]
    assert old["lease_token"] != new["lease_token"]
    await runtime.engine.execute(old, runtime.log)
    async with runtime.db.transaction() as store:
        assert (await store.find("step_runs", id=old["step_run_id"]))["status"] == "running"
    await runtime.engine.execute(new, runtime.log)
    async with runtime.db.transaction() as store:
        step = await store.find("step_runs", id=new["step_run_id"])
        assert step["status"] == "ok"
        assert step["attempt"] == 2


async def test_completion_rolls_back_as_one_transaction(runtime, monkeypatch):
    await start(runtime)
    task = await runtime.engine.claim("worker", 5)
    advance = runtime.engine.advance

    async def broken(*args):
        await advance(*args)
        raise RuntimeError("simulated commit failure")

    monkeypatch.setattr(runtime.engine, "advance", broken)
    with pytest.raises(RuntimeError, match="simulated"):
        await runtime.engine.execute(task, runtime.log)
    async with runtime.db.transaction() as store:
        assert (await store.find("step_runs", id=task["step_run_id"]))["status"] == "running"
        assert [row["id"] for row in await store.list("tasks")] == [task["id"]]
        assert not await store.list("step_runs", node_id="last")
    monkeypatch.setattr(runtime.engine, "advance", advance)
    await runtime.engine.execute(task, runtime.log)
    async with runtime.db.transaction() as store:
        assert (await store.find("step_runs", id=task["step_run_id"]))["status"] == "ok"
        assert len(await store.list("tasks")) == 1
