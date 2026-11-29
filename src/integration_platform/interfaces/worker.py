import asyncio
from contextlib import suppress
from uuid import uuid4

import asyncpg

from integration_platform.interfaces.container import Container


async def run_worker(runtime: Container, concurrency: int):
    signal = asyncio.Event()
    worker = str(uuid4())
    async with asyncio.TaskGroup() as group:
        group.create_task(listen(runtime, signal))
        for _ in range(concurrency):
            group.create_task(consume(runtime, worker, signal))


async def listen(runtime, signal):
    url = runtime.settings.database_url.get_secret_value().replace(
        "postgresql+asyncpg://", "postgresql://", 1
    )
    while True:
        connection = None
        try:
            connection = await asyncpg.connect(url, timeout=4)
            await connection.add_listener("tasks_ready", lambda *_: signal.set())
            while not connection.is_closed():
                await asyncio.sleep(2)
        except Exception as exc:
            runtime.log.warning("tasks_listener_unavailable", error_type=type(exc).__name__)
        finally:
            if connection is not None:
                await connection.close()
        await asyncio.sleep(2)


async def consume(runtime, worker, signal):
    lease = runtime.settings.lease_seconds
    while True:
        try:
            task = await runtime.engine.claim(worker, lease)
            if task is not None:
                executing = asyncio.create_task(runtime.engine.execute(task, runtime.log))
                renewal = asyncio.create_task(heartbeat(runtime, task, lease, executing))
                try:
                    await executing
                except asyncio.CancelledError:
                    if asyncio.current_task().cancelling():
                        raise
                finally:
                    renewal.cancel()
                    with suppress(asyncio.CancelledError):
                        await renewal
                continue
        except Exception as exc:
            runtime.log.warning("worker_iteration_failed", error_type=type(exc).__name__)
        with suppress(TimeoutError):
            await asyncio.wait_for(signal.wait(), timeout=1.5)
        signal.clear()


async def heartbeat(runtime, task, lease, executing):
    while True:
        await asyncio.sleep(lease / 3)
        try:
            async with runtime.db.transaction() as store:
                owned = await store.queue.heartbeat(task, lease)
        except Exception as exc:
            runtime.log.warning("heartbeat_failed", error_type=type(exc).__name__)
            continue
        if not owned:
            executing.cancel()
            return
