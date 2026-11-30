"""Entry point for isolated subprocesses used by the process recovery tests."""

import asyncio
import os
import sys
import time
from pathlib import Path
from types import SimpleNamespace

import asyncpg
import uvicorn
from pydantic import BaseModel
from sqlalchemy.ext.asyncio import create_async_engine

from integration_platform.application.ports import NodeCategory, NodeType
from integration_platform.interfaces import worker
from integration_platform.interfaces.api import create_app
from integration_platform.interfaces.container import Container
from integration_platform.interfaces.scheduler import run_scheduler
from integration_platform.interfaces.settings import Settings

CRASH_EXIT_CODE = 73


class CrashConfig(BaseModel, extra="forbid"):
    pass


async def crash_on_execute(_context, _config):
    os._exit(CRASH_EXIT_CODE)


def test_listener(name):
    connected = False

    async def connect(url, **options):
        nonlocal connected
        if connected:
            # Keep LISTEN unavailable after disconnecting its real PostgreSQL backend.
            await asyncio.Event().wait()
        connection = await asyncpg.connect(
            url, server_settings={"application_name": name}, **options
        )
        connected = True
        return connection

    return SimpleNamespace(connect=connect)


async def main(role):
    runtime = Container(Settings())
    await runtime.db.engine.dispose()
    runtime.db.engine = create_async_engine(
        runtime.settings.database_url.get_secret_value(),
        pool_pre_ping=True,
        connect_args={"server_settings": {"search_path": os.environ["PROCESS_TEST_SCHEMA"]}},
    )
    runtime.registry.register_node(
        NodeType("test.crash", NodeCategory.ACTION, CrashConfig, crash_on_execute)
    )
    try:
        if role == "api":
            config = uvicorn.Config(
                create_app(runtime),
                host="127.0.0.1",
                port=int(os.environ["PROCESS_TEST_PORT"]),
                log_level="error",
                access_log=False,
            )
            await uvicorn.Server(config).serve()
        elif role == "scheduler":
            await run_scheduler(runtime)
        else:
            if listener_name := os.environ.get("PROCESS_TEST_LISTENER"):
                worker.asyncpg = test_listener(listener_name)
            if marker := os.environ.get("PROCESS_TEST_BLOCKED"):
                blocked = Path(marker)
                released = blocked.with_suffix(".release")

                async def block_after_create(response):
                    if response.request.method == "POST" and response.status_code == 201:
                        deadline = time.monotonic() + 20
                        blocked.touch()
                        while not released.exists() and time.monotonic() < deadline:
                            time.sleep(0.05)

                runtime.http.event_hooks["response"].append(block_after_create)
            await worker.run_worker(runtime, concurrency=1)
    finally:
        await runtime.close()


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1]))
