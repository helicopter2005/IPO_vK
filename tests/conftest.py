import asyncio
import os
import socket
from contextlib import asynccontextmanager
from uuid import uuid4

import asyncpg
import pytest
import sqlalchemy as sa
from alembic import command
from alembic.config import Config
from cryptography.fernet import Fernet
from sqlalchemy.ext.asyncio import create_async_engine

from integration_platform.interfaces.container import Container
from integration_platform.interfaces.settings import Settings


@pytest.fixture
async def runtime():
    url = os.environ.get("TEST_DATABASE_URL")
    if not url:
        pytest.skip("Set TEST_DATABASE_URL to run PostgreSQL tests")
    async with isolated_runtime(url) as container:
        yield container


@asynccontextmanager
async def isolated_runtime(url):
    schema = f"test_{uuid4().hex}"
    admin = create_async_engine(url, pool_pre_ping=True)
    async with admin.begin() as connection:
        await connection.execute(sa.schema.CreateSchema(schema))
    container = Container(
        Settings(database_url=url, fernet_key=Fernet.generate_key().decode(), api_key=uuid4().hex)
    )
    await container.db.engine.dispose()
    container.db.engine = create_async_engine(
        url,
        connect_args={"server_settings": {"search_path": schema}},
        pool_size=10,
    )
    try:

        def upgrade(connection):
            migration = Config()
            migration.set_main_option(
                "script_location", "integration_platform.infrastructure.db:migrations"
            )
            migration.attributes["connection"] = connection
            command.upgrade(migration, "head")

        async with container.db.engine.begin() as connection:
            await connection.run_sync(upgrade)
        yield container
    finally:
        await container.close()
        async with admin.begin() as connection:
            await connection.execute(sa.schema.DropSchema(schema, cascade=True))
        await admin.dispose()


@pytest.fixture
async def restartable_runtime():
    if os.environ.get("TEST_DOCKER_RESTART") != "1":
        pytest.skip("Set TEST_DOCKER_RESTART=1 to test an isolated PostgreSQL restart")
    name = f"ipo-vk-restart-test-{uuid4().hex}"
    password = uuid4().hex
    with socket.socket() as available:
        available.bind(("127.0.0.1", 0))
        port = available.getsockname()[1]

    async def docker(*args, env=None):
        process = await asyncio.create_subprocess_exec(
            "docker",
            *args,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            env=env,
        )
        output, error = await process.communicate()
        assert process.returncode == 0, error.decode(errors="replace")
        return output.decode().strip()

    await docker(
        "run",
        "--detach",
        "--name",
        name,
        "--publish",
        f"127.0.0.1:{port}:5432",
        "--env",
        "POSTGRES_PASSWORD",
        "postgres:17-alpine",
        env={**os.environ, "POSTGRES_PASSWORD": password},
    )
    try:
        dsn = f"postgresql://postgres:{password}@127.0.0.1:{port}/postgres"
        async with asyncio.timeout(20):
            while True:
                try:
                    connection = await asyncpg.connect(dsn, timeout=1)
                except (OSError, TimeoutError, asyncpg.PostgresError):
                    await asyncio.sleep(0.1)
                else:
                    await connection.close()
                    break

        async def change_state(action):
            await docker(action, name)

        async with isolated_runtime(
            dsn.replace("postgresql://", "postgresql+asyncpg://")
        ) as container:
            yield container, change_state
    finally:
        await docker("rm", "--force", name)
