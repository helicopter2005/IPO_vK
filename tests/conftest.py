import os
from uuid import uuid4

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
    schema = f"test_{uuid4().hex}"
    admin = create_async_engine(url)
    async with admin.begin() as connection:
        await connection.execute(sa.schema.CreateSchema(schema))
    container = Container(Settings(database_url=url, fernet_key=Fernet.generate_key().decode(),
                                   api_key=uuid4().hex))
    await container.db.engine.dispose()
    container.db.engine = create_async_engine(
        url, connect_args={"server_settings": {"search_path": schema}}, pool_size=10,
    )
    try:
        def upgrade(connection):
            migration = Config()
            migration.set_main_option("script_location", "integration_platform.infrastructure.db:migrations")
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
