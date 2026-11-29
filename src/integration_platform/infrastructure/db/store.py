from contextlib import asynccontextmanager

import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import create_async_engine

from integration_platform.infrastructure.db.schema import metadata


def _where(table, filters):
    return [
        table.c[key.removesuffix("__gte")] >= value if key.endswith("__gte") else
        table.c[key.removesuffix("__lte")] <= value if key.endswith("__lte") else
        table.c[key.removesuffix("__lt")] < value if key.endswith("__lt") else
        table.c[key.removesuffix("__in")].in_(value) if key.endswith("__in") else
        table.c[key] == value
        for key, value in filters.items()
    ]


class PgStore:
    def __init__(self, connection):
        self.connection = connection

    async def one(self, statement):
        row = (await self.connection.execute(statement)).mappings().first()
        return dict(row) if row is not None else None

    async def find(self, table, *, lock=False, **where):
        relation = metadata.tables[table]
        statement = sa.select(relation).where(*_where(relation, where)).limit(1)
        return await self.one(statement.with_for_update() if lock else statement)

    async def list(self, table, *, order=None, limit=None, offset=0, **where):
        relation = metadata.tables[table]
        statement = sa.select(relation).where(*_where(relation, where)).limit(limit).offset(offset)
        if order:
            column = relation.c[order.removeprefix("-")]
            statement = statement.order_by(column.desc() if order.startswith("-") else column,
                                           relation.c.id)
        return [dict(row) for row in (await self.connection.execute(statement)).mappings()]

    async def insert(self, table, values, *, ignore=()):
        relation = metadata.tables[table]
        statement = insert(relation).values(**values)
        if ignore:
            statement = statement.on_conflict_do_nothing(index_elements=list(ignore))
        return await self.one(statement.returning(relation))

    async def update(self, table, values, **where):
        relation = metadata.tables[table]
        await self.connection.execute(
            relation.update().where(*_where(relation, where)).values(**values)
        )

    async def delete(self, table, **where):
        relation = metadata.tables[table]
        await self.connection.execute(relation.delete().where(*_where(relation, where)))


class Database:
    def __init__(self, url):
        self.engine = create_async_engine(url, pool_pre_ping=True)

    @asynccontextmanager
    async def transaction(self):
        async with self.engine.begin() as connection:
            yield PgStore(connection)

    async def ping(self):
        async with self.engine.connect() as connection:
            await connection.execute(sa.select(sa.literal(1)))

    async def close(self):
        await self.engine.dispose()
