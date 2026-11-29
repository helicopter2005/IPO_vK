from contextlib import asynccontextmanager
from datetime import timedelta
from uuid import uuid4

import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import create_async_engine

from integration_platform.infrastructure.db.schema import (
    bindings,
    inbox,
    metadata,
    runs,
    steps,
    tasks,
    writes,
)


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


    async def claim_task(self, worker, seconds):
        candidate = sa.select(tasks.c.id).where(
            tasks.c.status == "ready", tasks.c.run_at <= sa.func.clock_timestamp(),
        ).order_by(tasks.c.priority, tasks.c.run_at, tasks.c.id).limit(1).with_for_update(
            skip_locked=True
        )
        return await self.one(tasks.update().where(tasks.c.id == candidate.scalar_subquery())
                              .values(status="running", locked_by=worker, lease_token=uuid4(),
                                      locked_until=sa.func.clock_timestamp() + timedelta(seconds=seconds))
                              .returning(tasks))

    @staticmethod
    def owned_task(task):
        return (tasks.c.id == task["id"], tasks.c.lease_token == task["lease_token"],
                tasks.c.locked_until > sa.func.clock_timestamp())

    async def lock_task(self, task):
        return await self.one(sa.select(tasks).where(*self.owned_task(task)).with_for_update())

    async def heartbeat(self, task, seconds):
        result = await self.one(tasks.update().where(*self.owned_task(task)).values(
            locked_until=sa.func.clock_timestamp() + timedelta(seconds=seconds),
        ).returning(tasks.c.id))
        return result is not None

    async def expired_task(self):
        return await self.one(sa.select(tasks).where(
            tasks.c.status == "running", tasks.c.locked_until <= sa.func.clock_timestamp(),
        ).order_by(tasks.c.locked_until, tasks.c.id).limit(1).with_for_update(skip_locked=True))

    async def notify(self):
        await self.connection.execute(sa.select(sa.func.pg_notify("tasks_ready", "")))

    async def claim_binding(self, seconds):
        now = sa.func.clock_timestamp()
        candidate = sa.select(bindings.c.id).where(
            bindings.c.enabled, bindings.c.next_run_at <= now,
            sa.or_(bindings.c.locked_until.is_(None), bindings.c.locked_until <= now),
        ).order_by(bindings.c.next_run_at, bindings.c.id).limit(1).with_for_update(skip_locked=True)
        return await self.one(bindings.update().where(bindings.c.id == candidate.scalar_subquery())
                              .values(locked_until=now + timedelta(seconds=seconds),
                                      lease_token=uuid4()).returning(bindings))

    async def purge(self, cutoff):
        active = sa.select(steps.c.id).where(
            steps.c.run_id == runs.c.id, steps.c.status.in_(("pending", "running"))
        ).exists()
        candidates = await self.connection.scalars(sa.select(runs.c.id).where(
            runs.c.finished_at < cutoff, ~active
        ).limit(1000).with_for_update(skip_locked=True))
        ids = list(candidates)
        if ids:
            await self.connection.execute(runs.delete().where(runs.c.id.in_(ids), ~active))
        linked = sa.select(runs.c.id).where(runs.c.inbox_id == inbox.c.id).exists()
        await self.connection.execute(inbox.delete().where(inbox.c.received_at < cutoff, ~linked))
        await self.connection.execute(writes.delete().where(writes.c.written_at < cutoff))


class Database:
    def __init__(self, url):
        self.engine = create_async_engine(url, pool_pre_ping=True)
        self.lock_engine = create_async_engine(url, poolclass=sa.pool.NullPool)

    @asynccontextmanager
    async def entity_lock(self, key):
        # Independent connections avoid starving the queue and heartbeat pool.
        async with self.lock_engine.begin() as connection:
            await connection.execute(sa.text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"),
                                     {"key": key})
            yield

    @asynccontextmanager
    async def transaction(self):
        async with self.engine.begin() as connection:
            yield PgStore(connection)

    async def ping(self):
        async with self.engine.connect() as connection:
            await connection.execute(sa.select(sa.literal(1)))

    async def close(self):
        await self.engine.dispose()
        await self.lock_engine.dispose()
