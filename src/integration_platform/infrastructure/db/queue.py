from datetime import timedelta
from uuid import uuid4

import sqlalchemy as sa

from integration_platform.infrastructure.db.schema import tasks


class PgTaskQueue:
    def __init__(self, connection):
        self.connection = connection

    async def _one(self, statement):
        row = (await self.connection.execute(statement)).mappings().first()
        return dict(row) if row is not None else None

    async def enqueue(self, step_id, run_at, concurrency_key):
        await self.connection.execute(tasks.insert().values(
            step_run_id=step_id, run_at=run_at, concurrency_key=concurrency_key,
        ))
        await self._notify()

    async def claim(self, worker, seconds):
        now = sa.func.clock_timestamp()
        candidate = (
            sa.select(tasks.c.id)
            .where(tasks.c.status == "ready", tasks.c.run_at <= now)
            .order_by(tasks.c.priority, tasks.c.run_at, tasks.c.id)
            .limit(1)
            .with_for_update(skip_locked=True)
        )
        return await self._one(
            tasks.update().where(tasks.c.id == candidate.scalar_subquery()).values(
                status="running", locked_by=worker, lease_token=uuid4(),
                locked_until=now + timedelta(seconds=seconds),
            ).returning(tasks)
        )

    @staticmethod
    def _ownership(task):
        return (tasks.c.id == task["id"], tasks.c.lease_token == task["lease_token"],
                tasks.c.locked_until > sa.func.clock_timestamp())

    async def lock(self, task):
        return await self._one(sa.select(tasks).where(*self._ownership(task)).with_for_update())

    async def heartbeat(self, task, seconds):
        result = await self._one(
            tasks.update().where(*self._ownership(task)).values(
                locked_until=sa.func.clock_timestamp() + timedelta(seconds=seconds),
            ).returning(tasks.c.id)
        )
        return result is not None

    async def expired(self):
        return await self._one(
            sa.select(tasks).where(
                tasks.c.status == "running", tasks.c.locked_until <= sa.func.clock_timestamp(),
            ).order_by(tasks.c.locked_until, tasks.c.id).limit(1).with_for_update(skip_locked=True)
        )

    async def complete(self, task):
        await self.connection.execute(tasks.delete().where(tasks.c.id == task["id"]))
        await self._notify()

    async def reschedule(self, task, run_at):
        await self.connection.execute(tasks.update().where(tasks.c.id == task["id"]).values(
            run_at=run_at, status="ready", locked_until=None, locked_by=None, lease_token=None,
        ))
        await self._notify()

    async def _notify(self):
        await self.connection.execute(sa.select(sa.func.pg_notify("tasks_ready", "")))
