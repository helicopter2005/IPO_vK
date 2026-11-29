import asyncio
from datetime import timedelta

from sqlalchemy import text

from integration_platform.domain.errors import RetryableError
from integration_platform.interfaces.container import Container

LEADER_LOCK = 13289_42


async def run_scheduler(runtime: Container):
    while True:
        try:
            async with runtime.db.engine.connect() as leader:
                acquired = await leader.scalar(text("SELECT pg_try_advisory_lock(:key)"),
                                               {"key": LEADER_LOCK})
                await leader.commit()
                if acquired:
                    try:
                        await schedule(runtime, leader)
                    finally:
                        try:
                            await leader.scalar(text("SELECT pg_advisory_unlock(:key)"),
                                                {"key": LEADER_LOCK})
                            await leader.commit()
                        except Exception:
                            await leader.invalidate()
        except Exception as exc:
            runtime.log.warning("scheduler_iteration_failed", error_type=type(exc).__name__)
        await asyncio.sleep(2)


async def schedule(runtime, leader):
    clean_at = runtime.clock()
    while True:
        # The dedicated connection retains the session lock and detects a lost session.
        await leader.scalar(text("SELECT 1"))
        await leader.commit()
        for _ in range(50):
            if not await runtime.engine.recover_expired():
                break
        for _ in range(50):
            async with runtime.db.transaction() as store:
                binding = await store.claim_binding(runtime.settings.lease_seconds)
            if binding is None:
                break
            await fire(runtime, binding)
        if runtime.clock() >= clean_at:
            async with runtime.db.transaction() as store:
                await store.purge(runtime.clock() - timedelta(days=runtime.settings.retention_days))
            clean_at = runtime.clock() + timedelta(hours=1)
        await asyncio.sleep(1)


async def fire(runtime, binding):
    try:
        # Bound network time to leave room for committing under the binding lease.
        async with asyncio.timeout(runtime.settings.lease_seconds * 0.8):
            version, events, cursor = await runtime.triggers.fetch(binding)
        await runtime.triggers.finish(binding, version, events, cursor)
    except Exception as exc:
        runtime.log.warning("trigger_failed", flow_id=str(binding["flow_id"]),
                            node_id=binding["node_id"], error_type=type(exc).__name__)
        delay = max(5, exc.retry_after) if isinstance(exc, RetryableError) else 5
        await runtime.triggers.defer(binding, delay)
