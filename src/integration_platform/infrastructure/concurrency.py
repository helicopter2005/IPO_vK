import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager


class ProcessLimiter:
    def __init__(self):
        self._slots: dict[tuple[str, int], asyncio.Semaphore] = {}

    @asynccontextmanager
    async def slot(self, key: str | None, maximum: int) -> AsyncIterator[None]:
        if key is None:
            yield
        else:
            semaphore = self._slots.setdefault((key, maximum), asyncio.Semaphore(maximum))
            async with semaphore:
                yield
