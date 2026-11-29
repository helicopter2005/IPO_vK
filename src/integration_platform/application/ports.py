from collections.abc import Awaitable, Callable
from contextlib import AbstractAsyncContextManager, AsyncExitStack
from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from typing import Any, Protocol
from uuid import UUID

from pydantic import BaseModel

from integration_platform.domain.events import ChangeEvent
from integration_platform.domain.flow import RetryConfig

Record = dict[str, Any]


class TaskQueue(Protocol):
    async def enqueue(self, step_id: UUID, run_at: datetime, concurrency_key: str | None) -> None: ...
    async def claim(self, worker: str, seconds: float) -> Record | None: ...
    async def lock(self, task: Record) -> Record | None: ...
    async def heartbeat(self, task: Record, seconds: float) -> bool: ...
    async def expired(self) -> Record | None: ...
    async def complete(self, task: Record) -> None: ...
    async def reschedule(self, task: Record, run_at: datetime) -> None: ...


class Store(Protocol):
    @property
    def queue(self) -> TaskQueue: ...
    async def find(self, table: str, *, lock: bool = False, **where: Any) -> Record | None: ...
    async def list(
        self,
        table: str,
        *,
        order: str | None = None,
        limit: int | None = None,
        offset: int = 0,
        **where: Any,
    ) -> list[Record]: ...
    async def insert(
        self, table: str, values: Record, *, ignore: tuple[str, ...] = ()
    ) -> Record | None: ...
    async def update(self, table: str, values: Record, **where: Any) -> None: ...
    async def delete(self, table: str, **where: Any) -> None: ...
    async def claim_binding(self, seconds: float) -> Record | None: ...


UnitOfWork = Callable[[], AbstractAsyncContextManager[Store]]
EntityLock = Callable[[str], AbstractAsyncContextManager[None]]


class SecretCipher(Protocol):
    def encrypt(self, data: Record) -> bytes: ...
    def decrypt(self, data: bytes) -> Record: ...


class Clock(Protocol):
    def __call__(self) -> datetime: ...


class ExpressionEvaluator(Protocol):
    def references(self, expression: str) -> set[str]: ...
    def evaluate(self, expression: str, context: Record) -> Any: ...


class Logger(Protocol):
    def bind(self, **fields: Any) -> "Logger": ...
    def info(self, event: str, **fields: Any) -> Any: ...
    def debug(self, event: str, **fields: Any) -> Any: ...
    def warning(self, event: str, **fields: Any) -> Any: ...


class ConcurrencyLimiter(Protocol):
    def slot(self, key: str | None, maximum: int) -> AbstractAsyncContextManager[None]: ...


class QueueMetrics(Protocol):
    def observe(self, depth: int, lag_seconds: float, failed_ratio: float) -> None: ...


class CorrelationCarrier(Protocol):
    def inject(self, fields: Record, correlation_id: UUID) -> Record: ...


class LoopGuard(Protocol):
    async def is_echo(self, event: ChangeEvent, settings: Record, store: Store) -> bool: ...


class NodeCategory(StrEnum):
    TRIGGER = "trigger"
    ACTION = "action"
    TRANSFORM = "transform"
    GUARD = "guard"


@dataclass(frozen=True)
class NodeResult:
    output: Record | None = None
    status: str = "ok"
    port: str | None = None


@dataclass
class NodeContext:
    run_id: UUID
    flow_id: UUID
    node_id: str
    attempt: int
    correlation_id: UUID
    trigger: Record
    nodes: dict[str, Record]
    uow: UnitOfWork
    cipher: SecretCipher
    log: Logger
    clock: Clock
    entity_lock: EntityLock
    resources: AsyncExitStack
    writes: list[Record] = field(default_factory=list)
    links: list[Record] = field(default_factory=list)

    @property
    def idempotency_key(self) -> str:
        return f"{self.run_id}:{self.node_id}"

    async def lock_entity(self, key: str) -> None:
        await self.resources.enter_async_context(self.entity_lock(key))

    async def connection(self, name: str) -> Record:
        from integration_platform.domain.errors import PermanentError

        async with self.uow() as store:
            row = await store.find("connections", name=name)
        if row is None:
            raise PermanentError("Connection does not exist")
        return {**row, "secrets": self.cipher.decrypt(row["secrets"])}


@dataclass(frozen=True)
class PollResult:
    events: list[ChangeEvent]
    cursor: Record | None


class WebhookTrigger(Protocol):
    def authenticate(
        self, headers: Record, body: bytes, config: BaseModel, connection: Record
    ) -> None: ...
    def parse(self, headers: Record, body: bytes, config: BaseModel) -> list[ChangeEvent]: ...


class PollingSource(Protocol):
    async def poll(
        self, config: BaseModel, connection: Record, cursor: Record | None, now: datetime
    ) -> PollResult: ...


NodeExecutor = Callable[[NodeContext, BaseModel], Awaitable[NodeResult]]


@dataclass(frozen=True)
class NodeType:
    name: str
    category: NodeCategory
    config_model: type[BaseModel]
    execute: NodeExecutor | None = None
    handles: frozenset[str] = frozenset()
    default_retry: RetryConfig = field(default_factory=RetryConfig)
    trigger_kind: str | None = None
    webhook: WebhookTrigger | None = None
    polling: PollingSource | None = None


@dataclass(frozen=True)
class ConnectionType:
    config_model: type[BaseModel]
    secrets_model: type[BaseModel]
    test: Callable[[Record], Any]
