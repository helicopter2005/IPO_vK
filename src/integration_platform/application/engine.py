from contextlib import AsyncExitStack
from datetime import timedelta
from uuid import UUID, uuid4

from pydantic import ValidationError

from integration_platform.application.management import required
from integration_platform.application.ports import (
    Clock,
    ConcurrencyLimiter,
    EntityLock,
    ExpressionEvaluator,
    Logger,
    NodeContext,
    NodeResult,
    Record,
    SecretCipher,
    Store,
    UnitOfWork,
)
from integration_platform.application.registry import Registry
from integration_platform.application.validation import resolve
from integration_platform.domain.errors import Conflict, PermanentError, RetryableError
from integration_platform.domain.events import ChangeEvent
from integration_platform.domain.flow import FlowDefinition, NodeSpec
from integration_platform.domain.graph import ExecutionPlan, next_status
from integration_platform.domain.run import TERMINAL, RunStatus, StepStatus


class Engine:
    def __init__(self, uow: UnitOfWork, registry: Registry, evaluator: ExpressionEvaluator,
                 cipher: SecretCipher, clock: Clock, limiter: ConcurrencyLimiter,
                 entity_lock: EntityLock) -> None:
        self.uow = uow
        self.registry = registry
        self.evaluator = evaluator
        self.cipher = cipher
        self.clock = clock
        self.limiter = limiter
        self.entity_lock = entity_lock

    async def start(self, store: Store, version: Record, trigger_id: str, event: ChangeEvent,
                    inbox_id: UUID | None = None) -> Record:
        run = {"id": uuid4(), "flow_id": version["flow_id"], "flow_version_id": version["id"],
               "inbox_id": inbox_id, "trigger_node_id": trigger_id, "status": RunStatus.RUNNING,
               "correlation_id": uuid4()}
        await store.insert("runs", run)
        for node in FlowDefinition.model_validate(version["definition"]).nodes:
            if not self.registry.nodes[node.type].trigger_kind:
                continue
            triggered = node.id == trigger_id
            await store.insert("step_runs", {
                "id": uuid4(), "run_id": run["id"], "node_id": node.id,
                "status": StepStatus.OK if triggered else StepStatus.SKIPPED,
                "output": event.model_dump(mode="json") if triggered else None,
                "finished_at": self.clock(),
            })
        await self.advance(store, run, version)
        return await required(store, "runs", id=run["id"])

    async def enqueue(self, store: Store, step_id: UUID, node: NodeSpec) -> None:
        connection = node.config.get("connection")
        await store.insert("tasks", {
            "step_run_id": step_id, "run_at": self.clock(),
            "concurrency_key": connection if isinstance(connection, str) and not connection.startswith("=")
            else None,
        })
        await store.notify()

    async def advance(self, store: Store, run: Record, version: Record) -> None:
        if run["status"] != RunStatus.RUNNING:
            return
        steps = await store.list("step_runs", run_id=run["id"])
        states = {step["node_id"]: StepStatus(step["status"]) for step in steps}
        ports = {step["node_id"]: step["output_port"] for step in steps}
        plan = ExecutionPlan.model_validate(version["plan"])
        nodes = {node.id: node for node in FlowDefinition.model_validate(version["definition"]).nodes}
        for key in plan.order:
            if key in states:
                continue
            state = next_status(plan.incoming[key], states, ports)
            if state is None:
                continue
            step_id = uuid4()
            await store.insert("step_runs", {
                "id": step_id, "run_id": run["id"], "node_id": key, "status": state,
                "finished_at": self.clock() if state == StepStatus.SKIPPED else None,
            })
            states[key] = state
            if state == StepStatus.PENDING:
                await self.enqueue(store, step_id, nodes[key])
        if len(states) == len(nodes) and all(state in TERMINAL for state in states.values()):
            await store.update("runs", {"status": RunStatus.SUCCEEDED, "finished_at": self.clock()},
                               id=run["id"])

    async def claim(self, worker: str, lease: float) -> Record | None:
        async with self.uow() as store:
            task = await store.claim_task(worker, lease)
            if task is None:
                return None
            step = await required(store, "step_runs", id=task["step_run_id"])
            step.update(status=StepStatus.RUNNING, attempt=step["attempt"] + 1,
                        started_at=self.clock(), finished_at=None)
            await store.update("step_runs", {
                key: step[key] for key in ("status", "attempt", "started_at", "finished_at")
            }, id=step["id"])
            return task

    async def execute(self, task: Record, logger: Logger) -> None:
        async with AsyncExitStack() as resources:
            await self.execute_with_resources(task, logger, resources)

    async def execute_with_resources(self, task: Record, logger: Logger,
                                     resources: AsyncExitStack) -> None:
        async with self.uow() as store:
            if await store.lock_task(task) is None:
                return
            step, run, version, node = await self.load_step(store, task)
            plan = ExecutionPlan.model_validate(version["plan"])
            finished = {item["node_id"]: item["output"]
                        for item in await store.list("step_runs", run_id=run["id"], status=StepStatus.OK)}
            trigger = finished[run["trigger_node_id"]]
            outputs = {key: finished[key] for key in plan.ancestors[node.id] if key in finished}
        context = NodeContext(
            run["id"], run["flow_id"], node.id, step["attempt"], run["correlation_id"], trigger,
            outputs, self.uow, self.cipher, logger, self.clock, self.entity_lock, resources,
        )
        bound_log = logger.bind(
            run_id=str(context.run_id), flow_id=str(context.flow_id), node_id=context.node_id,
            correlation_id=str(context.correlation_id), attempt=context.attempt,
        )
        context.log = bound_log
        inputs = {"trigger": trigger, "nodes": outputs,
                  "run": {"id": str(context.run_id), "flow_id": str(context.flow_id)}}
        error: Exception | None = None
        result = None
        try:
            kind = self.registry.nodes[node.type]
            try:
                config = kind.config_model.model_validate(resolve(node.config, self.evaluator, inputs))
            except (ValidationError, ValueError) as exc:
                raise PermanentError("Resolved node configuration is invalid") from exc
            key = task["concurrency_key"] or getattr(config, "connection", None)
            maximum = 1
            if isinstance(key, str):
                connection = await context.connection(key)
                maximum = connection["config"].get("max_concurrency", 1)
            assert kind.execute is not None
            async with self.limiter.slot(key, maximum):
                result = await kind.execute(context, config)
        except (PermanentError, RetryableError) as exc:
            error = exc
        except Exception as exc:
            error = RetryableError("Unexpected node exception")
            bound_log.warning("node_exception", error_type=type(exc).__name__)
        async with self.uow() as store:
            if await store.lock_task(task) is None:
                bound_log.warning("task_lease_lost")
                return
            # This lock serializes DAG advancement across completed parallel branches.
            run = await required(store, "runs", id=run["id"], lock=True)
            if error is not None:
                await self.fail(store, task, step, run, node, error, inputs=inputs)
                outcome = "error"
            else:
                assert result is not None
                await self.succeed(store, task, step, run, version, result, context, inputs)
                outcome = result.status
        bound_log.info("step_finished", outcome=outcome)

    async def load_step(self, store: Store, task: Record) -> tuple[Record, Record, Record, NodeSpec]:
        step = await required(store, "step_runs", id=task["step_run_id"])
        run = await required(store, "runs", id=step["run_id"])
        version = await required(store, "flow_versions", id=run["flow_version_id"])
        node = next(node for node in FlowDefinition.model_validate(version["definition"]).nodes
                    if node.id == step["node_id"])
        return step, run, version, node

    async def succeed(self, store: Store, task: Record, step: Record, run: Record, version: Record,
                      result: NodeResult, context: NodeContext, inputs: Record) -> None:
        for link in context.links:
            keys = {key: value for key, value in link.items() if key != "target_entity_id"}
            if await store.insert("entity_links", {"id": uuid4(), **link}, ignore=tuple(keys)) is None:
                await store.update("entity_links", {"target_entity_id": link["target_entity_id"],
                                                    "updated_at": self.clock()}, **keys)
        for write in context.writes:
            await store.insert("sync_writes", {"id": uuid4(), "run_id": run["id"], **write})
        await store.update("step_runs", {
            "status": StepStatus.STOPPED if result.status == "stop" else StepStatus.OK,
            "output": result.output, "output_port": result.port, "input": inputs,
            "error": None, "finished_at": self.clock(),
        }, id=step["id"])
        await self.advance(store, run, version)
        await store.delete("tasks", id=task["id"])
        await store.notify()

    async def fail(self, store: Store, task: Record, step: Record, run: Record,
                   node: NodeSpec, error: Exception, *, inputs: Record | None = None) -> None:
        policy = node.retry or self.registry.nodes[node.type].default_retry
        details = {"code": "permanent" if isinstance(error, PermanentError) else "retryable",
                   "message": str(error)}
        status = StepStatus.FAILED
        if isinstance(error, RetryableError):
            delay = self.registry.retries[policy.policy](policy, step["attempt"])
            if delay is not None:
                status = StepStatus.PENDING
                await store.update("tasks", {
                    "run_at": self.clock() + timedelta(seconds=max(delay, error.retry_after)),
                    "status": "ready", "locked_until": None, "locked_by": None, "lease_token": None,
                }, id=task["id"])
        await store.update("step_runs", {"status": status, "error": details,
                                         "input": inputs, "finished_at": self.clock()}, id=step["id"])
        if status == StepStatus.FAILED:
            await store.update("runs", {"status": RunStatus.FAILED, "error": details,
                                        "finished_at": self.clock()}, id=run["id"])
            await store.delete("tasks", id=task["id"])
        await store.notify()

    async def recover_expired(self) -> bool:
        async with self.uow() as store:
            task = await store.expired_task()
            if task is None:
                return False
            step, run, _, node = await self.load_step(store, task)
            run = await required(store, "runs", id=run["id"], lock=True)
            await self.fail(store, task, step, run, node, RetryableError("Worker lease expired"),
                            inputs=step["input"])
            return True

    async def retry(self, store: Store, run_id: UUID, node_id: str) -> Record:
        run = await required(store, "runs", id=run_id, lock=True)
        step = await required(store, "step_runs", run_id=run_id, node_id=node_id)
        if step["status"] != StepStatus.FAILED:
            raise Conflict("Only a failed step can be retried")
        version = await required(store, "flow_versions", id=run["flow_version_id"])
        node = next(node for node in FlowDefinition.model_validate(version["definition"]).nodes
                    if node.id == node_id)
        await store.update("step_runs", {"attempt": 0, "status": StepStatus.PENDING,
                                         "error": None, "finished_at": None}, id=step["id"])
        other_steps = await store.list("step_runs", run_id=run_id, status=StepStatus.FAILED)
        if not other_steps:
            await store.update("runs", {"status": RunStatus.RUNNING, "error": None,
                                        "finished_at": None}, id=run["id"])
        await self.enqueue(store, step["id"], node)
        return await required(store, "step_runs", id=step["id"])
