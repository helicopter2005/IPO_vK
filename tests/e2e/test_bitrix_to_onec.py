import asyncio
import json
import re
from contextlib import suppress
from datetime import timedelta
from pathlib import Path
from urllib.parse import urlsplit
from uuid import UUID, uuid4

import httpx
import pytest
import respx

from integration_platform.interfaces.api import create_app
from integration_platform.interfaces.scheduler import fire

EXAMPLE = Path(__file__).resolve().parents[2] / "examples" / "bitrix_deal_to_1c.json"
ENTITY_SET = "Document_ЗаказКлиента"
BITRIX_URL = "https://bitrix.example.test/rest/demo/"
ONEC_URL = "https://onec.example.test/odata/standard.odata/"


class Systems:
    def __init__(self, runtime, router):
        self.runtime = runtime
        self.token = uuid4().hex
        self.modified = runtime.clock().replace(microsecond=0)
        self.order_revision = self.modified
        self.orders = {}
        self.creates = 0
        self.updates = 0
        self.unavailable = 0
        self.enrichment_calls = 0
        self.reject = False
        self.hold_response = False
        self.created = asyncio.Event()
        self.deal = {
            "ID": "7", "TITLE": "  Demo order  ", "OPPORTUNITY": 100.0,
            "STAGE_ID": "NEW", "UF_CRM_INN": "123",
        }
        router.post(BITRIX_URL + "crm.deal.get").mock(side_effect=self.get_deal)
        router.post(BITRIX_URL + "crm.deal.list").mock(side_effect=self.list_deals)
        router.post(BITRIX_URL + "crm.deal.update").mock(side_effect=self.update_deal)
        self.enrichment_route = router.post("https://enrich.example.com/api/company").mock(
            side_effect=self.enrich
        )
        self.onec_route = router.route(url__regex=re.compile(r"^https://onec\.example\.test/odata/")).mock(
            side_effect=self.onec
        )

    def get_deal(self, _):
        return httpx.Response(200, json={"result": self.deal})

    def list_deals(self, request):
        params = json.loads(request.content)
        assert ">DATE_MODIFY" in params["FILTER"]
        return httpx.Response(200, json={"result": [
            {"ID": "7", "DATE_MODIFY": self.modified.isoformat(), "MODIFY_BY_ID": "23"}
        ]})

    def update_deal(self, _):
        self.updates += 1
        return httpx.Response(200, json={"result": True})

    def enrich(self, request):
        self.enrichment_calls += 1
        if self.enrichment_calls <= self.unavailable:
            return httpx.Response(503)
        return httpx.Response(200, json={"inn": json.loads(request.content)["inn"]})

    async def onec(self, request):
        assert request.headers["authorization"].startswith("Basic ")
        path = urlsplit(str(request.url)).path
        guid = re.search(r"guid'([^']+)'", path)
        if request.method == "GET" and guid:
            return httpx.Response(200, json=self.orders[guid[1]])
        if request.method == "GET":
            params = request.url.params
            marker = re.fullmatch(r"IntegrationKey eq '([a-f0-9]+)'", params["$filter"])
            if marker:
                items = [row for row in self.orders.values() if row["IntegrationKey"] == marker[1]]
            else:
                items = list(self.orders.values()) if params.get("$skip") == "0" else []
            return httpx.Response(200, json={"value": items})
        if self.reject:
            return httpx.Response(400)
        if request.method == "PATCH":
            self.orders[guid[1]].update(json.loads(request.content))
            return httpx.Response(204)
        assert request.method == "POST"
        self.creates += 1
        key = str(uuid4())
        record = {"Ref_Key": key, **json.loads(request.content), "Modified": self.order_revision.isoformat(),
                  "Author": "77"}
        self.orders[key] = record
        self.created.set()
        if self.hold_response:
            await asyncio.Event().wait()
        return httpx.Response(201, json=record)

    async def create_connections(self, api):
        configs = [
            {"name": "b24_main", "type": "bitrix24",
             "config": {"requests_per_second": 100, "integration_user_id": "99"},
             "secrets": {"base_url": BITRIX_URL, "application_token": self.token}},
            {"name": "onec_main", "type": "onec",
             "config": {"base_url": ONEC_URL, "idempotency_field": "IntegrationKey",
                        "integration_user_id": "77"},
             "secrets": {"username": "demo", "password": uuid4().hex}},
        ]
        for config in configs:
            response = await api.post("/connections", json=config)
            assert response.status_code == 201, response.text
            assert response.json()["secrets"] == "********"
            assert self.token not in response.text

    def webhook(self, *, revision=True):
        params = {
            "event": "ONCRMDEALUPDATE", "ts": str(int(self.modified.timestamp())),
            "data[FIELDS][ID]": "7", "auth[application_token]": self.token,
        }
        if revision:
            params["data[FIELDS][DATE_MODIFY]"] = self.modified.isoformat()
        return params


async def publish(api, graph):
    draft = await api.post("/flows", json={"definition": graph})
    assert draft.status_code == 201, draft.text
    flow_id = draft.json()["id"]
    version = await api.post(f"/flows/{flow_id}/publish")
    assert version.status_code == 201, version.text
    return flow_id, version.json()["id"]


@pytest.fixture
async def system(runtime):
    with respx.mock(assert_all_called=False) as router:
        systems = Systems(runtime, router)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=create_app(runtime)), base_url="http://local",
            headers={"X-API-Key": runtime.settings.api_key.get_secret_value()},
        ) as api:
            await systems.create_connections(api)
            yield systems, api


@pytest.fixture
async def scenario(system):
    remote, api = system
    graph = json.loads(EXAMPLE.read_text(encoding="utf-8"))
    graph["nodes"][4]["retry"] = {"policy": "fixed", "initial_seconds": 0.05}
    graph["nodes"][-1]["retry"] = {"policy": "fixed", "initial_seconds": 0}
    flow_id, version_id = await publish(api, graph)
    bindings = (await api.get(f"/flows/{flow_id}/triggers")).json()
    hook = next(binding["webhook_url"] for binding in bindings if binding["kind"] == "webhook")
    return remote, api, graph, flow_id, version_id, hook


@pytest.fixture
async def parallel_onec_scenario(scenario):
    remote, api, _, _, _, hook = scenario
    connections = await api.get("/connections")
    connection = next(item for item in connections.json() if item["name"] == "onec_main")
    body = {
        "name": connection["name"],
        "type": connection["type"],
        "config": {**connection["config"], "max_concurrency": 2},
    }
    response = await api.put(f"/connections/{connection['id']}", json=body)
    assert response.status_code == 200, response.text
    return remote, api, hook


async def drain(runtime, *, worker_id="e2e", lease=5):
    for _ in range(30):
        task = await runtime.engine.claim(worker_id, lease)
        if task is None:
            async with runtime.db.transaction() as store:
                ready = await store.find("tasks", status="ready")
            if ready is None:
                return
            await asyncio.sleep(max(0, (ready["run_at"] - runtime.clock()).total_seconds()) + 0.005)
        else:
            await runtime.engine.execute(task, runtime.log)
    pytest.fail("Task queue did not drain")


async def poll_now(runtime, flow_id):
    async with runtime.db.transaction() as store:
        await store.update("trigger_bindings", {"next_run_at": runtime.clock() - timedelta(seconds=1)},
                           enabled=True, kind="poll", flow_id=UUID(flow_id))
        binding = await store.claim_binding(5)
    assert binding["flow_id"] == UUID(flow_id)
    await fire(runtime, binding)


async def assert_succeeded(api, run_id):
    response = await api.get(f"/runs/{run_id}")
    assert response.status_code == 200, response.text
    run = response.json()
    assert run["status"] == "succeeded", run
    return run


async def send_deal_revision(remote, api, hook, *, title, amount):
    remote.modified += timedelta(seconds=1)
    remote.deal.update(TITLE=title, OPPORTUNITY=amount, DATE_MODIFY=remote.modified.isoformat())
    response = await api.post(hook, data=remote.webhook())
    assert response.status_code == 200, response.text
    return response.json()["events"][0]["run_id"]


async def claim_upsert(runtime, run_id, worker_id):
    while True:
        task = await runtime.engine.claim(worker_id, 30)
        assert task is not None, f"Run {run_id} did not reach upsert_1c"
        async with runtime.db.transaction() as store:
            step = await store.find("step_runs", id=task["step_run_id"])
        assert str(step["run_id"]) == run_id
        if step["node_id"] == "upsert_1c":
            return task
        await runtime.engine.execute(task, runtime.log)


async def execute_overlapping_upserts(runtime, first, second, first_request_arrived):
    async with asyncio.timeout(10), asyncio.TaskGroup() as workers:
        workers.create_task(runtime.engine.execute(first, runtime.log))
        await asyncio.wait_for(first_request_arrived.wait(), timeout=5)
        workers.create_task(runtime.engine.execute(second, runtime.log))


async def test_webhook_writes_onec_and_is_deduplicated(scenario):
    remote, api, _, flow_id, _, hook = scenario
    response = await api.post(hook, data=remote.webhook())
    assert response.status_code == 200, response.text
    run_id = response.json()["events"][0]["run_id"]
    assert (await api.post(hook, data=remote.webhook())).json() == {"events": [{"status": "duplicate"}]}
    await drain(remote.runtime)
    await assert_succeeded(api, run_id)
    async with remote.runtime.db.transaction() as store:
        links = await store.list("entity_links")
        assert len(links) == 1 and links[0]["source_entity_id"] == "7"
        assert links[0]["target_entity_id"] in remote.orders
    assert remote.creates == 1
    assert len((await api.get("/inbox", params={"flow_id": flow_id})).json()) == 1


async def test_poll_and_webhook_share_revision(scenario):
    remote, api, _, flow_id, _, hook = scenario
    await api.post(hook, data=remote.webhook())
    await poll_now(remote.runtime, flow_id)
    await drain(remote.runtime)
    runs = (await api.get("/runs")).json()
    assert len(runs) == 1
    await assert_succeeded(api, runs[0]["id"])
    bindings = (await api.get(f"/flows/{flow_id}/triggers")).json()
    assert next(binding for binding in bindings if binding["kind"] == "poll")["cursor"]


async def test_delayed_deal_revision_does_not_overwrite_newer_order(scenario):
    remote, api, _, _, _, hook = scenario
    runtime = remote.runtime
    old_at_enrichment = asyncio.Event()
    release_old = asyncio.Event()

    async def delay_old_enrichment(request):
        if json.loads(request.content)["inn"] == "123":
            old_at_enrichment.set()
            await release_old.wait()
        return remote.enrich(request)

    remote.enrichment_route.mock(side_effect=delay_old_enrichment)
    remote.deal.update(TITLE="Old revision", OPPORTUNITY=100, DATE_MODIFY=remote.modified.isoformat())
    old_response = await api.post(hook, data=remote.webhook())
    assert old_response.status_code == 200, old_response.text
    old_run_id = old_response.json()["events"][0]["run_id"]
    old_worker = asyncio.create_task(drain(runtime, worker_id="old-revision", lease=30))

    try:
        await asyncio.wait_for(old_at_enrichment.wait(), timeout=5)
        assert not remote.orders

        remote.modified += timedelta(seconds=1)
        remote.deal.update(
            TITLE="New revision", OPPORTUNITY=200, UF_CRM_INN="456",
            DATE_MODIFY=remote.modified.isoformat(),
        )
        new_response = await api.post(hook, data=remote.webhook())
        assert new_response.status_code == 200, new_response.text
        new_run_id = new_response.json()["events"][0]["run_id"]
        assert new_run_id != old_run_id
        await drain(runtime, worker_id="new-revision")
        await assert_succeeded(api, new_run_id)
        assert len(remote.orders) == 1
        order_id, order = next(iter(remote.orders.items()))
        assert (order["Description"], order["СуммаДокумента"]) == ("New revision", 200)
    finally:
        release_old.set()
        await old_worker

    old_run = await assert_succeeded(api, old_run_id)
    old_mapping = next(step["output"] for step in old_run["steps"] if step["node_id"] == "map_order")
    assert (old_mapping["Description"], old_mapping["СуммаДокумента"]) == ("Old revision", 100)
    assert set(remote.orders) == {order_id}
    final_order = remote.orders[order_id]
    assert (final_order["Description"], final_order["СуммаДокумента"]) == ("New revision", 200)


async def test_concurrent_upserts_create_only_one_order(parallel_onec_scenario):
    remote, api, hook = parallel_onec_scenario
    runtime = remote.runtime
    first_create_arrived = asyncio.Event()
    second_create_arrived = asyncio.Event()
    create_requests = 0

    async def hold_first_create(request):
        nonlocal create_requests
        if request.method == "POST":
            create_requests += 1
            if create_requests == 1:
                # Leave the fake order absent while the second worker attempts the same upsert.
                first_create_arrived.set()
                with suppress(TimeoutError):
                    await asyncio.wait_for(second_create_arrived.wait(), timeout=1)
            else:
                second_create_arrived.set()
        return await remote.onec(request)

    remote.onec_route.mock(side_effect=hold_first_create)
    first_run = await send_deal_revision(remote, api, hook, title="First revision", amount=100)
    first = await claim_upsert(runtime, first_run, "first-create")
    second_run = await send_deal_revision(remote, api, hook, title="Second revision", amount=200)
    second = await claim_upsert(runtime, second_run, "second-create")

    await execute_overlapping_upserts(runtime, first, second, first_create_arrived)

    await assert_succeeded(api, first_run)
    await assert_succeeded(api, second_run)
    assert create_requests == len(remote.orders) == 1
    async with runtime.db.transaction() as store:
        links = await store.list("entity_links", source_entity_id="7")
    assert [link["target_entity_id"] for link in links] == list(remote.orders)


async def test_in_flight_update_does_not_overwrite_newer_revision(parallel_onec_scenario):
    remote, api, hook = parallel_onec_scenario
    runtime = remote.runtime
    initial_run = await send_deal_revision(remote, api, hook, title="Initial revision", amount=50)
    await drain(runtime)
    await assert_succeeded(api, initial_run)
    assert len(remote.orders) == 1
    order_id = next(iter(remote.orders))
    older_patch_arrived = asyncio.Event()
    newer_patch_applied = asyncio.Event()

    async def hold_older_patch(request):
        if request.method != "PATCH":
            return await remote.onec(request)
        title = json.loads(request.content)["Description"]
        if title == "Older revision":
            # With no lock, the newer PATCH can take effect before this one.
            older_patch_arrived.set()
            with suppress(TimeoutError):
                await asyncio.wait_for(newer_patch_applied.wait(), timeout=1)
        response = await remote.onec(request)
        if title == "Newer revision":
            newer_patch_applied.set()
        return response

    remote.onec_route.mock(side_effect=hold_older_patch)
    older_run = await send_deal_revision(remote, api, hook, title="Older revision", amount=100)
    older = await claim_upsert(runtime, older_run, "older-update")
    newer_run = await send_deal_revision(remote, api, hook, title="Newer revision", amount=200)
    newer = await claim_upsert(runtime, newer_run, "newer-update")

    await execute_overlapping_upserts(runtime, older, newer, older_patch_arrived)

    await assert_succeeded(api, older_run)
    await assert_succeeded(api, newer_run)
    assert newer_patch_applied.is_set()
    assert remote.creates == 1
    assert set(remote.orders) == {order_id}
    order = remote.orders[order_id]
    assert (order["Description"], order["СуммаДокумента"]) == ("Newer revision", 200)


async def test_poll_rolls_back_inbox_and_cursor_together(scenario, monkeypatch):
    remote, api, _, flow_id, _, _ = scenario
    runtime = remote.runtime
    ingest = runtime.triggers.ingest

    async def fail_after_ingest(*args):
        await ingest(*args)
        raise RuntimeError("simulated poll transaction failure")

    monkeypatch.setattr(runtime.triggers, "ingest", fail_after_ingest)
    await poll_now(runtime, flow_id)
    assert (await api.get("/inbox")).json() == []
    assert (await api.get("/runs")).json() == []
    bindings = (await api.get(f"/flows/{flow_id}/triggers")).json()
    assert next(binding for binding in bindings if binding["kind"] == "poll")["cursor"] is None


async def test_webhook_authentication_and_body_limit(scenario):
    remote, api, _, _, _, hook = scenario
    payload = remote.webhook()
    payload["auth[application_token]"] = uuid4().hex
    denied = await api.post(hook, data=payload)
    assert denied.status_code == 401
    too_large = await api.post(hook, content=b"x" * (remote.runtime.settings.webhook_max_bytes + 1))
    assert too_large.status_code == 413
    assert (await api.get("/inbox")).json() == []


async def test_worker_lost_after_remote_create(scenario):
    remote, api, _, _, _, hook = scenario
    run_id = (await api.post(hook, data=remote.webhook())).json()["events"][0]["run_id"]
    runtime = remote.runtime
    for _ in range(4):
        task = await runtime.engine.claim("before-upsert", 5)
        await runtime.engine.execute(task, runtime.log)
    remote.hold_response = True
    task = await runtime.engine.claim("lost-worker", 0.3)
    worker = asyncio.create_task(runtime.engine.execute(task, runtime.log))
    await asyncio.wait_for(remote.created.wait(), timeout=2)
    worker.cancel()
    with pytest.raises(asyncio.CancelledError):
        await worker
    await asyncio.sleep(0.35)
    assert await runtime.engine.recover_expired()
    await drain(runtime)
    run = await assert_succeeded(api, run_id)
    assert next(step for step in run["steps"] if step["node_id"] == "upsert_1c")["attempt"] == 2
    assert remote.creates == 1
    assert len(remote.orders) == 1


async def test_retries_transient_enrichment(scenario):
    remote, api, _, _, _, hook = scenario
    remote.unavailable = 3
    run_id = (await api.post(hook, data=remote.webhook())).json()["events"][0]["run_id"]
    runtime = remote.runtime
    for _ in range(3):
        task = await runtime.engine.claim("initial", 5)
        await runtime.engine.execute(task, runtime.log)
    async with runtime.db.transaction() as store:
        scheduled = await store.find("tasks", status="ready")
        assert scheduled["run_at"] > runtime.clock()
    await drain(runtime)
    run = await assert_succeeded(api, run_id)
    assert next(step for step in run["steps"] if step["node_id"] == "enrich")["attempt"] == 4


async def test_retry_permanent_onec_failure_manually(scenario):
    remote, api, _, _, _, hook = scenario
    remote.reject = True
    run_id = (await api.post(hook, data=remote.webhook())).json()["events"][0]["run_id"]
    await drain(remote.runtime)
    broken = (await api.get(f"/runs/{run_id}")).json()
    assert broken["status"] == "failed"
    step = next(step for step in broken["steps"] if step["node_id"] == "upsert_1c")
    assert step["error"]["code"] == "permanent"
    assert step["attempt"] == 1
    remote.reject = False
    restarted = await api.post(f"/runs/{run_id}/steps/upsert_1c/retry")
    assert restarted.status_code == 200, restarted.text
    await drain(remote.runtime)
    await assert_succeeded(api, run_id)
    assert remote.creates == 1


@pytest.mark.parametrize("ignore_author", [True, False])
async def test_bidirectional_echo_protection(scenario, ignore_author):
    remote, api, _, _, _, hook = scenario
    await api.post(hook, data=remote.webhook())
    await drain(remote.runtime)
    reverse = {
        "name": "reverse",
        "settings": {"loop_guard": {"ignore_integration_author": ignore_author}},
        "nodes": [
            {"id": "poll", "type": "onec.poll", "config": {
                "entity_set": ENTITY_SET, "connection": "onec_main", "modified_field": "Modified",
                "author_field": "Author", "interval_seconds": 60}},
            {"id": "read", "type": "onec.get", "config": {
                "entity_set": ENTITY_SET, "connection": "onec_main", "id": "=trigger.entity_id"}},
            {"id": "echo", "type": "guard.echo", "config": {
                "entity_type": ENTITY_SET, "connection": "onec_main", "entity_id": "=trigger.entity_id",
                "fields": "=nodes.read", "compare": ["Description", "СуммаДокумента"]}},
            {"id": "write", "type": "bitrix24.update_entity", "config": {
                "entity": "deal", "connection": "b24_main", "id": "7",
                "data": {"TITLE": "=nodes.read.Description"}}},
        ],
        "edges": [
            {"id": "1", "source": "poll", "target": "read"},
            {"id": "2", "source": "read", "target": "echo"},
            {"id": "3", "source": "echo", "target": "write"},
        ],
    }
    flow_id, _ = await publish(api, reverse)
    await poll_now(remote.runtime, flow_id)
    await drain(remote.runtime)
    assert remote.updates == 0
    inbox = (await api.get("/inbox", params={"flow_id": flow_id})).json()
    assert len(inbox) == 1
    if ignore_author:
        assert inbox[0]["status"] == "ignored_echo"
        assert inbox[0]["run_id"] is None
    else:
        run = await assert_succeeded(api, inbox[0]["run_id"])
        assert next(step for step in run["steps"] if step["node_id"] == "echo")["status"] == "stopped"


async def test_publish_keeps_active_run_on_original_version(scenario):
    remote, api, graph, flow_id, version_id, hook = scenario
    run_id = (await api.post(hook, data=remote.webhook())).json()["events"][0]["run_id"]
    graph["nodes"][-2]["config"]["mapping"]["Description"] = "Changed draft"
    await api.put(f"/flows/{flow_id}", json={"definition": graph})
    assert (await api.post(f"/flows/{flow_id}/publish")).status_code == 201
    assert any(item.get("webhook_url") == hook
               for item in (await api.get(f"/flows/{flow_id}/triggers")).json())
    await drain(remote.runtime)
    assert (await assert_succeeded(api, run_id))["flow_version_id"] == version_id
    assert next(iter(remote.orders.values()))["Description"] == "  Demo order  "


async def test_disabled_webhook_is_replayable(scenario):
    remote, api, _, flow_id, _, hook = scenario
    await api.post(f"/flows/{flow_id}/disable")
    response = await api.post(hook, data=remote.webhook(revision=False))
    assert response.json()["events"][0]["status"] == "ignored_disabled"
    inbox = (await api.get("/inbox", params={"flow_id": flow_id})).json()
    assert len(inbox) == 1 and inbox[0]["run_id"] is None
    assert remote.token not in json.dumps(inbox)
    await api.post(f"/flows/{flow_id}/enable")
    run_id = (await api.post(f"/inbox/{inbox[0]['id']}/replay")).json()["run_id"]
    await drain(remote.runtime)
    await assert_succeeded(api, run_id)


async def test_publish_rejects_cycle(scenario):
    _, api, graph, flow_id, _, _ = scenario
    graph["edges"].append({"id": "cycle", "source": "upsert_1c", "target": "get_deal"})
    saved = await api.put(f"/flows/{flow_id}", json={"definition": graph})
    assert saved.status_code == 200
    response = await api.post(f"/flows/{flow_id}/publish")
    assert response.status_code == 422
    cycle = next(issue for issue in response.json()["error"]["details"] if issue["code"] == "cycle")
    assert set(cycle["related_nodes"]) == {"get_deal", "echo_check", "enrich", "map_order", "upsert_1c"}
