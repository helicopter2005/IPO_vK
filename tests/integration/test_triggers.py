from datetime import timedelta

from httpx import ASGITransport, AsyncClient

from integration_platform.interfaces.api import create_app
from integration_platform.interfaces.scheduler import fire


async def test_schedule_persists_disabled_event_for_replay(runtime):
    api_key = runtime.settings.api_key.get_secret_value()
    async with AsyncClient(
        transport=ASGITransport(app=create_app(runtime)), base_url="http://test",
        headers={"X-API-Key": api_key},
    ) as client:
        created = await client.post("/flows", json={"definition": {
            "name": "scheduled",
            "nodes": [{"id": "start", "type": "trigger.schedule", "config": {"interval_seconds": 1}}],
            "edges": [],
        }})
        assert created.status_code == 201, created.text
        flow_id = created.json()["id"]
        published = await client.post(f"/flows/{flow_id}/publish")
        assert published.status_code == 201, published.text
        assert (await client.post(f"/flows/{flow_id}/disable")).status_code == 200
        async with runtime.db.transaction() as store:
            await store.update("trigger_bindings", {"next_run_at": runtime.clock() - timedelta(seconds=1)},
                               enabled=True)
            binding = await store.claim_binding(5)
        await fire(runtime, binding)
        rows = (await client.get("/inbox", params={"status": "ignored_disabled"})).json()
        assert len(rows) == 1
        assert "fired_at" in rows[0]["payload"]["payload"]
        assert (await client.get("/runs")).json() == []
        await client.post(f"/flows/{flow_id}/enable")
        replayed = await client.post(f"/inbox/{rows[0]['id']}/replay")
        assert replayed.status_code == 202, replayed.text
        run = (await client.get(f"/runs/{replayed.json()['run_id']}")).json()
        assert run["status"] == "succeeded"
        assert run["inbox_id"] == rows[0]["id"]
