"""Local, stateful HTTP fixtures for the customer workload."""

import asyncio
import re
from bisect import bisect_right
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

app = FastAPI()
ORDER_PATH = re.compile(r"Orders\(guid'([0-9a-f-]+)'\)")


@dataclass
class Pair:
    deals: dict = field(default_factory=dict)
    published: list = field(default_factory=list)
    inventory: list = field(default_factory=list)
    inventory_times: list = field(default_factory=list)
    orders: dict = field(default_factory=dict)
    markers: dict = field(default_factory=dict)
    faults: dict = field(default_factory=dict)
    stats: Counter = field(default_factory=Counter)

    def replace_inventory(self, rows):
        self.inventory = sorted(rows, key=lambda row: (row["Modified"], row["Ref_Key"]))
        self.inventory_times = [row["Modified"] for row in self.inventory]


pairs = defaultdict(Pair)


def now():
    return datetime.now(UTC)


@app.get("/health")
async def health():
    return {"status": "ok"}


@app.post("/control/{pair}/deals")
async def deals(pair: str, rows: list[dict]):
    state = pairs[pair]
    for row in rows:
        state.deals[row["ID"]] = row
        if row.get("poll"):
            state.published.append(row)
    return {"received": len(rows)}


@app.post("/control/{pair}/inventory")
async def inventory(pair: str, size: int):
    start = now() - timedelta(minutes=10)
    pairs[pair].replace_inventory(
        [
            {
                "Ref_Key": str(UUID(int=index + 1)),
                "Revision": 1,
                "Modified": (start + timedelta(seconds=index * 480 / size)).isoformat(),
            }
            for index in range(size)
        ]
    )
    return {"size": size}


@app.post("/control/{pair}/revise")
async def revise(pair: str, count: int):
    state = pairs[pair]
    stamp = now().isoformat()
    revision = [dict(row, Revision=2, Modified=stamp) for row in state.inventory[:count]]
    state.replace_inventory(state.inventory[count:] + revision)
    return revision


@app.post("/control/{pair}/fault")
async def fault(pair: str, path: str, mode: str):
    pairs[pair].faults[path] = mode
    return {"mode": mode}


@app.get("/control/{pair}/state")
async def snapshot(pair: str):
    state = pairs[pair]
    return {"stats": state.stats, "orders": list(state.orders.values())}


async def failure(state, path):
    mode = state.faults.get(path)
    if mode == "slow":
        state.stats[f"{path}_slow"] += 1
        await asyncio.sleep(3)
    if mode == "503":
        state.stats[f"{path}_503"] += 1
        return JSONResponse(status_code=503, content={"error": "fixture unavailable"})
    return None


@app.post("/{pair}/rest/{method}")
async def bitrix(pair: str, method: str, request: Request):
    state = pairs[pair]
    if method == "profile":
        return {"result": {"ID": "bench"}}
    body = await request.json()
    if method == "crm.deal.get":
        return {"result": state.deals.get(str(body["ID"]))}
    if method != "crm.deal.list":
        return JSONResponse(status_code=404, content={"error": "unknown method"})
    state.stats["source_requests"] += 1
    error = await failure(state, "source")
    if error is not None:
        return error
    cursor = body["FILTER"][">DATE_MODIFY"]
    rows = sorted(
        (row for row in state.published if row["DATE_MODIFY"] > cursor),
        key=lambda row: (row["DATE_MODIFY"], row["ID"]),
    )
    start = body["start"]
    page = rows[start : start + 50]
    state.stats["source_rows"] += len(page)
    response = {"result": page}
    if start + 50 < len(rows):
        response["next"] = start + 50
    return response


@app.get("/{pair}/odata/")
async def metadata(pair: str):
    return {"value": [{"name": "Orders"}, {"name": "Records"}]}


@app.get("/{pair}/odata/{collection}")
async def read_odata(pair: str, collection: str, request: Request):
    state = pairs[pair]
    parameters = request.query_params
    if collection == "Records":
        state.stats["bulk_pages"] += 1
        lower = parameters["$filter"].split("'", 2)[1] + "+00:00"
        start = bisect_right(state.inventory_times, lower) + int(parameters["$skip"])
        page = state.inventory[start : start + int(parameters["$top"])]
        state.stats["bulk_rows"] += len(page)
        return {"value": page}
    if collection == "Orders":
        marker = parameters["$filter"].split("'", 2)[1]
        ref = state.markers.get(marker)
        return {"value": [{"Ref_Key": ref}] if ref else []}
    return state.orders[ORDER_PATH.fullmatch(collection)[1]]


@app.api_route("/{pair}/odata/{collection}", methods=["POST", "PATCH"])
async def write_order(pair: str, collection: str, request: Request):
    state = pairs[pair]
    error = await failure(state, "target")
    if error is not None:
        return error
    body = await request.json()
    if request.method == "POST":
        marker = body["IntegrationKey"]
        ref = state.markers.setdefault(marker, str(uuid4()))
        state.stats["creates"] += 1
    else:
        ref = ORDER_PATH.fullmatch(collection)[1]
    state.orders[ref] = {"Ref_Key": ref, **body}
    return state.orders[ref]
