"""Run the mixed customer workload with Locust HTTP and the platform scheduler."""

import argparse
import csv
import json
import math
import os
import time
from collections import Counter
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import UUID, uuid4

import gevent
import locust  # noqa: F401
import psycopg
import requests
from gevent.pool import Pool
from locust import FastHttpUser
from locust.env import Environment
from psycopg.rows import dict_row

API = "http://api:8000"
FIXTURES = "http://fixtures:8080"
DB = os.environ["LOAD_DATABASE_URL"].replace("postgresql+asyncpg://", "postgresql://", 1)
AUTH = {"X-API-Key": os.environ["BENCH_API_KEY"]}
TOKEN = uuid4().hex
SEED = uuid4().hex[:8]
OUT = Path("/results") / f"customer-{SEED}"
T0 = time.monotonic()


def now():
    return datetime.now(UTC)


def db():
    return psycopg.connect(DB, autocommit=True, row_factory=dict_row)


def request(method, url, **kwargs):
    response = requests.request(method, url, timeout=15, **kwargs)
    if not response.ok:
        raise RuntimeError(f"{method} failed with {response.status_code}: {response.text[:600]}")
    return response.json()


def admin(method, path, body=None):
    return request(method, API + path, headers=AUTH, json=body)


def fixture(pair, action, method="POST", **kwargs):
    return request(method, f"{FIXTURES}/control/{pair}/{action}", **kwargs)


def append_csv(name, rows):
    if not rows:
        return
    path = OUT / (name + ".csv")
    new = not path.exists()
    with path.open("a", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=rows[0].keys())
        if new:
            writer.writeheader()
        writer.writerows(rows)


def note(label, **fields):
    row = {
        "seconds": round(time.monotonic() - T0, 3),
        "utc": now().isoformat(),
        "marker": label,
        "details": json.dumps(fields, ensure_ascii=False),
    }
    append_csv("timeline", [row])
    print(row["utc"], label, fields, flush=True)


def pct(values, fraction):
    ordered = sorted(value for value in values if value is not None)
    return round(ordered[math.ceil(fraction * len(ordered)) - 1], 3) if ordered else None


class WebhookClient(FastHttpUser):
    host = API
    concurrency = 128
    network_timeout = 10


def connection(name, kind, config, secrets):
    admin(
        "POST", "/connections", {"name": name, "type": kind, "config": config, "secrets": secrets}
    )


def publish(pair, nodes, edges):
    definition = {"schema_version": 1, "name": pair, "nodes": nodes, "edges": edges}
    flow = admin("POST", "/flows", {"definition": definition})
    start = time.perf_counter()
    admin("POST", f"/flows/{flow['id']}/publish")
    elapsed = round((time.perf_counter() - start) * 1000, 3)
    bindings = admin("GET", f"/flows/{flow['id']}/triggers")
    note("publish", pair=pair, duration_ms=elapsed)
    return {
        "pair": pair,
        "id": flow["id"],
        "publish_ms": elapsed,
        "bindings": bindings,
        "hook": next((row["webhook_url"] for row in bindings if "webhook_url" in row), None),
    }


def mixed_flow(number, interval):
    pair = f"{SEED}-pair-{number}"
    source, target = f"{pair}-source", f"{pair}-target"
    connection(
        source,
        "bitrix24",
        {"requests_per_second": 100, "max_concurrency": 8},
        {"base_url": f"{FIXTURES}/{pair}/rest/", "application_token": TOKEN},
    )
    connection(
        target,
        "onec",
        {
            "base_url": f"{FIXTURES}/{pair}/odata/",
            "idempotency_field": "IntegrationKey",
            "max_concurrency": 8,
        },
        {"username": "bench", "password": TOKEN},
    )
    specs = [
        (
            "webhook",
            "bitrix24.webhook",
            {"connection": source, "events": ["ONCRMDEALADD", "ONCRMDEALUPDATE"]},
        ),
        (
            "poll",
            "bitrix24.poll",
            {
                "connection": source,
                "entity": "deal",
                "interval_seconds": interval,
                "overlap_seconds": 2,
            },
        ),
        (
            "read",
            "bitrix24.get_entity",
            {"connection": source, "entity": "deal", "id": "=trigger.entity_id"},
        ),
        (
            "map",
            "transform.map",
            {
                "mapping": {
                    "Description": "=nodes.read.TITLE",
                    "Amount": "=nodes.read.OPPORTUNITY",
                    "SourceDealId": "=trigger.entity_id",
                }
            },
        ),
        (
            "write",
            "onec.upsert",
            {
                "connection": target,
                "entity_set": "Orders",
                "data": "=nodes.map",
                "link": {
                    "source_connection": source,
                    "source_entity_type": "deal",
                    "source_entity_id": "=trigger.entity_id",
                },
            },
        ),
    ]
    nodes = [{"id": key, "type": kind, "config": config} for key, kind, config in specs]
    nodes[-1]["retry"] = {
        "policy": "exponential",
        "max_attempts": 8,
        "initial_seconds": 5,
        "max_seconds": 30,
    }
    edges = [
        {"id": str(index), "source": source, "target": target}
        for index, (source, target) in enumerate(
            [("webhook", "read"), ("poll", "read"), ("read", "map"), ("map", "write")], 1
        )
    ]
    return publish(pair, nodes, edges)


def post_event(client, label, flow, index, mode, samples):
    key = f"{SEED}-{label}-{index}"
    stamp = now()
    pair = flow["pair"]
    event = {
        "ID": key,
        "TITLE": key,
        "OPPORTUNITY": index + 1,
        "DATE_MODIFY": stamp.isoformat(),
        "poll": mode == "poll",
    }
    row = {
        "id": key,
        "pair": pair,
        "channel": mode,
        "expected_amount": index + 1,
        "sent_seconds": round(time.monotonic() - T0, 3),
        "source_at": stamp.isoformat(),
        "http_code": None,
        "api_ms": None,
        "fixture_error": False,
    }
    samples[key] = row
    try:
        fixture(pair, "deals", json=[event])
    except (RuntimeError, requests.RequestException):
        row["fixture_error"] = True
        return
    if mode == "webhook":
        payload = {
            "event": "ONCRMDEALADD",
            "ts": str(int(stamp.timestamp())),
            "data": {"FIELDS": event},
            "auth": {"application_token": TOKEN},
        }
        with client.client.post(
            flow["hook"], json=payload, name="Incoming webhook", catch_response=True
        ) as response:
            row["http_code"] = response.status_code
            row["api_ms"] = round(response.request_meta["response_time"], 3)


def traffic(client, label, flows, rate, duration):
    note("traffic_start", phase=label, rate_per_min=rate, duration_s=duration, active=len(flows))
    begin = time.monotonic()
    samples = {}
    pool = Pool(128)
    planned = math.floor(rate * duration / 60)
    for index in range(planned):
        gevent.sleep(max(0, begin + index * 60 / rate - time.monotonic()))
        if not pool.full():
            mode = "webhook" if index % 2 == 0 else "poll"
            flow = flows[(index // 2) % len(flows)]
            pool.spawn(post_event, client, label, flow, index, mode, samples)
    gevent.sleep(max(0, begin + duration - time.monotonic()))
    pool.join(raise_error=True)
    note("traffic_end", phase=label, planned=planned, generated=len(samples))
    return (label, flows.copy(), rate, duration, planned, samples)


RESULT_QUERY = """
    SELECT i.payload->>'entity_id' AS id, i.received_via, i.received_at,
           r.status, r.finished_at, w.attempt,
           extract(epoch FROM (r.finished_at - i.received_at))*1000 AS internal_ms,
           extract(epoch FROM (r.finished_at - (i.payload->>'changed_at')::timestamptz))*1000 AS total_ms
    FROM inbox_messages i JOIN runs r ON r.id=i.run_id
    LEFT JOIN step_runs w ON w.run_id=r.id AND w.node_id='write'
    WHERE i.payload->>'entity_id' LIKE %s
"""


def wait_for(check, seconds):
    deadline = time.monotonic() + seconds
    while True:
        value = check()
        if value or time.monotonic() >= deadline:
            return bool(value)
        gevent.sleep(min(2, max(0, deadline - time.monotonic())))


def complete_phase(phase, drain):
    label, flows, rate, duration, planned, samples = phase
    prefix = f"{SEED}-{label}-%"
    expected = sum(
        not row["fixture_error"] and (row["channel"] == "poll" or row["http_code"] == 200)
        for row in samples.values()
    )
    with db() as conn:

        def all_terminal():
            return conn.execute(
                """
                SELECT count(*) >= %s AS done FROM inbox_messages i JOIN runs r ON r.id=i.run_id
                WHERE i.payload->>'entity_id' LIKE %s AND r.status IN ('succeeded','failed')
                """,
                (expected, prefix),
            ).fetchone()["done"]

        wait_for(all_terminal, drain)
        observed = {row["id"]: row for row in conn.execute(RESULT_QUERY, (prefix,))}
    orders = {}
    for flow in flows:
        pair = flow["pair"]
        for order in fixture(pair, "state", method="GET")["orders"]:
            key = order["SourceDealId"]
            if key in samples:
                orders.setdefault(key, []).append((pair, order))
    for key, row in samples.items():
        info = observed.get(key, {})
        copies = orders.get(key, [])
        correct = (
            len(copies) == 1
            and copies[0][0] == row["pair"]
            and copies[0][1]["Description"] == key
            and copies[0][1]["Amount"] == row["expected_amount"]
        )
        finish = info.get("finished_at")
        received = info.get("received_at")
        row.update(
            phase=label,
            status=info.get("status", "missing"),
            received_via=info.get("received_via"),
            received_at=received.isoformat() if received else None,
            attempts=info.get("attempt"),
            internal_ms=float(info["internal_ms"]) if info.get("internal_ms") is not None else None,
            e2e_ms=float(info["total_ms"]) if info.get("total_ms") is not None else None,
            finished_at=finish.isoformat() if finish else None,
            orders=len(copies),
            correct=correct,
        )
    append_csv("events", list(samples.values()))
    summaries = []
    for pair in ["all", *(flow["pair"] for flow in flows)]:
        for mode in ("webhook", "poll"):
            rows = [
                row
                for row in samples.values()
                if row["channel"] == mode and (pair == "all" or row["pair"] == pair)
            ]
            api = [row["api_ms"] for row in rows if row["http_code"] == 200]
            e2e = [row["e2e_ms"] for row in rows if row["status"] == "succeeded" and row["correct"]]
            counts = Counter(row["status"] for row in rows)
            summary = {
                "phase": label,
                "pair": pair,
                "active": len(flows),
                "channel": mode,
                "target_per_min": rate,
                "duration_s": duration,
                "planned_phase": planned,
                "generator_skipped_phase": planned - len(samples),
                "generated": len(rows),
                "actual_channel_per_min": round(len(rows) * 60 / duration, 2),
                "accepted": len(api) if mode == "webhook" else len(rows) - counts["missing"],
                "http_errors": sum(row["http_code"] != 200 and mode == "webhook" for row in rows),
                "fixture_errors": sum(row["fixture_error"] for row in rows),
                "succeeded": counts["succeeded"],
                "failed": counts["failed"],
                "pending": counts["running"],
                "missing": counts["missing"],
                "verified": len(e2e),
                "duplicates": sum(max(0, row["orders"] - 1) for row in rows),
                "write_retries": sum(max(0, (row["attempts"] or 0) - 1) for row in rows),
                "api_p95_ms": pct(api, 0.95),
                "api_p99_ms": pct(api, 0.99),
                "e2e_p95_ms": pct(e2e, 0.95),
                "e2e_p99_ms": pct(e2e, 0.99),
            }
            summaries.append(summary)
    append_csv("mixed_summary", summaries)
    combined = [row for row in summaries if row["pair"] == "all"]
    note("verified", phase=label, rows=combined)
    return combined


def monitor():
    with db() as conn:
        while True:
            row = conn.execute("""
                SELECT count(*) FILTER (WHERE status='ready' AND run_at<=clock_timestamp()) AS ready,
                       count(*) FILTER (WHERE status='running') AS running,
                       count(*) FILTER (WHERE status='ready' AND run_at>clock_timestamp()) AS scheduled_retry,
                       coalesce(extract(epoch FROM clock_timestamp()-min(run_at) FILTER (
                           WHERE status='ready' AND run_at<=clock_timestamp())),0) AS oldest_ready_s,
                       (SELECT count(*) FROM pg_stat_activity WHERE datname=current_database()) AS connections,
                       (SELECT count(*) FROM pg_stat_activity WHERE datname=current_database()
                         AND wait_event_type='Lock') AS waiting_locks FROM tasks
                """).fetchone()
            append_csv(
                "queue",
                [{"seconds": round(time.monotonic() - T0, 3), "utc": now().isoformat(), **row}],
            )
            gevent.sleep(5)


def run_mixed(client, args):
    flows, phases = [], []
    for number in range(1, args.integrations + 1):
        flows.append(mixed_flow(number, args.interval))
        phases.append(traffic(client, f"add{number}", flows, 26, args.activation))
    phases.append(traffic(client, "baseline", flows, 26, args.hold))
    for phase in phases:
        complete_phase(phase, args.drain)
    rate = 52
    while rate <= args.ceiling:
        phase = traffic(client, f"stress{rate}", flows, rate, args.stress_seconds)
        rows = complete_phase(phase, args.drain)
        if any(
            row["generated"] != row["verified"] or row["generator_skipped_phase"] for row in rows
        ):
            note("stress_stop", rate=rate, reason="incomplete reconciliation or errors")
            break
        if rate == args.ceiling:
            note("stress_stop", rate=rate, reason="configured ceiling")
            break
        rate = min(rate * 2, args.ceiling)
    return flows


def stats_for(pair):
    return Counter(fixture(pair, "state", method="GET")["stats"])


def poll_binding(flow):
    return next(row["id"] for row in flow["bindings"] if row["kind"] == "poll")


def stop_flow(flow):
    with db() as conn:
        conn.execute("UPDATE trigger_bindings SET enabled=false WHERE flow_id=%s", (flow["id"],))
    admin("POST", f"/flows/{flow['id']}/disable")


def binding_state(conn, flow):
    return conn.execute(
        "SELECT cursor, next_run_at FROM trigger_bindings WHERE id=%s", (poll_binding(flow),)
    ).fetchone()


def run_faults(client, flows, args):
    pair = flows[0]["pair"]
    baseline = traffic(client, "faultbaseline", flows, 26, args.fault_seconds)
    complete_phase(baseline, args.drain)
    for label, component, mode in (
        ("slow", "target", "slow"),
        ("targetfail", "target", "503"),
        ("sourcefail", "source", "503"),
    ):
        before = stats_for(pair)
        with db() as conn:
            state_at_start = binding_state(conn, flows[0])
        fixture(pair, "fault", params={"path": component, "mode": mode})
        note("fault_start", phase=label, pair=pair, component=component, mode=mode)
        try:
            affected = traffic(client, label, flows, 26, args.fault_seconds)
            with db() as conn:
                state_during = binding_state(conn, flows[0])
        finally:
            fixture(pair, "fault", params={"path": component, "mode": "normal"})
        restored = now()
        note("fault_end", phase=label, pair=pair)
        recovery = traffic(client, f"{label}recovery", flows, 26, args.fault_seconds)
        complete_phase(affected, args.drain)
        complete_phase(recovery, args.drain)
        pair_events = [row for row in affected[-1].values() if row["pair"] == pair]
        verified = [row for row in pair_events if row["status"] == "succeeded" and row["correct"]]
        last_finished = max(
            (datetime.fromisoformat(row["finished_at"]) for row in verified), default=restored
        )
        after = stats_for(pair)
        append_csv(
            "faults",
            [
                {
                    "scenario": label,
                    "fault_path": component,
                    "fault": mode,
                    "affected_pair": pair,
                    "configured_s": args.fault_seconds,
                    "injected_calls": after[f"{component}_{mode}"] - before[f"{component}_{mode}"],
                    "cursor_unchanged_during_fault": state_at_start["cursor"]
                    == state_during["cursor"],
                    "affected_ops": len(pair_events),
                    "verified": len(verified),
                    "recovery_s": round(max(0, (last_finished - restored).total_seconds()), 3)
                    if len(verified) == len(pair_events)
                    else None,
                }
            ],
        )


def run_bulk(args):
    for size in args.sizes:
        pair = f"{SEED}-bulk-{size}"
        connection(
            pair,
            "onec",
            {"base_url": f"{FIXTURES}/{pair}/odata/", "max_concurrency": 8},
            {"username": "bench", "password": TOKEN},
        )
        fixture(pair, "inventory", params={"size": size})
        flow = publish(
            pair,
            [
                {
                    "id": "poll",
                    "type": "onec.poll",
                    "config": {
                        "connection": pair,
                        "entity_set": "Records",
                        "modified_field": "Modified",
                        "interval_seconds": args.interval,
                        "page_size": 500,
                        "overlap_seconds": 1,
                    },
                }
            ],
            [],
        )
        try:
            with db() as conn:
                # Set a historical starting checkpoint for the initial synchronization fixture.
                cursor = {"watermark": (now() - timedelta(hours=1)).isoformat()}
                conn.execute(
                    "UPDATE trigger_bindings SET cursor=%s::jsonb WHERE id=%s",
                    (json.dumps(cursor), poll_binding(flow)),
                )
                bulk_check(
                    conn,
                    flow,
                    size,
                    "full",
                    {str(UUID(int=i)): 1 for i in range(1, size + 1)},
                    args,
                )
                if (
                    conn.execute(
                        "SELECT count(*) AS n FROM inbox_messages WHERE flow_id=%s", (flow["id"],)
                    ).fetchone()["n"]
                    == size
                ):
                    revisions = fixture(pair, "revise", params={"count": min(100, size)})
                    bulk_check(
                        conn,
                        flow,
                        size,
                        "incremental",
                        {row["Ref_Key"]: 2 for row in revisions},
                        args,
                    )
                    bulk_check(conn, flow, size, "no_changes", {}, args)
        finally:
            stop_flow(flow)


def bulk_check(conn, flow, size, phase, expected, args):
    pair = flow["pair"]
    before_stats = stats_for(pair)
    before = binding_state(conn, flow)
    row_time = now()
    if phase == "incremental":
        before_count = size
    elif phase == "full":
        before_count = 0
    else:
        before_count = size + min(100, size)
    note("bulk_start", size=size, phase=phase, due=before["next_run_at"].isoformat())
    tick_completed = wait_for(
        lambda: binding_state(conn, flow)["next_run_at"] != before["next_run_at"], args.bulk_timeout
    )
    end = now()
    after_state = binding_state(conn, flow)
    after_stats = stats_for(pair)
    actual = conn.execute(
        """
        SELECT i.payload->>'entity_id' AS id, (i.payload->'payload'->>'Revision')::int AS revision,
               r.status, (i.payload->'payload'->>'Modified')::timestamptz =
                   (i.payload->>'changed_at')::timestamptz AS timestamp_matches
        FROM inbox_messages i JOIN runs r ON r.id=i.run_id
        WHERE i.flow_id=%s AND i.received_at >= %s
        """,
        (flow["id"], row_time if phase != "full" else before["next_run_at"]),
    ).fetchall()
    pairs = Counter((row["id"], row["revision"]) for row in actual)
    verified = sum(pairs.get(item, 0) == 1 for item in expected.items())
    total = conn.execute(
        "SELECT count(*) AS n FROM inbox_messages WHERE flow_id=%s", (flow["id"],)
    ).fetchone()["n"]
    result = {
        "inventory": size,
        "mode": phase,
        "expected": len(expected),
        "http_pages_including_empty": after_stats["bulk_pages"] - before_stats["bulk_pages"],
        "http_rows_including_overlap": after_stats["bulk_rows"] - before_stats["bulk_rows"],
        "inbox_delta": total - before_count,
        "verified": verified,
        "missing": len(expected) - verified,
        "unexpected": sum(count for (key, rev), count in pairs.items() if expected.get(key) != rev),
        "duplicates": sum(max(0, count - 1) for count in pairs.values()),
        "bad_timestamp": sum(not row["timestamp_matches"] for row in actual),
        "failed_runs": sum(row["status"] != "succeeded" for row in actual),
        "cursor_advanced": before["cursor"] != after_state["cursor"],
        "tick_completed": tick_completed,
        "wall_s": round((end - row_time).total_seconds(), 3),
        "from_due_s": round((end - before["next_run_at"]).total_seconds(), 3),
    }
    append_csv("bulk", [result])
    note("bulk_checked", **result)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scenario", choices=["all", "bulk"], default="all")
    parser.add_argument("--interval", type=int, default=60)
    parser.add_argument("--activation", type=int, default=65)
    parser.add_argument("--hold", type=int, default=900)
    parser.add_argument("--integrations", type=int, default=5)
    parser.add_argument("--ceiling", type=int, default=3000)
    parser.add_argument("--stress-seconds", type=int, default=60)
    parser.add_argument("--drain", type=int, default=180)
    parser.add_argument("--fault-seconds", type=int, default=120)
    parser.add_argument("--bulk-timeout", type=int, default=1200)
    parser.add_argument(
        "--sizes",
        default="1000,10000,50000,100000",
        type=lambda text: list(map(int, text.split(","))),
    )
    args = parser.parse_args()
    OUT.mkdir()
    (OUT / "configuration.json").write_text(
        json.dumps({"started_utc": now().isoformat(), **vars(args)}, indent=2)
    )
    print(f"Results: {OUT}", flush=True)
    sampler = gevent.spawn(monitor)
    try:
        if args.scenario == "all":
            client = WebhookClient(Environment())
            flows = run_mixed(client, args)
            try:
                run_faults(client, flows, args)
            finally:
                for flow in flows:
                    stop_flow(flow)
        run_bulk(args)
        note("completed")
    finally:
        sampler.kill()


if __name__ == "__main__":
    main()
