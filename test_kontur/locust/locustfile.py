"""Exercise the full webhook-to-order flow in the local load-test stack."""

import json
import logging
import os
import time
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from datetime import UTC, datetime
from math import ceil
from pathlib import Path
from uuid import uuid4

import gevent
import psycopg
import requests
from gevent.pool import Pool
from locust import FastHttpUser, LoadTestShape, events, task
from locust.exception import StopUser
from psycopg.rows import dict_row

LOG = logging.getLogger(__name__)
HTTP_SAMPLE = "Webhook accepted"
E2E_SAMPLE = "Event to order in 1C"
ONEC_STATES = "http://onec:8080/__admin/state-extension/contexts"
TERMINAL = {"succeeded", "failed"}
STRESS_RATES = (50, 75, 100, 150, 200)
RESULTS_DIR = Path("/results")

RUN_QUERY = """
SELECT i.payload->>'entity_id' AS event_id, r.id AS run_id, r.status, l.target_entity_id,
       (1000 * extract(epoch FROM (r.finished_at - i.received_at)))::float8 AS latency_ms
FROM inbox_messages i
LEFT JOIN runs r ON r.id = i.run_id
LEFT JOIN entity_links l ON l.source_entity_id = i.payload->>'entity_id'
  AND l.source_connection = 'load_bitrix' AND l.source_entity_type = 'deal'
  AND l.target_connection = 'load_onec' AND l.target_entity_type = 'Orders'
WHERE i.payload->>'entity_id' LIKE %s
"""


@dataclass
class LoadRun:
    rate: int
    duration: int
    drain_timeout: int
    prefix: str = field(default_factory=lambda: f"locust-{uuid4().hex}-")
    sent: set[str] = field(default_factory=set)
    acknowledged: dict[str, str] = field(default_factory=dict)
    http_statuses: Counter[int] = field(default_factory=Counter)
    sending_seconds: float = 0

    @property
    def planned(self) -> int:
        return self.rate * self.duration

    def event_ids(self):
        for index in range(self.planned):
            yield f"{self.prefix}{index}"


@events.init_command_line_parser.add_listener
def add_load_options(parser):
    parser.add_argument(
        "--load-profile",
        choices=["fixed", "stress"],
        default="fixed",
        help="Fixed rate or increasing stress-test stages",
    )
    parser.add_argument(
        "--event-rate",
        choices=["5", "10", "20", "50"],
        default="5",
        help="Events per second in the fixed profile",
    )
    parser.add_argument("--load-seconds", type=int, default=60, help="Seconds of webhook traffic")
    parser.add_argument("--drain-seconds", type=int, default=120, help="Seconds to wait for orders")


@events.test_start.add_listener
@events.test_stop.add_listener
def reset_dispatcher(environment, **_kwargs):
    # The next shape tick runs before its test_start event.
    environment.e2e_finished = False


class SingleDispatcher(LoadTestShape):
    def tick(self):
        return None if getattr(self.runner.environment, "e2e_finished", False) else (1, 1)


def collect_runs(run: LoadRun):
    dsn = os.environ["LOAD_DATABASE_URL"].replace("postgresql+asyncpg://", "postgresql://", 1)
    deadline = time.monotonic() + run.drain_timeout
    with psycopg.connect(dsn, autocommit=True, connect_timeout=5, row_factory=dict_row) as conn:
        while True:
            rows = {row["event_id"]: row for row in conn.execute(RUN_QUERY, (run.prefix + "%",))}
            terminal = {event_id for event_id, row in rows.items() if row["status"] in TERMINAL}
            if (
                (rows.keys() | run.acknowledged.keys()) <= terminal
            ) or time.monotonic() >= deadline:
                return rows
            gevent.sleep(1)


def collect_orders(run: LoadRun):
    response = requests.get(ONEC_STATES, timeout=10)
    response.raise_for_status()
    contexts = set(response.json())
    orders = defaultdict(set)
    for context in contexts:
        if context.startswith("created:" + run.prefix):
            event_id, _, order_id = context.removeprefix("created:").rpartition(":")
            if "order-" + order_id in contexts:
                orders[event_id].add(order_id)
    return orders


def event_failure(run: LoadRun, event_id, row, orders):
    if event_id not in run.sent:
        return "Dispatcher reached its in-flight request limit"
    if event_id not in run.acknowledged:
        return "Webhook was not acknowledged"
    if row is None:
        return "Acknowledged event is missing from PostgreSQL"
    if str(row["run_id"]) != run.acknowledged[event_id]:
        return "Stored execution differs from the acknowledged execution"
    if row["status"] != "succeeded":
        return f"Execution status: {row['status']}"
    if row["latency_ms"] is None:
        return "Completed execution has no recorded duration"
    if len(orders) != 1:
        return "Expected exactly one order in fake 1C"
    if str(row["target_entity_id"]) not in orders:
        return "The entity link does not point to the order in fake 1C"
    return None


class EndToEndWebhook(FastHttpUser):
    concurrency = 128
    connection_timeout = 5
    network_timeout = 10

    def submit(self, run, path, token, event_id, sample_suffix):
        stamp = datetime.now(UTC)
        payload = {
            "event": "ONCRMDEALUPDATE",
            "ts": str(int(stamp.timestamp())),
            "data": {"FIELDS": {"ID": event_id, "DATE_MODIFY": stamp.isoformat()}},
            "auth": {"application_token": token},
        }
        run.sent.add(event_id)
        with self.rest("POST", path, name=HTTP_SAMPLE + sample_suffix, json=payload) as response:
            run.http_statuses[response.status_code] += 1
            if response.status_code != 200 or not isinstance(response.js, dict):
                return
            accepted = response.js.get("events", [])
            if (
                len(accepted) != 1
                or accepted[0].get("status") != "started"
                or not accepted[0].get("run_id")
            ):
                response.failure("Expected one new execution")
                return
            run.acknowledged[event_id] = accepted[0]["run_id"]

    def send_events(self, run, sample_suffix):
        path = os.environ.get("LOAD_HOOK_PATH", "")
        if not path.startswith("/hooks/"):
            raise ValueError("Set LOAD_HOOK_PATH to the published webhook URL")
        token = os.environ["LOAD_APPLICATION_TOKEN"]
        pool = Pool(self.concurrency)
        start = time.monotonic()
        try:
            for index, event_id in enumerate(run.event_ids()):
                gevent.sleep(max(0, start + index / run.rate - time.monotonic()))
                if not pool.full():
                    pool.spawn(self.submit, run, path, token, event_id, sample_suffix)
            gevent.sleep(max(0, start + run.duration - time.monotonic()))
            run.sending_seconds = time.monotonic() - start
            pool.join(raise_error=True)
        finally:
            pool.kill()

    def reconcile(self, run, sample_suffix):
        rows = collect_runs(run)
        orders = collect_orders(run)
        failures = Counter()
        latencies = []
        for event_id in run.event_ids():
            row = rows.get(event_id)
            failure = event_failure(run, event_id, row, orders.get(event_id, set()))
            latency = row["latency_ms"] if row else None
            if failure:
                failures[failure] += 1
            else:
                latencies.append(latency)
            self.environment.events.request.fire(
                request_type="E2E",
                name=E2E_SAMPLE + sample_suffix,
                response_time=latency,
                response_length=0,
                exception=AssertionError(failure) if failure else None,
                context={},
            )
        latencies.sort()
        return {
            "inbox": len(rows),
            "pending_after_drain": len(
                (rows.keys() | run.acknowledged.keys())
                - {event_id for event_id, row in rows.items() if row["status"] in TERMINAL}
            ),
            "succeeded_runs": sum(row["status"] == "succeeded" for row in rows.values()),
            "orders": sum(map(len, orders.values())),
            "duplicates": sum(max(0, len(ids) - 1) for ids in orders.values()),
            "verified": len(latencies),
            "e2e_p95_ms": latencies[ceil(len(latencies) * 0.95) - 1] if latencies else None,
            "failures": dict(failures),
        }

    def run_stage(self, rate, *, stress=False, repeat=False):
        options = self.environment.parsed_options
        run = LoadRun(rate, int(options.load_seconds), int(options.drain_seconds))
        sample_suffix = ""
        if stress:
            sample_suffix = f" [{rate} events/s, repeat]" if repeat else f" [{rate} events/s]"
        self.send_events(run, sample_suffix)
        results = self.reconcile(run, sample_suffix)
        report = {
            "event_rate": rate,
            "load_seconds": run.duration,
            "sending_seconds": round(run.sending_seconds, 3),
            "planned": run.planned,
            "sent": len(run.sent),
            "acknowledged": len(run.acknowledged),
            "http_statuses": dict(run.http_statuses),
            **results,
        }
        output = RESULTS_DIR / f"{run.prefix.rstrip('-')}-{rate}eps.json"
        output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
        LOG.info("Run report: %s (%s verified of %s)", output, results["verified"], run.planned)
        return {"report": output.name, "repeat": repeat, **report}

    def run_stress(self):
        stages = []
        summary = {"stop_reason": "interrupted", "first_issue_rate": None, "stages": stages}
        output = RESULTS_DIR / f"locust-stress-{uuid4().hex}.json"
        try:
            for rate in STRESS_RATES:
                stage = self.run_stage(rate, stress=True)
                stages.append(stage)
                if not stage["failures"] and not stage["pending_after_drain"]:
                    continue
                summary["first_issue_rate"] = rate
                if stage["pending_after_drain"]:
                    summary["stop_reason"] = "drain_timeout"
                else:
                    summary["stop_reason"] = "first_failure"
                    stages.append(self.run_stage(rate, stress=True, repeat=True))
                break
            else:
                summary["stop_reason"] = "ceiling_reached"
        except Exception:
            summary["stop_reason"] = "test_error"
            raise
        finally:
            output.write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
            LOG.info("Stress test summary: %s (%s)", output, summary["stop_reason"])

    @task
    def run_profile(self):
        options = self.environment.parsed_options
        try:
            if int(options.load_seconds) <= 0 or int(options.drain_seconds) <= 0:
                raise ValueError("Load and drain durations must be positive")
            if options.load_profile == "stress":
                self.run_stress()
            else:
                self.run_stage(int(options.event_rate))
        except Exception as error:
            LOG.exception("Load run could not complete")
            self.environment.events.request.fire(
                request_type="E2E",
                name="Run setup or reconciliation",
                response_time=None,
                response_length=0,
                exception=error,
                context={},
            )
        finally:
            self.environment.e2e_finished = True
        raise StopUser
