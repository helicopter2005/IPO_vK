"""Collect time series for the ramp profile without mixing HTTP and E2E samples."""

import json
import time
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from datetime import UTC, datetime
from math import ceil
from pathlib import Path

from flask import jsonify, send_file

RAMP_LOAD_SECONDS = 90
RAMP_LIMIT_SECONDS = 120
RAMP_RECONCILE_AT = 115
RAMP_MAX_RATE = 100
BUCKET_SECONDS = 5
RAMP_RATES = tuple(
    round(5 + (RAMP_MAX_RATE - 5) * second / (RAMP_LOAD_SECONDS - 1))
    for second in range(RAMP_LOAD_SECONDS)
)
RAMP_OFFSETS = tuple(
    second + slot / rate for second, rate in enumerate(RAMP_RATES) for slot in range(rate)
)


def p95(values):
    if not values:
        return None
    return round(sorted(values)[ceil(len(values) * 0.95) - 1], 2)


@dataclass
class RampMetrics:
    started_at: datetime = field(default_factory=lambda: datetime.now(UTC))
    started: float = field(default_factory=time.monotonic)
    elapsed: float | None = None
    status: str = "running"
    sent: Counter[int] = field(default_factory=Counter)
    http: dict[int, list[float]] = field(default_factory=lambda: defaultdict(list))
    e2e: dict[int, list[float]] = field(default_factory=lambda: defaultdict(list))
    seen: set[str] = field(default_factory=set)
    summary: dict | None = None

    def record_send(self, elapsed):
        second = int(elapsed)
        if second >= RAMP_LOAD_SECONDS or self.sent[second] >= RAMP_MAX_RATE:
            return False
        self.sent[second] += 1
        return True

    def record_http(self, elapsed, latency_ms):
        self.http[int(elapsed // BUCKET_SECONDS)].append(latency_ms)

    def record_completions(self, rows):
        for row in rows:
            event_id = row["event_id"]
            if event_id in self.seen or row["status"] != "succeeded":
                continue
            finished_at = row["finished_at"]
            latency = row["latency_ms"]
            if finished_at is None or latency is None:
                continue
            seconds = (finished_at - self.started_at).total_seconds()
            if 0 <= seconds < RAMP_LIMIT_SECONDS:
                self.e2e[int(seconds // BUCKET_SECONDS)].append(latency)
                self.seen.add(event_id)

    def snapshot(self):
        elapsed = self.elapsed if self.elapsed is not None else time.monotonic() - self.started
        elapsed = min(elapsed, RAMP_LIMIT_SECONDS)
        points = []
        for index in range(int(elapsed // BUCKET_SECONDS)):
            start = index * BUCKET_SECONDS
            end = start + BUCKET_SECONDS
            points.append(
                {
                    "seconds": end,
                    "sent_rps": sum(self.sent[second] for second in range(start, end))
                    / BUCKET_SECONDS,
                    "api_p95_ms": p95(self.http.get(index)),
                    "e2e_p95_ms": p95(self.e2e.get(index)),
                    "e2e_samples": len(self.e2e.get(index, ())),
                }
            )
        return {
            "status": self.status,
            "elapsed_seconds": round(elapsed, 2),
            "load_seconds": RAMP_LOAD_SECONDS,
            "limit_seconds": RAMP_LIMIT_SECONDS,
            "bucket_seconds": BUCKET_SECONDS,
            "points": points,
            "summary": self.summary,
        }


def register_ramp_routes(environment, results_dir):
    web_ui = environment.web_ui
    if web_ui is None:
        return

    @web_ui.app.get("/ramp")
    @web_ui.auth_required_if_enabled
    def ramp_page():
        return send_file(Path(__file__).with_name("ramp.html"))

    @web_ui.app.get("/ramp/data")
    @web_ui.auth_required_if_enabled
    def ramp_data():
        metrics = getattr(environment, "ramp_metrics", None)
        if metrics is not None:
            return jsonify(metrics.snapshot())
        latest = max(
            results_dir.glob("locust-ramp-*.json"),
            key=lambda path: path.stat().st_mtime,
            default=None,
        )
        return jsonify(
            json.loads(latest.read_text(encoding="utf-8")) if latest else {"status": "idle"}
        )
