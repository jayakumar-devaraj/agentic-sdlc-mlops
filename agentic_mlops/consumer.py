"""Kafka consumer: pattern-subscribes to every *.request-telemetry.v{n} topic,

writes each event into DuckDB (the sole read-write connection - see
storage.py), and periodically evaluates drift per known service on a
background timer.

The drift-check thread shares the main connection via .cursor() rather than
opening its own storage.connect(db_path, read_only=True) - DuckDB rejects a
second top-level connection to the same file with different configuration,
even from the same process (confirmed empirically: this raised
duckdb.ConnectionException on every drift-check pass against a real running
consumer). .cursor() gives a genuinely thread-safe handle sharing the same
underlying connection instead.

Pattern subscription means a new producing service needs no code change here
to start being ingested - the same plug-and-play principle
the control plane's own trigger consumer uses, applied to this repo's ingestion path.
"""

from __future__ import annotations

import json
import logging
import threading
import time
from datetime import datetime, timedelta, timezone

from kafka import KafkaConsumer

from agentic_mlops import drift, events, heartbeat, storage

logger = logging.getLogger(__name__)

TELEMETRY_TOPIC_PATTERN = r".*\.request-telemetry\.v[0-9]+"
CONSUMER_GROUP = "mlops-telemetry-ingest"
# Bounds discovery latency for a new producer's auto-created topic - same
# tradeoff documented in agentic-sdlc-eventbus's README (default 300000ms is
# unacceptable; tuned down here for the same reason `agentic-sdlc-control-plane`'s consumer is).
METADATA_MAX_AGE_MS = 30_000
DRIFT_CHECK_INTERVAL_S = 60


def build_consumer(bootstrap_servers: str) -> KafkaConsumer:
    consumer = KafkaConsumer(
        bootstrap_servers=bootstrap_servers,
        group_id=CONSUMER_GROUP,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        metadata_max_age_ms=METADATA_MAX_AGE_MS,
        enable_auto_commit=True,
        # Explicit, because the client default is "latest" and that quietly breaks
        # pattern subscription. A topic discovered by pattern has no committed offset
        # for this group, so "latest" starts it at the end and everything already on
        # the topic is skipped - permanently, since the position is then committed
        # past it. A new service's first telemetry is exactly the traffic that lands
        # before discovery. See docs/adr/0007.
        auto_offset_reset="earliest",
    )
    consumer.subscribe(pattern=TELEMETRY_TOPIC_PATTERN)
    return consumer


def ingest_envelope(conn, value: dict) -> None:
    metrics = value["metrics"]
    payload = value["payload"]
    storage.insert_telemetry_row(
        conn,
        event_id=value["event_id"],
        service=value["service"],
        timestamp=datetime.fromisoformat(value["timestamp"]),
        status_code=metrics["status_code"],
        latency_ms=metrics["latency_ms"],
        is_404=metrics["is_404"],
        is_rate_limited=metrics["is_rate_limited"],
        code=payload.get("code"),
        method=payload.get("method", ""),
        path=payload.get("path", ""),
    )


def _run_drift_checks(conn) -> None:
    """One pass: check every known service, publish drift-detected events.

    `conn` must be a cursor sharing the main read-write connection (see
    start_drift_check_thread) - never a fresh storage.connect() call.
    """
    now = datetime.now(timezone.utc)
    for service in storage.distinct_services(conn):
        result = drift.check_service_drift(conn, service=service, now=now)
        if result.drifted:
            events.publish_drift_detected(
                service=service,
                metric_name=result.metric_name,
                reference_value=result.reference_value,
                current_value=result.current_value,
                relative_delta_pct=result.relative_delta_pct,
                threshold_pct=result.threshold_pct,
                reference_window=(now - drift.REFERENCE_WINDOW - drift.CURRENT_WINDOW, now - drift.CURRENT_WINDOW),
                current_window=(now - drift.CURRENT_WINDOW, now),
                sample_size=result.sample_size,
            )


def run_drift_check_loop(conn, *, stop_event: threading.Event) -> None:
    while not stop_event.is_set():
        try:
            _run_drift_checks(conn)
        except Exception:
            logger.exception("drift check pass failed, will retry next interval")
        # After the pass, including a failed one: the loop being alive and the pass
        # succeeding are different claims, and this file only makes the first. A pass
        # that raises is already logged above; a loop that has gone leaves no trace
        # at all, which is the condition ADR 0002 was invisible behind.
        heartbeat.touch()
        stop_event.wait(DRIFT_CHECK_INTERVAL_S)


def start_drift_check_thread(main_conn, stop_event: threading.Event) -> threading.Thread:
    """Extracted from run() so the exact Thread-construction call site is

    independently testable - a prior version passed stop_event positionally
    here (it's keyword-only on run_drift_check_loop), an immediate TypeError
    that silently killed the thread since threads don't propagate exceptions
    to the caller by default. Only a real Docker Compose run surfaced it.

    Takes main_conn (not a db_path) specifically to derive a .cursor() -
    see module docstring for why a fresh connection doesn't work here.
    """
    cursor = main_conn.cursor()
    thread = threading.Thread(
        target=run_drift_check_loop, args=(cursor,), kwargs={"stop_event": stop_event}, daemon=True,
    )
    thread.start()
    return thread


def run(db_path: str, bootstrap_servers: str) -> None:
    conn = storage.connect(db_path)
    consumer = build_consumer(bootstrap_servers)

    stop_event = threading.Event()
    drift_thread = start_drift_check_thread(conn, stop_event)

    try:
        for message in consumer:
            try:
                ingest_envelope(conn, message.value)
            except Exception:
                logger.exception("failed to ingest telemetry message, skipping")
    finally:
        stop_event.set()
        conn.close()
