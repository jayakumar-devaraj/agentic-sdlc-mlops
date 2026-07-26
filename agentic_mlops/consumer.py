"""Kafka consumer: pattern-subscribes to every *.request-telemetry.v{n} topic,

writes each event into DuckDB (the sole read-write connection - see
storage.py), and periodically evaluates drift per known service on a
background timer using a separate read-only connection (DuckDB permits one
writer alongside concurrent readers to the same file).

Pattern subscription means a new producing service needs no code change here
to start being ingested - the same plug-and-play principle locked decision 5
requires of Repo 1's consumer, applied to this repo's own ingestion path.
"""

from __future__ import annotations

import json
import logging
import threading
import time
from datetime import datetime, timedelta, timezone

from kafka import KafkaConsumer

from agentic_mlops import drift, events, storage

logger = logging.getLogger(__name__)

TELEMETRY_TOPIC_PATTERN = r".*\.request-telemetry\.v[0-9]+"
CONSUMER_GROUP = "mlops-telemetry-ingest"
# Bounds discovery latency for a new producer's auto-created topic - same
# tradeoff documented in agentic-sdlc-eventbus's README (default 300000ms is
# unacceptable; tuned down here for the same reason Repo 1's consumer is).
METADATA_MAX_AGE_MS = 30_000
DRIFT_CHECK_INTERVAL_S = 60


def build_consumer(bootstrap_servers: str) -> KafkaConsumer:
    consumer = KafkaConsumer(
        bootstrap_servers=bootstrap_servers,
        group_id=CONSUMER_GROUP,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        metadata_max_age_ms=METADATA_MAX_AGE_MS,
        enable_auto_commit=True,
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


def _run_drift_checks(db_path: str) -> None:
    """Runs on a timer in a background thread, using its own read-only

    connection - never the ingest loop's read-write one.
    """
    read_conn = storage.connect(db_path, read_only=True)
    try:
        now = datetime.now(timezone.utc)
        for service in storage.distinct_services(read_conn):
            result = drift.check_service_drift(read_conn, service=service, now=now)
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
    finally:
        read_conn.close()


def run_drift_check_loop(db_path: str, *, stop_event: threading.Event) -> None:
    while not stop_event.is_set():
        try:
            _run_drift_checks(db_path)
        except Exception:
            logger.exception("drift check pass failed, will retry next interval")
        stop_event.wait(DRIFT_CHECK_INTERVAL_S)


def start_drift_check_thread(db_path: str, stop_event: threading.Event) -> threading.Thread:
    """Extracted from run() so the exact Thread-construction call site is

    independently testable - a prior version passed stop_event positionally
    here (it's keyword-only on run_drift_check_loop), an immediate TypeError
    that silently killed the thread since threads don't propagate exceptions
    to the caller by default. Only a real Docker Compose run surfaced it.
    """
    thread = threading.Thread(
        target=run_drift_check_loop, args=(db_path,), kwargs={"stop_event": stop_event}, daemon=True,
    )
    thread.start()
    return thread


def run(db_path: str, bootstrap_servers: str) -> None:
    conn = storage.connect(db_path)
    consumer = build_consumer(bootstrap_servers)

    stop_event = threading.Event()
    drift_thread = start_drift_check_thread(db_path, stop_event)

    try:
        for message in consumer:
            try:
                ingest_envelope(conn, message.value)
            except Exception:
                logger.exception("failed to ingest telemetry message, skipping")
    finally:
        stop_event.set()
        conn.close()
