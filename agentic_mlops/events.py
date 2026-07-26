"""Publishes drift-detected events to Kafka.

Mirrors the bounded, best-effort producer pattern established in
url-shortener-api's telemetry.py: a broker outage must never block drift
evaluation. Producer construction runs in a background thread the caller
joins with a short bound; publish failures are logged and counted, never
raised into the caller.
"""

from __future__ import annotations

import logging
import os
import socket
import threading
from datetime import datetime, timezone
from uuid import uuid4

from agentic_events import EventEnvelope, GitTarget, Producer

logger = logging.getLogger(__name__)

TOPIC = "mlops.drift-detected.v1"
SERVICE_NAME = "agentic-sdlc-mlops"

_PRODUCER_INIT_JOIN_TIMEOUT_S = 1.0

_instance_id = socket.gethostname()
_producer = None
_producer_init_failed = False
_producer_init_thread: threading.Thread | None = None
_producer_init_lock = threading.Lock()
publish_failures = 0


def _construct_producer(bootstrap_servers: str) -> None:
    global _producer, _producer_init_failed
    try:
        from kafka import KafkaProducer

        producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: v.encode("utf-8"),
            key_serializer=lambda k: k.encode("utf-8") if k is not None else None,
            api_version=(2, 5, 0),
            request_timeout_ms=2000,
            max_block_ms=2000,
            retries=3,
        )
    except Exception:
        logger.exception("failed to initialize Kafka producer; drift publishing disabled")
        _producer_init_failed = True
        return
    _producer = producer


def _get_producer():
    global _producer_init_thread, _producer_init_failed

    if _producer is not None or _producer_init_failed:
        return _producer

    bootstrap_servers = os.environ.get("KAFKA_BOOTSTRAP_SERVERS")
    if not bootstrap_servers:
        _producer_init_failed = True
        logger.info("KAFKA_BOOTSTRAP_SERVERS not set; drift publishing disabled")
        return None

    with _producer_init_lock:
        if _producer_init_thread is None:
            _producer_init_thread = threading.Thread(
                target=_construct_producer, args=(bootstrap_servers,), daemon=True
            )
            _producer_init_thread.start()

    _producer_init_thread.join(timeout=_PRODUCER_INIT_JOIN_TIMEOUT_S)
    return _producer


def _on_send_error(exc: BaseException) -> None:
    global publish_failures
    publish_failures += 1
    logger.warning("drift-detected publish failed: %s", exc)


def build_envelope(
    *,
    service: str,
    metric_name: str,
    reference_value: float | None,
    current_value: float | None,
    relative_delta_pct: float | None,
    threshold_pct: float,
    reference_window: tuple[datetime, datetime],
    current_window: tuple[datetime, datetime],
    sample_size: int,
) -> EventEnvelope:
    return EventEnvelope(
        event_id=uuid4(),
        correlation_id=str(uuid4()),
        service=SERVICE_NAME,
        event_type="drift-detected",
        timestamp=datetime.now(timezone.utc),
        producer=Producer(service=SERVICE_NAME, instance_id=_instance_id),
        # [ASSUMPTION] single-tenant Phase 1: service name maps directly to a
        # same-named GitHub repo under this platform's account.
        git_target=GitTarget(repo_url=f"https://github.com/jayakumard10/{service}.git", branch="main"),
        scenario_type="brownfield",
        metrics={
            "metric_name": metric_name,
            "reference_value": reference_value,
            "current_value": current_value,
            "relative_delta_pct": relative_delta_pct,
            "threshold_pct": threshold_pct,
        },
        payload={
            "reference_window": {
                "start": reference_window[0].isoformat(),
                "end": reference_window[1].isoformat(),
            },
            "current_window": {
                "start": current_window[0].isoformat(),
                "end": current_window[1].isoformat(),
            },
            "sample_size": sample_size,
        },
    )


def publish_drift_detected(*, service: str, **kwargs) -> None:
    producer = _get_producer()
    if producer is None:
        return

    envelope = build_envelope(service=service, **kwargs)
    try:
        future = producer.send(TOPIC, key=service, value=envelope.model_dump_json())
        future.add_errback(_on_send_error)
    except Exception as exc:  # pragma: no cover - defensive, mirrors add_errback path
        _on_send_error(exc)
