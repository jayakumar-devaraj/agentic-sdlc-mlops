"""Publishes drift-detected events to Kafka.

Mirrors the bounded, best-effort producer pattern established in
url-shortener-api's telemetry.py: a broker outage must never block drift
evaluation. Producer construction runs in a background thread the caller
joins with a short bound; publish failures are logged and counted, never
raised into the caller.
"""

from __future__ import annotations

import hashlib
import logging
import os
import socket
import threading
from datetime import datetime, timedelta, timezone
from uuid import uuid4

from agentic_events import EventEnvelope, GitTarget, Producer

logger = logging.getLogger(__name__)

TOPIC = "mlops.drift-detected.v1"
SERVICE_NAME = "agentic-sdlc-mlops"

# How long one drift *episode* lasts, for the purpose of identifying it.
#
# The control plane uses correlation_id as the run id and dedupes on it, so this decides
# how often an unresolved regression starts a new governed change. Detection runs every
# 60 seconds; without a window wider than that, a regression nobody has fixed yet spawns
# a run a minute, each cloning a repository and parking at a human gate.
#
# An hour is a judgement about human latency rather than a measurement: a gate takes
# minutes to hours to answer, so re-raising the same condition faster than that produces
# work nobody can act on. Widen it if runs are still being duplicated; narrow it if a
# genuinely new regression waits too long to be picked up.
DRIFT_EPISODE_WINDOW = timedelta(hours=1)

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


def episode_correlation_id(*, service: str, metric_name: str, at: datetime) -> str:
    """Identify a drift episode, not an individual detection of one.

    The control plane treats correlation_id as the run id and the LangGraph thread id,
    and skips a trigger whose run its checkpointer already holds. That deduplication is
    the whole reason this must be derived rather than random: two detections of the same
    unresolved condition are the same episode and must not become two runs.

    Derived from the service, the metric that breached, and which episode window the
    detection falls in - so it is reproducible from the condition alone, by anyone,
    without this process holding any state.

    The window boundary is a real edge: detections either side of one get different ids
    even seconds apart, so an unresolved condition can produce a second run at the turn
    of an hour. That is bounded and visible, unlike the alternative of tracking episode
    start times in memory, which would be lost on restart - exactly when the platform
    most needs the id to still line up.
    """
    bucket = int(at.timestamp() // DRIFT_EPISODE_WINDOW.total_seconds())
    digest = hashlib.sha256(f"{service}|{metric_name}|{bucket}".encode("utf-8")).hexdigest()
    return f"drift-{service}-{metric_name}-{digest[:12]}"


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
        # event_id is per message; correlation_id is per episode. A redelivery and a
        # re-detection are different things and only the first should look identical.
        correlation_id=episode_correlation_id(
            service=service, metric_name=metric_name, at=current_window[1]
        ),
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
