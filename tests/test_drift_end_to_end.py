"""The seam nothing else covers: telemetry in, drift-detected event out.

`test_drift.py` proves `evaluate` decides correctly given two DataFrames.
`test_consumer.py` proves `ingest_envelope` writes a row. `test_events.py` proves
`build_envelope` builds the right envelope. None of them proves the three compose - and
composition is where this platform's defects have consistently been, because each part
was tested against inputs its own author constructed.

So this drives the real path: telemetry envelopes of the shape a producing service
actually publishes, through the real ingest, into DuckDB, through the real windowing and
the real detector, out through the real envelope construction and publish call. The only
substitution is the Kafka producer itself.

The reference window is a trailing seven days, which is why this was previously recorded
as "not run": it cannot be filled by generating traffic during a test. That is a data
problem rather than an architectural one - backdated rows fill it exactly, and every
line of logic downstream is the production one.

The last assertion is the one that matters most across repositories: the published
value is parsed back through `agentic_events.EventEnvelope`, the same model the control
plane validates with. A drift event this repo is happy with but the consuming repo
rejects is precisely the failure this platform has already shipped once, on a field two
schemas shared by name and disagreed on by meaning.
"""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone

import pytest
from agentic_events import EventEnvelope

from agentic_mlops import consumer, drift, events, storage

SERVICE = "example-service"

# Both windows need MIN_SAMPLE_SIZE rows to be evaluated at all.
ROWS_PER_WINDOW = drift.MIN_SAMPLE_SIZE + 50

# A single latency value per window, so p95 is exactly that value and the expected
# relative delta is arithmetic rather than an approximation. Realistic spread would make
# the assertion fuzzy without testing anything more.
REFERENCE_LATENCY_MS = 40.0
DRIFTED_LATENCY_MS = 60.0  # +50% against a 20% threshold
STEADY_LATENCY_MS = 41.0  # +2.5%, comfortably under it


class _FakeFuture:
    def add_errback(self, callback):
        return self


class _FakeKafkaProducer:
    def __init__(self) -> None:
        self.sent: list[dict] = []

    def send(self, topic, key=None, value=None):
        self.sent.append({"topic": topic, "key": key, "value": value})
        return _FakeFuture()


def _telemetry_envelope(*, event_id: str, at: datetime, latency_ms: float) -> dict:
    """The shape a producing service publishes on `{service}.request-telemetry.v1`."""
    return {
        "event_id": event_id,
        "service": SERVICE,
        "timestamp": at.isoformat(),
        "metrics": {
            "status_code": 200,
            "latency_ms": latency_ms,
            "is_404": False,
            "is_rate_limited": False,
        },
        "payload": {"method": "GET", "path": "/resource", "code": None},
    }


def _seed(conn, *, now: datetime, current_latency_ms: float) -> None:
    """Fill both windows through the real ingest path, not by inserting rows directly.

    Going through `ingest_envelope` means the field mapping between the wire envelope
    and the telemetry table is part of what this test covers.
    """
    # Reference: spread across the trailing seven days, ending before the current window.
    reference_span = drift.REFERENCE_WINDOW - timedelta(hours=2)
    for i in range(ROWS_PER_WINDOW):
        at = now - drift.CURRENT_WINDOW - timedelta(
            seconds=reference_span.total_seconds() * (i + 1) / (ROWS_PER_WINDOW + 1)
        )
        consumer.ingest_envelope(
            conn, _telemetry_envelope(event_id=f"ref-{i}", at=at, latency_ms=REFERENCE_LATENCY_MS)
        )

    # Current: inside the last hour.
    for i in range(ROWS_PER_WINDOW):
        at = now - timedelta(minutes=59) + timedelta(seconds=i)
        consumer.ingest_envelope(
            conn, _telemetry_envelope(event_id=f"cur-{i}", at=at, latency_ms=current_latency_ms)
        )


@pytest.fixture
def producer(monkeypatch) -> _FakeKafkaProducer:
    """Substitute the broker, nothing above it.

    `_get_producer` is the lowest seam that avoids a live Kafka, so envelope
    construction, topic choice, partition key, and serialisation are all still the real
    implementations under test.
    """
    fake = _FakeKafkaProducer()
    monkeypatch.setattr(events, "_get_producer", lambda: fake)
    return fake


def test_seeded_telemetry_produces_a_drift_event_the_contract_accepts(producer):
    conn = storage.connect(":memory:")
    now = datetime.now(timezone.utc)
    _seed(conn, now=now, current_latency_ms=DRIFTED_LATENCY_MS)

    consumer._run_drift_checks(conn)
    conn.close()

    assert len(producer.sent) == 1, "one breach, one event"
    message = producer.sent[0]
    assert message["topic"] == events.TOPIC
    assert message["key"] == SERVICE, "keyed by service so a service's events stay ordered"

    # The cross-repository assertion: the control plane validates with this same model,
    # so anything it would reject must fail here rather than at run time in another repo.
    envelope = EventEnvelope.model_validate_json(message["value"])

    assert envelope.event_type == "drift-detected"
    assert envelope.service == events.SERVICE_NAME
    assert envelope.scenario_type == "brownfield"

    assert envelope.metrics["metric_name"] == "p95_latency_ms"
    assert envelope.metrics["reference_value"] == pytest.approx(REFERENCE_LATENCY_MS)
    assert envelope.metrics["current_value"] == pytest.approx(DRIFTED_LATENCY_MS)
    assert envelope.metrics["relative_delta_pct"] == pytest.approx(50.0)
    assert envelope.metrics["threshold_pct"] == pytest.approx(
        drift.P95_LATENCY_RELATIVE_DELTA_THRESHOLD * 100
    )
    assert envelope.payload["sample_size"] == ROWS_PER_WINDOW


def test_a_persisting_condition_keeps_the_same_correlation_id(producer):
    """The cross-repository contract, asserted from this side for the first time.

    The control plane uses `correlation_id` as the run id and the LangGraph thread id,
    and dedupes on it: a trigger whose run the checkpointer already knows is treated as
    a no-op. Its consumer documents the property it relies on - *"the producer's
    correlation_id, which it derives deterministically from the drift condition"* - and
    `ADR 0005` there leans on it as one of three things bounding a loss window: if a
    queued trigger is lost, the next detection of the same condition arrives with the
    same run id and starts the run that was lost.

    None of that held. This repo minted a fresh `uuid4()` per event, so an unresolved
    regression produced a brand-new run on every check interval, and the recovery
    property was never real. Neither repo's tests could see it: each was internally
    consistent, and the contract lived in a comment in the other one.
    """
    conn = storage.connect(":memory:")
    now = datetime.now(timezone.utc)
    _seed(conn, now=now, current_latency_ms=DRIFTED_LATENCY_MS)

    # Two passes over the same unresolved condition, as the 60-second loop would do.
    consumer._run_drift_checks(conn)
    consumer._run_drift_checks(conn)
    conn.close()

    assert len(producer.sent) == 2, "both passes still detect the drift"
    correlation_ids = {json.loads(m["value"])["correlation_id"] for m in producer.sent}
    assert len(correlation_ids) == 1, (
        "the same unresolved condition must carry one correlation_id, or every check "
        "interval starts another governed change for a regression already being worked"
    )


def test_steady_telemetry_publishes_nothing(producer):
    """The other half of the property. A detector that fires on everything would pass

    the test above and be useless; this is what makes that one mean something.
    """
    conn = storage.connect(":memory:")
    now = datetime.now(timezone.utc)
    _seed(conn, now=now, current_latency_ms=STEADY_LATENCY_MS)

    consumer._run_drift_checks(conn)
    conn.close()

    assert producer.sent == [], "a 2.5% move must not trip a 20% threshold"


def test_a_thin_current_window_publishes_nothing(producer):
    """Below the minimum sample size, no decision is made either way.

    Worth asserting because the failure mode is silent: a handful of slow requests just
    after a deploy would otherwise look like drift and start a governed change.
    """
    conn = storage.connect(":memory:")
    now = datetime.now(timezone.utc)
    _seed(conn, now=now, current_latency_ms=DRIFTED_LATENCY_MS)

    # A different service with the same drift but far too few samples to judge.
    for i in range(5):
        consumer.ingest_envelope(
            conn,
            {
                "event_id": f"thin-{i}",
                "service": "thinly-observed-service",
                "timestamp": (now - timedelta(minutes=30)).isoformat(),
                "metrics": {
                    "status_code": 200,
                    "latency_ms": DRIFTED_LATENCY_MS,
                    "is_404": False,
                    "is_rate_limited": False,
                },
                "payload": {"method": "GET", "path": "/resource", "code": None},
            },
        )

    consumer._run_drift_checks(conn)
    conn.close()

    published = [json.loads(m["value"])["service"] for m in producer.sent]
    assert published == [events.SERVICE_NAME], "only the well-observed service fired"
    assert all(m["key"] == SERVICE for m in producer.sent)
