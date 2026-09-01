"""Unit tests for agentic_mlops.events: envelope construction, the disabled-

when-unconfigured no-op path, and the publish call shape against a fake
producer. Mirrors url-shortener-api's tests/test_telemetry.py house style.
"""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone

from agentic_mlops import events


class _FakeFuture:
    def add_errback(self, callback):
        return self


class _FakeKafkaProducer:
    def __init__(self) -> None:
        self.sent: list[dict] = []

    def send(self, topic, key=None, value=None):
        self.sent.append({"topic": topic, "key": key, "value": value})
        return _FakeFuture()


def _window_kwargs(now):
    return dict(
        reference_window=(now - timedelta(days=7), now - timedelta(hours=1)),
        current_window=(now - timedelta(hours=1), now),
        sample_size=483,
    )


def test_build_envelope_sets_brownfield_scenario_and_metrics():
    now = datetime.now(timezone.utc)
    envelope = events.build_envelope(
        service="url-shortener-api",
        metric_name="p95_latency_ms",
        reference_value=42.1,
        current_value=61.8,
        relative_delta_pct=46.8,
        threshold_pct=20.0,
        **_window_kwargs(now),
    )
    assert envelope.service == events.SERVICE_NAME
    assert envelope.event_type == "drift-detected"
    assert envelope.scenario_type == "brownfield"
    assert envelope.metrics["metric_name"] == "p95_latency_ms"
    assert envelope.metrics["relative_delta_pct"] == 46.8
    assert envelope.payload["sample_size"] == 483
    assert envelope.git_target.repo_url == "https://github.com/jayakumard10/url-shortener-api.git"


def test_publish_is_noop_when_kafka_bootstrap_servers_unset(monkeypatch):
    monkeypatch.delenv("KAFKA_BOOTSTRAP_SERVERS", raising=False)
    monkeypatch.setattr(events, "_producer", None)
    monkeypatch.setattr(events, "_producer_init_failed", False)

    now = datetime.now(timezone.utc)
    events.publish_drift_detected(
        service="url-shortener-api",
        metric_name="p95_latency_ms",
        reference_value=42.1,
        current_value=61.8,
        relative_delta_pct=46.8,
        threshold_pct=20.0,
        **_window_kwargs(now),
    )


def test_publish_sends_serialized_envelope_keyed_by_service(monkeypatch):
    fake_producer = _FakeKafkaProducer()
    monkeypatch.setattr(events, "_get_producer", lambda: fake_producer)

    now = datetime.now(timezone.utc)
    events.publish_drift_detected(
        service="url-shortener-api",
        metric_name="p95_latency_ms",
        reference_value=42.1,
        current_value=61.8,
        relative_delta_pct=46.8,
        threshold_pct=20.0,
        **_window_kwargs(now),
    )

    assert len(fake_producer.sent) == 1
    sent = fake_producer.sent[0]
    assert sent["topic"] == events.TOPIC
    assert sent["key"] == "url-shortener-api"
    body = json.loads(sent["value"])
    assert body["scenario_type"] == "brownfield"
    assert body["metrics"]["metric_name"] == "p95_latency_ms"


def test_on_send_error_increments_failure_counter():
    before = events.publish_failures
    events._on_send_error(RuntimeError("broker unreachable"))
    assert events.publish_failures == before + 1
