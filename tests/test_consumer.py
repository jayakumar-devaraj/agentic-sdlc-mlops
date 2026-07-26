"""Unit tests for consumer.ingest_envelope - the pure ingest logic, testable

without a real Kafka broker. build_consumer/run need a live broker and are
covered by the manual Docker Compose integration test instead (see README).
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from agentic_mlops import consumer, storage


def test_ingest_envelope_writes_expected_row():
    conn = storage.connect(":memory:")
    now = datetime.now(timezone.utc)
    envelope = {
        "event_id": "evt-1",
        "service": "url-shortener-api",
        "timestamp": now.isoformat(),
        "metrics": {
            "status_code": 307,
            "latency_ms": 9.9,
            "is_404": False,
            "is_rate_limited": False,
        },
        "payload": {"method": "GET", "path": "/abc1234", "code": "abc1234"},
    }

    consumer.ingest_envelope(conn, envelope)

    df = storage.window(conn, service="url-shortener-api", start=now - timedelta(seconds=1), end=now + timedelta(seconds=1))
    conn.close()
    assert len(df) == 1
    row = df.iloc[0]
    assert row["status_code"] == 307
    assert row["latency_ms"] == 9.9
    assert row["code"] == "abc1234"


def test_ingest_envelope_handles_missing_code():
    conn = storage.connect(":memory:")
    now = datetime.now(timezone.utc)
    envelope = {
        "event_id": "evt-health",
        "service": "url-shortener-api",
        "timestamp": now.isoformat(),
        "metrics": {
            "status_code": 200,
            "latency_ms": 1.0,
            "is_404": False,
            "is_rate_limited": False,
        },
        "payload": {"method": "GET", "path": "/health", "code": None},
    }

    consumer.ingest_envelope(conn, envelope)

    df = storage.window(conn, service="url-shortener-api", start=now - timedelta(seconds=1), end=now + timedelta(seconds=1))
    conn.close()
    assert len(df) == 1
    assert df.iloc[0]["code"] is None
