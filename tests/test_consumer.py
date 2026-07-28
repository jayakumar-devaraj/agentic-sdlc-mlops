"""Unit tests for consumer.ingest_envelope - the pure ingest logic, testable

without a real Kafka broker. build_consumer/run need a live broker and are
covered by the manual Docker Compose integration test instead (see README).
"""

from __future__ import annotations

import threading
from datetime import datetime, timedelta, timezone

from agentic_mlops import consumer, storage


def test_consumer_reads_a_newly_discovered_topic_from_the_beginning(monkeypatch):
    """Regression: pattern subscription silently dropped a new producer's telemetry.

    `auto_offset_reset` was left unset, so kafka-python's default of `"latest"`
    applied. A topic found by pattern has no committed offset for this group, so the
    consumer started at the end of it - and everything already there was skipped, then
    committed past. Telemetry published before discovery (up to a full
    `metadata.max.age.ms` window, and all of it if the group is new) was gone with no
    error and no lag.

    Measured against a live broker: 300 events published to a topic before discovery
    produced 0 rows; 50 published to the same topic once assigned produced 50. Same
    consumer, same topic - the only variable was whether the partition was already
    assigned.

    This asserts the setting rather than the behaviour, because the behaviour needs a
    broker and a race. That is a weaker test than it looks, and it is deliberate: the
    defect *was* the missing setting, and the value it defaults to is not something
    this repo should inherit silently. See docs/adr/0007.
    """
    captured: dict = {}

    class _FakeKafkaConsumer:
        def __init__(self, **kwargs):
            captured.update(kwargs)

        def subscribe(self, **kwargs):
            captured["subscribe"] = kwargs

    monkeypatch.setattr(consumer, "KafkaConsumer", _FakeKafkaConsumer)

    consumer.build_consumer("broker:19092")

    assert captured["auto_offset_reset"] == "earliest", (
        "must be explicit - the client default is 'latest', which skips everything "
        "published to a topic before pattern subscription discovers it"
    )
    assert captured["subscribe"]["pattern"] == consumer.TELEMETRY_TOPIC_PATTERN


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


def test_drift_check_thread_starts_without_raising(tmp_path):
    """Regression test covering two real bugs found via a live Docker Compose

    run, neither caught by earlier unit tests:
    1. start_drift_check_thread's Thread construction passed stop_event
       positionally (it's keyword-only on run_drift_check_loop) - an
       immediate TypeError, silently swallowed since threads don't propagate
       exceptions to the caller by default.
    2. The drift-check thread originally opened its own fresh
       storage.connect(db_path, read_only=True) - DuckDB rejects a second
       top-level connection to the same file with different config, even
       same-process. Fixed with main_conn.cursor() instead; this test passes
       a real open connection (not a bare path) so a regression to the old
       signature/approach would fail here too.
    threading.excepthook captures the otherwise-silent exception.
    """
    db_path = str(tmp_path / "test.duckdb")
    main_conn = storage.connect(db_path)
    stop_event = threading.Event()

    captured = []
    original_hook = threading.excepthook
    threading.excepthook = lambda args: captured.append(args.exc_value)
    try:
        thread = consumer.start_drift_check_thread(main_conn, stop_event)
        stop_event.set()
        thread.join(timeout=2)
    finally:
        threading.excepthook = original_hook
        main_conn.close()

    assert not thread.is_alive()
    assert captured == []
