"""Unit tests for consumer.ingest_envelope - the pure ingest logic, testable

without a real Kafka broker. build_consumer/run need a live broker and are
covered by the manual Docker Compose integration test instead (see README).
"""

from __future__ import annotations

import threading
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
