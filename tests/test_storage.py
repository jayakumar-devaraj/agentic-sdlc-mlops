"""Unit tests for the DuckDB storage layer."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from agentic_mlops import storage


@pytest.fixture()
def conn():
    connection = storage.connect(":memory:")
    yield connection
    connection.close()


def _row(**overrides):
    base = dict(
        event_id="evt-1",
        service="url-shortener-api",
        timestamp=datetime.now(timezone.utc),
        status_code=200,
        latency_ms=12.5,
        is_404=False,
        is_rate_limited=False,
        code="abc1234",
        method="GET",
        path="/abc1234",
    )
    base.update(overrides)
    return base


def test_insert_and_query_window(conn):
    now = datetime.now(timezone.utc)
    storage.insert_telemetry_row(conn, **_row(event_id="evt-1", timestamp=now))
    storage.insert_telemetry_row(conn, **_row(event_id="evt-2", timestamp=now + timedelta(seconds=1)))

    df = storage.window(conn, service="url-shortener-api", start=now - timedelta(minutes=1), end=now + timedelta(minutes=1))
    assert len(df) == 2


def test_window_filters_by_service(conn):
    now = datetime.now(timezone.utc)
    storage.insert_telemetry_row(conn, **_row(event_id="evt-1", service="url-shortener-api", timestamp=now))
    storage.insert_telemetry_row(conn, **_row(event_id="evt-2", service="other-service", timestamp=now))

    df = storage.window(conn, service="url-shortener-api", start=now - timedelta(minutes=1), end=now + timedelta(minutes=1))
    assert len(df) == 1
    assert df.iloc[0]["service"] == "url-shortener-api"


def test_window_filters_by_time_range(conn):
    now = datetime.now(timezone.utc)
    storage.insert_telemetry_row(conn, **_row(event_id="evt-old", timestamp=now - timedelta(days=10)))
    storage.insert_telemetry_row(conn, **_row(event_id="evt-new", timestamp=now))

    df = storage.window(conn, service="url-shortener-api", start=now - timedelta(minutes=1), end=now + timedelta(minutes=1))
    assert len(df) == 1
    assert df.iloc[0]["event_id"] == "evt-new"


def test_insert_is_idempotent_on_event_id(conn):
    now = datetime.now(timezone.utc)
    storage.insert_telemetry_row(conn, **_row(event_id="evt-dup", timestamp=now, latency_ms=10.0))
    storage.insert_telemetry_row(conn, **_row(event_id="evt-dup", timestamp=now, latency_ms=999.0))

    df = storage.window(conn, service="url-shortener-api", start=now - timedelta(minutes=1), end=now + timedelta(minutes=1))
    assert len(df) == 1
    assert df.iloc[0]["latency_ms"] == 10.0


def test_distinct_services(conn):
    now = datetime.now(timezone.utc)
    storage.insert_telemetry_row(conn, **_row(event_id="evt-1", service="url-shortener-api", timestamp=now))
    storage.insert_telemetry_row(conn, **_row(event_id="evt-2", service="other-service", timestamp=now))
    storage.insert_telemetry_row(conn, **_row(event_id="evt-3", service="url-shortener-api", timestamp=now))

    services = storage.distinct_services(conn)
    assert sorted(services) == ["other-service", "url-shortener-api"]
