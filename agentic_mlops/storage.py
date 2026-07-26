"""DuckDB single-writer access layer for request telemetry.

Exactly one process may hold a connection to the DuckDB file at a time in
this setup - the telemetry-ingest consumer is that sole holder. Confirmed
empirically (not just a docs assumption) on two counts: (1) within the same
process, a second top-level connection with different configuration is
rejected - use the existing connection's own .cursor() method for a
thread-safe handle instead, see consumer.py's start_drift_check_thread; (2) a
genuinely separate OS process attempting read_only=True while the consumer
holds the file also failed with a lock conflict in this environment, so
external inspection tools must stop the consumer first, not assume
concurrent read access works.
"""

from __future__ import annotations

from datetime import datetime

import duckdb
import pandas as pd

_SCHEMA = """
CREATE TABLE IF NOT EXISTS request_telemetry (
    event_id VARCHAR PRIMARY KEY,
    service VARCHAR NOT NULL,
    timestamp TIMESTAMP NOT NULL,
    status_code INTEGER NOT NULL,
    latency_ms DOUBLE NOT NULL,
    is_404 BOOLEAN NOT NULL,
    is_rate_limited BOOLEAN NOT NULL,
    code VARCHAR,
    method VARCHAR NOT NULL,
    path VARCHAR NOT NULL
)
"""


def connect(db_path: str, *, read_only: bool = False) -> duckdb.DuckDBPyConnection:
    conn = duckdb.connect(db_path, read_only=read_only)
    if not read_only:
        conn.execute(_SCHEMA)
    return conn


def insert_telemetry_row(
    conn: duckdb.DuckDBPyConnection,
    *,
    event_id: str,
    service: str,
    timestamp: datetime,
    status_code: int,
    latency_ms: float,
    is_404: bool,
    is_rate_limited: bool,
    code: str | None,
    method: str,
    path: str,
) -> None:
    """Insert one telemetry row. Idempotent on event_id - a redelivered Kafka

    message (at-least-once delivery) is a silent no-op, not a duplicate row.
    """
    conn.execute(
        """
        INSERT INTO request_telemetry
            (event_id, service, timestamp, status_code, latency_ms, is_404, is_rate_limited, code, method, path)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT (event_id) DO NOTHING
        """,
        [event_id, service, timestamp, status_code, latency_ms, is_404, is_rate_limited, code, method, path],
    )


def window(conn: duckdb.DuckDBPyConnection, *, service: str, start: datetime, end: datetime) -> pd.DataFrame:
    return conn.execute(
        "SELECT * FROM request_telemetry WHERE service = ? AND timestamp >= ? AND timestamp < ? ORDER BY timestamp",
        [service, start, end],
    ).df()


def distinct_services(conn: duckdb.DuckDBPyConnection) -> list[str]:
    rows = conn.execute("SELECT DISTINCT service FROM request_telemetry").fetchall()
    return [row[0] for row in rows]
