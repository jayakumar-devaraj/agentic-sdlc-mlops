# 0001: Use `main_conn.cursor()` for the drift-check thread's DuckDB access

Date: 2026-07-26
Status: Accepted

## Context

The drift-check background thread needs to read `request_telemetry` on a timer while the main
ingest loop holds a read-write connection open in the same process. The original design assumed
DuckDB permits a second connection to the same file — one read-write, one read-only — concurrently,
even from the same process, and opened the drift-check thread's connection with a fresh
`storage.connect(db_path, read_only=True)` call.

Running the real container against a live broker (not just unit tests) proved this assumption
false: every drift-check pass raised `duckdb.ConnectionException: Can't open a connection to same
database file with a different configuration than existing connections`. A follow-up scratch test
also showed a genuinely separate OS process's `read_only=True` attempt fails the same way while the
consumer holds the file — the constraint is stricter than "one writer, many readers."

## Decision

The drift-check thread gets its DuckDB handle via the main connection's own `.cursor()` method
instead of a fresh `connect()` call. A cursor shares the same underlying connection and is safe to
use from a different thread. Verified in an isolated scratch script before changing the real code.

## Consequences

- `start_drift_check_thread(main_conn, stop_event)` takes the main connection object, not a bare
  `db_path` string, so it can derive the cursor.
- Only one real DuckDB connection object exists per process; only one `.close()` is needed at
  shutdown.
- `storage.py`'s docstring documents both confirmed constraints (same-process second connection,
  and separate-process concurrent read) rather than the earlier unverified assumption.
