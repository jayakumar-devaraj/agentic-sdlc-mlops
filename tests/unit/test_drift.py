"""Unit tests for drift detection against known-drifted and known-clean fixtures."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pandas as pd
import pytest

from agentic_mlops import drift, storage


def _baseline(n: int = 250) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "latency_ms": [42.0 + (i % 5) for i in range(n)],
            "status_code": [200] * n,
            "is_404": [False] * n,
            "is_rate_limited": [False] * n,
        }
    )


def test_no_drift_on_identical_distributions():
    reference = _baseline()
    current = _baseline()
    result = drift.evaluate(reference, current)
    assert result.drifted is False


def test_below_minimum_sample_size_never_drifts(monkeypatch):
    reference = _baseline(n=50)
    current = _baseline(n=50)
    # Even with an obviously drifted current window, too-small samples must
    # not fire - statistically unreliable, not a true negative.
    current["latency_ms"] = 5000.0
    result = drift.evaluate(reference, current)
    assert result.drifted is False
    assert result.sample_size == 50


def test_p95_latency_drift_detected():
    reference = _baseline()
    current = _baseline()
    current["latency_ms"] = [200.0] * len(current)  # far past the 20% relative threshold

    result = drift.evaluate(reference, current)

    assert result.drifted is True
    assert result.metric_name == "p95_latency_ms"
    assert result.relative_delta_pct > 20.0


def test_404_rate_drift_detected():
    reference = _baseline()
    current = _baseline()
    current["is_404"] = [True] * (len(current) // 2) + [False] * (len(current) - len(current) // 2)

    result = drift.evaluate(reference, current)

    assert result.drifted is True
    assert result.metric_name == "404_rate"


def test_rate_limit_rejection_drift_detected():
    reference = _baseline()
    current = _baseline()
    current["is_rate_limited"] = [True] * (len(current) // 2) + [False] * (len(current) - len(current) // 2)

    result = drift.evaluate(reference, current)

    assert result.drifted is True
    assert result.metric_name == "rate_limit_rejection_rate"


def test_status_code_distribution_drift_detected():
    reference = _baseline()
    current = _baseline()
    n = len(current)
    current["status_code"] = [200] * (n // 4) + [404] * (n // 4) + [429] * (n // 4) + [500] * (n - 3 * (n // 4))

    result = drift.evaluate(reference, current)

    assert result.drifted is True
    assert result.metric_name == "status_code_distribution_psi"
    assert result.current_value > drift.STATUS_CODE_PSI_THRESHOLD


def test_check_order_reports_earliest_breaching_metric():
    """If both latency and status-code distribution have drifted, the

    earlier-checked metric (latency) is reported - evaluate() returns on
    first breach by design, one metric per drift event.
    """
    reference = _baseline()
    current = _baseline()
    current["latency_ms"] = [200.0] * len(current)
    n = len(current)
    current["status_code"] = [200] * (n // 4) + [404] * (n // 4) + [429] * (n // 4) + [500] * (n - 3 * (n // 4))

    result = drift.evaluate(reference, current)

    assert result.metric_name == "p95_latency_ms"


def test_check_service_drift_pulls_correct_windows_from_duckdb():
    """Integration-ish: check_service_drift must query DuckDB for the right

    reference/current time ranges and hand them to evaluate() correctly.
    """
    conn = storage.connect(":memory:")
    now = datetime.now(timezone.utc)

    for i in range(250):
        storage.insert_telemetry_row(
            conn,
            event_id=f"ref-{i}",
            service="url-shortener-api",
            timestamp=now - drift.REFERENCE_WINDOW - drift.CURRENT_WINDOW + timedelta(minutes=i),
            status_code=200,
            latency_ms=42.0,
            is_404=False,
            is_rate_limited=False,
            code="abc",
            method="GET",
            path="/abc",
        )
    for i in range(250):
        storage.insert_telemetry_row(
            conn,
            event_id=f"cur-{i}",
            service="url-shortener-api",
            timestamp=now - drift.CURRENT_WINDOW + timedelta(seconds=i),
            status_code=200,
            latency_ms=200.0,
            is_404=False,
            is_rate_limited=False,
            code="abc",
            method="GET",
            path="/abc",
        )

    result = drift.check_service_drift(conn, service="url-shortener-api", now=now)
    conn.close()

    assert result.drifted is True
    assert result.metric_name == "p95_latency_ms"
