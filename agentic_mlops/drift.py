"""Operational-metrics drift detection: compares a reference window against a

current window of tenant-service request telemetry. Phase 1 only - no ML
model, per the platform's locked drift-semantics decision.

Evidently detects status-code distribution drift (a real statistical
comparison, via PSI); the other three metrics (p95 latency, 404 rate,
rate-limit-rejection rate) are simple threshold checks on aggregated values,
not distributional tests, so they're computed directly rather than forced
through Evidently's machinery.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

import pandas as pd
from evidently import Report
from evidently.presets import DataDriftPreset

from agentic_mlops import storage

# [ASSUMPTION] confirmed as the working default at this repo's build checkpoint.
REFERENCE_WINDOW = timedelta(days=7)
CURRENT_WINDOW = timedelta(hours=1)
MIN_SAMPLE_SIZE = 200

P95_LATENCY_RELATIVE_DELTA_THRESHOLD = 0.20
STATUS_CODE_PSI_THRESHOLD = 0.2
NOT_FOUND_RATE_DELTA_THRESHOLD_PP = 0.05
RATE_LIMIT_REJECTION_DELTA_THRESHOLD_PP = 0.05


@dataclass
class DriftResult:
    drifted: bool
    metric_name: str | None = None
    reference_value: float | None = None
    current_value: float | None = None
    relative_delta_pct: float | None = None
    threshold_pct: float | None = None
    sample_size: int = 0


def _p95(series: pd.Series) -> float:
    return float(series.quantile(0.95))


def _rate(series: pd.Series) -> float:
    return float(series.mean())


def _extract_column_psi(result_dict: dict, column: str) -> float | None:
    for metric in result_dict["metrics"]:
        config = metric.get("config", {})
        if config.get("type") == "evidently:metric_v2:ValueDrift" and config.get("column") == column:
            return float(metric["value"])
    return None


def evaluate(reference: pd.DataFrame, current: pd.DataFrame) -> DriftResult:
    """Pure function: given two telemetry windows, decide whether drift fired.

    Checks run in a fixed order and return on the first breach, matching the
    "metrics object" shape the platform's event contract expects (one metric
    per drift event, not a bundle), so each governed change addresses one regression.
    """
    sample_size = len(current)
    if len(reference) < MIN_SAMPLE_SIZE or sample_size < MIN_SAMPLE_SIZE:
        return DriftResult(drifted=False, sample_size=sample_size)

    ref_p95 = _p95(reference["latency_ms"])
    cur_p95 = _p95(current["latency_ms"])
    if ref_p95 > 0:
        latency_delta = (cur_p95 - ref_p95) / ref_p95
        if latency_delta > P95_LATENCY_RELATIVE_DELTA_THRESHOLD:
            return DriftResult(
                drifted=True,
                metric_name="p95_latency_ms",
                reference_value=ref_p95,
                current_value=cur_p95,
                relative_delta_pct=latency_delta * 100,
                threshold_pct=P95_LATENCY_RELATIVE_DELTA_THRESHOLD * 100,
                sample_size=sample_size,
            )

    ref_404 = _rate(reference["is_404"])
    cur_404 = _rate(current["is_404"])
    if (cur_404 - ref_404) > NOT_FOUND_RATE_DELTA_THRESHOLD_PP:
        return DriftResult(
            drifted=True,
            metric_name="404_rate",
            reference_value=ref_404,
            current_value=cur_404,
            relative_delta_pct=(cur_404 - ref_404) * 100,
            threshold_pct=NOT_FOUND_RATE_DELTA_THRESHOLD_PP * 100,
            sample_size=sample_size,
        )

    ref_rl = _rate(reference["is_rate_limited"])
    cur_rl = _rate(current["is_rate_limited"])
    if (cur_rl - ref_rl) > RATE_LIMIT_REJECTION_DELTA_THRESHOLD_PP:
        return DriftResult(
            drifted=True,
            metric_name="rate_limit_rejection_rate",
            reference_value=ref_rl,
            current_value=cur_rl,
            relative_delta_pct=(cur_rl - ref_rl) * 100,
            threshold_pct=RATE_LIMIT_REJECTION_DELTA_THRESHOLD_PP * 100,
            sample_size=sample_size,
        )

    report = Report([DataDriftPreset(method="psi")])
    result = report.run(
        current_data=current[["status_code"]],
        reference_data=reference[["status_code"]],
    )
    psi_value = _extract_column_psi(result.dict(), "status_code")
    if psi_value is not None and psi_value > STATUS_CODE_PSI_THRESHOLD:
        return DriftResult(
            drifted=True,
            metric_name="status_code_distribution_psi",
            reference_value=None,
            current_value=psi_value,
            relative_delta_pct=None,
            threshold_pct=STATUS_CODE_PSI_THRESHOLD * 100,
            sample_size=sample_size,
        )

    return DriftResult(drifted=False, sample_size=sample_size)


def check_service_drift(conn, *, service: str, now: datetime) -> DriftResult:
    """Pulls the reference and current windows for `service` from DuckDB

    (a read-only connection - see consumer.py) and evaluates drift.
    """
    current = storage.window(conn, service=service, start=now - CURRENT_WINDOW, end=now)
    reference = storage.window(
        conn, service=service, start=now - REFERENCE_WINDOW - CURRENT_WINDOW, end=now - CURRENT_WINDOW
    )
    return evaluate(reference, current)
