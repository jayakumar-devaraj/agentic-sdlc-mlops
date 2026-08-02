"""Tests for the drift-loop liveness signal.

ADR 0002 is the reason this exists: the drift thread died on construction and the
container reported healthy the whole time it ran. That ADR fixed the construction
bug; these cover the gap that let it run unnoticed, which is that nothing ever asked
the thread whether it was still there.
"""

from __future__ import annotations

import os
import threading
import time
from pathlib import Path

import pytest

from agentic_mlops import consumer, heartbeat


def test_an_unconfigured_heartbeat_writes_nothing(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.delenv("HEARTBEAT_PATH", raising=False)
    heartbeat.touch()
    assert list(tmp_path.iterdir()) == []

    ok, reason = heartbeat.check()
    assert ok is False
    assert "not set" in reason


def test_a_fresh_heartbeat_passes_and_a_stale_one_does_not(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    beat = tmp_path / "nested" / "drift.heartbeat"
    monkeypatch.setenv("HEARTBEAT_PATH", str(beat))
    monkeypatch.setenv("HEARTBEAT_MAX_AGE_SECONDS", "30")

    heartbeat.touch()
    assert beat.exists(), "touch must create the parent directory it was given"
    assert heartbeat.check()[0] is True

    stale = time.time() - 120
    os.utime(beat, (stale, stale))
    ok, reason = heartbeat.check()
    assert ok is False
    assert "over the" in reason


def test_a_missing_heartbeat_is_not_treated_as_healthy(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    monkeypatch.setenv("HEARTBEAT_PATH", str(tmp_path / "never-written"))
    ok, reason = heartbeat.check()
    assert ok is False
    assert "does not exist" in reason


def test_a_heartbeat_that_cannot_be_written_does_not_take_the_loop_down(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    unwritable = tmp_path / "a-file"
    unwritable.write_text("not a directory", encoding="utf-8")
    monkeypatch.setenv("HEARTBEAT_PATH", str(unwritable / "drift.heartbeat"))

    heartbeat.touch()  # must not raise


def test_an_unparseable_max_age_falls_back_rather_than_failing(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("HEARTBEAT_MAX_AGE_SECONDS", "soon")
    assert heartbeat.max_age_seconds() == float(heartbeat.DEFAULT_MAX_AGE_SECONDS)


def test_an_unset_max_age_uses_the_default(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.delenv("HEARTBEAT_MAX_AGE_SECONDS", raising=False)
    assert heartbeat.max_age_seconds() == float(heartbeat.DEFAULT_MAX_AGE_SECONDS)


def test_the_healthcheck_entrypoint_exits_nonzero_when_stale(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture
):
    """The contract Compose depends on: it reads only the exit status."""
    beat = tmp_path / "drift.heartbeat"
    monkeypatch.setenv("HEARTBEAT_PATH", str(beat))
    monkeypatch.setenv("HEARTBEAT_MAX_AGE_SECONDS", "30")

    heartbeat.touch()
    assert heartbeat.main() == 0

    stale = time.time() - 120
    os.utime(beat, (stale, stale))
    assert heartbeat.main() == 1
    assert "over the" in capsys.readouterr().out


def test_a_drift_pass_that_raises_still_reports_the_loop_alive(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """Liveness and success are separate claims.

    A failing pass is already logged and retried on the next interval. If a raised
    exception also suppressed the heartbeat, a broker hiccup would take the container
    unhealthy while the loop was doing exactly what it was designed to do.
    """
    beat = tmp_path / "drift.heartbeat"
    monkeypatch.setenv("HEARTBEAT_PATH", str(beat))
    monkeypatch.setattr(consumer, "DRIFT_CHECK_INTERVAL_S", 0.01)

    def always_fails(_conn):
        raise RuntimeError("duckdb is unhappy")

    monkeypatch.setattr(consumer, "_run_drift_checks", always_fails)

    stop_event = threading.Event()
    thread = threading.Thread(
        target=consumer.run_drift_check_loop, args=(object(),), kwargs={"stop_event": stop_event}
    )
    thread.start()
    try:
        deadline = time.time() + 5
        while not beat.exists() and time.time() < deadline:
            time.sleep(0.05)
        assert beat.exists(), "a loop that is alive but failing must still report alive"
    finally:
        stop_event.set()
        thread.join(timeout=5)
