"""A liveness signal the drift-check loop writes, and a check the container runs.

This module exists because of ADR 0002, which is this repository's own defect: the
drift-check thread died with a `TypeError` on every start, and the container reported
healthy for as long as it ran. Threads do not raise into the process that started
them, so a process that is up says nothing about the loop inside it still running.

ADR 0002 fixed the construction bug and made the call site testable. It did not close
the gap that let the bug run unnoticed, which is that nothing ever asked the thread
whether it was there. This does.

The signal is written by `run_drift_check_loop` rather than by the Kafka ingest loop,
because the ingest loop failing is visible — consumer lag climbs, and the process
usually dies with it. The drift thread is the part that can disappear in silence while
everything outside it looks correct.

**Unconfigured is a no-op, deliberately.** `HEARTBEAT_PATH` is set in Compose and
nowhere else, so the unit suite neither writes the file nor needs a writable path for
it. A liveness signal that has to be stubbed out to run the tests is one that gets
deleted.

The default limit allows several missed passes rather than one, since a single slow
drift evaluation is ordinary and a thread that has actually gone will never come back.
"""

from __future__ import annotations

import logging
import os
import sys
import time
from pathlib import Path

logger = logging.getLogger(__name__)

DEFAULT_MAX_AGE_SECONDS = 300


def heartbeat_path() -> Path | None:
    """The configured path, or None when the heartbeat is switched off."""
    raw = os.environ.get("HEARTBEAT_PATH", "").strip()
    return Path(raw) if raw else None


def max_age_seconds() -> float:
    raw = os.environ.get("HEARTBEAT_MAX_AGE_SECONDS", "").strip()
    if not raw:
        return float(DEFAULT_MAX_AGE_SECONDS)
    try:
        return float(raw)
    except ValueError:
        logger.error(
            "HEARTBEAT_MAX_AGE_SECONDS=%r is not a number; using %ss",
            raw,
            DEFAULT_MAX_AGE_SECONDS,
        )
        return float(DEFAULT_MAX_AGE_SECONDS)


def touch(path: Path | None = None) -> None:
    """Record that the drift-check loop completed a pass.

    Never raises. A heartbeat that could kill the loop it reports on would recreate
    the failure it exists to detect, only with a different cause.
    """
    target = path if path is not None else heartbeat_path()
    if target is None:
        return
    try:
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(str(time.time()), encoding="utf-8")
    except OSError:
        logger.warning("could not write the heartbeat to %s", target, exc_info=True)


def check(path: Path | None = None, max_age: float | None = None) -> tuple[bool, str]:
    """Report whether the heartbeat is fresh, and why not when it is not."""
    target = path if path is not None else heartbeat_path()
    if target is None:
        return False, "HEARTBEAT_PATH is not set, so there is nothing to check"
    if not target.exists():
        return False, f"{target} does not exist; the drift loop has not completed a pass"

    limit = max_age if max_age is not None else max_age_seconds()
    age = time.time() - target.stat().st_mtime
    if age > limit:
        return False, f"heartbeat is {age:.0f}s old, over the {limit:.0f}s limit"
    return True, f"heartbeat is {age:.0f}s old"


def main() -> int:
    ok, reason = check()
    print(reason)
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
