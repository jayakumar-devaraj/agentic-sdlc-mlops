"""Give every test the tier marker for the directory it lives in, and refuse strays.

A test with no tier marker is collected, reported as passing, and never executed by a
marker-filtered run. ``--strict-markers`` does not catch that - it catches a *misspelled*
marker, not a *missing* one. In ``agentic-sdlc-eventbus`` this silently deselected 18
tests and held a module at 69% coverage while the run printed "99 passed".

This repository's CI does not yet filter by marker, so that failure mode is not live here
today. It becomes live the moment anything runs ``-m``, which is why the derivation lands
with the tier split rather than after it.

Deriving the marker from the directory means a new file cannot forget one, and the hard
failure below means a test dropped outside the tiers is a collection error rather than a
test that quietly never runs.
"""

from __future__ import annotations

from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]

# Three, not four: no test in this repository needs a live dependency - every one runs
# against ``storage.connect(":memory:")`` or ``tmp_path``. An empty ``integration/`` would
# be structure invented rather than earned. Add it here in the same change as the first
# test that actually needs a broker or a real MLflow server.
TIERS = ("unit", "contract", "evaluation")


def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    strays = []
    for item in items:
        tier = next((part for part in item.path.parts if part in TIERS), None)
        if tier is None:
            strays.append(str(item.path.relative_to(REPO_ROOT)))
            continue
        item.add_marker(getattr(pytest.mark, tier))

    if strays:
        raise pytest.UsageError(
            "these test files are not in a tier directory, so a marker-filtered run "
            f"would never execute them: {sorted(set(strays))}. "
            f"Move each into tests/{{{','.join(TIERS)}}}/."
        )
