# 0009 — The repository layout is enforced by a test

## Context

Every test in this repository sat flat in `tests/`. Nothing distinguished a unit test from
the end-to-end seam, and nothing recorded which parts of the layout were deliberate. A
contributor adding a file could put it anywhere and be right by definition, because there was
no definition.

Three specific hazards sat behind that.

**A test with no tier marker is invisible to a filtered run.** It is collected, counted in
"passed", and never executed by `pytest -m …`. `--strict-markers` does not catch this: it
catches a *misspelled* marker, not a *missing* one. In `agentic-sdlc-eventbus` this silently
deselected 18 tests and held a module at 69% coverage while the run reported "99 passed".
This repository's CI does not filter by marker today, so the failure mode is not live here —
but it becomes live the first time anyone adds `-m`, and by then the tests are already
written without markers.

**The structure of a repository that is only documented is a suggestion.** Prose in a README
does not fail a build. The next contributor inherits a tree that is *mostly* the documented
one, with no way to tell which deviations were deliberate.

**Three of this repository's own layout facts are load-bearing and undocumented**: the
package sits at the repository root rather than under `src/`, there is no `pyproject.toml`
`[project]` table, and ADRs are numbered without gaps. Each is easy to break by being
helpful.

## Decision

**Tests live in one of three tier directories, and the tier marker is derived from the
directory rather than written per file.** `tests/conftest.py` applies the marker during
collection and raises `pytest.UsageError` for any test outside a tier, so a misfiled test is
a collection error rather than a test that quietly never runs.

The tiers are `unit`, `contract` and `evaluation`. **There is deliberately no `integration`
tier.** Every test here runs against an in-memory DuckDB or `tmp_path`; not one needs a live
broker or a real MLflow server. An empty fourth directory would be structure copied from
another repository rather than earned by this one. The live-dependency checks that do exist
are manual, and are recorded in `tests/evaluation/REPORT.md`. Adding the tier belongs in the
same change as the first test that actually needs it.

**The layout is asserted by `tests/contract/test_repository_structure.py`**, which checks
shape and never content: where the package lives and that it does not also live somewhere
else, that every test is in a tier, that ADRs are numbered without gaps, that required files
exist. It sits in the contract tier because a consumer of this repository's structure is the
next contributor.

**The package stays at the repository root and this repository stays unpackaged.** The image
does `COPY requirements.txt` → `pip install -r` → `COPY . .` and runs
`python -m agentic_mlops.main` from `WORKDIR /app`, so the package resolves off the working
directory. A `src/` layout exists to stop tests importing the working tree instead of the
installed wheel; there is no wheel here, so it would protect against nothing and cost a
`PYTHONPATH`. `pyproject.toml` carries `[tool.*]` sections only — no `[project]`, no
`[build-system]`.

## Consequences

- A test file dropped outside `tests/{unit,contract,evaluation}/` fails collection with a
  message naming the file. Verified: a probe file at `tests/test_stray_probe.py` produced
  exit 4 and the expected error; removing it restored exit 0 and 37 passed.
- The tier split moved seven files and changed no test logic. Measured 37 passed and 83%
  coverage before and after, with `unit` 29 + `contract` 4 + `evaluation` 4 = 37, so the
  filters select the whole suite and nothing is stranded.
- Adding an `integration` tier now requires editing `TIERS` in `conftest.py` and the
  structure test. That friction is the point: it forces the decision to be made once, in
  writing, rather than by whoever first creates the directory.
- The structure test will fail if an ADR number is skipped or duplicated. Renumbering an
  existing ADR breaks inbound links from other repositories, so the fix for a gap is always
  to add the missing number, never to renumber.
- This ADR does not change what any code does. The one dependency change shipped alongside
  it is `pytest` 8.3.4 to 9.0.3, clearing PYSEC-2026-1845. It is the only one of seven
  `pip-audit` findings that could be fixed here: the other six - three in `mlflow` and
  three in `cryptography` - are all held open by `mlflow` being pinned to 3.14.0, which
  requires `cryptography<49` while every fix is at 49 or above.
- Superseded in part on 2026-09-01: the mlflow 3.14.0 to 3.15.2 bump cleared four of those
  six. Two remain and are genuinely unfixable rather than deferred - see `security.yml` and
  the re-measurement sections of ADRs 0003, 0004 and 0005.
