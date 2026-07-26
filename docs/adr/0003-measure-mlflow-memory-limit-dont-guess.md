# 0003: Size mlflow's `mem_limit` from measured usage, not a guessed default

Date: 2026-07-26
Status: Accepted

## Context

The initial `mem_limit` for the `mlflow` service was `768m` - a plausible round number carried over
from an earlier planning draft written before MLflow 3.x existed and before its real footprint was
ever measured against this specific image/version. Bringing the container up under that limit
caused a crash/restart loop: the healthcheck never passed, and `docker exec` failures referenced
`possibly OOM-killed`.

## Decision

Measured actual memory usage empirically with `docker stats` at increasing ceilings before picking
a value:
- At a 2 GiB limit, the container ran but sat at 99.99% utilization at steady state - no real
  headroom, risk of OOM under any additional load.
- At a 3 GiB limit, steady state settled at roughly 2.02 GiB (67% utilization) - real headroom.

Set `mem_limit: 3g`, `start_period: 45s` (matching the real observed startup time, not the original
`20s` guess).

## Consequences

- `mlflow` now starts reliably instead of crash-looping.
- The platform's memory budget (tracked centrally, outside this repo) needs updating to reflect
  ~3 GiB for this service rather than the originally planned 768 MiB - a real, material change to
  the total footprint, not a rounding difference.
- General lesson, not specific to MLflow: a `mem_limit` is a claim about measured behavior, not a
  plausible-sounding number - verify with `docker stats` before committing to a value, the same way
  dependency version pins get verified against the actual registry rather than guessed.
