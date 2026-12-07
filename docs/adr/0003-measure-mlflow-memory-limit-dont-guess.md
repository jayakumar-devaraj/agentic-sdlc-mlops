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

## Re-measured on mlflow 3.15.2 (2026-09-01)

The ceiling in this ADR was measured against 3.14.0, so bumping the server image required
re-taking the measurement rather than assuming it carried over. It did:

```
$ docker stats --no-stream agentic-sdlc-mlops-mlflow     # three samples, 20s apart
315.8MiB / 1GiB   30.84%
315.3MiB / 1GiB   30.79%
315.2MiB / 1GiB   30.79%
```

315 MiB against the 312 MiB recorded for 3.14.0 - unchanged for practical purposes, and the
`mem_limit: 1g` set in ADR 0004 keeps roughly 3x headroom. No change needed.

`mlops-consumer` moved more: 297 MiB against its 768m ceiling, up from 116 MiB observed on the
3.14.0 client, which is the larger client import tree. Still ~2.5x headroom, so the limit stands,
but it is the number to watch if that client grows again.

One measurement caveat worth recording, because it nearly produced a false alarm: a *freshly
started* container reports substantially more than the same container hours later (82 MiB idle at
three hours uptime, against 315 MiB shortly after start). Compare like with like - both figures
above are from a fresh start, as the original 312 MiB was.

## Re-measured on mlflow 3.18.0 (2026-12-07)

Taken the same way as the 3.15.2 figure: a fresh start (restarted, then sampled once healthy),
three samples 20s apart.

```
$ docker stats --no-stream agentic-sdlc-mlops-mlflow     # three samples, 20s apart
412MiB / 1GiB     40.23%
413.5MiB / 1GiB   40.38%
359.3MiB / 1GiB   35.09%
```

Up from 315 MiB on 3.15.2, roughly 30% more at peak. `mem_limit: 1g` still leaves about 2.5x
headroom, so the limit stands. If the server grows by the same amount again, measure again before
the next bump.

`mlops-consumer` was not re-measured on the 3.18.0 client. Building its image locally needs a
token for the private `agentic-events` dependency, and none was available for this check. Its
297 MiB from 3.15.2 is the last measured figure.
