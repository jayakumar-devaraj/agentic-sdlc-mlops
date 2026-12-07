# Evaluation tier — verification report

What this tier covers, and what was confirmed by running the real stack rather than by
reading the code.

## The automated half

[`test_drift_end_to_end.py`](test_drift_end_to_end.py) drives the seam nothing else covers:
telemetry envelopes of the shape a producing service actually publishes, through the real
ingest, into DuckDB, through the real windowing and the real detector, out through the real
envelope construction and publish call. The only substitution is the Kafka producer itself.

It exists because every other tier tests a part against inputs its own author constructed,
and this platform's defects have consistently been in the composition rather than the parts.

## The manual half

Ran the full stack — `agentic-sdlc-eventbus`'s real broker, `url-shortener-api` producing
real traffic, this repo's `mlflow` + `mlops-consumer` — and confirmed:

| Check | Method | Result |
|---|---|---|
| Pattern subscription picks up a topic that didn't exist at consumer startup | brought the consumer up before `url-shortener-api` existed, then started it | PASS — subscription updated to `['url-shortener.request-telemetry.v1']` within one `metadata.max.age.ms` cycle. Note this checked the *subscription*, not the data: everything published before discovery was still being skipped, which ADR 0007 covers |
| Real telemetry events are ingested into DuckDB | queried the DuckDB file directly after generating traffic | PASS — 152 rows for `url-shortener-api` |
| Drift-check thread runs without error using the real broker/DuckDB file | ran past a full `DRIFT_CHECK_INTERVAL_S` (60s) cycle, checked logs | PASS — no exceptions, after the two bugs above were fixed |
| Docker image builds with the `agentic-events` dependency | built with a real PAT via a BuildKit secret, `--no-cache` | PASS at the time, and confirmed `/root/.gitconfig` is 0 bytes in the built image (credential doesn't leak). **The BuildKit secret has since been removed** — see the caveat below |
| `mlflow` reaches `healthy` with the corrected `mem_limit` | brought up the stack fresh | PASS |
| `mlops-consumer` can actually reach `mlflow` — log a run, read it back | real tracking call from inside the consumer container | PASS — after fixing a 403 the healthcheck could never have caught (ADR 0005) |
| `mlflow` steady-state memory after disabling the unused job subsystem | `docker stats` at steady state under the new ceiling | PASS — 312 MiB against 1 GiB, down from 2.02 GiB against 3 GiB (ADR 0004) |
| Seeded telemetry drives a **live** drift-detected publish | backdated reference rows + current-window telemetry through the real broker | PASS — real container published `p95_latency_ms`, ref 40.0 → cur 60.0, +50.0% against a 20% threshold, `sample_size` 260 |
| Two detections of one unresolved condition share a `correlation_id` | two consecutive 60s check cycles | PASS — after ADR 0006; previously each detection minted a fresh UUID |
| The control plane consumes that event and acts on it | watched its logs | PASS — cloned against the event's `git_target`, and degraded to `clone_failed` cleanly when the PAT lacked scope |
| Telemetry published **before** a topic is discovered is still ingested | 300 events to an undiscovered topic, then 50 to the same topic once assigned | Was 0 / 50 — pattern subscription skipped everything predating discovery, with zero lag and no errors. PASS after ADR 0007 |
| Writes survive an unclean container stop | `docker kill` (exit 137), reopen, count | PASS — DuckDB was never the cause; ruled out before the real one was found |

Running this for real is what surfaced the `correlation_id` defect in ADR 0006 — a property
the control plane documented and depended on, that this repo had never implemented.

## Standing note — the image build row was verified under a scheme since removed

That row was verified when `agentic-events` was fetched with a PAT through a BuildKit
secret. That mechanism has been removed: the dependency now resolves over anonymous HTTPS
from the public `agentic-sdlc-eventbus`.

This is worth writing down because the premise moved twice in one day. On 2026-09-01 that
repository was private, and both CI jobs failed at `pip install`:

```
Cloning https://github.com/.../agentic-sdlc-eventbus.git (to revision v0.1.0)
fatal: could not read Username for 'https://github.com': No such device or address
```

It was made public again the same day, and a credential-free `git ls-remote` returns tag
`v0.1.0` at `1b272ee8` — the same commit CI resolved before the outage.

The row itself no longer needs re-running by hand: `compose-smoke-test` builds the image on
every pull request with no credentials available to it, so an anonymous build is now proved
per-PR rather than by a manual check. **What is not automated is the visibility itself** —
nothing in this repository can detect that dependency going private except by failing.

## Not covered here

No test in this repository needs a live dependency — every one runs against an in-memory
DuckDB or `tmp_path` — so there is no `integration/` tier. The live-broker checks above are
manual by design: `compose-smoke-test` builds the image and proves `mlflow` becomes healthy,
but CI runs no broker, so the full ingest → drift → publish path is verified by hand.

## Re-verified against mlflow 3.15.2 (2026-09-01)

The three rows above that carry 3.14.0 numbers were re-run against the bumped stack, because a
server version bump invalidates every one of them until proved otherwise. Full detail is in the
re-measurement sections of ADRs 0003, 0004 and 0005; in summary:

| Check | Result on 3.15.2 |
|---|---|
| `mlflow` reaches `healthy` on the new image under the same `mem_limit` | PASS |
| Steady-state memory | PASS — 315 MiB against 1 GiB, versus 312 MiB on 3.14.0 |
| Job subsystem still disabled by `MLFLOW_SERVER_ENABLE_JOB_EXECUTION=false` | PASS — two processes, zero huey workers |
| `mlops-consumer` reaches `mlflow` as `mlflow:5000` — log a run, read it back | PASS — `{'probe': 42.0}` |
| Image builds with the `agentic-events` dependency, no credentials | PASS — the build that produced the 3.15.2 client |

`mlops-consumer` memory rose to 297 MiB against its 768m ceiling, from 116 MiB on the 3.14.0
client. Still roughly 2.5x headroom, so the limit stands; recorded because it is the figure to
watch if that client grows again.

## Re-verified against mlflow 3.18.0 (2026-12-07)

The same server checks, re-run on the `v3.18.0` image with fresh volumes. Full detail is in the
3.18.0 sections of ADRs 0003, 0004 and 0005.

| Check | Result on 3.18.0 |
|---|---|
| `mlflow` reaches `healthy` on the new image under the same `mem_limit` | PASS |
| Steady-state memory | PASS: 359–414 MiB against 1 GiB, versus 315 MiB on 3.15.2 |
| Job subsystem still disabled by `MLFLOW_SERVER_ENABLE_JOB_EXECUTION=false` | PASS: two processes, zero huey workers |
| A sibling container reaches `mlflow` as `mlflow:5000`, logs a run and reads it back | PASS: `{'probe': 42.0}`; a disallowed Host gets 403 |
| Image builds with the `agentic-events` dependency | NOT RE-RUN locally (no token for the private dependency); CI's `compose-smoke-test` builds it |

`mlops-consumer` memory was not re-measured, for the same reason. 297 MiB on the 3.15.2 client is
the last figure.
