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

## Standing caveat — the image build row is stale

The build row above was verified when `agentic-events` was fetched with a PAT through a
BuildKit secret. That mechanism was removed on the basis that
`agentic-sdlc-eventbus` had become public.

Measured 2026-09-01, that is no longer true:

```
$ GIT_CONFIG_GLOBAL=/dev/null git ls-remote \
    https://github.com/jayakumard10/agentic-sdlc-eventbus.git
  <= Recv header: www-authenticate: Basic realm="GitHub"      # 401
$ GIT_CONFIG_GLOBAL=/dev/null git ls-remote \
    https://github.com/octocat/Hello-World.git                # control
  7fd1a60b01f91b314f59955a4e4d4e80d8edf11d  HEAD              # exit 0
```

The control confirms the check itself is sound. So `pip install -r requirements.txt`
cannot currently resolve `agentic-events` without credentials, and both the image build
and CI fail at that step until either `agentic-sdlc-eventbus` is public again or this
repository stops fetching it anonymously. **Re-run the build row once that is settled.**

## Not covered here

No test in this repository needs a live dependency — every one runs against an in-memory
DuckDB or `tmp_path` — so there is no `integration/` tier. The live-broker checks above are
manual by design: `compose-smoke-test` builds the image and proves `mlflow` becomes healthy,
but CI runs no broker, so the full ingest → drift → publish path is verified by hand.
