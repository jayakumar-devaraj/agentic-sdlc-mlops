# 0008 — The drift loop reports its own liveness

## Context

[ADR 0002](0002-extract-thread-construction-for-testability.md) records this
repository's sharpest defect: the drift-check thread was constructed with a positional
argument that `run_drift_check_loop` declares keyword-only, so it raised `TypeError`
immediately and died on every start. Threads do not propagate exceptions to the caller,
so the process stayed up, Kafka ingestion carried on, and the container reported
healthy for its entire life. Nothing had detected drift since deployment, and only
reading container logs for an unrelated reason surfaced it.

That ADR fixed the construction bug and extracted the call site so it could be tested.
It did not address the property that let the bug run unobserved, which is separate:
**nothing ever asked the thread whether it was still there.**

The container had no healthcheck at all. Adding a process check would not have helped —
the process was up throughout. Adding one now would encode exactly the wrong belief
about what "healthy" means for this service.

## Decision

`run_drift_check_loop` writes a heartbeat file after every pass, and the container
healthcheck fails when that file stops moving.

- **Written after the pass, including a failed one.** Liveness and success are
  different claims. A pass that raises is already logged and retried on the next
  interval; suppressing the heartbeat for it would take the container unhealthy for
  a transient DuckDB or broker error while the loop was behaving exactly as designed.
- **Written by the drift loop, not the ingest loop.** Ingestion failing is already
  visible: consumer lag climbs and the process usually dies with it. The drift thread
  is the part that can vanish in silence while every external signal looks correct.
- **`HEARTBEAT_MAX_AGE_SECONDS` defaults to 300**, five drift-check intervals. One
  slow pass is ordinary. A thread that has gone never comes back, so a tighter window
  buys nothing and costs false positives.
- **Unconfigured is a no-op.** `HEARTBEAT_PATH` is set in Compose and nowhere else, so
  the unit suite needs no writable path and nobody has to stub the heartbeat out to
  run the tests.
- **`touch()` never raises.** A heartbeat that could kill the loop it reports on would
  recreate ADR 0002's failure with a different cause.

## Consequences

A drift thread that dies now takes the container unhealthy within five minutes instead
of never. The specific defect ADR 0002 documents would have been caught by deployment
rather than by chance.

This does not detect a loop that runs and finds nothing when it should be finding
something — a drift evaluation reading an empty table heartbeats perfectly. That is a
correctness question about the query, not a liveness question about the thread, and it
belongs with the row-count checks described in ADR 0007 rather than here.

The same mechanism exists in `agentic-sdlc-control-plane`, written independently rather
than shared. These services are separately clonable by design and the only code they
share is the event envelope; a forty-line operations utility is not worth widening that
contract to carry.
