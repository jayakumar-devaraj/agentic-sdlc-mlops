# 0005: MLflow rejected every cross-container request by Host header

Date: 2026-07-27
Status: Accepted

## Context

`mlflow` reported healthy from the first day it was deployed. Its healthcheck passed, the container
stayed up, `MLFLOW_TRACKING_URI` was wired into `mlops-consumer`, and `mlflow_client.py` implemented
experiment namespacing complete with a create-if-absent race fix.

The first real tracking call ever made from `mlops-consumer` failed:

```
MlflowException: API request to endpoint /api/2.0/mlflow/experiments/get-by-name
failed with error code 403 != 200. Response body:
'Invalid Host header - possible DNS rebinding attack detected'
```

MLflow 3.x defends against DNS rebinding by validating the `Host` header against `--allowed-hosts`,
which defaults to localhost plus private IPs. A compose service name is neither. Every request from
`mlops-consumer` arrives as `Host: mlflow:5000` and is refused.

Three things kept this invisible:

- **The healthcheck runs inside the container against `localhost:5000`**, which is on the default
  allow-list. It therefore verified the server was alive without ever exercising the path any
  client actually uses.
- **`main.py` only calls `mlflow.set_tracking_uri()`**, which stores a string and touches no
  network. The consumer imported MLflow, configured it, and never made a request.
- **`get_or_create_experiment` was covered by unit tests**, which run in-process against a local
  store and never send an HTTP request with a `Host` header at all.

So the service was healthy, its client was configured, its client library was tested, and the two
had never once spoken.

## Decision

Set `--allowed-hosts mlflow:5000,localhost:5000,127.0.0.1:5000` — the compose service name that
clients actually use, plus the loopback forms the healthcheck and host-machine tooling use.

The list is explicit rather than disabled. The protection is real, and the fix for "my legitimate
host is not on the list" is to name it, not to turn the check off.

Verified from the position the calling component occupies: a run logged from inside
`mlops-consumer`, then read back, with params, metrics, and tags round-tripping.

## Consequences

MLflow is now reachable by its only client, which is a precondition for wiring drift evaluations
into it. Had that work been done first, every drift evaluation would have raised a 403 at runtime.

This is the same defect shape as `agentic-sdlc-eventbus` ADR 0001, in a different system: a
health or bootstrap check succeeded against one address while real traffic used another, and the
component looked correct until something crossed the boundary for real. Worth stating as a pattern
rather than two coincidences — **when a healthcheck and a client use different addresses, the
healthcheck is not evidence the client can connect.**

The platform rule this reinforces already exists (verify an integration point from the caller's
real position, not from the service's own tests). What is new is that it applies to
*infrastructure services* too, not only to code this platform writes. A third-party container's
healthcheck answers the question *"is the process alive?"* — not *"can my client use it?"*

## Re-verified on mlflow 3.15.2 (2026-09-01)

`--allowed-hosts` is a server flag, so a version bump could silently change its default and
either reintroduce the 403 or make the flag unnecessary. Checked from the only position that
proves anything - a real tracking call from inside `mlops-consumer`, addressed as `mlflow:5000`:

```
POST ok via http://mlflow:5000
read back: {'probe': 42.0}
```

The flag is still required and still works as configured. Both containers report healthy, but per
this ADR that was never the evidence - the call above is.

## Re-verified on mlflow 3.18.0 (2026-12-07)

A real tracking call from another container on the compose network, addressed as `mlflow:5000`.
This time the call came from a `python:3.12-slim` container running the same 3.18.0 tracking
client (`mlflow-skinny`), not from `mlops-consumer`: that image could not be built locally without
a token for the private `agentic-events` dependency. The server sees the same thing either way, a
request from a sibling container with `Host: mlflow:5000`.

A negative control was added, so the result also shows that the flag still matters:

```
POST ok via http://mlflow:5000, client 3.18.0
read back: {'probe': 42.0}
negative control: Host not-allowed:5000 -> 403
```

The server still rejects hosts outside `--allowed-hosts`, and the configured list still admits
`mlflow:5000`.
