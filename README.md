# agentic-sdlc-mlops

Operational-metrics drift detection for the `agentic-sdlc-*` platform. Ingests request
telemetry from any producing service, compares a reference window against a current window,
and publishes a `drift-detected` event when one crosses its threshold — Phase 1 only, no ML
model (see Drift semantics below).

## Tech stack

- **Ingestion**: kafka-python-ng 2.2.3, pattern subscription (`*.request-telemetry.v{n}`)
- **Storage**: DuckDB 1.5.5, single-writer. A *derived* store, not a system of record — it holds
  telemetry ingested from the event bus, so losing the file means replaying the topic rather than
  losing data. That is why a managed warehouse is not on this repo's roadmap; the durability
  guarantee it would buy is one Kafka already provides.
- **Drift detection**: Evidently 0.7.21 (`Report`/`DataDriftPreset`, current API), pandas 2.3.3
  (pinned below evidently/mlflow's actual current dependency ceiling — pandas 3.0.5 looked like
  the obvious pin since it's the newest release, but a real `pip install` conflict proved it
  incompatible; verify pins are mutually compatible, not just individually current)
- **Experiment tracking**: MLflow 3.14.0
- **Events**: `agentic-events` (shared envelope contract)
- **Testing**: pytest 8.3.4, pytest-cov 7.1.0
- **Infra**: Docker Compose, Docker BuildKit secrets, GitHub Actions CI

## Architecture

```mermaid
flowchart TD
    EB[("agentic-sdlc-eventbus<br/>*.request-telemetry.v* topics")] -- "pattern subscribe<br/>(mlops-telemetry-ingest)" --> CONSUMER["consumer.py<br/>ingest loop"]
    CONSUMER -- "insert (sole writer)" --> DB[("DuckDB<br/>request_telemetry table")]
    TIMER["drift check timer<br/>(background thread, 60s)"] -- ".cursor() on the main connection" --> DB
    TIMER --> DRIFT["drift.evaluate()<br/>p95 latency, 404 rate,<br/>rate-limit rate, status-code PSI"]
    DRIFT -- "drifted" --> MLFLOW["mlflow_client<br/>get_or_create_experiment(service)"]
    MLFLOW --> MLFLOW_SERVER[("MLflow tracking server<br/>sqlite backend")]
    DRIFT -- "drifted" --> EVENTS["events.publish_drift_detected()"]
    EVENTS -- "mlops.drift-detected.v1<br/>key = service" --> EB
```

The ingest loop and the drift-check timer run in the same process. They do **not** use two
independent `duckdb.connect()` calls — DuckDB rejects a second top-level connection to the same
file with a different configuration, even from the same process (confirmed by running the real
container: every drift-check pass raised `duckdb.ConnectionException` under the naive approach).
The drift-check thread instead gets a thread-safe handle via the main connection's own
`.cursor()` method, which shares the same underlying connection. See `consumer.py`'s
`start_drift_check_thread` and the bugs section below.

## Drift semantics (Phase 1)

Reference window: trailing 7 days. Current window: trailing 1 hour. Minimum sample size: 200
requests per window — below that, the comparison is skipped as statistically unreliable, not
falsely triggered either way. Four checks run in a fixed order, returning on the first breach
(one metric per drift event, matching the platform's event contract):

| Order | Metric | Threshold | Method |
|---|---|---|---|
| 1 | p95 latency | relative delta > 20% | direct quantile comparison |
| 2 | 404-on-redirect rate | delta > 5 percentage points | direct rate comparison |
| 3 | rate-limit-rejection rate | delta > 5 percentage points | direct rate comparison |
| 4 | status-code distribution | PSI > 0.2 | Evidently `ValueDrift(method="psi")` |

The first three are plain arithmetic on aggregated values, not distributional tests, so they're
computed directly rather than routed through Evidently — Evidently is used specifically where a
real statistical comparison is warranted (categorical distribution drift).

No ML model exists in this repo or is planned for Phase 1 — the `mlops` name doesn't license one;
see the platform's locked drift-semantics decision. A future model (real feature/prediction drift)
is a Phase 2 concern, not built here.

## MLflow experiment namespacing

One MLflow experiment per producing service name, created on first sight (`mlflow_client.py`).
Concurrent create-if-absent race: two calls seeing "not found" simultaneously both attempt
`create_experiment`; the loser catches MLflow's uniqueness-constraint exception and re-fetches by
name rather than failing — no distributed lock needed, since the underlying sqlite-backed MLflow
instance serializes writes itself.

## Kafka reliability

`events.py`'s publish path mirrors `url-shortener-api`'s `telemetry.py` exactly: `KafkaProducer`
construction runs in a background thread the caller joins with a 1-second bound, so an
unreachable broker degrades drift-event publishing instead of blocking the drift-check timer
indefinitely. Publish failures are logged and counted (`publish_failures`), never raised.

Six real bugs were found and fixed by running this against live infrastructure, none of them
caught by unit tests alone — see `docs/adr/0001` through `0007` for the full context/decision/
consequences on each. The most recent was a cross-repository one: the control plane documented and
depended on `correlation_id` being derived from the drift condition, and this repo generated a
random one, so an unresolved regression started a new governed change every check interval
(`docs/adr/0006`).

## Functional verification

Ran the full stack — `agentic-sdlc-eventbus`'s real broker, `url-shortener-api` producing real
traffic, this repo's `mlflow` + `mlops-consumer` — and confirmed:

| Check | Method | Result |
|---|---|---|
| Pattern subscription picks up a topic that didn't exist at consumer startup | brought the consumer up before `url-shortener-api` existed, then started it | PASS — subscription updated to `['url-shortener.request-telemetry.v1']` within one `metadata.max.age.ms` cycle. Note this checked the *subscription*, not the data: everything published before discovery was still being skipped, which ADR 0007 covers |
| Real telemetry events are ingested into DuckDB | queried the DuckDB file directly after generating traffic | PASS — 152 rows for `url-shortener-api` |
| Drift-check thread runs without error using the real broker/DuckDB file | ran past a full `DRIFT_CHECK_INTERVAL_S` (60s) cycle, checked logs | PASS — no exceptions, after the two bugs above were fixed |
| Docker image builds with the private `agentic-events` dependency | built with a real PAT via the BuildKit secret, `--no-cache` | PASS, and confirmed `/root/.gitconfig` is 0 bytes in the built image (credential doesn't leak) |
| `mlflow` reaches `healthy` with the corrected `mem_limit` | brought up the stack fresh | PASS |
| `mlops-consumer` can actually reach `mlflow` — log a run, read it back | real tracking call from inside the consumer container | PASS — after fixing a 403 the healthcheck could never have caught (ADR 0005) |
| `mlflow` steady-state memory after disabling the unused job subsystem | `docker stats` at steady state under the new ceiling | PASS — 312 MiB against 1 GiB, down from 2.02 GiB against 3 GiB (ADR 0004) |
| Seeded telemetry drives a **live** drift-detected publish | backdated reference rows + current-window telemetry through the real broker | PASS — real container published `p95_latency_ms`, ref 40.0 → cur 60.0, +50.0% against a 20% threshold, `sample_size` 260 |
| Two detections of one unresolved condition share a `correlation_id` | two consecutive 60s check cycles | PASS — after ADR 0006; previously each detection minted a fresh UUID |
| The control plane consumes that event and acts on it | watched its logs | PASS — cloned against the event's `git_target`, and degraded to `clone_failed` cleanly when the PAT lacked scope |
| Telemetry published **before** a topic is discovered is still ingested | 300 events to an undiscovered topic, then 50 to the same topic once assigned | Was 0 / 50 — pattern subscription skipped everything predating discovery, with zero lag and no errors. PASS after ADR 0007 |
| Writes survive an unclean container stop | `docker kill` (exit 137), reopen, count | PASS — DuckDB was never the cause; ruled out before the real one was found |

This was previously recorded as "not run", on the grounds that a trailing 7-day reference window
cannot be filled by generating traffic during a test. That was a data problem rather than an
architectural one: backdated rows fill the window exactly, and every line of logic downstream is
the production one. `tests/test_drift_end_to_end.py` now drives the same path deterministically in
CI, from telemetry envelopes through ingest, windowing, detection, and envelope construction,
asserting the published event parses back through the shared `agentic-events` contract.

Running it for real is what surfaced the `correlation_id` defect in ADR 0006 — a property the
control plane documented and depended on, that this repo had never implemented.

## Unit test coverage report

CI enforces a floor of 82% (`--cov-fail-under=82`), so coverage can only ratchet upward.

```
37 passed

Name                             Stmts   Miss  Cover   Missing
--------------------------------------------------------------
agentic_mlops/__init__.py            0      0   100%
agentic_mlops/consumer.py           53     12    77%   137-151
agentic_mlops/drift.py              61      1    98%   59
agentic_mlops/events.py             60     15    75%   52-68, 75, 83-91
agentic_mlops/heartbeat.py          46      1    98%   98
agentic_mlops/main.py               17     17     0%   3-29
agentic_mlops/mlflow_client.py      14      0   100%
agentic_mlops/storage.py            17      0   100%
--------------------------------------------------------------
TOTAL                              268     46    83%
```

The gaps are consistent with a documented pattern in this repo: `main.py`, `build_consumer`, and
the real `KafkaProducer`/`KafkaConsumer` construction paths need a live broker to exercise
meaningfully and are covered by the functional verification above instead of unit tests. The one
gap in `drift.py` (line 59) is a defensive fallback — Evidently not returning a `ValueDrift` metric
for a column explicitly requested — genuinely hard to hit without contorting a test to force a
malformed Evidently result.

## Local development

```bash
python -m venv .venv && source .venv/Scripts/activate   # or .venv/bin/activate on Linux/WSL
pip install -r requirements.txt
pytest --cov=agentic_mlops --cov-report=term-missing
```

`agentic-events` is a git dependency hosted in the public `agentic-sdlc-eventbus` repo — it
resolves over anonymous HTTPS, with no GitHub authentication needed.

## Running with Docker Compose

No setup step: this service holds no secrets, and `agentic-events` installs from a public repo.

```bash
docker compose up -d --build
docker compose ps   # wait for mlflow healthy
```

`KAFKA_BOOTSTRAP_SERVERS` defaults to `host.docker.internal:9093` — bring up
`agentic-sdlc-eventbus`'s compose stack first for the consumer to have anything to read.
`mlops-consumer` has no HTTP surface (it's a Kafka consumer, not a server), so there's no
`curl`-able health check for it — its own logs are the signal.

## CI

`.github/workflows/ci.yml` needs no repository secrets — `agentic-events` resolves over anonymous
HTTPS from the public `agentic-sdlc-eventbus` repo. The `compose-smoke-test` job validates the Docker build and `mlflow`'s
health, but does not run a live broker in CI — the full ingest → drift → publish pipeline is
verified manually against a real `agentic-sdlc-eventbus` broker (see Functional verification
above) rather than automated per-PR.
