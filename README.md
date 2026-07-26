# agentic-sdlc-mlops

Operational-metrics drift detection for the `agentic-sdlc-*` platform. Ingests request
telemetry from any producing service, compares a reference window against a current window,
and publishes a `drift-detected` event when one crosses its threshold — Phase 1 only, no ML
model (see Drift semantics below).

## Tech stack

- **Ingestion**: kafka-python-ng 2.2.3, pattern subscription (`*.request-telemetry.v{n}`)
- **Storage**: DuckDB 1.5.5, single-writer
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

## Bugs found via real Docker Compose integration testing

None of these were caught by unit tests alone — each needed the real broker, real MLflow server,
or real memory limits to surface. Kept here rather than only in commit messages since they
directly explain design choices above.

1. **Drift-check thread crashed silently on every container start.** `start_drift_check_thread`
   constructed its `Thread` with `args=(db_path, stop_event)`, but `stop_event` is keyword-only on
   `run_drift_check_loop` — an immediate `TypeError`. Threads don't propagate exceptions to the
   caller by default, so the whole container looked healthy while the drift-check thread was dead
   from the first second. Fixed, and the fix is covered by a regression test that captures the
   otherwise-silent exception via `threading.excepthook`.
2. **DuckDB same-process connection conflict** (see Architecture above) — the drift-check thread's
   own `storage.connect(db_path, read_only=True)` call failed against the already-open main
   connection. Fixed with `.cursor()`, verified in an isolated scratch script before touching the
   real code.
3. **MLflow 3.14.0 needs ~2 GiB just to start**, not the 768 MiB originally budgeted (a plausible
   round number, not a measured one). Confirmed via `docker stats` at three memory ceilings (2 GiB,
   3 GiB) before settling on `mem_limit: 3g` for real headroom above the ~2.02 GiB steady state.

## Functional verification

Ran the full stack — `agentic-sdlc-eventbus`'s real broker, `url-shortener-api` producing real
traffic, this repo's `mlflow` + `mlops-consumer` — and confirmed:

| Check | Method | Result |
|---|---|---|
| Pattern subscription picks up a topic that didn't exist at consumer startup | brought the consumer up before `url-shortener-api` existed, then started it | PASS — subscription updated to `['url-shortener.request-telemetry.v1']` within one `metadata.max.age.ms` cycle |
| Real telemetry events are ingested into DuckDB | queried the DuckDB file directly after generating traffic | PASS — 152 rows for `url-shortener-api` |
| Drift-check thread runs without error using the real broker/DuckDB file | ran past a full `DRIFT_CHECK_INTERVAL_S` (60s) cycle, checked logs | PASS — no exceptions, after the two bugs above were fixed |
| Docker image builds with the private `agentic-events` dependency | built with a real PAT via the BuildKit secret, `--no-cache` | PASS, and confirmed `/root/.gitconfig` is 0 bytes in the built image (credential doesn't leak) |
| `mlflow` reaches `healthy` with the corrected `mem_limit` | brought up the stack fresh | PASS |

Not run: a live end-to-end drift-detected publish. The reference window is trailing 7 days, which
can't be populated by generating traffic in a short test session — that would need seeding
historical rows directly, a synthetic scenario rather than a real one. The drift-firing logic
itself is verified separately, thoroughly, in `tests/test_drift.py` against known-drifted
fixtures; the publish mechanism shares `url-shortener-api`'s exact reliability pattern, already
proven delivering real messages end-to-end there.

## Unit test coverage report

```
24 passed

Name                             Stmts   Miss  Cover   Missing
--------------------------------------------------------------
agentic_mlops\__init__.py            0      0   100%
agentic_mlops\consumer.py           52     20    62%   44-52, 81-83, 100-101, 125-139
agentic_mlops\drift.py              61      1    98%   59
agentic_mlops\events.py             54     15    72%   38-54, 61, 69-77
agentic_mlops\main.py               17     17     0%   3-29
agentic_mlops\mlflow_client.py      14      0   100%
agentic_mlops\storage.py            17      0   100%
--------------------------------------------------------------
TOTAL                              215     53    75%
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

`agentic-events` is a private-repo git dependency — resolves as long as your machine's git is
already authenticated to GitHub.

## Running with Docker Compose

One-time setup:

```bash
cp secrets/github_pat.txt.example secrets/github_pat.txt
# edit secrets/github_pat.txt: a fine-grained, read-only PAT scoped to agentic-sdlc-eventbus
```

```bash
docker compose up -d --build
docker compose ps   # wait for mlflow healthy
```

`KAFKA_BOOTSTRAP_SERVERS` defaults to `host.docker.internal:9093` — bring up
`agentic-sdlc-eventbus`'s compose stack first for the consumer to have anything to read.
`mlops-consumer` has no HTTP surface (it's a Kafka consumer, not a server), so there's no
`curl`-able health check for it — its own logs are the signal.

## CI

`.github/workflows/ci.yml` needs a repository secret **`EVENTBUS_READ_PAT`** (Settings → Secrets
and variables → Actions) — same PAT used across this platform's other repos for the private
`agentic-events` dependency. The `compose-smoke-test` job validates the Docker build and `mlflow`'s
health, but does not run a live broker in CI — the full ingest → drift → publish pipeline is
verified manually against a real `agentic-sdlc-eventbus` broker (see Functional verification
above) rather than automated per-PR.
