# agentic-sdlc-mlops

Operational-metrics drift detection for the `agentic-sdlc-*` platform. Ingests request
telemetry from any producing service, compares a reference window against a current window,
and publishes a `drift-detected` event when one crosses its threshold — Phase 1 only, no ML
model.

## Tech stack

- **Ingestion**: kafka-python-ng 2.2.3, pattern subscription (`*.request-telemetry.v{n}`)
- **Storage**: DuckDB 1.5.5, single-writer
- **Drift detection**: Evidently 0.7.21 (`Report`/`DataDriftPreset`), pandas 2.3.3
- **Experiment tracking**: MLflow 3.15.2
- **Events**: `agentic-events` (shared envelope contract), pinned to `v0.1.0`
- **Testing**: pytest 9.1.1, pytest-cov 7.1.0, pip-audit 2.10.1
- **Infra**: Docker Compose, GitHub Actions CI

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

The ingest loop and the drift-check timer run in the same process and share one DuckDB
connection: the drift-check thread gets a thread-safe handle from the main connection's own
`.cursor()` method rather than opening a second `duckdb.connect()`. See `consumer.py`'s
`start_drift_check_thread`, and [ADR 0001](docs/adr/0001-duckdb-cursor-for-thread-safe-access.md)
for why the obvious alternative does not work.

**Storage is derived, not a system of record.** DuckDB holds telemetry ingested from the
event bus, so losing the file means replaying the topic rather than losing data. That is why
a managed warehouse is not on this repo's roadmap — the durability guarantee it would buy is
one Kafka already provides.

### Drift semantics (Phase 1)

Reference window: trailing 7 days. Current window: trailing 1 hour. Minimum sample size: 200
requests per window — below that the comparison is skipped as statistically unreliable, not
falsely triggered either way. Four checks run in a fixed order, returning on the first breach
(one metric per drift event, matching the platform's event contract):

| Order | Metric | Threshold | Method |
|---|---|---|---|
| 1 | p95 latency | relative delta > 20% | direct quantile comparison |
| 2 | 404-on-redirect rate | delta > 5 percentage points | direct rate comparison |
| 3 | rate-limit-rejection rate | delta > 5 percentage points | direct rate comparison |
| 4 | status-code distribution | PSI > 0.2 | Evidently `ValueDrift(method="psi")` |

The first three are plain arithmetic on aggregated values, not distributional tests, so they
are computed directly rather than routed through Evidently; Evidently is used where a real
statistical comparison is warranted (categorical distribution drift).

No ML model exists in this repo or is planned for Phase 1 — the `mlops` name does not license
one. A future model (real feature/prediction drift) is a Phase 2 concern.

### MLflow experiment namespacing

One MLflow experiment per producing service name, created on first sight
(`mlflow_client.py`). On a concurrent create-if-absent race, the loser catches MLflow's
uniqueness-constraint exception and re-fetches by name rather than failing — no distributed
lock needed, since the sqlite-backed MLflow instance serialises writes itself.

### Kafka reliability

`events.py`'s publish path mirrors `url-shortener-api`'s `telemetry.py`: `KafkaProducer`
construction runs in a background thread the caller joins with a 1-second bound, so an
unreachable broker degrades drift-event publishing instead of blocking the drift-check timer
indefinitely. Publish failures are logged and counted (`publish_failures`), never raised.

Six real bugs were found by running this against live infrastructure, none of them caught by
unit tests alone — [ADRs 0001 through 0008](docs/adr/) record each one.

## Quickstart

The image build needs `secrets/github_pat.txt`. Leave it empty while `agentic-sdlc-eventbus` is
public; while it is private, put a read-only PAT for that repository in it.

```bash
mkdir -p secrets && touch secrets/github_pat.txt
docker compose up -d --build
docker compose ps   # wait for mlflow healthy
```

`KAFKA_BOOTSTRAP_SERVERS` defaults to `host.docker.internal:9093` — bring up
`agentic-sdlc-eventbus`'s compose stack first for the consumer to have anything to read.
`mlops-consumer` has no HTTP surface (it is a Kafka consumer, not a server), so there is no
`curl`-able health check for it; it reports liveness through
`python -m agentic_mlops.heartbeat`, which asks the drift loop whether it is still running
rather than asking the OS whether the process exists
([ADR 0008](docs/adr/0008-the-drift-loop-reports-its-own-liveness.md)).

## Local development

```bash
python -m venv .venv && source .venv/Scripts/activate   # or .venv/bin/activate on Linux/WSL
pip install -r requirements.txt
pytest
```

## Testing

Tests are split into three tiers, and the tier marker is derived from the directory by
`tests/conftest.py` rather than written per file — a test outside a tier directory is a
collection error, not a test that silently never runs.

| Tier | Holds | Run |
|---|---|---|
| `tests/unit/` | No I/O beyond an in-memory DuckDB or `tmp_path` | `pytest -m unit` |
| `tests/contract/` | Whether a change here would break a consumer of `mlops.drift-detected.v1` | `pytest -m contract` |
| `tests/evaluation/` | The seam, driven from the real calling position | `pytest -m evaluation` |

There is no `integration/` tier: no test here needs a live dependency. The live-broker checks
are manual, and are recorded in [`tests/evaluation/REPORT.md`](tests/evaluation/REPORT.md)
together with what they proved.

```bash
pytest --cov=agentic_mlops --cov-report=term-missing
```

CI enforces a floor of 82%, so coverage can only ratchet upward.

```
62 passed   # unit 29, contract 29, evaluation 4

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

The gaps are consistent: `main.py`, `build_consumer`, and the real
`KafkaProducer`/`KafkaConsumer` construction paths need a live broker to exercise
meaningfully and are covered by the manual verification instead. The one gap in `drift.py`
(line 59) is a defensive fallback for Evidently not returning a `ValueDrift` metric for a
column explicitly requested.

## Deployment / CI

Two workflows, both `pull_request`-triggered with no `push: main` — GitHub runs pull-request
checks against the merge result, so re-testing that same tree on merge pays twice for one
answer.

| Workflow | Jobs | What it proves |
|---|---|---|
| `ci.yml` | `test`, `compose-smoke-test` | Suite green above the coverage floor, every mermaid diagram parses, the image builds and `mlflow` reaches healthy |
| `security.yml` | `audit` | `pip-audit` over the resolved dependency tree, per pull request and weekly |

`compose-smoke-test` runs no broker, so the full ingest → drift → publish path is not
exercised in CI.

`security.yml` ignores two advisories by explicit ID, both genuinely unfixable today rather than
deferred: `PYSEC-2026-3552` needs `cryptography` 50, which `mlflow` 3.15.2 caps below, and
`CVE-2026-71211` has no published fix anywhere. The reasoning sits in the workflow next to the
ignores. That list was six before the mlflow 3.14.0 to 3.15.2 bump cleared four of them at once.
