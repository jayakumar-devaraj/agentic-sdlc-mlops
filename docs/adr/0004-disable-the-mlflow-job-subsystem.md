# 0004: Disable MLflow's async job subsystem and re-size the memory ceiling

Date: 2026-07-27
Status: Accepted (supersedes the `mem_limit` value set in ADR 0003)

## Context

ADR 0003 measured `mlflow`'s steady-state memory at roughly 2.02 GiB and set `mem_limit: 3g` to
give it headroom. That measurement was correct, and the rule it established — size a limit from
observation, never from a plausible round number — still stands.

What it did not ask was *why* a tracking server needed 2 GiB. At 2.02 GiB, `mlflow` was consuming
about 75% of the entire platform's measured memory, on a service that no code path was writing to.
An external reviewer reasonably questioned whether it was worth its cost.

Inspecting the running container's process table answered it. MLflow 3.x starts a huey-backed
async job subsystem whenever `--backend-store-uri` is a database, which sqlite is. It was running
five consumer processes with worker pools of `-w 10`, `-w 10`, `-w 5`, `-w 5`, and `-w 2` — 32 job
workers — plus a job runner. That subsystem exists to execute deployment and evaluation jobs. This
deployment invokes none: it uses the tracking API only.

The web worker count was a red herring. `mlflow server` in 3.x is uvicorn, not gunicorn, and
dropping `--workers` from its default of 4 to 1 recovered only 596 MiB of the 2.02 GiB. The job
subsystem was the dominant consumer.

## Decision

Set `MLFLOW_SERVER_ENABLE_JOB_EXECUTION=false`, and keep `--workers 1` since a sqlite backend
serialises writes and additional web workers each load their own copy of MLflow's import tree for
no throughput gain.

Measured result, taken the same way as ADR 0003 — `docker stats` at steady state after the
healthcheck passes, with a settle period:

| Configuration | Steady state |
|---|---|
| As shipped (4 web workers, job subsystem enabled) | 2.023 GiB |
| `--workers 1` only | 1.427 GiB |
| `--workers 1` + job execution disabled | 312 MiB |

`mem_limit` drops from `3g` to `1g`, leaving roughly 3x headroom so a spike degrades rather than
being OOM-killed — the same reasoning ADR 0003 applied, against a ceiling that is now an eighth of
the size.

Platform-wide, total measured memory falls from 2.69 GiB to 1.01 GiB, and this service's share of
it from 75% to 30%.

## Consequences

Job invocation would now fail. MLflow states this explicitly: with the subsystem disabled the
server starts without job execution support and surfaces errors at job invocation time. Nothing in
this platform invokes a job, and the tracking API — experiments, runs, params, metrics, tags,
artifacts — does not use the subsystem. Verified rather than assumed: a run was logged and read
back from `mlops-consumer` after the change, under the new ceiling.

Should a real model lifecycle arrive and need MLflow's job execution, this is a single environment
variable and a `mem_limit` back to 3g.

The general point is a refinement of ADR 0003 rather than a correction of it. Measuring what a
service uses is necessary but not sufficient; the follow-up question is what it is using it *for*,
and whether this deployment needs that. A measured 2 GiB was a true number attached to a feature
nobody had asked for.

## Re-verified on mlflow 3.15.2 (2026-09-01)

This ADR turns on a single environment variable, so the whole decision rests on that variable
still existing and still meaning the same thing in a newer MLflow. Checked directly rather than
inferred from the memory figure:

```
$ docker exec agentic-sdlc-mlops-mlflow sh -c 'echo $MLFLOW_SERVER_ENABLE_JOB_EXECUTION'
false

# every real process in the container:
/usr/local/bin/mlflow server --backend-store-uri sqlite:///... --workers 1 --allowed-hosts ...
/usr/local/bin/python3.10 -m uvicorn ... mlflow.server.fastapi_app:app

huey_procs=0
```

Two processes, no huey workers. The mechanism holds on 3.15.2.

A note on how that count was taken, because the first attempt was wrong: grepping the process
list for `huey` from inside a `docker exec sh -c` matches the probing shell's *own* command line,
which contains the word. It reported 1 huey process where there were none. The count above
excludes the probe. A measurement that can match itself is not a measurement.

## Re-verified on mlflow 3.18.0 (2026-12-07)

The same check, with the probe excluded from the count:

```
$ docker exec agentic-sdlc-mlops-mlflow sh -c 'echo $MLFLOW_SERVER_ENABLE_JOB_EXECUTION'
false

# every real process in the container:
/usr/local/bin/python3.11 /usr/local/bin/mlflow server --backend-store-uri sqlite:///... --workers 1 ...
/usr/local/bin/python3.11 -m uvicorn ... --host 0.0.0.0 --port 5000 --workers 1

huey_procs=0
```

Two processes, no huey workers. The mechanism holds on 3.18.0. The image's interpreter moved from
Python 3.10 to 3.11, which made no difference here.
